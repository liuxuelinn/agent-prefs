#!/usr/bin/env node
/**
 * Lightweight reverse proxy for senguo-pf-micro-front (/cashierdesk/*) during local acceptance.
 *
 * Why this exists:
 *   1. senguo-pf-micro-front depends on legacy node-sass@4.14.1 (no ARM64 prebuilt binary).
 *   2. senguo-pf-manage-frontend loads /cashierdesk/flow.html via fetch() + iframe.srcdoc, so
 *      the micro-front executes under the parent origin (http://pfzone.senguo.me:<manage-port>).
 *   3. Upstream pftest.senguo.me bundles hardcode https://pftest.senguo.me.
 *
 * This proxy fetches /cashierdesk/* from upstream (default https://pftest.senguo.me) and performs
 * two-stage origin rewriting on HTML/JS/CSS/JSON responses:
 *   - https?://<upstreamHost>/cashierdesk -> http://<host>:<port>/cashierdesk
 *   - remaining https?://<upstreamHost>   -> http://<host>:<manage-port>/proxy
 * plus cache-busting query params on /cashierdesk/js/*.js in HTML responses and no-store + CORS headers.
 */
import http from 'http';
import https from 'https';
import { URL } from 'url';

function parseArgs(argv) {
  const opts = {
    port: 3031,
    managePort: 8095,
    host: 'pfzone.senguo.me',
    bind: '127.0.0.1',
    upstream: 'https://pftest.senguo.me',
    backend: 'http://127.0.0.1:8897',
    cacheBust: `local_${Date.now()}`,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const k = argv[i];
    const v = argv[i + 1];
    if (k === '--port' && v) {
      opts.port = Number(v);
      i += 1;
    } else if (k === '--manage-port' && v) {
      opts.managePort = Number(v);
      i += 1;
    } else if (k === '--host' && v) {
      opts.host = v;
      i += 1;
    } else if (k === '--upstream' && v) {
      opts.upstream = v.replace(/\/+$/, '');
      i += 1;
    } else if (k === '--backend' && v) {
      opts.backend = v.replace(/\/+$/, '');
      i += 1;
    } else if (k === '--cache-bust' && v) {
      opts.cacheBust = v;
      i += 1;
    } else if (k === '--bind' && v) {
      opts.bind = v;
      i += 1;
    } else if (k === '--lan') {
      opts.bind = '0.0.0.0';
    }
  }
  return opts;
}

const cfg = parseArgs(process.argv.slice(2));
const upstreamUrl = new URL(cfg.upstream);
const backendUrl = new URL(cfg.backend);
const upstreamHostEscaped = upstreamUrl.host.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const reCashierdesk = new RegExp(`https?:\\/\\/${upstreamHostEscaped}\\/cashierdesk`, 'g');
const reOrigin = new RegExp(`https?:\\/\\/${upstreamHostEscaped}`, 'g');
const localCashierBase = `http://${cfg.host}:${cfg.port}/cashierdesk`;
const localApiBase = `http://${cfg.host}:${cfg.managePort}/proxy`;

const ALLOWED_ORIGIN_RE = /^https?:\/\/(?:(?:[a-z0-9-]+\.)?senguo\.(?:me|cc)|localhost|127\.0\.0\.1)(?::\d+)?$/i;

function buildCorsHeaders(req) {
  const reqOrigin = String(req.headers.origin || '').trim();
  const originAllowed = Boolean(reqOrigin && ALLOWED_ORIGIN_RE.test(reqOrigin));
  const headers = {
    'access-control-allow-methods': 'GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD',
    'access-control-allow-headers':
      req.headers['access-control-request-headers'] ||
      'Content-Type, Authorization, X-Requested-With, Accept, Origin',
    'access-control-max-age': '600',
    vary: 'Origin',
  };
  if (originAllowed) {
    headers['access-control-allow-origin'] = reqOrigin;
    headers['access-control-allow-credentials'] = 'true';
  }
  return headers;
}

function isTextAsset(pathname, contentType) {
  const ct = (contentType || '').toLowerCase();
  if (
    ct.includes('text/') ||
    ct.includes('javascript') ||
    ct.includes('json') ||
    ct.includes('xml')
  ) {
    return true;
  }
  return /\.(html?|m?js|css|json|svg)$/i.test(pathname);
}

function isHtmlAsset(pathname, contentType) {
  const ct = (contentType || '').toLowerCase();
  return ct.includes('text/html') || /\.html?$/i.test(pathname);
}

function rewriteText(text, isHtml) {
  let out = text.replace(reCashierdesk, localCashierBase);
  out = out.replace(reOrigin, localApiBase);
  if (isHtml) {
    out = out.replace(
      /(\/cashierdesk\/js\/[^"'?\s]+\.js)(?=["'])/g,
      `$1?v=${cfg.cacheBust}`,
    );
  }
  return out;
}

function proxyCashierdesk(req, res, pathname) {
  const target = new URL(req.url, cfg.upstream);
  const client = target.protocol === 'https:' ? https : http;
  const reqHeaders = { ...req.headers };
  reqHeaders.host = target.host;
  reqHeaders['accept-encoding'] = 'identity';
  delete reqHeaders['if-none-match'];
  delete reqHeaders['if-modified-since'];

  const proxyReq = client.request(
    {
      protocol: target.protocol,
      hostname: target.hostname,
      port: target.port || (target.protocol === 'https:' ? 443 : 80),
      method: req.method,
      path: `${target.pathname}${target.search}`,
      headers: reqHeaders,
      timeout: 20000,
    },
    (proxyRes) => {
      const chunks = [];
      proxyRes.on('data', (c) => chunks.push(c));
      proxyRes.on('end', () => {
        const rawBuf = Buffer.concat(chunks);
        const contentType = proxyRes.headers['content-type'] || '';
        const outHeaders = { ...proxyRes.headers };
        delete outHeaders.etag;
        delete outHeaders['last-modified'];
        delete outHeaders['content-security-policy'];
        delete outHeaders['x-frame-options'];
        delete outHeaders['content-length'];
        delete outHeaders['content-encoding'];
        delete outHeaders['transfer-encoding'];

        Object.assign(outHeaders, buildCorsHeaders(req), {
          'cache-control': 'no-store, no-cache, must-revalidate',
          pragma: 'no-cache',
          expires: '0',
        });

        let bodyBuf = rawBuf;
        if (isTextAsset(pathname, contentType)) {
          const rewritten = rewriteText(
            rawBuf.toString('utf8'),
            isHtmlAsset(pathname, contentType),
          );
          bodyBuf = Buffer.from(rewritten, 'utf8');
        }
        outHeaders['content-length'] = String(bodyBuf.length);
        res.writeHead(proxyRes.statusCode || 200, outHeaders);
        res.end(bodyBuf);
      });
    },
  );

  proxyReq.on('error', (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { 'content-type': 'application/json', ...buildCorsHeaders(req) });
    }
    res.end(JSON.stringify({ ok: false, error: `upstream error: ${err.message}` }));
  });

  req.pipe(proxyReq);
}

function proxyBackend(req, res) {
  const client = backendUrl.protocol === 'https:' ? https : http;
  const reqHeaders = { ...req.headers };
  reqHeaders.host = backendUrl.host;

  const proxyReq = client.request(
    {
      protocol: backendUrl.protocol,
      hostname: backendUrl.hostname,
      port: backendUrl.port || (backendUrl.protocol === 'https:' ? 443 : 80),
      method: req.method,
      path: req.url,
      headers: reqHeaders,
      timeout: 30000,
    },
    (proxyRes) => {
      const outHeaders = { ...proxyRes.headers, ...buildCorsHeaders(req) };
      res.writeHead(proxyRes.statusCode || 200, outHeaders);
      proxyRes.pipe(res);
    },
  );

  proxyReq.on('error', (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { 'content-type': 'application/json', ...buildCorsHeaders(req) });
    }
    res.end(JSON.stringify({ ok: false, error: `backend error: ${err.message}` }));
  });

  req.pipe(proxyReq);
}

const server = http.createServer((req, res) => {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, buildCorsHeaders(req));
    res.end();
    return;
  }
  const parsed = new URL(req.url || '/', `http://127.0.0.1:${cfg.port}`);
  if (parsed.pathname.startsWith('/cashierdesk')) {
    proxyCashierdesk(req, res, parsed.pathname);
  } else {
    proxyBackend(req, res);
  }
});

server.listen(cfg.port, cfg.bind, () => {
  console.log(
    `[pf_micro_proxy] listening=${cfg.bind}:${cfg.port} host=${cfg.host} manage_port=${cfg.managePort} upstream=${cfg.upstream} backend=${cfg.backend} cache_bust=${cfg.cacheBust}`,
  );
});
