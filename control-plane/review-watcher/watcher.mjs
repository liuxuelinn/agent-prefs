#!/usr/bin/env node
/**
 * DingTalk Code Review Watcher & Deterministic Task Router (watcher.mjs)
 *
 * Zero-dependency ESM Node.js (v24+) script designed to run as an Antigravity
 * continuous command Sidecar (`dingtalk-review-watcher`).
 *
 * Responsibilities:
 *   1. Maintain a single `dws event consume` personal IM stream (O2O + @me + optional groups).
 *   2. Filter noise & self-messages locally with 0 LLM cost.
 *   3. Coalesce rapid review message bursts via sliding-window debouncer.
 *   4. Resolve target BBS-<id> task via `.harness/tasks/* /task.yaml` + MR refs.
 *   5. Resolve original Antigravity conversation via `ConversationService` + `bbs-dispatcher/state.json`.
 *   6. Guard with message_id dedupe, max_concurrent queue, and 3-round circuit breaker.
 *   7. Continue original conversation via `agentapi send-message --as-user` (fallback: CreateConversation).
 *   8. One-shot catch-up ONLY on initial ready, reconnect ready, or OS sleep/wake jump.
 */

import { createHash } from "node:crypto";
import { existsSync, readdirSync, realpathSync } from "node:fs";
import {
  access,
  chmod,
  mkdir,
  open,
  readFile,
  readdir,
  rename,
  stat,
  unlink,
  writeFile,
} from "node:fs/promises";
import { spawn } from "node:child_process";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

export const DEFAULT_CONFIG_DIR = join(homedir(), ".config", "review-watcher");
export const DEFAULT_CONFIG_PATH = join(DEFAULT_CONFIG_DIR, "config.json");
export const DEFAULT_STATE_PATH = join(DEFAULT_CONFIG_DIR, "state.json");
export const DEFAULT_DAEMON_PATH = join(DEFAULT_CONFIG_DIR, "daemon.json");
export const SIDECAR_ID = "dingtalk-review-watcher";
const MAX_PROCESSED_IDS = 2000;
const LOCK_STALE_MS = 30_000;
const ACTIVE_TRIGGER_TTL_MS = 2 * 60 * 60 * 1000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function nowIso() {
  return new Date().toISOString();
}

function logInfo(msg, extra = null) {
  const suffix = extra ? ` ${JSON.stringify(extra)}` : "";
  process.stderr.write(`[review-watcher] ${nowIso()} INFO ${msg}${suffix}\n`);
}

function logWarn(msg, extra = null) {
  const suffix = extra ? ` ${JSON.stringify(extra)}` : "";
  process.stderr.write(`[review-watcher] ${nowIso()} WARN ${msg}${suffix}\n`);
}

function logErr(msg, extra = null) {
  const suffix = extra ? ` ${JSON.stringify(extra)}` : "";
  process.stderr.write(`[review-watcher] ${nowIso()} ERROR ${msg}${suffix}\n`);
}

async function fileExists(p) {
  try {
    await access(p);
    return true;
  } catch {
    return false;
  }
}

export function normalizeBbsNum(raw) {
  const s = String(raw ?? "").trim();
  const m = s.match(/^(?:BBS[-_#]?)?(\d+)$/i);
  return m ? m[1] : "";
}

export function normalizeTaskId(raw) {
  const num = normalizeBbsNum(raw);
  return num ? `BBS-${num}` : String(raw ?? "").trim();
}

export function defaultState() {
  return {
    version: 1,
    updated_at: nowIso(),
    processed_message_ids: {},
    watched_tasks: {},
    known_reviewers: {},
    release_tracking: {},
    active_triggers: {},
    pending_queue: [],
    unmatched_notified_at: {},
    stats: {
      started_at: null,
      events_received: 0,
      events_ignored: 0,
      triggers_dispatched: 0,
      triggers_queued: 0,
      fallback_created: 0,
      circuit_broken: 0,
      unmatched_notified: 0,
      codeup_merged_handled: 0,
      codeup_deployed_handled: 0,
      post_deploy_dispatched: 0,
      post_deploy_already_online: 0,
      last_event_at: null,
      last_catchup_at: null,
      last_error: null,
    },
  };
}

export async function loadConfig(configPath = DEFAULT_CONFIG_PATH) {
  const raw = JSON.parse(await readFile(configPath, "utf-8"));
  return {
    version: 1,
    enabled: true,
    workspace_dir: "/Users/edy/Work/pf_code/pf_ws2",
    workspace_dirs: [],
    workspace_projects: {},
    reviewer_directory: {},
    project_id: "",
    project_ids: [],
    bbs_dispatcher_state_path: join(homedir(), ".config", "bbs-dispatcher", "state.json"),
    debounce_ms: 20_000,
    max_wait_ms: 60_000,
    max_concurrent: 2,
    max_auto_fix_rounds: 3,
    heartbeat_ms: 15_000,
    ...raw,
    self: { open_dingtalk_id: "", user_id: "", name: "", ...(raw.self || {}) },
    bins: {
      node: "/Users/edy/.nvm/versions/node/v24.14.0/bin/node",
      dws: "/Users/edy/.nvm/versions/node/v24.14.0/bin/dws",
      agentapi: join(homedir(), ".gemini", "antigravity", "bin", "agentapi"),
      sg: "/Users/edy/.nvm/versions/node/v24.14.0/bin/sg",
      ...(raw.bins || {}),
    },
    listen: { direct_all: true, at_me: true, extra_group_ids: [], ...(raw.listen || {}) },
    filter: {
      reviewer_whitelist: [],
      ignore_senders: [],
      review_keywords: [],
      pass_keywords: [],
      reject_pass_if_contains: [],
      ...(raw.filter || {}),
    },
    catchup: {
      enabled: true,
      wake_jump_threshold_ms: 60_000,
      max_messages_per_chat: 20,
      ...(raw.catchup || {}),
    },
    codeup: {
      enabled: true,
      sender_names: ["Codeup"],
      sender_open_ids: ["DzGd0veMPK9h3X3fD7veQXMAFBGgGnPSs"],
      merge_target_branches: ["master"],
      ignore_other_notifications: true,
      merged_suffix: "（已合并）",
      manual_release_repos: ["cg-helper-wxapp", "pf-owner-wxapp", "pf_cashier_tablet"],
      ...(raw.codeup || {}),
      app_repo_map: { ...(raw.codeup?.app_repo_map || {}) },
    },
    post_deploy: {
      enabled: true,
      mode: "verify_and_prepare",
      broadcast_script: join(homedir(), ".agents", "skills", "bbs-online-broadcast", "scripts", "bbs_online_broadcast.mjs"),
      prod_test_shops_path: join(homedir(), ".config", "agent-prefs", "prod_test_shops.json"),
      auto_mark_done_if_already_online: true,
      ...(raw.post_deploy || {}),
    },
    dispatch: {
      auto_mode: "standard",
      fallback_create_conversation: true,
      fallback_model: "pro",
      continue_model: "",
      notify_self_on_unmatched_review: true,
      unmatched_cooldown_ms: 300_000,
      ...(raw.dispatch || {}),
    },
  };
}

export async function loadState(statePath = DEFAULT_STATE_PATH) {
  try {
    const parsed = JSON.parse(await readFile(statePath, "utf-8"));
    const base = defaultState();
    return {
      ...base,
      ...parsed,
      processed_message_ids: parsed.processed_message_ids || {},
      watched_tasks: parsed.watched_tasks || {},
      known_reviewers: parsed.known_reviewers || {},
      release_tracking: parsed.release_tracking || {},
      active_triggers: parsed.active_triggers || {},
      pending_queue: Array.isArray(parsed.pending_queue) ? parsed.pending_queue : [],
      unmatched_notified_at: parsed.unmatched_notified_at || {},
      stats: { ...base.stats, ...(parsed.stats || {}) },
    };
  } catch (err) {
    if (err?.code === "ENOENT") return defaultState();
    throw err;
  }
}

export function pruneProcessedIds(mapObj, maxEntries = MAX_PROCESSED_IDS) {
  const entries = Object.entries(mapObj || {});
  if (entries.length <= maxEntries) return mapObj || {};
  entries.sort((a, b) => String(a[1]).localeCompare(String(b[1])));
  const kept = entries.slice(entries.length - maxEntries);
  return Object.fromEntries(kept);
}

export async function saveStateAtomic(state, statePath = DEFAULT_STATE_PATH) {
  await mkdir(dirname(statePath), { recursive: true });
  state.updated_at = nowIso();
  state.processed_message_ids = pruneProcessedIds(state.processed_message_ids);
  const tmpPath = `${statePath}.tmp.${process.pid}.${Date.now()}`;
  await writeFile(tmpPath, `${JSON.stringify(state, null, 2)}\n`, { encoding: "utf-8", mode: 0o600 });
  await rename(tmpPath, statePath);
  try {
    await chmod(statePath, 0o600);
  } catch {}
}

export async function withStateLock(statePath, fn) {
  const lockPath = `${dirname(statePath)}/.state.lock`;
  await mkdir(dirname(statePath), { recursive: true });
  const deadline = Date.now() + 10_000;
  let handle = null;
  while (Date.now() < deadline) {
    try {
      handle = await open(lockPath, "wx", 0o600);
      await handle.writeFile(JSON.stringify({ pid: process.pid, at: nowIso() }));
      break;
    } catch (err) {
      if (err?.code !== "EEXIST") throw err;
      try {
        const [rawLock, st] = await Promise.all([
          readFile(lockPath, "utf-8").catch(() => ""),
          stat(lockPath),
        ]);
        let ownerAlive = false;
        let deadOwner = false;
        try {
          const parsedLock = JSON.parse(rawLock);
          const lockPid = Number(parsedLock?.pid);
          if (Number.isInteger(lockPid) && lockPid > 0) {
            try {
              process.kill(lockPid, 0);
              ownerAlive = true;
            } catch (killErr) {
              if (killErr?.code === "ESRCH") deadOwner = true;
            }
          }
        } catch {}
        const lockAgeMs = Date.now() - st.mtimeMs;
        if (
          deadOwner ||
          (!ownerAlive && lockAgeMs > LOCK_STALE_MS) ||
          (ownerAlive && lockAgeMs > 15 * 60 * 1000)
        ) {
          await unlink(lockPath).catch(() => {});
          continue;
        }
      } catch {}
      await sleep(50);
    }
  }
  if (!handle) {
    throw new Error(`Timed out acquiring state lock: ${lockPath}`);
  }
  try {
    return await fn();
  } finally {
    await handle.close().catch(() => {});
    await unlink(lockPath).catch(() => {});
  }
}

// ============================================================================
// Harness task.yaml parser & MR indexer (with mtime cache)
// ============================================================================

function unquoteYamlScalar(raw) {
  const s = String(raw ?? "").trim();
  if (s === "null" || s === "~" || s === "") return "";
  if (s.startsWith('"') && s.endsWith('"') && s.length >= 2) {
    return s
      .slice(1, -1)
      .replace(/\\"/g, '"')
      .replace(/\\n/g, "\n")
      .replace(/\\\\/g, "\\");
  }
  if (s.startsWith("'") && s.endsWith("'") && s.length >= 2) {
    return s.slice(1, -1).replace(/''/g, "'");
  }
  return s;
}

export function extractMrRefsFromText(text, knownRepos = null) {
  const refs = [];
  const seen = new Set();
  const add = (repo, id) => {
    const cleanId = String(id || "").trim();
    if (!cleanId) return;
    const cleanRepo = String(repo || "").trim();
    const key = `${cleanRepo}:${cleanId}`;
    if (seen.has(key)) return;
    seen.add(key);
    refs.push({ repo: cleanRepo, id: cleanId });
  };

  const s = String(text || "");

  // Codeup URLs: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3019
  for (const m of s.matchAll(/([A-Za-z0-9_.-]+)\/change\/(\d{2,6})\b/gi)) {
    add(m[1], m[2]);
  }

  // Summary form: "pf-backend Master WIP MR #3087", "senguo-pf-manage-frontend WIP MR (#742, ...)"
  for (const m of s.matchAll(
    /([A-Za-z0-9_.-]+)\s+(?:(?:Master|WIP|dev|develop)\s+)*(?:MR|PR)\s*\(?\s*[#!](\d{2,6})\b/gi
  )) {
    const candidateRepo = m[1];
    if (!knownRepos || knownRepos.has(candidateRepo) || candidateRepo.includes("-")) {
      add(candidateRepo, m[2]);
    }
  }

  // Fallback MR/PR number without repo prefix inside master_mr summary
  if (refs.length === 0) {
    for (const m of s.matchAll(/(?:MR|PR)\s*\(?\s*[#!](\d{2,6})\b/gi)) {
      add("", m[1]);
    }
  }

  return refs;
}

export function parseTaskYaml(content, fallbackTaskId = "") {
  const lines = String(content || "").split(/\r?\n/);
  const result = {
    task_id: normalizeTaskId(fallbackTaskId),
    bbs_num: normalizeBbsNum(fallbackTaskId),
    name: "",
    status: "",
    task_status: "",
    current_stage: "",
    document_dir: "",
    updated_at: "",
    repositories: [],
    branch: "",
    mr_refs: [],
    mr_urls: [],
  };

  let section = "";
  let currentArtifact = null;
  let lastArtKey = "";
  let lastArtIndent = 0;

  const flushArtifact = () => {
    if (!currentArtifact) return;
    const type = unquoteYamlScalar(currentArtifact.type);
    const val = unquoteYamlScalar(currentArtifact.value);
    const summary = unquoteYamlScalar(currentArtifact.summary);
    if (type === "branch" && val) {
      result.branch = val;
    } else if (type === "master_mr") {
      if (val) result.mr_urls.push(val);
      const knownRepos = new Set(result.repositories);
      const fromVal = extractMrRefsFromText(val, knownRepos);
      const fromSummary = extractMrRefsFromText(summary, knownRepos);
      const seen = new Set(result.mr_refs.map((r) => `${r.repo}:${r.id}`));
      for (const ref of [...fromVal, ...fromSummary]) {
        const key = `${ref.repo}:${ref.id}`;
        if (!seen.has(key)) {
          seen.add(key);
          result.mr_refs.push(ref);
        }
      }
    }
    currentArtifact = null;
    lastArtKey = "";
    lastArtIndent = 0;
  };

  for (const line of lines) {
    if (!line.trim() || line.trim().startsWith("#")) continue;
    const indent = line.match(/^(\s*)/)[1].length;
    const trimmed = line.trim();

    if (indent === 0) {
      flushArtifact();
      const m = trimmed.match(/^([a-zA-Z0-9_]+):\s*(.*)$/);
      if (!m) {
        section = "";
        continue;
      }
      const [, key, rawVal] = m;
      section = key;
      const val = unquoteYamlScalar(rawVal);
      if (key === "task_id" && val) {
        result.task_id = normalizeTaskId(val);
        result.bbs_num = normalizeBbsNum(val);
      } else if (key === "name") result.name = val;
      else if (key === "status") result.status = val;
      else if (key === "task_status") result.task_status = val;
      else if (key === "current_stage") result.current_stage = val;
      else if (key === "document_dir") result.document_dir = val;
      else if (key === "updated_at") result.updated_at = val;
      continue;
    }

    if (section === "repositories" && trimmed.startsWith("- ")) {
      const repo = unquoteYamlScalar(trimmed.slice(2));
      if (repo) result.repositories.push(repo);
      continue;
    }

    if (section === "artifacts") {
      if (indent === 2 && trimmed.startsWith("- ")) {
        flushArtifact();
        currentArtifact = {};
        const rest = trimmed.slice(2).trim();
        const km = rest.match(/^([a-zA-Z0-9_]+):\s*(.*)$/);
        if (km) {
          currentArtifact[km[1]] = km[2];
          lastArtKey = km[1];
          lastArtIndent = 4;
        }
        continue;
      }
      if (currentArtifact) {
        if (indent <= 4) {
          const km = trimmed.match(/^([a-zA-Z0-9_]+):\s*(.*)$/);
          if (km) {
            currentArtifact[km[1]] = km[2];
            lastArtKey = km[1];
            lastArtIndent = indent;
            continue;
          }
        }
        if (lastArtKey && indent > lastArtIndent) {
          currentArtifact[lastArtKey] = `${currentArtifact[lastArtKey]} ${trimmed}`;
        }
      }
    }
  }
  flushArtifact();
  return result;
}

const taskIndexCache = {
  workspaceDir: "",
  signature: "",
  index: null,
};

function buildIndexFromEntries(entries) {
  const byBbsNum = new Map();
  const byRepoMr = new Map();
  const byMrId = new Map();
  const knownRepos = new Set();

  for (const entry of entries) {
    if (!entry.bbs_num) continue;
    byBbsNum.set(entry.bbs_num, entry);
    for (const r of entry.repositories || []) knownRepos.add(r);
    for (const ref of entry.mr_refs || []) {
      if (ref.repo) {
        knownRepos.add(ref.repo);
        byRepoMr.set(`${ref.repo.toLowerCase()}:${ref.id}`, entry);
      }
      const list = byMrId.get(ref.id) || [];
      if (!list.some((x) => x.bbs_num === entry.bbs_num)) {
        list.push(entry);
        byMrId.set(ref.id, list);
      }
    }
  }

  return {
    entries,
    byBbsNum,
    byRepoMr,
    byMrId,
    knownRepos,
  };
}

export function getWorkspaceDirs(config) {
  const dirs = [];
  const seen = new Set();
  const pushDir = (d) => {
    const clean = String(d || "").trim();
    if (clean && !seen.has(clean)) {
      seen.add(clean);
      dirs.push(clean);
    }
  };
  if (Array.isArray(config?.workspace_dirs)) {
    for (const d of config.workspace_dirs) pushDir(d);
  }
  pushDir(config?.workspace_dir);
  for (const baseDir of [...dirs]) {
    const name = baseDir.split("/").filter(Boolean).pop() || "";
    if (!/^pf_ws\d+$/.test(name)) continue;
    const parent = dirname(baseDir);
    try {
      for (const sib of readdirSync(parent).sort()) {
        if (!/^pf_ws\d+$/.test(sib)) continue;
        const sibPath = join(parent, sib);
        if (existsSync(join(sibPath, ".harness", "workspace.yaml"))) {
          pushDir(sibPath);
        }
      }
    } catch {}
  }
  return dirs;
}

export function resolveReviewerIdentity(reviewerName, config = {}, state = {}) {
  const name = String(reviewerName || "").trim();
  if (!name) return { reviewer_open_id: "", dingtalk_conversation_id: "" };
  const fromCfg = config?.reviewer_directory?.[name] || {};
  const fromState = state?.known_reviewers?.[name] || {};
  return {
    reviewer_open_id: String(fromCfg.open_dingtalk_id || fromState.open_dingtalk_id || "").trim(),
    dingtalk_conversation_id: String(
      fromCfg.dingtalk_conversation_id || fromState.dingtalk_conversation_id || ""
    ).trim(),
  };
}

export async function buildTaskIndex(workspaceDirOrList, { useCache = true } = {}) {
  const wsList = (Array.isArray(workspaceDirOrList) ? workspaceDirOrList : [workspaceDirOrList])
    .map((d) => String(d || "").trim())
    .filter(Boolean);
  if (wsList.length === 0) {
    return buildIndexFromEntries([]);
  }

  const taskFiles = [];
  for (const wsDir of wsList) {
    const tasksDir = join(wsDir, ".harness", "tasks");
    let dirEntries = [];
    try {
      dirEntries = await readdir(tasksDir, { withFileTypes: true });
    } catch (err) {
      if (err?.code === "ENOENT") continue;
      throw err;
    }
    for (const d of dirEntries) {
      if (!d.isDirectory()) continue;
      const yamlPath = join(tasksDir, d.name, "task.yaml");
      try {
        const st = await stat(yamlPath);
        taskFiles.push({ wsDir, name: d.name, yamlPath, mtimeMs: st.mtimeMs });
      } catch {}
    }
  }

  taskFiles.sort((a, b) => `${a.wsDir}/${a.name}`.localeCompare(`${b.wsDir}/${b.name}`));
  const cacheKey = wsList.join("||");
  const signature = taskFiles.map((f) => `${f.wsDir}/${f.name}:${f.mtimeMs}`).join("|");
  if (
    useCache &&
    taskIndexCache.workspaceDir === cacheKey &&
    taskIndexCache.signature === signature &&
    taskIndexCache.index
  ) {
    return taskIndexCache.index;
  }

  const byNum = new Map();
  for (const tf of taskFiles) {
    try {
      const content = await readFile(tf.yamlPath, "utf-8");
      const entry = parseTaskYaml(content, tf.name);
      entry.workspace_dir = tf.wsDir;
      const key = entry.bbs_num || entry.task_id;
      const prev = byNum.get(key);
      if (!prev || String(entry.updated_at || "") > String(prev.updated_at || "")) {
        byNum.set(key, entry);
      }
    } catch (err) {
      logWarn(`Failed to parse ${tf.yamlPath}`, { error: err?.message });
    }
  }

  const index = buildIndexFromEntries([...byNum.values()]);
  if (useCache) {
    taskIndexCache.workspaceDir = cacheKey;
    taskIndexCache.signature = signature;
    taskIndexCache.index = index;
  }
  return index;
}

// ============================================================================
// Message normalization, anchor extraction, classification, and task routing
// ============================================================================

export function detectMediaHint(event) {
  const text = String(event?.content || "");
  if (/\[图片\]|\[文件\]|\[视频\]|mediaId|"picUrl"|"image"/i.test(text)) return true;
  const msgType = String(event?.msg_type || event?.content_type || "");
  if (msgType && !["text", "richText", "markdown", "unknown", ""].includes(msgType)) {
    if (/image|picture|photo|file|media/i.test(msgType)) return true;
  }
  return false;
}

export function flattenMessage(event) {
  const parts = [];
  const mainContent = String(event?.content ?? "").trim();
  if (mainContent) parts.push(mainContent);

  const quoted = event?.quoted_message;
  const quotedContent = String(quoted?.content ?? "").trim();
  if (quotedContent) parts.push(`[引用 ${quoted?.sender || "未知"}]: ${quotedContent}`);

  const forwards = Array.isArray(event?.forward_messages) ? event.forward_messages : [];
  for (const fm of forwards) {
    const fc = String(fm?.content ?? "").trim();
    if (fc) parts.push(`[转发 ${fm?.sender || "未知"}]: ${fc}`);
  }

  const eventKey = String(event?.type || event?.event_key || "");
  let chatType = "unknown";
  if (eventKey.includes("o2o")) chatType = "direct";
  else if (eventKey.includes("group") || eventKey.includes("_at")) chatType = "group";
  else if (event?.chat_type === "direct" || event?.chat_type === "group") chatType = event.chat_type;

  const isAtMe = eventKey.includes("receive_at") || Boolean(event?.is_at_me);
  const messageId = String(event?.message_id || event?.event_id || "").trim();
  const conversationId = String(event?.conversation_id || "").trim();
  const sender = String(event?.sender || "").trim();
  const senderOpenId = String(event?.sender_open_dingtalk_id || "").trim();
  const senderUserId = String(event?.sender_user_id || "").trim();
  const createTime = String(event?.create_time || event?.timestamp || nowIso());

  return {
    message_id: messageId,
    conversation_id: conversationId,
    chat_type: chatType,
    is_at_me: isAtMe,
    sender,
    sender_open_id: senderOpenId,
    sender_user_id: senderUserId,
    create_time: createTime,
    raw_content: mainContent,
    quoted_content: quotedContent,
    forward_count: forwards.length,
    combined_text: parts.join("\n"),
    has_media: detectMediaHint(event) || forwards.some((fm) => detectMediaHint(fm)),
  };
}

export function isSelfMessage(msg, config) {
  const self = config?.self || {};
  if (self.open_dingtalk_id && msg.sender_open_id && msg.sender_open_id === self.open_dingtalk_id) {
    return true;
  }
  if (self.user_id && msg.sender_user_id && msg.sender_user_id === self.user_id) {
    return true;
  }
  if (self.name && msg.sender && msg.sender === self.name) {
    return true;
  }
  return false;
}

export function extractAnchors(text, knownRepos = new Set()) {
  const s = String(text || "");
  const bbsNums = new Set();
  const repoMrRefs = [];
  const mrIds = new Set();
  const repoMentions = new Set();

  const seenRepoMr = new Set();
  const addRepoMr = (repo, id) => {
    const cleanRepo = String(repo || "").trim();
    const cleanId = String(id || "").trim();
    if (!cleanId) return;
    mrIds.add(cleanId);
    if (cleanRepo) {
      const key = `${cleanRepo.toLowerCase()}:${cleanId}`;
      if (!seenRepoMr.has(key)) {
        seenRepoMr.add(key);
        repoMrRefs.push({ repo: cleanRepo, id: cleanId });
      }
      repoMentions.add(cleanRepo);
    }
  };

  // BBS IDs: BBS-59445, BBS_59445, BBS59445, #20261216#59445#, myTask?id=59445
  for (const m of s.matchAll(/\bBBS[-_#]?(\d{4,7})\b/gi)) bbsNums.add(m[1]);
  for (const m of s.matchAll(/#20\d{6}#(\d{4,7})#/g)) bbsNums.add(m[1]);
  for (const m of s.matchAll(/myTask\?id=(\d{4,7})/gi)) bbsNums.add(m[1]);

  // Codeup URLs: pf-backend/change/3019
  for (const m of s.matchAll(/([A-Za-z0-9_.-]+)\/change\/(\d{2,6})\b/gi)) {
    addRepoMr(m[1], m[2]);
  }

  // Known repo mentions & repo-qualified MR numbers (e.g. "pf-backend !3019", "pf-backend #3019")
  const lowerText = s.toLowerCase();
  for (const repo of knownRepos || []) {
    if (!repo || repo.length < 4) continue;
    const repoLower = repo.toLowerCase();
    if (lowerText.includes(repoLower)) {
      repoMentions.add(repo);
      const escaped = repo.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const re = new RegExp(`${escaped}\\s*(?:(?:Master|WIP)\\s*)*(?:MR|PR)?\\s*[#!]\\s*(\\d{2,6})\\b`, "gi");
      for (const m of s.matchAll(re)) addRepoMr(repo, m[1]);
    }
  }

  // Explicit MR/PR references: MR !3019, MR #756, PR 123, MR:3019
  for (const m of s.matchAll(/(?:MR|PR|merge\s*request)\s*[#!：:\s]*(\d{2,6})\b/gi)) {
    addRepoMr("", m[1]);
  }

  // Standalone !3019 / !79 (Codeup / GitLab MR shorthand)
  for (const m of s.matchAll(/(?:^|[\s(（【\[,:：])!(\d{2,6})\b/g)) {
    addRepoMr("", m[1]);
  }

  // Also capture bare 3-5 digit numbers ONLY as secondary candidates for watched/existing MR lookup
  const bareNumbers = new Set();
  for (const m of s.matchAll(/(?:^|[\s(（【\[,:：#])(\d{3,6})(?=$|[\s)）】\],:：。！？!?.，])/g)) {
    bareNumbers.add(m[1]);
  }

  return {
    bbs_nums: [...bbsNums],
    repo_mr_refs: repoMrRefs,
    mr_ids: [...mrIds],
    repo_mentions: [...repoMentions],
    bare_numbers: [...bareNumbers],
  };
}

const ACTIVE_WATCH_STATUSES = new Set(["waiting_review", "processing", "verifying_pass", "awaiting_user"]);

function getWatchedEntries(state) {
  return Object.values(state?.watched_tasks || {}).filter(
    (w) => w && ACTIVE_WATCH_STATUSES.has(w.status)
  );
}

function isAbandonedTask(entry) {
  const s = String(entry?.status || "");
  const ts = String(entry?.task_status || "");
  return ["cancelled", "archived"].includes(s) || ["cancelled", "archived"].includes(ts);
}

export function resolveTargetTask({ anchors, msg, taskIndex, state }) {
  const watched = getWatchedEntries(state);
  const watchedByNum = new Map(watched.map((w) => [normalizeBbsNum(w.task_id), w]));

  // 1. Direct BBS number match
  for (const num of anchors.bbs_nums) {
    if (taskIndex.byBbsNum.has(num)) {
      const entry = taskIndex.byBbsNum.get(num);
      return {
        task_id: entry.task_id,
        bbs_num: entry.bbs_num,
        entry,
        watched: watchedByNum.get(num) || null,
        match_source: "bbs_id",
        confidence: "high",
      };
    }
    if (watchedByNum.has(num)) {
      const w = watchedByNum.get(num);
      return {
        task_id: w.task_id,
        bbs_num: num,
        entry: null,
        watched: w,
        match_source: "watched_bbs_id",
        confidence: "high",
      };
    }
  }

  // 2. Repo + MR exact match
  for (const ref of anchors.repo_mr_refs) {
    if (!ref.repo) continue;
    const hit = taskIndex.byRepoMr.get(`${ref.repo.toLowerCase()}:${ref.id}`);
    if (hit) {
      return {
        task_id: hit.task_id,
        bbs_num: hit.bbs_num,
        entry: hit,
        watched: watchedByNum.get(hit.bbs_num) || null,
        match_source: `repo_mr:${ref.repo}#${ref.id}`,
        confidence: "high",
      };
    }
  }

  // 3. MR ID match across taskIndex & watched_tasks
  const mrCandidates = anchors.mr_ids.length > 0 ? anchors.mr_ids : [];
  for (const mrId of mrCandidates) {
    const matched = resolveByMrId(mrId, anchors.repo_mentions, taskIndex, watched);
    if (matched) return matched;
  }

  // 4. Bare number matching an existing MR ID (only when paired with repo mention, watched reviewer, or review keywords)
  if (anchors.bare_numbers.length > 0) {
    for (const num of anchors.bare_numbers) {
      const matched = resolveByMrId(num, anchors.repo_mentions, taskIndex, watched, {
        isBareFallback: true,
      });
      if (matched) return matched;
    }
  }

  // 5. Conversation-scoped single active watched task fallback
  const convMatches = watched.filter((w) => {
    if (msg.conversation_id && w.dingtalk_conversation_id === msg.conversation_id) return true;
    if (
      msg.chat_type === "direct" &&
      msg.sender_open_id &&
      w.reviewer_open_id &&
      w.reviewer_open_id === msg.sender_open_id
    ) {
      return true;
    }
    return false;
  });
  if (convMatches.length === 1) {
    const w = convMatches[0];
    const num = normalizeBbsNum(w.task_id);
    return {
      task_id: w.task_id,
      bbs_num: num,
      entry: taskIndex.byBbsNum.get(num) || null,
      watched: w,
      match_source: "single_watched_conversation",
      confidence: "medium",
    };
  }

  return null;
}

function resolveByMrId(mrId, repoMentions, taskIndex, watched, { isBareFallback = false } = {}) {
  const watchedHits = watched.filter((w) =>
    (w.mr_refs || []).some((r) => String(r.id) === String(mrId))
  );
  const indexHits = (taskIndex.byMrId.get(String(mrId)) || []).filter((e) => !isAbandonedTask(e));

  const mentionSet = new Set((repoMentions || []).map((r) => r.toLowerCase()));
  if (mentionSet.size > 0 && indexHits.length > 1) {
    const byRepo = indexHits.filter((e) =>
      (e.mr_refs || []).some((r) => String(r.id) === String(mrId) && mentionSet.has(r.repo.toLowerCase()))
    );
    if (byRepo.length === 1) {
      const entry = byRepo[0];
      return {
        task_id: entry.task_id,
        bbs_num: entry.bbs_num,
        entry,
        watched: watched.find((w) => normalizeBbsNum(w.task_id) === entry.bbs_num) || null,
        match_source: `mr_id_disambiguated:${mrId}`,
        confidence: isBareFallback ? "medium" : "high",
      };
    }
  }

  if (watchedHits.length === 1) {
    const w = watchedHits[0];
    const num = normalizeBbsNum(w.task_id);
    return {
      task_id: w.task_id,
      bbs_num: num,
      entry: taskIndex.byBbsNum.get(num) || null,
      watched: w,
      match_source: isBareFallback ? `watched_bare_mr:${mrId}` : `watched_mr:${mrId}`,
      confidence: isBareFallback ? "medium" : "high",
    };
  }

  if (indexHits.length === 1) {
    const entry = indexHits[0];
    return {
      task_id: entry.task_id,
      bbs_num: entry.bbs_num,
      entry,
      watched: watched.find((w) => normalizeBbsNum(w.task_id) === entry.bbs_num) || null,
      match_source: isBareFallback ? `bare_mr:${mrId}` : `mr_id:${mrId}`,
      confidence: isBareFallback ? "medium" : "high",
    };
  }

  if (indexHits.length > 1) {
    const activeWatchedIds = new Set(watched.map((w) => normalizeBbsNum(w.task_id)));
    const preferWatched = indexHits.filter((e) => activeWatchedIds.has(e.bbs_num));
    const pool = preferWatched.length > 0 ? preferWatched : indexHits;
    pool.sort((a, b) => String(b.updated_at).localeCompare(String(a.updated_at)));
    const entry = pool[0];
    return {
      task_id: entry.task_id,
      bbs_num: entry.bbs_num,
      entry,
      watched: watched.find((w) => normalizeBbsNum(w.task_id) === entry.bbs_num) || null,
      match_source: `mr_id_latest:${mrId}`,
      confidence: "medium",
    };
  }

  return null;
}

function escapeRegExp(s) {
  return String(s).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

function countKeywordHits(text, keywords) {
  const lower = String(text || "").toLowerCase();
  const hits = [];
  for (const kw of keywords || []) {
    const k = String(kw || "").trim();
    if (!k) continue;
    const kl = k.toLowerCase();
    // Use word boundaries for short ASCII keywords like CR/MR/PR/P0/sql
    if (/^[a-z0-9]{1,4}$/.test(kl)) {
      const re = new RegExp(`(?:^|[^a-z0-9])${escapeRegExp(kl)}(?:$|[^a-z0-9])`, "i");
      if (re.test(text)) hits.push(k);
    } else if (lower.includes(kl)) {
      hits.push(k);
    }
  }
  return hits;
}

const STATUS_PREFIX_RE = /^\s*\[(?:⚙️\s*进行中|🤔\s*待拍板|🧪\s*待验收|🚀\s*待发版|📣\s*待播报|💬\s*待同步|🚧\s*卡住了|✅\s*已完成)\]\s*/;

export function formatReleaseTitle(currentTitle, { stage = "deployed", mergedSuffix = "（已合并）" } = {}) {
  const cur = String(currentTitle || "").trim();
  if (!cur) return null;
  if (/^\s*\[✅\s*已完成\]/.test(cur)) return null;

  const rawBase = cur.replace(STATUS_PREFIX_RE, "").trim();
  if (!rawBase) return null;

  let cleanBase = rawBase;
  for (const suffix of [mergedSuffix, "（已合并）", "（已上线）"]) {
    if (suffix && cleanBase.endsWith(suffix)) {
      cleanBase = cleanBase.slice(0, -suffix.length).trim();
    }
  }
  if (!cleanBase) return null;

  if (stage === "done") {
    const next = `[✅ 已完成] ${cleanBase}`;
    return next === cur ? null : next;
  }

  if (stage === "merged") {
    if (/^\s*\[(?:📣\s*待播报|💬\s*待同步)\]/.test(cur)) return null;
    const next = `[🚀 待发版] ${cleanBase}${mergedSuffix || ""}`;
    return next === cur ? null : next;
  }

  const next = `[📣 待播报] ${cleanBase}`;
  return next === cur ? null : next;
}

export function extractDeclaredEnds(text) {
  const s = String(text || "");
  const matches = [...s.matchAll(/【([^】]+)】/g)];
  if (matches.length === 0) return [];
  const raw = matches[matches.length - 1][1];
  return raw
    .split(/[、/,，\s]+/)
    .map((x) => x.trim())
    .filter(Boolean);
}

export function resolveRequiredRepos({
  declaredEnds = [],
  entryRepos = [],
  appRepoMap = {},
  fallbackRepo = "",
} = {}) {
  if (Array.isArray(declaredEnds) && declaredEnds.length > 0) {
    const out = [];
    const seen = new Set();
    for (const end of declaredEnds) {
      const clean = String(end || "").trim();
      if (!clean) continue;
      const mapped = appRepoMap && appRepoMap[clean] ? appRepoMap[clean] : `unmapped:${clean}`;
      if (!seen.has(mapped)) {
        seen.add(mapped);
        out.push(mapped);
      }
    }
    if (out.length > 0) return out;
  }

  if (Array.isArray(entryRepos) && entryRepos.length > 0) {
    return [...new Set(entryRepos.filter(Boolean))];
  }

  return fallbackRepo ? [fallbackRepo] : [];
}

export function mergeRequiredRepos({ prevRequired = [], prevStatus = "", nextRequired = [] } = {}) {
  const cleanNext = [...new Set((nextRequired || []).map((r) => String(r || "").trim()).filter(Boolean))];
  if (prevStatus === "completed") {
    return cleanNext;
  }
  const cleanPrev = (prevRequired || []).map((r) => String(r || "").trim()).filter(Boolean);
  return [...new Set([...cleanPrev, ...cleanNext])];
}

export function partitionDeployTargets(requiredRepos = [], manualReleaseRepos = []) {
  const manualSet = new Set((manualReleaseRepos || []).map((r) => String(r || "").trim()).filter(Boolean));
  const autoDeployRepos = [];
  const manualRepos = [];
  for (const r of requiredRepos || []) {
    const clean = String(r || "").trim();
    if (!clean) continue;
    if (manualSet.has(clean)) manualRepos.push(clean);
    else autoDeployRepos.push(clean);
  }
  return { autoDeployRepos, manualRepos };
}

export function parseCodeupNotification(msg, config) {
  const cfg = config?.codeup;
  if (!cfg?.enabled) return null;
  const senderNames = new Set(cfg.sender_names || []);
  const senderOpenIds = new Set(cfg.sender_open_ids || []);
  const isCodeup =
    (msg.sender && senderNames.has(msg.sender)) ||
    (msg.sender_open_id && senderOpenIds.has(msg.sender_open_id));
  if (!isCodeup) return null;

  const text = String(msg.combined_text || "");

  // Branch A: 合并请求合并通知
  if (/合并请求合并通知/.test(text)) {
    const repoMatch = text.match(/仓库\s*[:：]\s*([A-Za-z0-9_.-]+)/);
    const branchMatch = text.match(/(?:->|→)\s*([A-Za-z0-9_./-]+)/);
    const authorMatch = text.match(/作者\s*[:：]\s*([^\s\r\n]+)/);
    const mergerMatch = text.match(/用户\s*[:：]\s*([^\s\r\n]+)/);
    const titleMatch = text.match(/标题\s*[:：]\s*(.+)/);
    const repo = repoMatch ? repoMatch[1].trim() : "";
    const targetBranch = branchMatch ? branchMatch[1].trim() : "";
    const author = authorMatch ? authorMatch[1].trim() : "";
    const merger = mergerMatch ? mergerMatch[1].trim() : "";
    const titleLine = titleMatch ? titleMatch[1].trim() : "";
    const declaredEnds = extractDeclaredEnds(titleLine);

    const allowedBranches = new Set(
      (cfg.merge_target_branches || ["master"]).map((b) => String(b).toLowerCase())
    );
    if (!targetBranch || !allowedBranches.has(targetBranch.toLowerCase())) {
      return {
        action: "ignore",
        reason: `codeup_non_master_merge:${targetBranch || "unknown"}`,
      };
    }

    const anchors = extractAnchors(text);
    const hasRecoverableMrAnchor =
      Boolean(repo) && ((anchors.mr_ids && anchors.mr_ids.length > 0) || (anchors.repo_mr_refs && anchors.repo_mr_refs.length > 0));
    if (anchors.bbs_nums.length === 0 && !hasRecoverableMrAnchor) {
      return {
        action: "ignore",
        reason: "codeup_merged_no_bbs",
      };
    }

    return {
      action: "codeup_event",
      intent: "mr_merged",
      reason: "codeup_mr_merged_master",
      anchors,
      codeup: {
        repo,
        target_branch: targetBranch,
        author,
        merger,
        bbs_nums: anchors.bbs_nums,
        declared_ends: declaredEnds,
      },
    };
  }

  // Branch B: 「xxx」以下合并请求已上线：
  if (/以下合并请求已上线/.test(text)) {
    const appMatch = text.match(/[「\[【]([^」\]】]+)[」\]】]\s*以下合并请求已上线/);
    const appName = appMatch ? appMatch[1].trim() : "";
    const repo = (cfg.app_repo_map && cfg.app_repo_map[appName]) || "";

    const items = [];
    const seenNums = new Set();
    for (const rawLine of text.split(/\r?\n/)) {
      const line = rawLine.trim().replace(/^[•·\-*]\s*/, "");
      if (!line) continue;
      const m = line.match(/#20\d{6}#(\d{4,7})#/) || line.match(/\bBBS[-_#]?(\d{4,7})\b/i);
      if (!m) continue;
      const bbsNum = m[1];
      if (seenNums.has(bbsNum)) continue;
      seenNums.add(bbsNum);
      const declaredEnds = extractDeclaredEnds(line);
      items.push({
        bbs_num: bbsNum,
        task_id: `BBS-${bbsNum}`,
        title_line: line,
        declared_ends: declaredEnds,
      });
    }

    if (items.length === 0) {
      return { action: "ignore", reason: "codeup_deployed_no_bbs" };
    }

    return {
      action: "codeup_event",
      intent: "mr_deployed",
      reason: "codeup_mr_deployed",
      codeup: {
        app_name: appName,
        repo,
        items,
      },
    };
  }

  // Branch C: Other Codeup notifications (创建/更新/关闭/流水线)
  if (cfg.ignore_other_notifications !== false) {
    return { action: "ignore", reason: "codeup_other_notification" };
  }
  return null;
}

export function classifyMessage({ msg, config, taskIndex, state }) {
  if (!msg.combined_text && !msg.has_media) {
    return { action: "ignore", reason: "empty_message" };
  }
  if (isSelfMessage(msg, config)) {
    return { action: "ignore", reason: "self_message" };
  }

  const ignoreSenders = new Set(config?.filter?.ignore_senders || []);
  if (ignoreSenders.has(msg.sender) || ignoreSenders.has(msg.sender_open_id)) {
    return { action: "ignore", reason: "ignored_sender" };
  }

  const codeupVerdict = parseCodeupNotification(msg, config);
  if (codeupVerdict) return codeupVerdict;

  const whitelist = new Set(config?.filter?.reviewer_whitelist || []);
  const isWhitelisted = whitelist.has(msg.sender) || whitelist.has(msg.sender_open_id);

  const watched = getWatchedEntries(state);
  const isWatchedSenderOrConv = watched.some(
    (w) =>
      (msg.conversation_id && w.dingtalk_conversation_id === msg.conversation_id) ||
      (msg.sender_open_id && w.reviewer_open_id === msg.sender_open_id) ||
      (msg.sender && w.reviewer_name && w.reviewer_name === msg.sender)
  );

  const anchors = extractAnchors(msg.combined_text, taskIndex.knownRepos);
  const reviewHits = countKeywordHits(msg.combined_text, config?.filter?.review_keywords);
  const passHits = countKeywordHits(msg.combined_text, config?.filter?.pass_keywords);

  // Remove matched pass phrases (e.g. "没问题") before checking negative/reject words (e.g. "问题")
  let residualForReject = msg.combined_text;
  for (const ph of passHits) {
    residualForReject = residualForReject.replace(new RegExp(escapeRegExp(ph), "gi"), " ");
  }
  const rejectPassHits = countKeywordHits(residualForReject, config?.filter?.reject_pass_if_contains);

  const resolved = resolveTargetTask({ anchors, msg, taskIndex, state });
  const hasExplicitAnchor = anchors.bbs_nums.length > 0 || anchors.mr_ids.length > 0;
  const hasResolvedTask = Boolean(resolved);

  let relevant = false;
  let relevanceReason = "";

  if (hasResolvedTask) {
    if (
      resolved.match_source === "bbs_id" ||
      resolved.match_source === "watched_bbs_id" ||
      resolved.match_source.startsWith("repo_mr:") ||
      resolved.match_source.startsWith("mr_id") ||
      resolved.match_source.startsWith("watched_mr:")
    ) {
      // Explicit anchor matching a known task: require explicit review/pass signal, whitelisted/watched sender, @me, or media
      if (
        reviewHits.length > 0 ||
        passHits.length > 0 ||
        isWhitelisted ||
        isWatchedSenderOrConv ||
        msg.is_at_me ||
        msg.has_media
      ) {
        relevant = true;
        relevanceReason = `explicit_anchor_${resolved.match_source}`;
      }
    } else if (resolved.match_source.includes("bare_mr:")) {
      // Bare number match requires review signal or whitelisted/watched sender
      if (reviewHits.length > 0 || passHits.length > 0 || isWhitelisted || isWatchedSenderOrConv) {
        relevant = true;
        relevanceReason = `bare_mr_with_signal_${resolved.match_source}`;
      }
    } else if (resolved.match_source === "single_watched_conversation") {
      if (reviewHits.length > 0 || passHits.length > 0 || msg.has_media) {
        relevant = true;
        relevanceReason = "single_watched_conversation_signal";
      }
    }
  }

  if (!relevant) {
    // Suspected review without resolvable anchor: notify self instead of misrouting
    const strongReviewPattern =
      hasExplicitAnchor ||
      /代码审查|code\s*review|合并请求|复审|可以合|审查意见|审查结果|!(\d{3,6})/i.test(
        msg.combined_text
      );
    const shouldNotifyUnmatched =
      (isWhitelisted || isWatchedSenderOrConv) && (reviewHits.length > 0 || passHits.length > 0) ||
      (strongReviewPattern && (reviewHits.length >= 1 || passHits.length >= 1)) ||
      reviewHits.length >= 2;

    if (shouldNotifyUnmatched) {
      return {
        action: "unmatched_review",
        reason: hasExplicitAnchor ? "unknown_task_anchor" : "missing_task_anchor",
        intent:
          passHits.length > 0 && rejectPassHits.length === 0 && !msg.has_media
            ? "review_passed"
            : "review_feedback",
        anchors,
        review_hits: reviewHits,
        pass_hits: passHits,
        reject_pass_hits: rejectPassHits,
      };
    }

    return {
      action: "ignore",
      reason: "not_review_related",
      anchors,
      review_hits: reviewHits,
    };
  }

  const isPass = passHits.length > 0 && rejectPassHits.length === 0 && !msg.has_media;
  return {
    action: "trigger",
    reason: relevanceReason,
    intent: isPass ? "review_passed" : "review_feedback",
    target: resolved,
    anchors,
    review_hits: reviewHits,
    pass_hits: passHits,
    reject_pass_hits: rejectPassHits,
  };
}

// ============================================================================
// Sliding-window burst debouncer
// ============================================================================

export class BurstAggregator {
  constructor({ debounceMs = 20_000, maxWaitMs = 60_000, onFlush }) {
    this.debounceMs = debounceMs;
    this.maxWaitMs = maxWaitMs;
    this.onFlush = onFlush;
    this.buckets = new Map();
  }

  add(key, item) {
    const now = Date.now();
    let bucket = this.buckets.get(key);
    if (!bucket) {
      bucket = {
        key,
        items: [],
        seenIds: new Set(),
        firstAt: now,
        timer: null,
      };
      this.buckets.set(key, bucket);
    }

    const msgId = item?.msg?.message_id;
    if (msgId && bucket.seenIds.has(msgId)) return;
    if (msgId) bucket.seenIds.add(msgId);
    bucket.items.push(item);

    if (bucket.timer) clearTimeout(bucket.timer);
    const elapsed = now - bucket.firstAt;
    const remainingMax = Math.max(0, this.maxWaitMs - elapsed);
    const waitMs = Math.min(this.debounceMs, remainingMax);
    bucket.timer = setTimeout(() => {
      this.flushKey(key);
    }, waitMs);
  }

  flushKey(key) {
    const bucket = this.buckets.get(key);
    if (!bucket) return;
    if (bucket.timer) clearTimeout(bucket.timer);
    this.buckets.delete(key);
    if (bucket.items.length > 0 && typeof this.onFlush === "function") {
      this.onFlush(key, bucket.items);
    }
  }

  flushAll() {
    for (const key of [...this.buckets.keys()]) {
      this.flushKey(key);
    }
  }

  pendingCount() {
    return this.buckets.size;
  }
}

// ============================================================================
// Antigravity ConversationService & agentapi integration
// ============================================================================

export async function callConversationService(method, body) {
  const addr = process.env.ANTIGRAVITY_LS_ADDRESS;
  const token = process.env.ANTIGRAVITY_CSRF_TOKEN;
  if (!addr || !token) {
    return { unavailable: true, reason: "ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN not set" };
  }
  const res = await fetch(`http://${addr}/product.v1.ConversationService/${method}`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Connect-Protocol-Version": "1",
      "x-antigravity-csrf-token": token,
    },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`ConversationService/${method} failed (${res.status}): ${text.slice(0, 300)}`);
  }
  return res.json();
}

export async function querySidecarStatus(sidecarId = SIDECAR_ID) {
  const addr = process.env.ANTIGRAVITY_LS_ADDRESS;
  const token = process.env.ANTIGRAVITY_CSRF_TOKEN;
  if (!addr || !token) {
    return { available: false, reason: "LS env vars missing", sidecar: null };
  }
  try {
    const res = await fetch(`http://${addr}/exa.language_server_pb.LanguageServerService/GetSidecars`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "x-codeium-csrf-token": token,
      },
      body: JSON.stringify({}),
    });
    if (!res.ok) {
      return { available: false, reason: `HTTP ${res.status}`, sidecar: null };
    }
    const data = await res.json();
    const hit = (data.sidecars || []).find((s) => s.sidecarId === sidecarId) || null;
    return { available: true, sidecar: hit };
  } catch (err) {
    return { available: false, reason: err?.message || String(err), sidecar: null };
  }
}

export async function listProjectConversations(projectId) {
  const all = [];
  let pageToken = "";
  for (let i = 0; i < 10; i += 1) {
    const req = { pageSize: 100, includeArchived: false };
    if (projectId) req.projectId = projectId;
    if (pageToken) req.pageToken = pageToken;
    const res = await callConversationService("ListConversations", req);
    if (res.unavailable) return { available: false, reason: res.reason, conversations: [] };
    all.push(...(res.conversations || []));
    if (!res.nextPageToken) break;
    pageToken = res.nextPageToken;
  }
  return { available: true, conversations: all };
}

export function extractBbsNumsFromText(text, { allowBareFiveDigit = false } = {}) {
  const s = String(text || "");
  if (!s) return [];
  const nums = [];
  const seen = new Set();
  const push = (val) => {
    const clean = String(val || "").trim();
    if (clean && !seen.has(clean)) {
      seen.add(clean);
      nums.push(clean);
    }
  };
  for (const m of s.matchAll(/\bBBS[-_#\s]?(\d{4,7})\b/gi)) push(m[1]);
  for (const m of s.matchAll(/#20\d{6}#(\d{4,7})#/g)) push(m[1]);
  for (const m of s.matchAll(/(?:bbs\.senguo\.cc\/api\/s\/d\/|myTask\?id=)(\d{4,7})\b/gi)) push(m[1]);
  if (allowBareFiveDigit) {
    for (const m of s.matchAll(/(?:^|[^\d])(\d{5})(?=$|[^\d])/g)) push(m[1]);
  }
  return nums;
}

export function conversationLifecycleRank(title) {
  const s = String(title || "").trim();
  if (/^\s*\[✅\s*已完成\]/.test(s)) return 5;
  if (/^\s*\[(?:📣\s*待播报|💬\s*待同步)\]/.test(s)) return 4;
  if (/^\s*\[🚀\s*待发版\]/.test(s)) return 3;
  if (/^\s*\[🧪\s*待验收\]/.test(s)) return 2;
  if (/^\s*\[(?:⚙️\s*进行中|🤔\s*待拍板|🚧\s*卡住了)\]/.test(s)) return 1;
  return 0;
}

export function hashAntigravitySession(convId) {
  const clean = String(convId || "").trim();
  if (!clean) return "";
  return createHash("sha256").update(`antigravity:${clean}`).digest("hex");
}

const harnessSessionCache = {
  workspaceKey: "",
  signature: "",
  bySessionHash: null,
};

export async function loadHarnessSessionBindings(workspaceDirOrList, { useCache = true } = {}) {
  const wsList = (Array.isArray(workspaceDirOrList) ? workspaceDirOrList : [workspaceDirOrList])
    .map((d) => String(d || "").trim())
    .filter(Boolean);
  if (wsList.length === 0) return new Map();

  const sessionFiles = [];
  for (const wsDir of wsList) {
    const sessionsDir = join(wsDir, ".harness", "hooks", "sessions");
    let entries = [];
    try {
      entries = await readdir(sessionsDir, { withFileTypes: true });
    } catch (err) {
      if (err?.code === "ENOENT") continue;
      continue;
    }
    for (const ent of entries) {
      if (!ent.isFile() || !ent.name.endsWith(".json")) continue;
      const fullPath = join(sessionsDir, ent.name);
      try {
        const st = await stat(fullPath);
        sessionFiles.push({
          wsDir,
          hash: ent.name.slice(0, -5),
          fullPath,
          mtimeMs: st.mtimeMs,
        });
      } catch {}
    }
  }

  sessionFiles.sort((a, b) => `${a.wsDir}/${a.hash}`.localeCompare(`${b.wsDir}/${b.hash}`));
  const wsKey = wsList.join("||");
  const sig = sessionFiles.map((f) => `${f.wsDir}/${f.hash}:${f.mtimeMs}`).join("|");
  if (
    useCache &&
    harnessSessionCache.workspaceKey === wsKey &&
    harnessSessionCache.signature === sig &&
    harnessSessionCache.bySessionHash
  ) {
    return harnessSessionCache.bySessionHash;
  }

  const byHash = new Map();
  for (const sf of sessionFiles) {
    try {
      const parsed = JSON.parse(await readFile(sf.fullPath, "utf-8"));
      const rawTaskId = String(parsed?.task_id || "").trim();
      if (!rawTaskId) continue;
      const bbsNum = normalizeBbsNum(rawTaskId);
      const prev = byHash.get(sf.hash);
      if (!prev || sf.mtimeMs >= prev.mtime_ms) {
        byHash.set(sf.hash, {
          task_id: normalizeTaskId(rawTaskId),
          bbs_num: bbsNum,
          workspace_dir: sf.wsDir,
          mtime_ms: sf.mtimeMs,
        });
      }
    } catch {}
  }

  if (useCache) {
    harnessSessionCache.workspaceKey = wsKey;
    harnessSessionCache.signature = sig;
    harnessSessionCache.bySessionHash = byHash;
  }
  return byHash;
}

function lookupHarnessSession(convId, harnessSessionByHash) {
  if (!convId || !harnessSessionByHash || typeof harnessSessionByHash.get !== "function") {
    return null;
  }
  const hash = hashAntigravitySession(convId);
  return hash ? harnessSessionByHash.get(hash) || null : null;
}

export function buildWorkspaceProjectMap(config = {}, conversations = [], harnessSessionByHash = null) {
  const byWorkspace = new Map();
  const allowedProjectIds = new Set();

  const addProjectId = (pid) => {
    const clean = String(pid || "").trim();
    if (clean && clean !== "outside-of-project") {
      allowedProjectIds.add(clean);
    }
  };

  if (config?.workspace_projects && typeof config.workspace_projects === "object") {
    for (const [ws, pid] of Object.entries(config.workspace_projects)) {
      const cleanWs = String(ws || "").trim();
      const cleanPid = String(pid || "").trim();
      if (cleanWs && cleanPid) {
        byWorkspace.set(cleanWs, cleanPid);
        addProjectId(cleanPid);
      }
    }
  }

  const defaultWs = String(config?.workspace_dir || "").trim();
  const defaultPid = String(config?.project_id || "").trim();
  if (defaultPid) {
    addProjectId(defaultPid);
    if (defaultWs && !byWorkspace.has(defaultWs)) {
      byWorkspace.set(defaultWs, defaultPid);
    }
  }

  if (Array.isArray(config?.project_ids)) {
    for (const pid of config.project_ids) addProjectId(pid);
  }

  // Dynamically infer workspace_dir -> projectId from live conversations bound in .harness/hooks/sessions
  const inferredBest = new Map();
  for (const conv of conversations || []) {
    const convId = String(conv?.id || "").trim();
    const convPid = String(conv?.metadata?.projectId || "").trim();
    if (!convId || !convPid || convPid === "outside-of-project") continue;
    const hit = lookupHarnessSession(convId, harnessSessionByHash);
    const hitWs = String(hit?.workspace_dir || "").trim();
    if (!hitWs) continue;
    addProjectId(convPid);
    if (byWorkspace.has(hitWs)) continue;
    const scoreMs = Number(hit?.mtime_ms || 0) || Date.parse(conv?.state?.updateTime || "") || 0;
    const prev = inferredBest.get(hitWs);
    if (!prev || scoreMs >= prev.scoreMs) {
      inferredBest.set(hitWs, { projectId: convPid, scoreMs });
    }
  }
  for (const [ws, info] of inferredBest.entries()) {
    if (!byWorkspace.has(ws)) {
      byWorkspace.set(ws, info.projectId);
    }
  }

  return { byWorkspace, allowedProjectIds };
}

export function resolveFallbackProjectId({
  config = {},
  workspaceDir = "",
  conversations = [],
  harnessSessionByHash = null,
} = {}) {
  const cleanWs = String(workspaceDir || "").trim();
  const { byWorkspace } = buildWorkspaceProjectMap(config, conversations, harnessSessionByHash);
  if (cleanWs && byWorkspace.has(cleanWs)) {
    return byWorkspace.get(cleanWs);
  }
  return String(config?.project_id || "").trim() || undefined;
}

export function pickTargetConversation(
  bbsNum,
  conversations,
  dispatcherState = null,
  {
    watchedTask = null,
    releaseTask = null,
    harnessSessionByHash = null,
    allowedProjectIds = null,
    preferredProjectId = "",
  } = {}
) {
  const num = normalizeBbsNum(bbsNum);
  if (!num) return null;

  const pinnedId = String(
    watchedTask?.antigravity_conversation_id || releaseTask?.antigravity_conversation_id || ""
  ).trim();
  const pinnedAtMs = Date.parse(watchedTask?.registered_conv_at || "") || 0;
  const dispatchedId = String(dispatcherState?.dispatched?.[num]?.conversation_id || "").trim();

  const seenAllIds = new Set((conversations || []).map((c) => c?.id).filter(Boolean));
  const active = (conversations || []).filter((c) => c && !c?.annotations?.archived);
  const tagRe = new RegExp(`^bbs:${num}$`, "i");

  const descriptors = active.map((c) => {
    const customTitle = String(c?.annotations?.title || "").trim();
    const summary = String(c?.state?.summary || "").trim();
    const annTags = (c?.annotations?.tags || []).map((t) => String(t).trim());
    const metaTags = (c?.metadata?.tags || []).map((t) => String(t).trim());
    const hasAnnTarget = annTags.some((t) => tagRe.test(t));
    const hasAnnNone = annTags.some((t) => /^bbs:none$/i.test(t));
    const hasAnnOther = annTags.some((t) => /^bbs:\d+$/i.test(t) && !tagRe.test(t));
    const hasMetaTarget = metaTags.some((t) => tagRe.test(t));

    const titleNums = extractBbsNumsFromText(customTitle, { allowBareFiveDigit: true });
    const summaryNums = extractBbsNumsFromText(summary, { allowBareFiveDigit: false });
    const titleHasTarget = titleNums.includes(num);
    const titleHasOther = titleNums.some((n) => n !== num);
    // Once a custom title exists, never match Prompt-0 state.summary (prevents Fork inheritance hijack)
    const summaryHasTarget = !customTitle && summaryNums.includes(num);

    const harnessHit = lookupHarnessSession(c.id, harnessSessionByHash);
    const isHarnessTarget = Boolean(harnessHit && harnessHit.bbs_num === num);
    const isHarnessOther = Boolean(harnessHit && harnessHit.bbs_num && harnessHit.bbs_num !== num);
    const isPinned = Boolean(pinnedId && c.id === pinnedId);
    const isDispatched = Boolean(dispatchedId && c.id === dispatchedId);
    const convProjectId = String(c?.metadata?.projectId || "").trim();
    const isPreferredProject = Boolean(preferredProjectId && convProjectId === preferredProjectId);
    const isAllowedProject =
      !allowedProjectIds ||
      allowedProjectIds.size === 0 ||
      !convProjectId ||
      allowedProjectIds.has(convProjectId);
    const stageRank = conversationLifecycleRank(customTitle);
    const updateTime = String(c?.state?.updateTime || "");

    return {
      conv: c,
      id: String(c.id || ""),
      customTitle,
      hasAnnTarget,
      hasAnnNone,
      hasAnnOther,
      hasMetaTarget,
      titleHasTarget,
      titleHasOther,
      summaryHasTarget,
      harnessHit,
      isHarnessTarget,
      isHarnessOther,
      isPinned,
      isDispatched,
      convProjectId,
      isPreferredProject,
      isAllowedProject,
      stageRank,
      updateTime,
    };
  });

  const anyTaggedWithTitleOrOwner = descriptors.some(
    (d) =>
      !d.isHarnessOther &&
      !d.hasAnnOther &&
      !(d.titleHasOther && !d.titleHasTarget) &&
      (d.isPinned ||
        d.isHarnessTarget ||
        d.isDispatched ||
        d.hasAnnTarget ||
        (d.hasMetaTarget && d.titleHasTarget))
  );

  const disqualifiedIds = new Set();
  const eligible = [];

  for (const d of descriptors) {
    if (d.isHarnessOther) {
      disqualifiedIds.add(d.id);
      continue;
    }
    if (d.titleHasOther && !d.titleHasTarget) {
      disqualifiedIds.add(d.id);
      continue;
    }
    if (d.hasAnnOther && !d.titleHasTarget) {
      disqualifiedIds.add(d.id);
      continue;
    }
    if (d.hasAnnNone && !d.titleHasTarget) {
      disqualifiedIds.add(d.id);
      continue;
    }

    // Fork Title Divergence Guard:
    // Antigravity Fork clones immutable metadata.tags (e.g. bbs:58805) and state.summary.
    // When the forked conversation sets a non-empty custom title that drops <num> and has no ID-level ownership, exclude it.
    const droppedFromCustomTitle =
      Boolean(d.customTitle) &&
      !d.titleHasTarget &&
      !d.hasAnnTarget &&
      !d.isPinned &&
      !d.isHarnessTarget &&
      !d.isDispatched;
    if (droppedFromCustomTitle) {
      if (
        !d.hasMetaTarget ||
        Boolean(dispatchedId && d.id !== dispatchedId) ||
        Boolean(pinnedId && d.id !== pinnedId) ||
        anyTaggedWithTitleOrOwner
      ) {
        disqualifiedIds.add(d.id);
        continue;
      }
    }

    const hasStrongOwnership = d.isPinned || d.isHarnessTarget || d.isDispatched;
    if (!hasStrongOwnership && !d.isAllowedProject) {
      continue;
    }

    const hasPositiveClaim =
      d.isPinned ||
      d.isHarnessTarget ||
      d.hasAnnTarget ||
      d.hasMetaTarget ||
      d.titleHasTarget ||
      d.summaryHasTarget;
    if (!hasPositiveClaim) continue;
    eligible.push(d);
  }

  if (eligible.length > 0) {
    const pinnedCandidate = eligible.find((d) => d.isPinned) || null;
    const harnessCandidates = eligible
      .filter((d) => d.isHarnessTarget)
      .sort((a, b) => (b.harnessHit?.mtime_ms || 0) - (a.harnessHit?.mtime_ms || 0));

    // Check if a same-task continuation fork explicitly kept <num> in its title and progressed past an older pinned/bound session
    const findHigherStageContinuation = (baselineRank, baselineHarnessMs = 0) => {
      const progressed = eligible
        .filter(
          (d) =>
            d.titleHasTarget &&
            (d.stageRank > baselineRank ||
              (d.isHarnessTarget && baselineHarnessMs > 0 && (d.harnessHit?.mtime_ms || 0) > baselineHarnessMs))
        )
        .sort((a, b) => b.stageRank - a.stageRank || b.updateTime.localeCompare(a.updateTime));
      return progressed[0] || null;
    };

    if (pinnedCandidate) {
      const takeover = findHigherStageContinuation(pinnedCandidate.stageRank, pinnedAtMs);
      if (takeover && takeover.id !== pinnedCandidate.id) {
        return {
          conversation: takeover.conv,
          source: takeover.isHarnessTarget ? "harness_session" : takeover.hasAnnTarget || takeover.hasMetaTarget ? "tag" : "title",
        };
      }
      return { conversation: pinnedCandidate.conv, source: "watched_conv" };
    }

    if (harnessCandidates.length > 0) {
      const bestHarness = harnessCandidates[0];
      const takeover = findHigherStageContinuation(bestHarness.stageRank, bestHarness.harnessHit?.mtime_ms || 0);
      if (takeover && takeover.id !== bestHarness.id) {
        return {
          conversation: takeover.conv,
          source: takeover.hasAnnTarget || takeover.hasMetaTarget ? "tag" : "title",
        };
      }
      return { conversation: bestHarness.conv, source: "harness_session" };
    }

    // Score remaining tagged / titled candidates:
    // Mutable ann tag or (meta tag + matching title) > meta tag alone > title match > prompt-0 summary match.
    // Within same match tier, original dispatched conversation beats an unbound T=0s fork unless the fork progressed further.
    const scoreOf = (d) => {
      if (d.hasAnnTarget || (d.hasMetaTarget && d.titleHasTarget)) return 4;
      if (d.hasMetaTarget) return 3;
      if (d.titleHasTarget) return 2;
      return 1;
    };

    eligible.sort((a, b) => {
      const sa = scoreOf(a);
      const sb = scoreOf(b);
      if (sb !== sa) return sb - sa;
      if (a.isPreferredProject !== b.isPreferredProject) return a.isPreferredProject ? -1 : 1;
      if (b.stageRank !== a.stageRank) return b.stageRank - a.stageRank;
      if (a.isDispatched !== b.isDispatched) return a.isDispatched ? -1 : 1;
      return b.updateTime.localeCompare(a.updateTime);
    });

    const winner = eligible[0];
    const source = winner.hasAnnTarget || winner.hasMetaTarget ? "tag" : "title";
    return { conversation: winner.conv, source };
  }

  // Fallbacks for conversations outside the fetched ListConversations page (skip if already seen & archived/disqualified)
  if (pinnedId && !seenAllIds.has(pinnedId) && !disqualifiedIds.has(pinnedId)) {
    return { conversation: { id: pinnedId }, source: "watched_conv", needs_verify: true };
  }
  if (dispatchedId && !seenAllIds.has(dispatchedId) && !disqualifiedIds.has(dispatchedId)) {
    return { conversation: { id: dispatchedId }, source: "bbs_dispatcher_state", needs_verify: true };
  }

  return null;
}

export function unwrapConversation(got) {
  if (!got || typeof got !== "object" || got.unavailable) return null;
  if (got.conversation && typeof got.conversation === "object") return got.conversation;
  if (typeof got.id === "string" && got.id) return got;
  return null;
}

async function loadConversationRoutingContext(config, stateOrNull = null, statePath = DEFAULT_STATE_PATH) {
  const [dispatcherState, harnessSessionByHash, resolvedState] = await Promise.all([
    readFile(config.bbs_dispatcher_state_path, "utf-8")
      .then((t) => JSON.parse(t))
      .catch(() => null),
    loadHarnessSessionBindings(getWorkspaceDirs(config)).catch(() => new Map()),
    stateOrNull ? Promise.resolve(stateOrNull) : loadState(statePath).catch(() => null),
  ]);
  return { config, dispatcherState, harnessSessionByHash, state: resolvedState };
}

function pickConversationWithRoutingContext(bbsNum, conversations, routingCtx, { workspaceDir = "" } = {}) {
  const num = normalizeBbsNum(bbsNum);
  const taskId = num ? `BBS-${num}` : "";
  const st = routingCtx?.state || null;
  const { byWorkspace, allowedProjectIds } = buildWorkspaceProjectMap(
    routingCtx?.config || {},
    conversations,
    routingCtx?.harnessSessionByHash || null
  );
  const preferredProjectId = workspaceDir ? byWorkspace.get(String(workspaceDir).trim()) || "" : "";
  return pickTargetConversation(bbsNum, conversations, routingCtx?.dispatcherState || null, {
    watchedTask: taskId ? st?.watched_tasks?.[taskId] || null : null,
    releaseTask: taskId ? st?.release_tracking?.[taskId] || null : null,
    harnessSessionByHash: routingCtx?.harnessSessionByHash || null,
    allowedProjectIds,
    preferredProjectId,
  });
}

async function resolveLiveConversation(
  bbsNum,
  config,
  stateOrNull = null,
  statePath = DEFAULT_STATE_PATH,
  { workspaceDir = "" } = {}
) {
  const [convRes, routingCtx] = await Promise.all([
    listProjectConversations(""),
    loadConversationRoutingContext(config, stateOrNull, statePath),
  ]);
  if (!convRes.available) {
    return { available: false, reason: convRes.reason, match: null, fallbackProjectId: undefined };
  }
  const fallbackProjectId = resolveFallbackProjectId({
    config,
    workspaceDir,
    conversations: convRes.conversations,
    harnessSessionByHash: routingCtx.harnessSessionByHash,
  });
  const match = pickConversationWithRoutingContext(bbsNum, convRes.conversations, routingCtx, {
    workspaceDir,
  });
  if (!match) return { available: true, match: null, fallbackProjectId };

  if (match.needs_verify) {
    try {
      const got = await callConversationService("GetConversation", {
        conversationId: match.conversation.id,
      });
      const conv = unwrapConversation(got);
      if (!conv || conv?.annotations?.archived) {
        return { available: true, match: null, fallbackProjectId };
      }
      const verified = pickConversationWithRoutingContext(bbsNum, [conv], routingCtx, {
        workspaceDir,
      });
      if (!verified || verified.needs_verify) {
        return { available: true, match: null, fallbackProjectId };
      }
      return {
        available: true,
        match: { conversation: conv, source: match.source },
        fallbackProjectId,
      };
    } catch {
      return { available: true, match: null, fallbackProjectId };
    }
  }
  return { available: true, match, fallbackProjectId };
}

export function evaluateDispatchGuard({
  taskId,
  intent,
  state,
  config,
  targetConvRunState = "",
  nowMs = Date.now(),
}) {
  const watched = state?.watched_tasks?.[taskId];
  const autoFixRound = Number(watched?.auto_fix_round || 0);
  const maxRounds = Number(config?.max_auto_fix_rounds || 3);

  if (intent === "review_feedback" && autoFixRound >= maxRounds) {
    return { decision: "circuit_break", reason: `auto_fix_round ${autoFixRound} >= ${maxRounds}`, auto_fix_round: autoFixRound };
  }

  const activeIds = Object.entries(state?.active_triggers || {}).filter(([, info]) => {
    const t = Date.parse(info?.triggered_at || "");
    return !Number.isNaN(t) && nowMs - t < ACTIVE_TRIGGER_TTL_MS;
  });

  if (targetConvRunState === "RUN_STATE_RUNNING") {
    return { decision: "queue", reason: "target_conversation_running", auto_fix_round: autoFixRound };
  }

  if (activeIds.length >= Number(config?.max_concurrent || 2) && !state?.active_triggers?.[taskId]) {
    return {
      decision: "queue",
      reason: `max_concurrent_reached (${activeIds.length}/${config.max_concurrent})`,
      auto_fix_round: autoFixRound,
    };
  }

  return { decision: "dispatch", reason: "ok", auto_fix_round: autoFixRound };
}

export function shouldSkipPostDeployDispatch({ taskId, item, state, targetConv = null } = {}) {
  if (item?.intent !== "post_deploy_verify") return { skip: false, reason: "" };
  if (item?.prepare_result?.stage === "already_online") {
    return { skip: true, reason: "prepare_already_online" };
  }
  const rel = state?.release_tracking?.[taskId];
  const convTitle = String(targetConv?.annotations?.title || "").trim();
  const isConvDone = /^\s*\[✅\s*已完成\]/.test(convTitle);
  const broadcastedMs = Date.parse(rel?.broadcasted_at || "") || 0;
  const itemTsMs =
    Date.parse(item?.enqueued_at || item?.messages?.[0]?.create_time || "") || 0;

  if (rel?.status === "completed") {
    if (!itemTsMs || !broadcastedMs || itemTsMs <= broadcastedMs + 5_000) {
      return { skip: true, reason: "release_already_completed" };
    }
  }
  if (broadcastedMs > 0 && itemTsMs > 0 && itemTsMs <= broadcastedMs + 5_000) {
    return { skip: true, reason: "enqueued_before_broadcast" };
  }
  if (isConvDone && (rel?.status === "completed" || broadcastedMs > 0)) {
    return { skip: true, reason: "conversation_already_done" };
  }
  return { skip: false, reason: "" };
}

export function buildPostDeployPrompt({
  taskId,
  entry,
  deployedApps = [],
  deployedRepos = [],
  manualReleaseRepos = [],
  prepareResult = null,
  prodTestShops = null,
}) {
  const mrUrls = (entry?.mr_urls || []).filter(Boolean);
  const shops = Array.isArray(prodTestShops?.shops) ? prodTestShops.shops : [];
  const defaultNew = prodTestShops?.defaults?.new_goods ?? 14473;
  const defaultLegacy = prodTestShops?.defaults?.legacy_goods ?? 1602;
  const shopLines = shops.length > 0
    ? shops.map((s) => `  - \`${s.shop_id}\`：${s.shop_name}（${s.goods_mode === "new_goods" ? "新货品" : "老货品"}）`).join("\n")
    : "  - （未读取到白名单文件，请先读取 `~/.config/agent-prefs/prod_test_shops.json`）";

  const prepareLines = [];
  if (manualReleaseRepos.length > 0) {
    prepareLines.push(
      `- ⚠️ 需人工确认发版的客户端/小程序仓库（无 Codeup 自动上线通知）：${manualReleaseRepos.map((r) => `\`${r}\``).join("、")}（请在验收汇报置顶提醒用户核对发版状态后再播报）`
    );
  }
  if (prepareResult?.ok && prepareResult?.planPath) {
    prepareLines.push(`- 预演状态：✅ 已通过（\`${prepareResult.stage}\`）`);
    prepareLines.push(`- 确认卡计划文件：\`${prepareResult.planPath}\``);
  } else if (prepareResult) {
    prepareLines.push(`- 预演状态：⚠️ \`${prepareResult.stage || "error"}\` — ${prepareResult.error || "需人工确认或重新运行 prepare"}`);
    if (prepareResult.planPath) prepareLines.push(`- 计划文件：\`${prepareResult.planPath}\``);
  } else {
    prepareLines.push("- 预演状态：未自动运行，请手动执行 `bbs_online_broadcast.mjs prepare`");
  }

  return [
    `[自动触发 | 来源: dingtalk-review-watcher | 意图: post_deploy_verify]`,
    `- 任务编号：${taskId}${entry?.name ? `（${entry.name}）` : ""}`,
    `- 已上线应用：${deployedApps.length > 0 ? deployedApps.join("、") : "（见 Codeup 通知）"}`,
    `- 已上线仓库：${deployedRepos.length > 0 ? deployedRepos.join("、") : "（待核对）"}`,
    `- 关联 MR：${mrUrls.length > 0 ? mrUrls.join("、") : "（见任务文档）"}`,
    ...prepareLines,
    "",
    "### 正式服内部测试店铺白名单（已获完整读写授权）",
    `以下内部测试店铺（默认新货品=\`${defaultNew}\`、老货品=\`${defaultLegacy}\`）已登记在 \`~/.config/agent-prefs/prod_test_shops.json\`，允许直接造测试数据、建单/改单与调整权限完成正式服完整验收；**严禁操作任何非白名单正式服客户店铺**：`,
    shopLines,
    "",
    "### 执行步骤（严格遵循 `~/.agents/skills/post-deploy-verify/SKILL.md`）",
    "1. 先读取 `~/.agents/skills/post-deploy-verify/SKILL.md` 并按其标准流程执行；",
    "2. 核对方案文档与 MR 描述是否存在「上线后手工操作」，若有则置顶标红提醒；",
    "3. 在上述白名单 `shop_id` 内执行正式服完整验收（读写闭环 + 正式服日志检查），结果落盘任务目录 `线上验收记录.md`；如遇登录态/验证码/真机限制，列出最小缺口清单；",
    "4. 复用（或按需修正重跑）`bbs_online_broadcast.mjs prepare` 确认卡，将【上线手工操作提醒 + 线上验收结论 + 播报确认卡】一次性呈现给用户；",
    "5. **严禁自动执行 `publish --yes`**；必须等用户明确回复「确认播报」后，再执行 `publish --yes`（脚本会自动将标题切 `[✅ 已完成]`）并提示回收 worktree。",
  ].join("\n");
}

async function loadProdTestShops(config) {
  const path = config?.post_deploy?.prod_test_shops_path;
  if (!path) return null;
  try {
    return JSON.parse(await readFile(path, "utf-8"));
  } catch (err) {
    logWarn("Failed to load prod_test_shops.json", { path, error: err?.message });
    return null;
  }
}

async function runBroadcastPrepare(bbsNum, config) {
  const nodeBin = config?.bins?.node || process.execPath;
  const script = config?.post_deploy?.broadcast_script;
  if (!script || !(await fileExists(script))) {
    return { ok: false, stage: "script_missing", error: `broadcast_script not found: ${script}` };
  }
  try {
    const { stdout } = await runCommandSafe(
      nodeBin,
      [script, "prepare", "--task", String(bbsNum), "--workspace", config.workspace_dir, "--json"],
      { env: buildExecEnv(config), timeoutMs: 45_000, maxBuffer: 4 * 1024 * 1024 }
    );
    const parsed = JSON.parse(stdout.trim() || "{}");
    return {
      ok: Boolean(parsed.ok),
      stage: parsed.stage || (parsed.ok ? "ready_for_confirmation" : "prepare_failed"),
      planPath: parsed.planPath || "",
      error: parsed.message || "",
      raw: parsed,
    };
  } catch (err) {
    const msg = err?.message || String(err);
    const jsonStart = msg.indexOf("{");
    if (jsonStart >= 0) {
      try {
        const parsed = JSON.parse(msg.slice(jsonStart));
        return {
          ok: Boolean(parsed.ok),
          stage: parsed.stage || "prepare_failed",
          planPath: parsed.planPath || "",
          error: parsed.message || msg.slice(0, 300),
          raw: parsed,
        };
      } catch {}
    }
    return { ok: false, stage: "prepare_error", planPath: "", error: msg.slice(0, 300) };
  }
}

export function buildTriggerPrompt({
  taskId,
  entry,
  watched,
  intent,
  messages,
  reviewerName,
  reviewerOpenId,
  conversationId,
  chatType,
  autoFixRound,
  config,
  circuitBreak = false,
}) {
  const mrLines = [];
  const seenMr = new Set();
  for (const u of entry?.mr_urls || []) {
    if (!seenMr.has(u)) {
      seenMr.add(u);
      mrLines.push(u);
    }
  }
  for (const ref of [...(entry?.mr_refs || []), ...(watched?.mr_refs || [])]) {
    const label = ref.repo ? `${ref.repo} !${ref.id}` : `!${ref.id}`;
    if (!seenMr.has(label)) {
      seenMr.add(label);
      mrLines.push(label);
    }
  }

  const latestMsgId = messages[messages.length - 1]?.message_id || watched?.last_message_id || "";
  const hasMedia = messages.some((m) => m.has_media);
  const autoMode = config?.dispatch?.auto_mode || "standard";
  const maxRounds = config?.max_auto_fix_rounds || 3;

  const msgBlocks = messages
    .map((m, idx) => {
      const tag = `[消息 ${idx + 1} | ${m.create_time} | id=${m.message_id}${m.has_media ? " | 含图片/附件" : ""}]`;
      return `${tag}\n${m.combined_text || "(媒体消息，请拉取会话附件查看)"}`;
    })
    .join("\n\n---\n\n");

  const headerLines = [
    `[自动触发 | 来源: dingtalk-review-watcher | 意图: ${circuitBreak ? "circuit_break" : intent}]`,
    `- 任务编号：${taskId}${entry?.name ? `（${entry.name}）` : ""}`,
    `- 关联 MR：${mrLines.length > 0 ? mrLines.join("、") : "（待核对）"}`,
    `- 分支/工作树：${entry?.branch || "（见任务文档/当前会话）"}`,
    `- 审查人：${reviewerName || "未知"}（openDingTalkId=${reviewerOpenId || "未知"}）`,
    `- 钉钉会话：conversation_id=${conversationId || "未知"}（chat_type=${chatType || "unknown"}）`,
    `- 最新消息水位线：message_id=${latestMsgId || "未知"}`,
    `- 连续自动修复轮次：${autoFixRound}/${maxRounds}`,
  ];

  if (circuitBreak) {
    return [
      ...headerLines,
      "",
      "### 触发说明（3 轮自动修复熔断）",
      `该任务连续自动修复已达 ${autoFixRound}/${maxRounds} 轮，本次收到新的审查意见，**已触发熔断，严禁自动修改代码或回复审查人**。`,
      "请立即：",
      "1. 调用 `python3 ~/.config/agent-prefs/collab_helper.py set-status decide` 切为 `[🤔 待拍板]`；",
      "2. 调用 `node /Users/edy/.config/review-watcher/watcher.mjs resolve-task --task " +
        `${taskId} --status circuit_broken` +
        "`；",
      "3. 汇总前 3 轮已修复项 + 以下本轮新意见，给出【唯一推荐方案】等待用户拍板。",
      "",
      "### 收到的钉钉消息",
      msgBlocks,
    ].join("\n");
  }

  if (intent === "review_passed") {
    return [
      ...headerLines,
      "",
      "### 触发说明（疑似复审通过）",
      "请核实以下钉钉消息是否明确确认该任务/MR 审查通过且无新增待改项：",
      "1. 若确认过审：无需做多余代码修改，直接切状态 `[🚀 待发版]`（`collab_helper.py set-status release`），调用 " +
        `\`node /Users/edy/.config/review-watcher/watcher.mjs resolve-task --task ${taskId} --status passed\`` +
        "，如有增量修复且为 Harness 任务则同步更新报告，并检查对应 MR 是否仍处于 `UNDER_DEV`（WIP）状态——向用户汇报已过审可合入/上线，若仍为 WIP 则直接询问用户是否一键取消 WIP 转为可合并（Ready）；",
      "2. 若核实其实仍包含待改问题：改为按 `~/.agents/skills/review-feedback-fix/SKILL.md` 正常流程处理。",
      "",
      "### 收到的钉钉消息",
      msgBlocks,
    ].join("\n");
  }

  const modeHint =
    autoMode === "assess_only"
      ? "当前配置为 `assess_only`（仅自动核实与风险评估）：请完成源码核实与评估清单后暂停等待用户确认，暂不自动修改代码或外发回复。"
      : "当前配置为 `standard`：严格遵循 `~/.agents/skills/review-feedback-fix/SKILL.md` 执行——逐条核实源码后，全部为 🟢 低风险可直修则直接修复 + 增量审查 + 推送 + 回复审查人，存在任意 🟡 需人工确认项则暂停切 `[🤔 待拍板]`。";

  const mediaHint = hasMedia
    ? `\n- **含图片/附件提示**：检测到消息可能带图/附件，请用 \`dws chat +chat-messages ${
        chatType === "group" ? `--group ${conversationId}` : `--open-dingtalk-id ${reviewerOpenId}`
      } --limit 10 --download-resources\` 拉取资源（如需看图请派发子代理分析，勿直接污染主上下文）。`
    : "";

  return [
    ...headerLines,
    "",
    "### 触发说明（收到代码审查意见）",
    `请直接复用上方已绑定的任务双锚点、审查人上下文、水位线与 \`auto_fix_round\`，跳过重复搜索，立即按 \`review-feedback-fix\` 流程处理：`,
    `- ${modeHint}${mediaHint}`,
    `- 推送并回复审查人后，请调用 \`node /Users/edy/.config/review-watcher/watcher.mjs register --task ${taskId} --reviewer "${reviewerName || ""}" --reviewer-open-id "${reviewerOpenId || ""}" --conv-id "${conversationId || ""}" --chat-type "${chatType || "unknown"}" --last-msg-id "${latestMsgId}" --round <新轮次>\` 登记水位线（**不再创建单任务 \`schedule\` 5 分钟定时轮询**）。`,
    "",
    "### 收到的钉钉消息",
    msgBlocks,
  ].join("\n");
}

function buildExecEnv(config) {
  const extraPaths = [
    dirname(config?.bins?.dws || "/Users/edy/.nvm/versions/node/v24.14.0/bin/dws"),
    dirname(config?.bins?.agentapi || "/Users/edy/.gemini/antigravity/bin/agentapi"),
    dirname(config?.bins?.sg || "/Users/edy/.nvm/versions/node/v24.14.0/bin/sg"),
    "/opt/homebrew/bin",
    "/usr/local/bin",
    "/usr/bin",
    "/bin",
  ];
  const mergedPath = [...new Set([...extraPaths, ...(process.env.PATH || "").split(":")])].filter(Boolean).join(":");
  return { ...process.env, PATH: mergedPath };
}

export function runCommandSafe(bin, args, { cwd, env, timeoutMs = 20_000, maxBuffer = 4 * 1024 * 1024 } = {}) {
  return new Promise((resolve, reject) => {
    const proc = spawn(bin, args, {
      cwd,
      env,
      stdio: ["ignore", "pipe", "pipe"],
      detached: true,
    });
    let stdout = "";
    let stderr = "";
    let settled = false;
    let killEscalationTimer = null;

    const killGroup = (sig) => {
      if (!proc.pid) return;
      try {
        process.kill(-proc.pid, sig);
      } catch {
        try {
          proc.kill(sig);
        } catch {}
      }
    };

    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      killGroup("SIGTERM");
      killEscalationTimer = setTimeout(() => killGroup("SIGKILL"), 2_000);
      reject(new Error(`Command timed out after ${timeoutMs}ms: ${bin} ${args.slice(0, 3).join(" ")}`));
    }, timeoutMs);

    const append = (cur, chunk) => {
      const next = cur + chunk;
      return next.length > maxBuffer ? next.slice(next.length - maxBuffer) : next;
    };

    proc.stdout.setEncoding("utf-8");
    proc.stdout.on("data", (chunk) => {
      stdout = append(stdout, chunk);
    });
    proc.stderr.setEncoding("utf-8");
    proc.stderr.on("data", (chunk) => {
      stderr = append(stderr, chunk);
    });

    proc.on("error", (err) => {
      clearTimeout(timer);
      if (killEscalationTimer) clearTimeout(killEscalationTimer);
      if (settled) return;
      settled = true;
      reject(err);
    });

    proc.on("close", (code, signal) => {
      clearTimeout(timer);
      if (killEscalationTimer) clearTimeout(killEscalationTimer);
      if (settled) return;
      settled = true;
      if (code === 0) {
        resolve({ stdout, stderr, code, signal });
      } else {
        const detail = (stderr || stdout || "").trim().slice(0, 400);
        reject(new Error(`Command failed (${code ?? signal}): ${bin} ${args.slice(0, 3).join(" ")}${detail ? ` — ${detail}` : ""}`));
      }
    });
  });
}

export function buildSelfDmArgs(openId, text) {
  return ["chat", "+messages-send", "--as", "user", "--open-dingtalk-id", openId, "--text", text, "--yes"];
}

export function extractBbsFromPrViewOutput(text) {
  const s = String(text || "");
  const patterns = [
    /#20\d{6}#(\d{4,7})#/,
    /\bBBS[-_#]?(\d{4,7})\b/i,
    /bbs\.senguo\.cc\/api\/s\/d\/(\d{4,7})/i,
    /myTask\?id=(\d{4,7})/i,
  ];
  for (const re of patterns) {
    const m = s.match(re);
    if (m) return m[1];
  }
  return "";
}

const prViewCache = new Map();
const PR_VIEW_CACHE_TTL_MS = 10 * 60 * 1000;

export async function resolveUnknownMrViaCodeup({ anchors, config, taskIndex }) {
  const sgBin = config?.bins?.sg;
  const wsDirs = getWorkspaceDirs(config);
  if (!sgBin || wsDirs.length === 0 || !anchors) return null;

  const candidates = [];
  const seen = new Set();
  const pushCandidate = (repo, mrId) => {
    const cleanRepo = String(repo || "").trim();
    const cleanId = String(mrId || "").trim();
    if (!cleanRepo || !cleanId) return;
    const key = `${cleanRepo}:${cleanId}`;
    if (seen.has(key)) return;
    seen.add(key);
    candidates.push({ repo: cleanRepo, mrId: cleanId });
  };

  for (const ref of anchors.repo_mr_refs || []) {
    if (ref.repo && ref.id) pushCandidate(ref.repo, ref.id);
  }
  if (candidates.length === 0 && (anchors.repo_mentions || []).length > 0 && (anchors.mr_ids || []).length > 0) {
    for (const repo of anchors.repo_mentions) {
      for (const mrId of anchors.mr_ids) {
        pushCandidate(repo, mrId);
      }
    }
  }

  for (const { repo, mrId } of candidates) {
    let repoDir = "";
    for (const ws of wsDirs) {
      const candDir = join(ws, repo);
      if (await fileExists(candDir)) {
        repoDir = candDir;
        break;
      }
    }
    if (!repoDir) continue;

    const cacheKey = `${repo}:${mrId}`;
    const cached = prViewCache.get(cacheKey);
    let bbsNum = "";
    let title = "";
    if (cached && cached.expiresAt > Date.now()) {
      bbsNum = cached.bbsNum;
      title = cached.title;
    } else {
      try {
        const { stdout } = await runCommandSafe(sgBin, ["pr", "view", String(mrId)], {
          cwd: repoDir,
          env: buildExecEnv(config),
          timeoutMs: 10_000,
        });
        bbsNum = extractBbsFromPrViewOutput(stdout);
        const titleMatch = stdout.match(/^title:\s*(.+)$/m);
        title = titleMatch ? titleMatch[1].trim() : "";
        prViewCache.set(cacheKey, { bbsNum, title, expiresAt: Date.now() + PR_VIEW_CACHE_TTL_MS });
      } catch (err) {
        logWarn("Codeup sg pr view fallback failed", { repo, mrId, error: err?.message });
        prViewCache.set(cacheKey, { bbsNum: "", title: "", expiresAt: Date.now() + 60_000 });
        continue;
      }
    }

    if (bbsNum) {
      const entry = taskIndex.byBbsNum.get(bbsNum) || null;
      const taskId = entry?.task_id || `BBS-${bbsNum}`;
      return {
        task_id: taskId,
        bbs_num: bbsNum,
        entry,
        watched: null,
        match_source: `codeup_pr_view:${repo}#${mrId}`,
        confidence: "high",
        extra_mr_ref: { repo, id: String(mrId) },
        pr_title: title,
      };
    }
  }
  return null;
}

async function sendToConversationViaAgentApi({ convId, prompt, config }) {
  const args = ["send-message", "--as-user"];
  if (config?.dispatch?.continue_model) {
    args.push(`--model=${config.dispatch.continue_model}`);
  }
  args.push(convId, prompt);
  const { stdout, stderr } = await runCommandSafe(config.bins.agentapi, args, {
    env: buildExecEnv(config),
    timeoutMs: 30_000,
    maxBuffer: 2 * 1024 * 1024,
  });
  return { stdout: stdout.trim(), stderr: stderr.trim() };
}

async function sendSelfDm({ text, config }) {
  const openId = config?.self?.open_dingtalk_id;
  if (!openId) return false;
  try {
    await runCommandSafe(config.bins.dws, buildSelfDmArgs(openId, text), {
      env: buildExecEnv(config),
      timeoutMs: 20_000,
    });
    return true;
  } catch (err) {
    logWarn("Failed to send self DM", { error: err?.message });
    return false;
  }
}

export function parseBackoffDelay(stderrText, consecutiveFailures) {
  const text = String(stderrText || "");
  if (/terminal_hold/i.test(text)) {
    return { delayMs: 60 * 60 * 1000, reason: "terminal_hold" };
  }
  const retryAfterMatch = text.match(/retry_after_seconds[\"']?\s*[:=]\s*(\d+)/i);
  if (retryAfterMatch) {
    const secs = Math.max(5, Number(retryAfterMatch[1]));
    return { delayMs: secs * 1000, reason: `retry_after_${secs}s` };
  }
  if (/cooldown/i.test(text)) {
    return { delayMs: 5 * 60 * 1000, reason: "cooldown" };
  }
  if (/retryable[\"']?\s*[:=]\s*false/i.test(text)) {
    return { delayMs: 30 * 60 * 1000, reason: "non_retryable" };
  }
  const table = [5_000, 15_000, 60_000, 300_000];
  const idx = Math.min(Math.max(0, consecutiveFailures - 1), table.length - 1);
  return { delayMs: table[idx], reason: `exp_backoff_attempt_${consecutiveFailures}` };
}

// ============================================================================
// Daemon Core
// ============================================================================

export async function computePrunedTriggerIds(
  activeTriggersSnapshot,
  { nowMs = Date.now(), fetchConversation = (id) => callConversationService("GetConversation", { conversationId: id }) } = {}
) {
  const toPrune = [];
  for (const [taskId, info] of Object.entries(activeTriggersSnapshot || {})) {
    const t = Date.parse(info?.triggered_at || "");
    if (Number.isNaN(t) || nowMs - t >= ACTIVE_TRIGGER_TTL_MS) {
      toPrune.push(taskId);
      continue;
    }
    if (info?.status === "dispatching" && nowMs - t < 60_000) continue;
    if (!info?.conversation_id) continue;
    try {
      const got = await fetchConversation(info.conversation_id);
      if (got?.unavailable) break;
      const conv = unwrapConversation(got);
      if (!conv) continue;
      const runState = String(conv?.state?.runState || "");
      // Allow at least 45s grace after dispatch so LS transitions IDLE -> RUNNING;
      // note GetConversation returns top-level {id, state} and IDLE may be "RUN_STATE_IDLE" or "".
      if (runState !== "RUN_STATE_RUNNING" && nowMs - t > 45_000) {
        toPrune.push(taskId);
      }
    } catch {
      if (nowMs - t > 5 * 60_000) {
        toPrune.push(taskId);
      }
    }
  }
  return toPrune;
}

async function executeDispatchItem(item, { config, statePath, taskIndex }) {
  const {
    task_id: taskId,
    intent,
    messages,
    reviewer_name: reviewerName,
    reviewer_open_id: reviewerOpenId,
    conversation_id: conversationId,
    chat_type: chatType,
    extra_mr_ref: extraMrRef = null,
  } = item;
  const bbsNum = normalizeBbsNum(taskId);
  const entry = taskIndex.byBbsNum.get(bbsNum) || null;

  // Phase 1: All network I/O outside state lock
  const preState = await loadState(statePath);
  const liveRes = await resolveLiveConversation(bbsNum, config, preState, statePath, {
    workspaceDir: entry?.workspace_dir || "",
  });
  if (!liveRes.available) {
    logWarn("ConversationService unavailable; enqueueing item for retry", { taskId, reason: liveRes.reason });
    await withStateLock(statePath, async () => {
      const state = await loadState(statePath);
      const existing = state.pending_queue.find((q) => q.task_id === taskId && q.intent === intent);
      if (existing) {
        const seen = new Set((existing.messages || []).map((m) => m.message_id));
        for (const m of messages) {
          if (!m.message_id || !seen.has(m.message_id)) {
            existing.messages = existing.messages || [];
            existing.messages.push(m);
            if (m.message_id) seen.add(m.message_id);
          }
        }
      } else {
        state.pending_queue.push({ ...item, enqueued_at: nowIso() });
        state.stats.triggers_queued += 1;
      }
      await saveStateAtomic(state, statePath);
    });
    return { status: "queued", reason: liveRes.reason };
  }
  const toPrune = await computePrunedTriggerIds(preState.active_triggers);

  const targetConv = liveRes.match?.conversation || null;
  const targetConvRunState = String(targetConv?.state?.runState || "");

  // If this is a delayed post_deploy_verify popped from queue (>60s after enqueue), double-check live BBS online status
  if (intent === "post_deploy_verify" && item?.enqueued_at) {
    const enqAgeMs = Date.now() - (Date.parse(item.enqueued_at) || 0);
    if (enqAgeMs > 60_000 && bbsNum) {
      const wsForRefresh = entry?.workspace_dir || config.workspace_dir;
      const refreshedPrepare = await runBroadcastPrepare(bbsNum, { ...config, workspace_dir: wsForRefresh });
      if (refreshedPrepare?.stage === "already_online") {
        item = { ...item, prepare_result: refreshedPrepare };
      }
    }
  }

  // Phase 2: Fast atomic guard + reservation under state lock (ZERO I/O)
  const reservation = await withStateLock(statePath, async () => {
    const state = await loadState(statePath);
    for (const id of toPrune) delete state.active_triggers[id];

    const skipCheck = shouldSkipPostDeployDispatch({ taskId, item, state, targetConv });
    if (skipCheck.skip) {
      delete state.active_triggers[taskId];
      state.pending_queue = (state.pending_queue || []).filter(
        (q) => !(q.task_id === taskId && q.intent === "post_deploy_verify")
      );
      if (state.release_tracking[taskId]) {
        state.release_tracking[taskId].status = "completed";
        state.release_tracking[taskId].updated_at = nowIso();
      }
      await saveStateAtomic(state, statePath);
      return { decision: "skip_completed", reason: skipCheck.reason };
    }

    const guard = evaluateDispatchGuard({
      taskId,
      intent,
      state,
      config,
      targetConvRunState,
    });

    if (guard.decision === "queue") {
      const existing = state.pending_queue.find((q) => q.task_id === taskId && q.intent === intent);
      if (existing) {
        const seen = new Set(existing.messages.map((m) => m.message_id));
        for (const m of messages) {
          if (!m.message_id || !seen.has(m.message_id)) {
            existing.messages.push(m);
            if (m.message_id) seen.add(m.message_id);
          }
        }
      } else {
        state.pending_queue.push({ ...item, enqueued_at: nowIso() });
        state.stats.triggers_queued += 1;
      }
      await saveStateAtomic(state, statePath);
      return { decision: "queue", reason: guard.reason };
    }

    const ts = nowIso();
    const isCircuitBreak = guard.decision === "circuit_break";
    const watched = state.watched_tasks[taskId] || null;
    state.active_triggers[taskId] = {
      conversation_id: targetConv?.id || null,
      triggered_at: ts,
      status: "dispatching",
      message_ids: messages.map((m) => m.message_id).filter(Boolean),
    };
    await saveStateAtomic(state, statePath);
    return {
      decision: guard.decision,
      isCircuitBreak,
      autoFixRound: guard.auto_fix_round,
      watched,
      ts,
    };
  });

  if (reservation.decision === "skip_completed") {
    logInfo("Skipped stale post-deploy trigger for already completed task", {
      taskId,
      reason: reservation.reason,
    });
    return { status: "skipped_completed", reason: reservation.reason };
  }

  if (reservation.decision === "queue") {
    logInfo("Queued review trigger", { taskId, reason: reservation.reason });
    return { status: "queued", reason: reservation.reason };
  }

  // Phase 3: External delivery outside state lock
  const watchedForPrompt = extraMrRef
    ? {
        ...(reservation.watched || {}),
        mr_refs: [...(reservation.watched?.mr_refs || []), extraMrRef],
      }
    : reservation.watched;

  const prompt =
    intent === "post_deploy_verify"
      ? buildPostDeployPrompt({
          taskId,
          entry,
          deployedApps: item.deployed_apps || [],
          deployedRepos: item.deployed_repos || [],
          manualReleaseRepos: item.manual_release_repos || [],
          prepareResult: item.prepare_result || null,
          prodTestShops: item.prod_test_shops || null,
        })
      : buildTriggerPrompt({
          taskId,
          entry,
          watched: watchedForPrompt,
          intent,
          messages,
          reviewerName,
          reviewerOpenId,
          conversationId,
          chatType,
          autoFixRound: reservation.autoFixRound,
          config,
          circuitBreak: reservation.isCircuitBreak,
        });

  let dispatchedConvId = null;
  let deliveryMode = "";
  let fallbackCreated = false;
  try {
    if (targetConv?.id) {
      await sendToConversationViaAgentApi({ convId: targetConv.id, prompt, config });
      dispatchedConvId = targetConv.id;
      deliveryMode = `continue_${liveRes.match.source}`;
    } else if (config?.dispatch?.fallback_create_conversation) {
      const fallbackTitle =
        intent === "post_deploy_verify"
          ? `[📣 待播报] ${taskId} 上线验收与播报准备`
          : `[${reservation.isCircuitBreak ? "🤔 待拍板" : "⚙️ 进行中"}] ${taskId} 审查意见处理`;
      const created = await callConversationService("CreateConversation", {
        projectId: liveRes.fallbackProjectId || config.project_id || undefined,
        title: fallbackTitle,
        model: config?.dispatch?.fallback_model || "pro",
        tags: [intent === "post_deploy_verify" ? "post-deploy-auto" : "review-auto", ...(bbsNum ? [`bbs:${bbsNum}`] : [])],
        prompt: [{ text: prompt }],
      });
      dispatchedConvId = created?.conversation?.id || null;
      deliveryMode = "fallback_create";
      fallbackCreated = true;
    } else {
      await sendSelfDm({
        text: `[审查监听] 命中 ${taskId}（${intent}），但未找到未归档原会话且已禁用兜底新建，请人工处理。`,
        config,
      });
      deliveryMode = "self_dm_no_conv";
    }
  } catch (err) {
    const nextRetry = Number(item.retry_count || 0) + 1;
    const maxRetries = 3;
    await withStateLock(statePath, async () => {
      const state = await loadState(statePath);
      if (state.active_triggers[taskId]?.status === "dispatching") {
        delete state.active_triggers[taskId];
      }
      state.stats.last_error = err?.message || String(err);
      if (nextRetry <= maxRetries) {
        const backoffMs = nextRetry * 15_000;
        const existing = state.pending_queue.find((q) => q.task_id === taskId && q.intent === intent);
        if (existing) {
          existing.retry_count = Math.max(Number(existing.retry_count || 0), nextRetry);
          existing.not_before_ms = Date.now() + backoffMs;
        } else {
          state.pending_queue.push({
            ...item,
            retry_count: nextRetry,
            enqueued_at: item.enqueued_at || nowIso(),
            not_before_ms: Date.now() + backoffMs,
          });
        }
      } else {
        state.stats.dispatch_permanently_failed = Number(state.stats.dispatch_permanently_failed || 0) + 1;
      }
      await saveStateAtomic(state, statePath);
    });
    if (nextRetry > maxRetries) {
      await sendSelfDm({
        text: `[审查监听告警] ${taskId}（${intent}）连续 ${maxRetries} 次唤醒会话失败：${String(err?.message || err).slice(0, 180)}`,
        config,
      }).catch(() => {});
    }
    throw err;
  }

  // Phase 4: Fast atomic commit under state lock
  await withStateLock(statePath, async () => {
    const state = await loadState(statePath);
    const ts = nowIso();
    for (const m of messages || []) {
      if (m.message_id) state.processed_message_ids[m.message_id] = ts;
    }

    if (intent === "post_deploy_verify") {
      if (state.release_tracking[taskId]) {
        state.release_tracking[taskId].post_deploy_triggered_at = ts;
        state.release_tracking[taskId].post_deploy_apps_key = [...(item.deployed_apps || [])].sort().join(",");
        state.release_tracking[taskId].status = "post_deploy_verifying";
        state.release_tracking[taskId].updated_at = ts;
        if (dispatchedConvId) {
          state.release_tracking[taskId].antigravity_conversation_id = dispatchedConvId;
        }
      }
      if (dispatchedConvId && state.watched_tasks[taskId]) {
        state.watched_tasks[taskId].antigravity_conversation_id = dispatchedConvId;
      }
      state.stats.post_deploy_dispatched += 1;
    } else {
      const latestMsgId = messages[messages.length - 1]?.message_id || "";
      const prevWatched = state.watched_tasks[taskId] || null;
      const mergedMrRefs = [
        ...(prevWatched?.mr_refs || []),
        ...(entry?.mr_refs || []),
        ...(extraMrRef ? [extraMrRef] : []),
      ].filter((r, idx, arr) => r?.id && arr.findIndex((x) => x.repo === r.repo && x.id === r.id) === idx);

      const codeupSenderIds = new Set((config?.codeup?.sender_open_ids || []).map(String));
      const isCodeupBot =
        String(reviewerName || "").trim().toLowerCase() === "codeup" ||
        (reviewerOpenId && codeupSenderIds.has(String(reviewerOpenId)));
      const safeReviewerName = isCodeupBot ? (prevWatched?.reviewer_name || "") : (reviewerName || prevWatched?.reviewer_name || "");
      const safeReviewerOpenId = isCodeupBot ? (prevWatched?.reviewer_open_id || "") : (reviewerOpenId || prevWatched?.reviewer_open_id || "");
      const safeConvId = isCodeupBot
        ? (prevWatched?.dingtalk_conversation_id || "")
        : (conversationId || prevWatched?.dingtalk_conversation_id || "");
      const safeChatType = isCodeupBot
        ? (prevWatched?.chat_type || "unknown")
        : (chatType || prevWatched?.chat_type || "unknown");

      if (!isCodeupBot && safeReviewerName && (safeReviewerOpenId || safeConvId)) {
        const prevKnown = state.known_reviewers[safeReviewerName] || {};
        state.known_reviewers[safeReviewerName] = {
          open_dingtalk_id: safeReviewerOpenId || prevKnown.open_dingtalk_id || "",
          dingtalk_conversation_id:
            safeChatType === "direct" && safeConvId ? safeConvId : (prevKnown.dingtalk_conversation_id || ""),
          updated_at: ts,
        };
      }

      state.watched_tasks[taskId] = {
        task_id: taskId,
        mr_refs: mergedMrRefs,
        reviewer_name: safeReviewerName,
        reviewer_open_id: safeReviewerOpenId,
        dingtalk_conversation_id: safeConvId,
        chat_type: safeChatType,
        last_message_id: latestMsgId || prevWatched?.last_message_id || "",
        auto_fix_round: reservation.autoFixRound,
        antigravity_conversation_id: dispatchedConvId || prevWatched?.antigravity_conversation_id || "",
        registered_conv_at: prevWatched?.registered_conv_at || (dispatchedConvId ? ts : ""),
        status: reservation.isCircuitBreak ? "circuit_broken" : intent === "review_passed" ? "verifying_pass" : "processing",
        updated_at: ts,
      };
      if (reservation.isCircuitBreak) state.stats.circuit_broken += 1;
      else state.stats.triggers_dispatched += 1;
    }

    if (dispatchedConvId) {
      state.active_triggers[taskId] = {
        conversation_id: dispatchedConvId,
        triggered_at: ts,
        status: "running",
        message_ids: (messages || []).map((m) => m.message_id).filter(Boolean),
      };
    } else {
      delete state.active_triggers[taskId];
    }

    if (fallbackCreated) state.stats.fallback_created += 1;

    await saveStateAtomic(state, statePath);
  });

  logInfo("Dispatched trigger", {
    taskId,
    intent,
    deliveryMode,
    convId: dispatchedConvId,
    circuitBreak: reservation.isCircuitBreak,
  });
  return {
    status: reservation.isCircuitBreak ? "circuit_break" : "dispatched",
    convId: dispatchedConvId,
    deliveryMode,
  };
}

async function handleUnmatchedReview(items, { config, statePath }) {
  if (!config?.dispatch?.notify_self_on_unmatched_review) return;
  const first = items[0]?.msg;
  if (!first) return;
  const convKey = first.conversation_id || first.sender_open_id || first.sender || "unknown";

  // Phase 1: Reserve cooldown & processed IDs under lock (NO I/O)
  const reserved = await withStateLock(statePath, async () => {
    const state = await loadState(statePath);
    const lastTs = Date.parse(state.unmatched_notified_at[convKey] || "");
    const cooldown = Number(config?.dispatch?.unmatched_cooldown_ms || 300_000);
    if (!Number.isNaN(lastTs) && Date.now() - lastTs < cooldown) {
      return null;
    }
    const ts = nowIso();
    state.unmatched_notified_at[convKey] = ts;
    for (const it of items) {
      if (it.msg.message_id) state.processed_message_ids[it.msg.message_id] = ts;
    }
    await saveStateAtomic(state, statePath);
    return { ts, prevTs: lastTs ? new Date(lastTs).toISOString() : null };
  });
  if (!reserved) return;

  // Phase 2: Send DM outside lock
  const snippet = items
    .map((it) => it.msg.combined_text)
    .join(" / ")
    .slice(0, 180);
  const text = `[审查监听·待认领] 收到来自 ${first.sender || "未知"} 的疑似代码审查消息，但未匹配到唯一 BBS 任务/MR：\n${snippet}\n\n请确认对应任务号后手动触发处理，或补充登记 \`watcher.mjs register\`。`;
  const sent = await sendSelfDm({ text, config });

  // Phase 3: Commit result under lock
  await withStateLock(statePath, async () => {
    const state = await loadState(statePath);
    if (sent) {
      state.stats.unmatched_notified += 1;
    } else if (state.unmatched_notified_at[convKey] === reserved.ts) {
      if (reserved.prevTs) state.unmatched_notified_at[convKey] = reserved.prevTs;
      else delete state.unmatched_notified_at[convKey];
    }
    await saveStateAtomic(state, statePath);
  });
  logInfo("Unmatched review reminder handled", { convKey, sent });
}

async function writeDaemonHeartbeat({ daemonPath, streamReady, lsAvailable, startedAt }) {
  try {
    await mkdir(dirname(daemonPath), { recursive: true });
    const tmp = `${daemonPath}.tmp.${process.pid}`;
    await writeFile(
      tmp,
      `${JSON.stringify(
        {
          pid: process.pid,
          started_at: startedAt,
          last_heartbeat_at: nowIso(),
          stream_ready: streamReady,
          ls_available: lsAvailable,
        },
        null,
        2
      )}\n`
    );
    await rename(tmp, daemonPath);
  } catch {}
}

export function parseMsgTimestampMs(raw) {
  const s = String(raw ?? "").trim();
  if (!s) return NaN;
  if (/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(s)) {
    return Date.parse(`${s.replace(" ", "T")}+08:00`);
  }
  return Date.parse(s);
}

export function selectCatchupMessages(
  rawMsgs,
  {
    watermarkId = "",
    sinceIso = "",
    processedIds = {},
    nowMs = Date.now(),
    maxAgeMs = 6 * 60 * 60 * 1000,
  } = {}
) {
  if (!Array.isArray(rawMsgs) || rawMsgs.length === 0) return [];
  const normalized = rawMsgs
    .map((rm, origIdx) => {
      const messageId = String(rm?.messageId || rm?.message_id || "").trim();
      if (!messageId) return null;
      const createTime = String(rm?.createTime || rm?.create_time || "").trim();
      return {
        messageId,
        conversationId: String(rm?.conversationId || rm?.conversation_id || "").trim(),
        sender: String(rm?.senderName || rm?.sender || "").trim(),
        senderOpenDingTalkId: String(
          rm?.senderId || rm?.senderOpenDingTalkId || rm?.sender_open_dingtalk_id || ""
        ).trim(),
        content: String(rm?.text || rm?.content || ""),
        createTime,
        tsMs: parseMsgTimestampMs(createTime),
        origIdx,
      };
    })
    .filter(Boolean);

  // Convert newest-first page to oldest-first
  const ordered = [...normalized].reverse();
  const hasTimestamps = ordered.every((m) => !Number.isNaN(m.tsMs));
  if (hasTimestamps) {
    ordered.sort((a, b) => (a.tsMs !== b.tsMs ? a.tsMs - b.tsMs : b.origIdx - a.origIdx));
  }

  let candidates = [];
  if (watermarkId) {
    const idx = ordered.findIndex((m) => m.messageId === watermarkId);
    if (idx >= 0) {
      candidates = ordered.slice(idx + 1);
    }
  }

  if (!watermarkId || (ordered.findIndex((m) => m.messageId === watermarkId) < 0)) {
    const sinceMs = parseMsgTimestampMs(sinceIso);
    if (Number.isNaN(sinceMs)) {
      return [];
    }
    candidates = ordered.filter(
      (m) => !Number.isNaN(m.tsMs) && m.tsMs > sinceMs && nowMs - m.tsMs <= maxAgeMs
    );
  }

  return candidates.filter((m) => !processedIds[m.messageId]);
}

async function runCatchup({ config, statePath, reason, onEvent }) {
  if (!config?.catchup?.enabled) return;
  const state = await loadState(statePath);
  const targets = Object.values(state.watched_tasks || {}).filter(
    (w) => w && ACTIVE_WATCH_STATUSES.has(w.status) && (w.dingtalk_conversation_id || w.reviewer_open_id)
  );
  // Also include Codeup bot direct chats so merge/deploy notifications missed during sleep/disconnect are recovered
  for (const botOpenId of config?.codeup?.sender_open_ids || []) {
    if (!botOpenId) continue;
    targets.push({
      task_id: "__codeup_bot__",
      chat_type: "direct",
      reviewer_open_id: String(botOpenId),
      dingtalk_conversation_id: "",
      last_message_id: "",
      updated_at: new Date(Date.now() - 6 * 3600 * 1000).toISOString(),
    });
  }
  if (targets.length === 0) return;

  logInfo("Starting one-shot catch-up", { reason, targetCount: targets.length });
  const visitedTargets = new Set();
  let recovered = 0;

  for (const w of targets) {
    const isGroup = w.chat_type === "group";
    const targetFlag = w.dingtalk_conversation_id
      ? "--open-conversation-id"
      : isGroup
        ? "--group"
        : "--open-dingtalk-id";
    const targetVal = w.dingtalk_conversation_id || w.reviewer_open_id;
    if (!targetVal) continue;
    const dedupeKey = `${targetFlag}:${targetVal}`;
    if (visitedTargets.has(dedupeKey)) continue;
    visitedTargets.add(dedupeKey);

    try {
      const { stdout } = await runCommandSafe(
        config.bins.dws,
        [
          "chat",
          "+chat-messages",
          targetFlag,
          targetVal,
          "--direction",
          "older",
          "--limit",
          String(config.catchup.max_messages_per_chat || 20),
          "--format",
          "json",
        ],
        { env: buildExecEnv(config), timeoutMs: 30_000, maxBuffer: 4 * 1024 * 1024 }
      );
      const parsed = JSON.parse(stdout || "{}");
      const rawMsgs = Array.isArray(parsed?.messages)
        ? parsed.messages
        : Array.isArray(parsed?.result?.messages)
          ? parsed.result.messages
          : Array.isArray(parsed?.data?.messages)
            ? parsed.data.messages
            : [];

      const selected = selectCatchupMessages(rawMsgs, {
        watermarkId: w.last_message_id || "",
        sinceIso: w.updated_at || "",
        processedIds: state.processed_message_ids,
      });

      for (const rm of selected) {
        const syntheticEvent = {
          type: isGroup ? "user_im_message_receive_group" : "user_im_message_receive_o2o_all",
          message_id: rm.messageId,
          conversation_id: rm.conversationId || w.dingtalk_conversation_id || "",
          sender: rm.sender,
          sender_open_dingtalk_id: rm.senderOpenDingTalkId,
          content: rm.content,
          create_time: rm.createTime || nowIso(),
          chat_type: isGroup ? "group" : "direct",
        };
        try {
          await onEvent(syntheticEvent);
          recovered += 1;
        } catch (itemErr) {
          logWarn("Catch-up message handler failed", {
            taskId: w.task_id,
            messageId: rm.messageId,
            error: itemErr?.message,
          });
        }
      }
    } catch (err) {
      logWarn("Catch-up failed for target", { taskId: w.task_id, targetVal, error: err?.message });
    }
  }

  await withStateLock(statePath, async () => {
    const s = await loadState(statePath);
    s.stats.last_catchup_at = nowIso();
    await saveStateAtomic(s, statePath);
  });
  logInfo("Catch-up completed", { reason, recovered });
}

export function isReleaseReadyForPostDeploy({
  requiredRepos = [],
  mergedRepos = {},
  deployedRepos = {},
  deployedApps = {},
  declaredEnds = [],
  manualReleaseRepos = [],
}) {
  const req = Array.isArray(requiredRepos) ? requiredRepos : [];
  if (req.some((r) => String(r || "").startsWith("unmapped:"))) return false;
  if (req.length === 0) {
    return Object.keys(deployedApps || {}).length >= Math.max(1, (declaredEnds || []).length);
  }
  const { autoDeployRepos, manualRepos } = partitionDeployTargets(req, manualReleaseRepos);
  if (autoDeployRepos.length === 0 && manualRepos.length === 0) return false;
  const autoReady = autoDeployRepos.every((r) => Boolean(deployedRepos?.[r]));
  const manualReady = manualRepos.every((r) => Boolean(mergedRepos?.[r]) || Boolean(deployedRepos?.[r]));
  return autoReady && manualReady;
}

async function enqueueOrDispatchPostDeploy({
  dispatchPayload,
  settleDelayMs = 0,
  config,
  statePath,
  taskIndex,
}) {
  if (settleDelayMs > 0) {
    await withStateLock(statePath, async () => {
      const s = await loadState(statePath);
      const existing = s.pending_queue.find(
        (q) => q.task_id === dispatchPayload.task_id && q.intent === "post_deploy_verify"
      );
      if (!existing) {
        s.pending_queue.push({
          ...dispatchPayload,
          enqueued_at: nowIso(),
          not_before_ms: Date.now() + settleDelayMs,
        });
        s.stats.triggers_queued += 1;
      }
      for (const m of dispatchPayload.messages || []) {
        if (m?.message_id) s.processed_message_ids[m.message_id] = nowIso();
      }
      await saveStateAtomic(s, statePath);
    });
    logInfo("Durably scheduled post-deploy verification in pending_queue", {
      taskId: dispatchPayload.task_id,
      settleDelayMs,
    });
    return;
  }
  await executeDispatchItem(dispatchPayload, { config, statePath, taskIndex });
}

async function updateConversationTitleZeroToken(
  bbsNum,
  config,
  { stage = "deployed", cachedConv = null, statePath = DEFAULT_STATE_PATH } = {}
) {
  let conv = cachedConv;
  if (!conv) {
    const live = await resolveLiveConversation(bbsNum, config, null, statePath);
    if (!live.available) {
      return { updated: false, reason: live.reason };
    }
    conv = live.match?.conversation || null;
  }
  if (!conv?.id) return { updated: false, reason: "no_conversation" };
  const curTitle = conv?.annotations?.title || conv?.state?.summary || `BBS-${bbsNum}`;
  const nextTitle = formatReleaseTitle(curTitle, {
    stage,
    mergedSuffix: config?.codeup?.merged_suffix ?? "（已合并）",
  });
  if (!nextTitle) return { updated: false, convId: conv.id, prevTitle: curTitle, reason: "unchanged_or_completed" };
  await callConversationService("UpdateConversation", {
    conversationId: conv.id,
    annotations: { title: nextTitle },
  });
  return { updated: true, convId: conv.id, prevTitle: curTitle, nextTitle };
}

async function checkPrMergedInCodeup(repo, mrId, config, workspaceOverride = "") {
  const sgBin = config?.bins?.sg;
  const baseWs = workspaceOverride || config?.workspace_dir || "";
  const repoDir = join(baseWs, repo);
  if (!sgBin || !repo || !mrId || !(await fileExists(repoDir))) return false;
  try {
    const { stdout } = await runCommandSafe(
      sgBin,
      ["pr", "view", String(mrId), "--json", "status"],
      { cwd: repoDir, env: buildExecEnv(config), timeoutMs: 10_000 }
    );
    const parsed = JSON.parse(stdout || "{}");
    return String(parsed?.status || "").toUpperCase() === "MERGED";
  } catch (err) {
    logWarn("checkPrMergedInCodeup failed", { repo, mrId, error: err?.message });
    return false;
  }
}

export async function handleCodeupEvent({ msg, verdict, config, statePath, taskIndex }) {
  const intent = verdict.intent;
  const ts = nowIso();

  if (intent === "mr_merged") {
    const { repo, author, merger, bbs_nums: rawBbsNums, declared_ends: declaredEnds = [] } = verdict.codeup;
    let bbsNums = Array.isArray(rawBbsNums) ? [...rawBbsNums] : [];
    if (bbsNums.length === 0 && repo && verdict.anchors) {
      const candidateMrIds = [
        ...(verdict.anchors.repo_mr_refs || []).filter((r) => !r.repo || r.repo.toLowerCase() === repo.toLowerCase()).map((r) => r.id),
        ...(verdict.anchors.mr_ids || []),
      ];
      for (const mrId of candidateMrIds) {
        const hit = taskIndex.byRepoMr.get(`${repo.toLowerCase()}:${mrId}`);
        if (hit?.bbs_num && !bbsNums.includes(hit.bbs_num)) {
          bbsNums.push(hit.bbs_num);
        }
      }
      if (bbsNums.length === 0 && candidateMrIds.length > 0) {
        const resolved = await resolveUnknownMrViaCodeup({
          anchors: { ...verdict.anchors, repo_mentions: [repo] },
          config,
          taskIndex,
        });
        if (resolved?.bbs_num) {
          bbsNums.push(resolved.bbs_num);
        }
      }
    }
    const [preState, convRes, routingCtx] = await Promise.all([
      loadState(statePath),
      listProjectConversations(""),
      loadConversationRoutingContext(config, null, statePath),
    ]);
    routingCtx.state = preState;
    const convs = convRes.available ? convRes.conversations : [];

    for (const bbsNum of bbsNums || []) {
      const taskId = `BBS-${bbsNum}`;
      const entry = taskIndex.byBbsNum.get(bbsNum) || null;
      const convMatch = pickConversationWithRoutingContext(bbsNum, convs, routingCtx, {
        workspaceDir: entry?.workspace_dir || "",
      });
      const isOurs = Boolean(entry || (author && author === config.self.name) || convMatch?.conversation?.id);
      if (!isOurs) continue;

      const uniqueRefs = (entry?.mr_refs || []).filter(
        (r, i, arr) => r.repo && r.id && arr.findIndex((x) => x.repo === r.repo && x.id === r.id) === i
      );
      const entryRepos = [...new Set(uniqueRefs.map((r) => r.repo))];
      const requiredRepos = resolveRequiredRepos({
        declaredEnds: verdict.codeup.declared_ends || [],
        entryRepos,
        appRepoMap: config?.codeup?.app_repo_map || {},
        fallbackRepo: repo,
      });

      const snapshot = await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        const prevRec = s.release_tracking[taskId];
        const isNewCycleAfterComplete = prevRec?.status === "completed";
        const seedPrev = !prevRec ? entryRepos : (prevRec?.required_repos || []);
        const mergedReq = mergeRequiredRepos({
          prevRequired: seedPrev,
          prevStatus: prevRec?.status || "",
          nextRequired: requiredRepos,
        });
        const rec = (!prevRec || isNewCycleAfterComplete)
          ? {
              task_id: taskId,
              required_repos: mergedReq,
              merged_repos: {},
              deployed_apps: {},
              deployed_repos: {},
              status: "pending",
              updated_at: ts,
            }
          : prevRec;
        if (mergedReq.length > 0) rec.required_repos = mergedReq;
        if (repo) rec.merged_repos[repo] = ts;
        if (merger) rec.last_merger = merger;
        rec.updated_at = ts;
        s.release_tracking[taskId] = rec;
        await saveStateAtomic(s, statePath);
        return { ...rec, merged_repos: { ...rec.merged_repos } };
      });

      // Verify any remaining required repos via read-only sg pr view (outside lock)
      const newlyMerged = {};
      for (const reqRepo of snapshot.required_repos || []) {
        if (snapshot.merged_repos[reqRepo]) continue;
        const refs = uniqueRefs.filter((r) => r.repo === reqRepo);
        if (refs.length === 0) continue;
        let repoAllMerged = true;
        for (const r of refs) {
          const ok = await checkPrMergedInCodeup(reqRepo, r.id, config, entry?.workspace_dir || "");
          if (!ok) {
            repoAllMerged = false;
            break;
          }
        }
        if (repoAllMerged) newlyMerged[reqRepo] = nowIso();
      }

      const finalMergedRepos = { ...snapshot.merged_repos, ...newlyMerged };
      const allMerged =
        (snapshot.required_repos || []).length > 0
          ? snapshot.required_repos.every((r) => Boolean(finalMergedRepos[r]))
          : true;

      let titleResult = null;
      if (allMerged) {
        titleResult = await updateConversationTitleZeroToken(bbsNum, config, {
          stage: "merged",
          cachedConv: convMatch?.needs_verify ? null : convMatch?.conversation || null,
          statePath,
        });
      }

      await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        const rec = s.release_tracking[taskId];
        if (rec) {
          Object.assign(rec.merged_repos, newlyMerged);
          rec.status = allMerged ? (rec.status === "deployed" ? "deployed" : "merged") : "partially_merged";
          rec.updated_at = nowIso();
        }
        if (allMerged && s.watched_tasks[taskId]) {
          s.watched_tasks[taskId].status = "merged";
          s.watched_tasks[taskId].updated_at = nowIso();
        }
        s.stats.codeup_merged_handled += 1;
        await saveStateAtomic(s, statePath);
      });

      logInfo("Handled Codeup mr_merged (0-Token)", {
        taskId,
        repo,
        allMerged,
        mergedRepos: Object.keys(finalMergedRepos),
        requiredRepos: snapshot.required_repos,
        titleUpdated: Boolean(titleResult?.updated),
        nextTitle: titleResult?.nextTitle || null,
      });

      const { manualRepos: mergedManualRepos } = partitionDeployTargets(
        snapshot.required_repos,
        config?.codeup?.manual_release_repos
      );
      const releaseReadyOnMerge = isReleaseReadyForPostDeploy({
        requiredRepos: snapshot.required_repos,
        mergedRepos: finalMergedRepos,
        deployedRepos: snapshot.deployed_repos || {},
        deployedApps: snapshot.deployed_apps || {},
        declaredEnds,
        manualReleaseRepos: config?.codeup?.manual_release_repos,
      });
      if (
        allMerged &&
        mergedManualRepos.length > 0 &&
        releaseReadyOnMerge &&
        config?.post_deploy?.enabled &&
        config?.post_deploy?.mode === "verify_and_prepare"
      ) {
        await updateConversationTitleZeroToken(bbsNum, config, {
          stage: "deployed",
          cachedConv: convMatch?.needs_verify ? null : convMatch?.conversation || null,
          statePath,
        });
        const lastTrigMs = Date.parse(snapshot.post_deploy_triggered_at || "");
        const recentlyTriggered = !Number.isNaN(lastTrigMs) && Date.now() - lastTrigMs < 30 * 60 * 1000;
        if (!recentlyTriggered) {
          const wsForBroadcast = entry?.workspace_dir || config.workspace_dir;
          const prepareRes = await runBroadcastPrepare(bbsNum, { ...config, workspace_dir: wsForBroadcast });
          const prodTestShops = await loadProdTestShops(config);
          await enqueueOrDispatchPostDeploy({
            dispatchPayload: {
              task_id: taskId,
              intent: "post_deploy_verify",
              reviewer_name: "Codeup",
              reviewer_open_id: msg.sender_open_id,
              conversation_id: msg.conversation_id,
              chat_type: msg.chat_type,
              deployed_apps: Object.keys(snapshot.deployed_apps || {}),
              deployed_repos: Object.keys(snapshot.deployed_repos || {}),
              manual_release_repos: mergedManualRepos,
              prepare_result: prepareRes,
              prod_test_shops: prodTestShops,
              messages: msg.message_id ? [msg] : [],
            },
            settleDelayMs: 0,
            config,
            statePath,
            taskIndex,
          }).catch((err) => {
            logErr("Manual/mixed release post-deploy dispatch failed", { taskId, error: err?.message });
          });
        }
      }
    }
    if (msg?.message_id) {
      await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        s.processed_message_ids[msg.message_id] = nowIso();
        await saveStateAtomic(s, statePath);
      });
    }
    return;
  }

  if (intent === "mr_deployed") {
    const { app_name: appName, repo, items } = verdict.codeup;
    const [preState, convRes, routingCtx] = await Promise.all([
      loadState(statePath),
      listProjectConversations(""),
      loadConversationRoutingContext(config, null, statePath),
    ]);
    routingCtx.state = preState;
    const convs = convRes.available ? convRes.conversations : [];
    const appRepoMap = config?.codeup?.app_repo_map || {};

    for (const item of items || []) {
      const { bbs_num: bbsNum, task_id: taskId, declared_ends: declaredEnds } = item;
      const entry = taskIndex.byBbsNum.get(bbsNum) || null;
      const hasTracking = Boolean(preState.release_tracking?.[taskId]);
      const convMatch = pickConversationWithRoutingContext(bbsNum, convs, routingCtx, {
        workspaceDir: entry?.workspace_dir || "",
      });
      if (!entry && !hasTracking && !convMatch?.conversation?.id) continue;

      const entryRepos = [
        ...new Set((entry?.mr_refs || []).map((r) => r.repo).filter(Boolean)),
      ];
      const requiredRepos = resolveRequiredRepos({
        declaredEnds,
        entryRepos,
        appRepoMap,
        fallbackRepo: repo,
      });

      const updatedRec = await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        const prevRec = s.release_tracking[taskId];
        const isNewCycleAfterComplete = prevRec?.status === "completed";
        const seedPrev = !prevRec ? entryRepos : (prevRec?.required_repos || []);
        const mergedReq = mergeRequiredRepos({
          prevRequired: seedPrev,
          prevStatus: prevRec?.status || "",
          nextRequired: requiredRepos,
        });
        const rec = (!prevRec || isNewCycleAfterComplete)
          ? {
              task_id: taskId,
              required_repos: mergedReq,
              merged_repos: {},
              deployed_apps: {},
              deployed_repos: {},
              status: "pending",
              updated_at: ts,
            }
          : prevRec;
        if (mergedReq.length > 0) rec.required_repos = mergedReq;
        if (appName) rec.deployed_apps[appName] = ts;
        if (repo) rec.deployed_repos[repo] = ts;
        rec.updated_at = ts;
        s.release_tracking[taskId] = rec;
        await saveStateAtomic(s, statePath);
        return {
          requiredRepos: [...(rec.required_repos || [])],
          mergedRepos: { ...(rec.merged_repos || {}) },
          deployedApps: { ...(rec.deployed_apps || {}) },
          deployedRepos: { ...(rec.deployed_repos || {}) },
        };
      });

      const { manualRepos } = partitionDeployTargets(
        updatedRec.requiredRepos,
        config?.codeup?.manual_release_repos
      );
      const allDeployed = isReleaseReadyForPostDeploy({
        requiredRepos: updatedRec.requiredRepos,
        mergedRepos: updatedRec.mergedRepos,
        deployedRepos: updatedRec.deployedRepos,
        deployedApps: updatedRec.deployedApps,
        declaredEnds,
        manualReleaseRepos: config?.codeup?.manual_release_repos,
      });

      let titleResult = null;
      if (allDeployed) {
        titleResult = await updateConversationTitleZeroToken(bbsNum, config, {
          stage: "deployed",
          cachedConv: convMatch?.needs_verify ? null : convMatch?.conversation || null,
          statePath,
        });
      }

      const postDeployMeta = await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        const rec = s.release_tracking[taskId];
        const deployedAppsList = rec ? Object.keys(rec.deployed_apps || {}) : [];
        const deployedReposList = rec ? Object.keys(rec.deployed_repos || {}) : [];
        const appsKey = [...deployedAppsList].sort().join(",");
        const lastTriggeredMs = Date.parse(rec?.post_deploy_triggered_at || "");
        const recentlyTriggered =
          !Number.isNaN(lastTriggeredMs) &&
          Date.now() - lastTriggeredMs < 30 * 60 * 1000 &&
          rec?.post_deploy_apps_key === appsKey;

        if (rec) {
          rec.status = allDeployed ? "deployed" : "partially_deployed";
          rec.updated_at = nowIso();
        }
        if (allDeployed && s.watched_tasks[taskId]) {
          s.watched_tasks[taskId].status = "deployed";
          s.watched_tasks[taskId].updated_at = nowIso();
        }
        s.stats.codeup_deployed_handled += 1;
        await saveStateAtomic(s, statePath);
        return {
          deployedApps: deployedAppsList,
          deployedRepos: deployedReposList,
          recentlyTriggered,
        };
      });

      logInfo("Handled Codeup mr_deployed (0-Token)", {
        taskId,
        appName,
        repo,
        allDeployed,
        deployedRepos: postDeployMeta.deployedRepos,
        requiredRepos: updatedRec.requiredRepos,
        titleUpdated: Boolean(titleResult?.updated),
        nextTitle: titleResult?.nextTitle || null,
      });

      const unmappedEnds = updatedRec.requiredRepos.filter((r) => r.startsWith("unmapped:"));
      if (unmappedEnds.length > 0) {
        logWarn("Codeup mr_deployed encountered unmapped app end(s); blocking auto post_deploy until mapped", {
          taskId,
          unmappedEnds,
        });
      }

      // Post-deploy auto-prepare + optional auto-acceptance trigger
      if (
        allDeployed &&
        !postDeployMeta.recentlyTriggered &&
        config?.post_deploy?.enabled &&
        config?.post_deploy?.mode !== "off"
      ) {
        const wsForBroadcast = entry?.workspace_dir || config.workspace_dir;
        const prepareRes = await runBroadcastPrepare(bbsNum, { ...config, workspace_dir: wsForBroadcast });
        logInfo("Post-deploy broadcast prepare finished", {
          taskId,
          ok: prepareRes.ok,
          stage: prepareRes.stage,
          planPath: prepareRes.planPath || null,
        });

        if (
          prepareRes.stage === "already_online" &&
          config?.post_deploy?.auto_mark_done_if_already_online !== false
        ) {
          const doneTitle = await updateConversationTitleZeroToken(bbsNum, config, {
            stage: "done",
            cachedConv: convMatch?.needs_verify ? null : convMatch?.conversation || null,
            statePath,
          });
          await withStateLock(statePath, async () => {
            const s = await loadState(statePath);
            if (s.release_tracking[taskId]) {
              s.release_tracking[taskId].status = "completed";
              s.release_tracking[taskId].updated_at = nowIso();
            }
            if (s.watched_tasks[taskId]) {
              s.watched_tasks[taskId].status = "passed";
              s.watched_tasks[taskId].updated_at = nowIso();
            }
            s.stats.post_deploy_already_online += 1;
            await saveStateAtomic(s, statePath);
          });
          logInfo("Post-deploy task already online; marked done (0-Token)", {
            taskId,
            nextTitle: doneTitle?.nextTitle || null,
          });
        } else if (config?.post_deploy?.mode === "verify_and_prepare") {
          const settleDelayMs = Number(config?.post_deploy?.settle_delay_ms || 0);
          const prodTestShops = await loadProdTestShops(config);
          await enqueueOrDispatchPostDeploy({
            dispatchPayload: {
              task_id: taskId,
              intent: "post_deploy_verify",
              reviewer_name: "Codeup",
              reviewer_open_id: msg.sender_open_id,
              conversation_id: msg.conversation_id,
              chat_type: msg.chat_type,
              deployed_apps: postDeployMeta.deployedApps,
              deployed_repos: postDeployMeta.deployedRepos,
              manual_release_repos: manualRepos,
              prepare_result: prepareRes,
              prod_test_shops: prodTestShops,
              messages: msg.message_id ? [msg] : [],
            },
            settleDelayMs,
            config,
            statePath,
            taskIndex,
          }).catch((err) => {
            logErr("Post-deploy dispatch failed", { taskId, error: err?.message });
          });
        }
      }
    }

    if (msg.message_id) {
      await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        s.processed_message_ids[msg.message_id] = nowIso();
        await saveStateAtomic(s, statePath);
      });
    }
  }
}

async function cmdDaemon(args) {
  const config = await loadConfig(args.configPath);
  if (!config.enabled) {
    logInfo("review-watcher is disabled in config.json; idling cleanly");
    return { ok: true, status: "disabled" };
  }

  const startedAt = nowIso();
  let shuttingDown = false;
  let streamReady = false;
  let everReady = false;
  let lastHeartbeatMs = Date.now();
  const childProcs = new Set();

  await withStateLock(args.statePath, async () => {
    const s = await loadState(args.statePath);
    s.stats.started_at = startedAt;
    await saveStateAtomic(s, args.statePath);
  });

  const handleEvent = async (rawEvent) => {
    const msg = flattenMessage(rawEvent);
    if (!msg.message_id && !msg.combined_text) return;

    const state = await loadState(args.statePath);
    if (msg.message_id && state.processed_message_ids[msg.message_id]) {
      return;
    }

    const taskIndex = await buildTaskIndex(getWorkspaceDirs(config));
    let verdict = classifyMessage({ msg, config, taskIndex, state });

    if (verdict.action === "unmatched_review" && verdict.reason === "unknown_task_anchor") {
      const codeupTarget = await resolveUnknownMrViaCodeup({
        anchors: verdict.anchors,
        config,
        taskIndex,
      });
      if (codeupTarget) {
        logInfo("Resolved unknown MR via Codeup sg pr view", {
          taskId: codeupTarget.task_id,
          source: codeupTarget.match_source,
        });
        verdict = {
          ...verdict,
          action: "trigger",
          reason: codeupTarget.match_source,
          target: codeupTarget,
        };
      }
    }

    await withStateLock(args.statePath, async () => {
      const s = await loadState(args.statePath);
      s.stats.events_received += 1;
      s.stats.last_event_at = nowIso();
      if (verdict.action === "ignore") s.stats.events_ignored += 1;
      await saveStateAtomic(s, args.statePath);
    });

    if (verdict.action === "ignore") return;

    if (verdict.action === "codeup_event") {
      await handleCodeupEvent({ msg, verdict, config, statePath: args.statePath, taskIndex });
      return;
    }

    const bucketKey =
      verdict.action === "trigger"
        ? `${msg.conversation_id}::${verdict.target.task_id}`
        : `${msg.conversation_id}::unmatched:${msg.sender_open_id || msg.sender}`;

    aggregator.add(bucketKey, { msg, verdict });
  };

  const aggregator = new BurstAggregator({
    debounceMs: config.debounce_ms,
    maxWaitMs: config.max_wait_ms,
    onFlush: (key, items) => {
      (async () => {
        try {
          const first = items[0];
          if (first.verdict.action === "unmatched_review") {
            await handleUnmatchedReview(items, { config, statePath: args.statePath });
            return;
          }
          // If any message in the burst is review_feedback, treat whole burst as feedback (conservative)
          const hasFeedback = items.some((it) => it.verdict.intent === "review_feedback");
          const intent = hasFeedback ? "review_feedback" : "review_passed";
          const taskIndex = await buildTaskIndex(getWorkspaceDirs(config));
          await executeDispatchItem(
            {
              task_id: first.verdict.target.task_id,
              intent,
              reviewer_name: first.msg.sender,
              reviewer_open_id: first.msg.sender_open_id,
              conversation_id: first.msg.conversation_id,
              chat_type: first.msg.chat_type,
              extra_mr_ref: first.verdict.target.extra_mr_ref || null,
              messages: items.map((it) => it.msg),
            },
            { config, statePath: args.statePath, taskIndex }
          );
        } catch (err) {
          logErr("Flush dispatch failed", { key, error: err?.message });
        }
      })();
    },
  });

  const drainPendingQueue = async () => {
    const preState = await loadState(args.statePath);
    if (!preState.pending_queue || preState.pending_queue.length === 0) return;

    const nowMs = Date.now();
    const hasDueCandidate = preState.pending_queue.some(
      (q) => !q?.not_before_ms || nowMs >= Number(q.not_before_ms)
    );
    if (!hasDueCandidate) return;

    const [toPrune, convRes, routingCtx] = await Promise.all([
      computePrunedTriggerIds(preState.active_triggers),
      listProjectConversations(""),
      loadConversationRoutingContext(config, preState, args.statePath),
    ]);
    const convs = convRes.available ? convRes.conversations : null;

    const poppedItem = await withStateLock(args.statePath, async () => {
      const s = await loadState(args.statePath);
      let changed = false;
      for (const id of toPrune) {
        if (id in s.active_triggers) {
          delete s.active_triggers[id];
          changed = true;
        }
      }
      if (s.pending_queue.length === 0) {
        if (changed) await saveStateAtomic(s, args.statePath);
        return null;
      }
      const activeCount = Object.keys(s.active_triggers || {}).length;
      if (activeCount < Number(config.max_concurrent || 2)) {
        const curMs = Date.now();
        const idx = s.pending_queue.findIndex((q) => {
          if (!q) return false;
          if (q.not_before_ms && curMs < Number(q.not_before_ms)) return false;
          if (q.task_id && s.active_triggers[q.task_id]) return false;
          if (convs && q.task_id) {
            const bbsNum = normalizeBbsNum(q.task_id);
            const matched = bbsNum
              ? pickConversationWithRoutingContext(bbsNum, convs, { ...routingCtx, state: s })?.conversation
              : null;
            if (matched?.state?.runState === "RUN_STATE_RUNNING") return false;
          }
          return true;
        });
        if (idx >= 0) {
          const [next] = s.pending_queue.splice(idx, 1);
          await saveStateAtomic(s, args.statePath);
          return next;
        }
      }
      if (changed) await saveStateAtomic(s, args.statePath);
      return null;
    });

    if (poppedItem) {
      const taskIndex = await buildTaskIndex(getWorkspaceDirs(config));
      executeDispatchItem(poppedItem, { config, statePath: args.statePath, taskIndex }).catch((err) => {
        logErr("Failed draining queue item (requeued if retries remain)", { taskId: poppedItem?.task_id, error: err?.message });
      });
    }
  };

  const spawnDwsStream = (label, eventArgs) => {
    let failures = 0;

    const startOne = () => {
      if (shuttingDown) return;
      const connectedAt = Date.now();
      let readySeen = false;
      let stderrBuf = "";
      let stdoutBuf = "";

      logInfo(`Starting dws stream [${label}]`, { args: eventArgs });
      const proc = spawn(config.bins.dws, eventArgs, {
        env: buildExecEnv(config),
        stdio: ["ignore", "pipe", "pipe"],
      });
      childProcs.add(proc);

      proc.stdout.setEncoding("utf-8");
      proc.stdout.on("data", (chunk) => {
        stdoutBuf += chunk;
        const lines = stdoutBuf.split(/\r?\n/);
        stdoutBuf = lines.pop() || "";
        for (const line of lines) {
          const trimmed = line.trim();
          if (!trimmed) continue;
          try {
            const ev = JSON.parse(trimmed);
            handleEvent(ev).catch((err) => logWarn("Event handler error", { error: err?.message }));
          } catch (err) {
            logWarn("Invalid NDJSON line ignored", { line: trimmed.slice(0, 120), error: err?.message });
          }
        }
      });

      proc.stderr.setEncoding("utf-8");
      proc.stderr.on("data", (chunk) => {
        stderrBuf += chunk;
        if (stderrBuf.length > 16_384) stderrBuf = stderrBuf.slice(-16_384);
        for (const line of chunk.split(/\r?\n/)) {
          if (!line.trim()) continue;
          if (/\[event\]\s+ready\b/.test(line)) {
            readySeen = true;
            streamReady = true;
            const isReconnect = everReady;
            everReady = true;
            logInfo(`Stream ready [${label}]`, { line: line.trim() });
            runCatchup({
              config,
              statePath: args.statePath,
              reason: isReconnect ? "reconnect" : "startup",
              onEvent: handleEvent,
            }).catch((err) => logWarn("Catch-up error", { error: err?.message }));
          } else {
            logInfo(`[dws:${label}] ${line.trim()}`);
          }
        }
      });

      proc.on("error", (err) => {
        logErr(`Failed to spawn dws [${label}]`, { error: err?.message });
      });

      proc.on("close", (code, signal) => {
        childProcs.delete(proc);
        if (label === "primary") streamReady = false;
        if (shuttingDown) return;

        const uptime = Date.now() - connectedAt;
        if (readySeen && uptime > 60_000) failures = 0;
        else failures += 1;

        const { delayMs, reason } = parseBackoffDelay(stderrBuf, failures);
        logWarn(`dws stream [${label}] exited`, { code, signal, reason, retryInMs: delayMs });
        setTimeout(startOne, delayMs);
      });
    };

    startOne();
  };

  // Start primary personal IM stream (O2O all + @me)
  const primaryKeys = [];
  if (config.listen.direct_all) primaryKeys.push("user_im_message_receive_o2o_all");
  if (config.listen.at_me) primaryKeys.push("user_im_message_receive_at");
  if (primaryKeys.length > 0) {
    spawnDwsStream("primary", ["event", "consume", ...primaryKeys, "--flatten", "-f", "ndjson"]);
  } else {
    logWarn("Neither direct_all nor at_me enabled; only extra_group_ids will be listened");
  }

  for (const gid of config.listen.extra_group_ids || []) {
    if (!gid) continue;
    spawnDwsStream(`group:${gid}`, [
      "event",
      "consume",
      "user_im_message_receive_group",
      "--group",
      String(gid),
      "--flatten",
      "-f",
      "ndjson",
    ]);
  }

  const heartbeatTimer = setInterval(() => {
    const now = Date.now();
    const delta = now - lastHeartbeatMs;
    lastHeartbeatMs = now;
    const lsAvailable = Boolean(process.env.ANTIGRAVITY_LS_ADDRESS && process.env.ANTIGRAVITY_CSRF_TOKEN);
    writeDaemonHeartbeat({ daemonPath: args.daemonPath, streamReady, lsAvailable, startedAt });
    drainPendingQueue().catch((err) => logWarn("Queue drain error", { error: err?.message }));

    if (delta > Number(config.catchup.wake_jump_threshold_ms || 60_000)) {
      logInfo("Detected OS sleep/wake clock jump; running catch-up", { deltaMs: delta });
      runCatchup({ config, statePath: args.statePath, reason: "wake_jump", onEvent: handleEvent }).catch(
        (err) => logWarn("Wake catch-up error", { error: err?.message })
      );
    }
  }, Number(config.heartbeat_ms || 15_000));

  await writeDaemonHeartbeat({
    daemonPath: args.daemonPath,
    streamReady,
    lsAvailable: Boolean(process.env.ANTIGRAVITY_LS_ADDRESS && process.env.ANTIGRAVITY_CSRF_TOKEN),
    startedAt,
  });

  const shutdown = async (sig) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logInfo(`Received ${sig}; shutting down cleanly`);
    clearInterval(heartbeatTimer);
    aggregator.flushAll();
    const waits = [];
    for (const proc of childProcs) {
      waits.push(
        new Promise((resolveWait) => {
          const timer = setTimeout(resolveWait, 5_000);
          proc.once("close", () => {
            clearTimeout(timer);
            resolveWait();
          });
          try {
            proc.kill("SIGTERM");
          } catch {
            clearTimeout(timer);
            resolveWait();
          }
        })
      );
    }
    await Promise.all(waits);
    await unlink(args.daemonPath).catch(() => {});
    process.exit(0);
  };

  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("SIGINT", () => shutdown("SIGINT"));

  // Keep event loop alive until signal
  await new Promise(() => {});
}

// ============================================================================
// CLI Subcommands: register / resolve-task / status / test-route / smoke-env
// ============================================================================

async function resolveCallerAntigravityConvId(taskId, explicitConvId = "", config = {}) {
  const explicit = String(explicitConvId || "").trim();
  if (explicit) return explicit;

  const envId = String(process.env.ANTIGRAVITY_CONVERSATION_ID || "").trim();
  if (!envId) return "";

  const num = normalizeBbsNum(taskId);
  if (!num) return envId;

  try {
    const [got, harnessSessionByHash] = await Promise.all([
      callConversationService("GetConversation", { conversationId: envId }),
      loadHarnessSessionBindings(getWorkspaceDirs(config)).catch(() => new Map()),
    ]);
    if (got?.unavailable) return envId;
    const conv = unwrapConversation(got);
    if (!conv) return "";
    if (conv?.annotations?.archived) return "";

    const harnessHit = lookupHarnessSession(envId, harnessSessionByHash);
    if (harnessHit?.bbs_num) {
      return harnessHit.bbs_num === num ? envId : "";
    }

    const customTitle = String(conv?.annotations?.title || "").trim();
    const summary = String(conv?.state?.summary || "").trim();
    const annTags = (conv?.annotations?.tags || []).map((t) => String(t).trim());
    const metaTags = (conv?.metadata?.tags || []).map((t) => String(t).trim());
    const tagRe = new RegExp(`^bbs:${num}$`, "i");
    const hasAnnTarget = annTags.some((t) => tagRe.test(t));
    const hasAnnNone = annTags.some((t) => /^bbs:none$/i.test(t));
    const hasAnnOther = annTags.some((t) => /^bbs:\d+$/i.test(t) && !tagRe.test(t));
    const hasMetaTarget = metaTags.some((t) => tagRe.test(t));

    const titleNums = extractBbsNumsFromText(customTitle, { allowBareFiveDigit: true });
    const summaryNums = extractBbsNumsFromText(summary, { allowBareFiveDigit: false });
    const titleHasTarget = titleNums.includes(num);
    const titleHasOther = titleNums.some((n) => n !== num);

    if (hasAnnNone || hasAnnOther || (titleHasOther && !titleHasTarget)) return "";
    if (titleHasTarget || hasAnnTarget) return envId;
    if (!customTitle && (hasMetaTarget || summaryNums.includes(num))) return envId;
    // Unrelated admin/troubleshooting conversation (customTitle set without <num>) -> do not hijack binding
    return "";
  } catch {
    return envId;
  }
}

export async function cmdRegister(args) {
  const taskId = normalizeTaskId(args.task);
  if (!taskId) throw new Error("--task is required");
  const config = await loadConfig(args.configPath).catch(() => ({}));
  const callerAgConvId = await resolveCallerAntigravityConvId(
    taskId,
    args.antigravityConvId,
    config
  );
  const mrRefs = String(args.mr || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
    .map((tok) => {
      const idx = tok.lastIndexOf(":");
      if (idx > 0) return { repo: tok.slice(0, idx), id: tok.slice(idx + 1).replace(/^[#!]/, "") };
      return { repo: "", id: tok.replace(/^[#!]/, "") };
    });

  return withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    const prev = state.watched_tasks[taskId] || {};
    const mergedMr = [...(prev.mr_refs || []), ...mrRefs].filter(
      (r, idx, arr) => r.id && arr.findIndex((x) => x.repo === r.repo && x.id === r.id) === idx
    );
    const ts = nowIso();
    const lastMsgId = args.lastMsgId || prev.last_message_id || "";
    if (lastMsgId) {
      state.processed_message_ids[lastMsgId] = ts;
    }
    const reviewerName = args.reviewer || prev.reviewer_name || "";
    const resolvedIdentity = resolveReviewerIdentity(reviewerName, config, state);
    const reviewerOpenId = args.reviewerOpenId || prev.reviewer_open_id || resolvedIdentity.reviewer_open_id || "";
    const convId = args.convId || prev.dingtalk_conversation_id || resolvedIdentity.dingtalk_conversation_id || "";
    const agConvId = callerAgConvId || prev.antigravity_conversation_id || "";
    state.watched_tasks[taskId] = {
      task_id: taskId,
      mr_refs: mergedMr,
      reviewer_name: reviewerName,
      reviewer_open_id: reviewerOpenId,
      dingtalk_conversation_id: convId,
      chat_type: args.chatType || prev.chat_type || "direct",
      last_message_id: lastMsgId,
      auto_fix_round: args.round !== null ? Number(args.round) : Number(prev.auto_fix_round || 0),
      antigravity_conversation_id: agConvId,
      registered_conv_at: callerAgConvId ? ts : (prev.registered_conv_at || ""),
      status: "waiting_review",
      updated_at: ts,
    };
    if (agConvId && state.release_tracking[taskId]) {
      state.release_tracking[taskId].antigravity_conversation_id = agConvId;
    }
    await saveStateAtomic(state, args.statePath);
    return { ok: true, task: state.watched_tasks[taskId] };
  });
}

async function cmdResolveTask(args) {
  const taskId = normalizeTaskId(args.task);
  const status = String(args.status || "").trim();
  const allowed = new Set(["passed", "merged", "circuit_broken", "awaiting_user", "waiting_review"]);
  if (!taskId) throw new Error("--task is required");
  if (!allowed.has(status)) throw new Error(`--status must be one of: ${[...allowed].join(", ")}`);
  const config = await loadConfig(args.configPath).catch(() => ({}));
  const callerAgConvId = await resolveCallerAntigravityConvId(
    taskId,
    args.antigravityConvId,
    config
  );

  return withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    const ts = nowIso();
    const prev = state.watched_tasks[taskId] || { task_id: taskId, mr_refs: [], auto_fix_round: 0 };
    prev.status = status;
    prev.updated_at = ts;
    if (callerAgConvId) {
      prev.antigravity_conversation_id = callerAgConvId;
      prev.registered_conv_at = ts;
      if (state.release_tracking[taskId]) {
        state.release_tracking[taskId].antigravity_conversation_id = callerAgConvId;
      }
    }
    state.watched_tasks[taskId] = prev;
    delete state.active_triggers[taskId];
    await saveStateAtomic(state, args.statePath);
    return { ok: true, task: prev };
  });
}

export async function cmdCompleteBroadcast(args) {
  const taskId = normalizeTaskId(args.task);
  if (!taskId) throw new Error("--task is required");

  return withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    const ts = nowIso();
    const prevRel = state.release_tracking[taskId] || {
      task_id: taskId,
      required_repos: [],
      merged_repos: {},
      deployed_apps: {},
      deployed_repos: {},
    };
    prevRel.status = "completed";
    prevRel.broadcasted_at = ts;
    prevRel.updated_at = ts;
    state.release_tracking[taskId] = prevRel;

    if (state.watched_tasks[taskId]) {
      state.watched_tasks[taskId].status = "passed";
      state.watched_tasks[taskId].updated_at = ts;
    }
    const hadActiveTrigger = Boolean(state.active_triggers[taskId]);
    delete state.active_triggers[taskId];

    const beforeQueueLen = (state.pending_queue || []).length;
    state.pending_queue = (state.pending_queue || []).filter((q) => q.task_id !== taskId);
    const removedFromQueue = beforeQueueLen - state.pending_queue.length;

    await saveStateAtomic(state, args.statePath);
    return {
      ok: true,
      task_id: taskId,
      status: "completed",
      broadcasted_at: ts,
      cleared_active_trigger: hadActiveTrigger,
      removed_from_queue: removedFromQueue,
    };
  });
}

function isPidAlive(pid) {
  const n = Number(pid);
  if (!Number.isInteger(n) || n <= 0) return false;
  try {
    process.kill(n, 0);
    return true;
  } catch {
    return false;
  }
}

async function cmdStatus(args) {
  const state = await loadState(args.statePath);
  const sidecarInfo = await querySidecarStatus(SIDECAR_ID);
  let daemonMeta = null;
  try {
    daemonMeta = JSON.parse(await readFile(args.daemonPath, "utf-8"));
  } catch {}
  const daemonAlive = Boolean(daemonMeta?.pid && isPidAlive(daemonMeta.pid));
  const sidecarRunning = sidecarInfo.sidecar?.status === "SIDECAR_STATUS_RUNNING";

  return {
    ok: true,
    watcher_running: sidecarRunning || daemonAlive,
    sidecar_status: sidecarInfo.sidecar?.status || (sidecarInfo.available ? "NOT_FOUND" : "LS_UNAVAILABLE"),
    sidecar_enabled: Boolean(sidecarInfo.sidecar?.userConfig?.enabled),
    daemon_alive: daemonAlive,
    daemon_meta: daemonMeta,
    watched_tasks: state.watched_tasks,
    release_tracking: state.release_tracking,
    active_triggers: state.active_triggers,
    pending_queue_count: state.pending_queue.length,
    pending_queue: state.pending_queue,
    stats: state.stats,
  };
}

async function cmdTestRoute(args) {
  const config = await loadConfig(args.configPath);
  const state = await loadState(args.statePath);
  const taskIndex = await buildTaskIndex(getWorkspaceDirs(config), { useCache: false });

  const syntheticEvent = {
    type: args.chatType === "group" ? "user_im_message_receive_group" : "user_im_message_receive_o2o_all",
    message_id: `dry_${Date.now()}`,
    conversation_id: args.convId || "cid_test",
    sender: args.sender || "测试审查人",
    sender_open_dingtalk_id: args.senderOpenId || "open_test",
    content: args.text || "",
    create_time: nowIso(),
    chat_type: args.chatType || "direct",
  };
  const msg = flattenMessage(syntheticEvent);
  let verdict = classifyMessage({ msg, config, taskIndex, state });

  if (verdict.action === "unmatched_review" && verdict.reason === "unknown_task_anchor") {
    const codeupTarget = await resolveUnknownMrViaCodeup({
      anchors: verdict.anchors,
      config,
      taskIndex,
    });
    if (codeupTarget) {
      verdict = {
        ...verdict,
        action: "trigger",
        reason: codeupTarget.match_source,
        target: codeupTarget,
      };
    }
  }

  let conversationMatch = null;
  let guard = null;
  let previewTitle = null;
  if (verdict.action === "trigger") {
    const live = await resolveLiveConversation(verdict.target.bbs_num, config, state, args.statePath);
    conversationMatch = live.available
      ? live.match
        ? { id: live.match.conversation.id, source: live.match.source, title: live.match.conversation?.annotations?.title || "" }
        : { id: null, source: config.dispatch.fallback_create_conversation ? "fallback_create" : "self_dm_no_conv" }
      : { available: false, reason: live.reason };
    guard = evaluateDispatchGuard({
      taskId: verdict.target.task_id,
      intent: verdict.intent,
      state,
      config,
      targetConvRunState: String(live.match?.conversation?.state?.runState || ""),
    });
  } else if (verdict.action === "codeup_event") {
    const firstNum = verdict.codeup?.bbs_nums?.[0] || verdict.codeup?.items?.[0]?.bbs_num || "";
    if (firstNum) {
      const live = await resolveLiveConversation(firstNum, config, state, args.statePath);
      if (live.available && live.match?.conversation) {
        const cur = live.match.conversation.annotations?.title || live.match.conversation.state?.summary || "";
        conversationMatch = { id: live.match.conversation.id, source: live.match.source, title: cur };
        previewTitle = formatReleaseTitle(cur, {
          stage: verdict.intent === "mr_merged" ? "merged" : "deployed",
          mergedSuffix: config?.codeup?.merged_suffix ?? "（已合并）",
        });
      }
    }
  }

  let prodTestShopsCount = null;
  let postDeployMode = null;
  if (verdict.action === "codeup_event" && verdict.intent === "mr_deployed") {
    postDeployMode = config?.post_deploy?.enabled ? config.post_deploy.mode : "off";
    const pts = await loadProdTestShops(config);
    prodTestShopsCount = Array.isArray(pts?.shops) ? pts.shops.length : 0;
  }

  return {
    ok: true,
    dry_run: true,
    action: verdict.action,
    intent: verdict.intent || null,
    reason: verdict.reason,
    target_task: verdict.target
      ? {
          task_id: verdict.target.task_id,
          match_source: verdict.target.match_source,
          confidence: verdict.target.confidence,
          mr_refs: verdict.target.entry?.mr_refs || verdict.target.watched?.mr_refs || [],
        }
      : null,
    codeup: verdict.codeup || null,
    preview_title: previewTitle,
    post_deploy_mode: postDeployMode,
    prod_test_shops_count: prodTestShopsCount,
    conversation_match: conversationMatch,
    guard,
    anchors: verdict.anchors,
    review_hits: verdict.review_hits || [],
    pass_hits: verdict.pass_hits || [],
    reject_pass_hits: verdict.reject_pass_hits || [],
  };
}

async function cmdSmokeEnv(args) {
  const config = await loadConfig(args.configPath);
  const taskIndex = await buildTaskIndex(getWorkspaceDirs(config), { useCache: false });
  const convRes = await listProjectConversations("");
  const dwsOk = await fileExists(config.bins.dws);
  const agentapiOk = await fileExists(config.bins.agentapi);

  let dwsVersion = "";
  if (dwsOk) {
    try {
      const { stdout } = await runCommandSafe(config.bins.dws, ["--version"], {
        env: buildExecEnv(config),
        timeoutMs: 10_000,
      });
      dwsVersion = stdout.split(/\r?\n/)[0] || "";
    } catch (err) {
      dwsVersion = `error: ${err?.message}`;
    }
  }

  return {
    ok: Boolean(dwsOk && agentapiOk && taskIndex.entries.length > 0 && convRes.available),
    node_version: process.version,
    dws_ok: dwsOk,
    dws_bin: config.bins.dws,
    dws_version: dwsVersion,
    agentapi_ok: agentapiOk,
    agentapi_bin: config.bins.agentapi,
    ls_address_set: Boolean(process.env.ANTIGRAVITY_LS_ADDRESS),
    csrf_token_set: Boolean(process.env.ANTIGRAVITY_CSRF_TOKEN),
    conversation_api_available: convRes.available,
    conversation_count: convRes.conversations.length,
    task_count: taskIndex.entries.length,
    mr_indexed_count: taskIndex.byRepoMr.size,
    known_repo_count: taskIndex.knownRepos.size,
  };
}

function parseCliArgs(argv) {
  const args = {
    cmd: argv[0] || "status",
    configPath: DEFAULT_CONFIG_PATH,
    statePath: DEFAULT_STATE_PATH,
    daemonPath: DEFAULT_DAEMON_PATH,
    task: "",
    mr: "",
    reviewer: "",
    reviewerOpenId: "",
    convId: "",
    antigravityConvId: "",
    chatType: "",
    lastMsgId: "",
    round: null,
    status: "",
    text: "",
    sender: "",
    senderOpenId: "",
    dryRun: false,
    help: false,
  };
  if (args.cmd === "-h" || args.cmd === "--help") {
    args.help = true;
    return args;
  }
  for (let i = 1; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === "--dry-run") args.dryRun = true;
    else if (a === "-h" || a === "--help") args.help = true;
    else if (a === "--config") args.configPath = argv[++i];
    else if (a === "--state") args.statePath = argv[++i];
    else if (a === "--task") args.task = argv[++i];
    else if (a === "--mr") args.mr = argv[++i];
    else if (a === "--reviewer") args.reviewer = argv[++i];
    else if (a === "--reviewer-open-id") args.reviewerOpenId = argv[++i];
    else if (a === "--conv-id") args.convId = argv[++i];
    else if (a === "--antigravity-conv-id") args.antigravityConvId = argv[++i];
    else if (a === "--chat-type") args.chatType = argv[++i];
    else if (a === "--last-msg-id") args.lastMsgId = argv[++i];
    else if (a === "--round") args.round = Number(argv[++i]);
    else if (a === "--status") args.status = argv[++i];
    else if (a === "--text") args.text = argv[++i];
    else if (a === "--sender") args.sender = argv[++i];
    else if (a === "--sender-open-id") args.senderOpenId = argv[++i];
    else throw new Error(`Unknown argument: ${a}`);
  }
  return args;
}

async function main() {
  const args = parseCliArgs(process.argv.slice(2));
  if (args.help) {
    process.stdout.write(
      [
        "DingTalk Code Review Watcher",
        "",
        "Usage:",
        "  watcher.mjs daemon [--config <path>] [--state <path>]",
        "  watcher.mjs status [--state <path>]",
        "  watcher.mjs register --task <BBS-id> [--mr <repo:num,...>] [--reviewer <name>] [--reviewer-open-id <id>] [--conv-id <id>] [--antigravity-conv-id <uuid>] [--chat-type <direct|group>] [--last-msg-id <id>] [--round <N>]",
        "  watcher.mjs resolve-task --task <BBS-id> --status <passed|circuit_broken|awaiting_user|waiting_review> [--antigravity-conv-id <uuid>]",
        "  watcher.mjs complete-broadcast --task <BBS-id>",
        "  watcher.mjs test-route --text <msg> [--sender <name>] [--sender-open-id <id>] [--conv-id <id>] [--chat-type <direct|group>] [--dry-run]",
        "  watcher.mjs smoke-env [--config <path>]",
        "",
      ].join("\n")
    );
    return;
  }

  let result;
  if (args.cmd === "daemon") {
    await cmdDaemon(args);
    return;
  } else if (args.cmd === "register") result = await cmdRegister(args);
  else if (args.cmd === "resolve-task") result = await cmdResolveTask(args);
  else if (args.cmd === "complete-broadcast") result = await cmdCompleteBroadcast(args);
  else if (args.cmd === "status") result = await cmdStatus(args);
  else if (args.cmd === "test-route") result = await cmdTestRoute(args);
  else if (args.cmd === "smoke-env") result = await cmdSmokeEnv(args);
  else throw new Error(`Unknown command: ${args.cmd}`);

  process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
}

const isMain = (() => {
  if (!process.argv[1]) return false;
  try {
    return realpathSync(fileURLToPath(import.meta.url)) === realpathSync(process.argv[1]);
  } catch {
    return fileURLToPath(import.meta.url) === process.argv[1];
  }
})();

if (isMain) {
  main().catch((err) => {
    process.stdout.write(`${JSON.stringify({ ok: false, error: err?.message || String(err) }, null, 2)}\n`);
    process.exitCode = 1;
  });
}
