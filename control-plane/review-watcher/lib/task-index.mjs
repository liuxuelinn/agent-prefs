/**
 * Harness task.yaml parser, workspace resolver & MR indexer for review-watcher.
 */
import { existsSync, readdirSync } from "node:fs";
import { readFile, readdir, stat } from "node:fs/promises";
import { dirname, join } from "node:path";
import {
  logWarn,
  normalizeBbsNum,
  normalizeTaskId,
} from "./state-store.mjs";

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
    reopened_at: "",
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
    if (unquoteYamlScalar(currentArtifact.invalidated).toLowerCase() === "true") {
      currentArtifact = null;
      lastArtKey = "";
      lastArtIndent = 0;
      return;
    }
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
      else if (key === "reopened_at") result.reopened_at = val;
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

