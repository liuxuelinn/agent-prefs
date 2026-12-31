#!/usr/bin/env node

import { existsSync, readdirSync, realpathSync } from "node:fs";
import { access, chmod, mkdir, open, readFile, readdir, readlink, rename, rm, stat, unlink, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { spawn, execFile } from "node:child_process";
import { promisify } from "node:util";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const execFileAsync = promisify(execFile);

const DEFAULT_CONFIG_DIR = join(homedir(), ".config", "bbs-dispatcher");
const DEFAULT_CONFIG_PATH = join(DEFAULT_CONFIG_DIR, "config.json");
const DEFAULT_STATE_PATH = join(DEFAULT_CONFIG_DIR, "state.json");
const ALLOWED_BBS_HOSTS = new Set(["bbs.senguo.cc"]);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function normalizeBbsId(raw) {
  const s = String(raw ?? "").trim();
  const m = s.match(/^(?:BBS-)?(\d+)$/i);
  return m ? m[1] : s;
}

export function extractAssignedAt(item, currentUserId, assignDynamicType = 19) {
  const uid = String(currentUserId ?? "");
  const dynamics = Array.isArray(item?.dynamics_list) ? item.dynamics_list : [];
  let best = "";
  for (const dyn of dynamics) {
    if (Number(dyn?.type) !== Number(assignDynamicType)) continue;
    const label = String(dyn?.demand_label_value ?? "");
    // Format observed on BBS: "<old_uid>\u241f<new_uid>" (or fallback separators)
    const parts = label.split(/[\u241f,|]/);
    const newOwner = parts.length > 0 ? parts[parts.length - 1].trim() : "";
    if (!uid || newOwner === uid) {
      const ts = String(dyn?.create_time ?? "").trim();
      if (ts && (!best || ts > best)) best = ts;
    }
  }
  return best || String(item?.update_time || item?.updateTime || item?.create_time || item?.createTime || "").trim();
}

export function normalizeTask(item, currentUserId, config) {
  const id = normalizeBbsId(item?.id ?? item?.fid);
  const level = Number(item?.level ?? 0);
  const priorityLabels = config?.bbs?.priority_labels || {};
  const priorityLabel = priorityLabels[String(level)] || `L${level}`;
  const assignDynamicType = config?.bbs?.assign_dynamic_type ?? 19;
  const assignedAt = extractAssignedAt(item, currentUserId, assignDynamicType);
  const tags = Array.isArray(item?.tags)
    ? item.tags.map((t) => (typeof t === "string" ? t : String(t?.name ?? ""))).filter(Boolean)
    : [];
  const baseUrl = (config?.bbs?.base_url || "https://bbs.senguo.cc").replace(/\/+$/, "");
  const title = String(item?.title ?? "").trim();
  const shopType = String(item?.shop_type ?? item?.shopType ?? "").trim();
  const workflowStatus = Number(item?.workflow_status ?? item?.workflowStatus ?? 0);
  const demandType = Number(item?.demand_type ?? item?.demandType ?? 0);
  const createTime = String(item?.create_time ?? item?.createTime ?? "").trim();
  const updateTime = String(item?.update_time ?? item?.updateTime ?? "").trim();
  return {
    id,
    task_key: `BBS-${id}`,
    title,
    shop_type: shopType,
    workflow_status: workflowStatus,
    demand_type: demandType,
    level,
    priority_label: priorityLabel,
    assigned_at: assignedAt,
    create_time: createTime,
    update_time: updateTime,
    tags,
    url: `${baseUrl}/feedbackadmin/#/feedbackAdmin/main/myTask?id=${id}`,
  };
}

function compareValues(a, b, field, order) {
  const dir = order === "asc" ? 1 : -1;
  if (field === "level" || field === "id" || field === "workflow_status" || field === "demand_type") {
    const na = Number(a?.[field] ?? 0);
    const nb = Number(b?.[field] ?? 0);
    if (na !== nb) return (na - nb) * dir;
    return 0;
  }
  const sa = String(a?.[field] ?? "");
  const sb = String(b?.[field] ?? "");
  if (sa < sb) return -1 * dir;
  if (sa > sb) return 1 * dir;
  return 0;
}

export function filterAndSortTasks(rawTasks, currentUserId, config) {
  const bbsCfg = config?.bbs || {};
  const shopTypes = new Set((bbsCfg.shop_types || []).map(String));
  const excludeShopTypes = new Set((bbsCfg.exclude_shop_types || []).map(String));
  const statuses = new Set((bbsCfg.workflow_statuses || []).map(Number));
  const demandTypes = new Set((bbsCfg.demand_types || []).map(Number));
  const includeTags = new Set((bbsCfg.include_tags || []).map(String));
  const excludeTags = new Set((bbsCfg.exclude_tags || []).map(String));
  const excludeIds = new Set((bbsCfg.exclude_ids || []).map(normalizeBbsId));

  const seen = new Set();
  const normalized = [];
  for (const raw of rawTasks || []) {
    const task = normalizeTask(raw, currentUserId, config);
    if (!task.id || seen.has(task.id)) continue;
    seen.add(task.id);
    if (shopTypes.size > 0 && !shopTypes.has(task.shop_type)) continue;
    if (excludeShopTypes.size > 0 && excludeShopTypes.has(task.shop_type)) continue;
    if (statuses.size > 0 && !statuses.has(task.workflow_status)) continue;
    if (demandTypes.size > 0 && !demandTypes.has(task.demand_type)) continue;
    if (excludeIds.has(task.id)) continue;
    if (includeTags.size > 0 && !task.tags.some((t) => includeTags.has(t))) continue;
    if (excludeTags.size > 0 && task.tags.some((t) => excludeTags.has(t))) continue;
    normalized.push(task);
  }

  const sortRules =
    Array.isArray(config?.sort) && config.sort.length > 0
      ? config.sort
      : [
          { field: "level", order: "desc" },
          { field: "assigned_at", order: "desc" },
          { field: "id", order: "desc" },
        ];

  normalized.sort((a, b) => {
    for (const rule of sortRules) {
      const cmp = compareValues(a, b, rule.field, rule.order || "desc");
      if (cmp !== 0) return cmp;
    }
    return 0;
  });

  return normalized;
}

export function extractBbsIdFromConversation(conv, dispatcherState = null) {
  const customTitle = String(conv?.annotations?.title || "").trim();
  const summary = String(conv?.state?.summary || "").trim();
  const annTags = (conv?.annotations?.tags || []).map((t) => String(t).trim());
  const metaTags = (conv?.metadata?.tags || []).map((t) => String(t).trim());

  // 1. Explicit BBS number in mutable custom title wins over inherited fork tags
  if (customTitle) {
    const mExplicit =
      customTitle.match(/\bBBS[-_#\s]?(\d{4,7})\b/i) ||
      customTitle.match(/#20\d{6}#(\d{4,7})#/) ||
      customTitle.match(/(?:^|[^\d])(\d{5})(?=$|[^\d])/);
    if (mExplicit) return mExplicit[1];
  }

  // 2. Mutable annotations.tags (supports bbs:none detachment on forked non-BBS sessions)
  if (annTags.some((t) => /^bbs:none$/i.test(t))) return null;
  for (const tag of annTags) {
    const m = tag.match(/^bbs:(\d+)$/i);
    if (m) return m[1];
  }

  // 3. Immutable metadata.tags (guard against diverged forks whose custom title dropped <num>)
  for (const tag of metaTags) {
    const m = tag.match(/^bbs:(\d+)$/i);
    if (m) {
      const metaNum = m[1];
      if (customTitle) {
        const origConvId = dispatcherState?.dispatched?.[metaNum]?.conversation_id;
        if (origConvId && conv?.id && origConvId !== conv.id) {
          return null;
        }
      }
      return metaNum;
    }
  }

  // 4. Prompt-0 summary fallback ONLY when no custom title was set
  if (!customTitle && summary) {
    const m =
      summary.match(/\bBBS[-_#\s]?(\d{4,7})\b/i) ||
      summary.match(/(?:bbs\.senguo\.cc\/api\/s\/d\/|myTask\?id=)(\d{4,7})\b/i);
    if (m) return m[1];
  }
  return null;
}

export function isConversationCompleted(conv, completedPrefixes, useTitleCompletion = false) {
  if (conv?.annotations?.archived) return true;
  if (!useTitleCompletion) return false;
  const title = String(conv?.annotations?.title || "").trim();
  return (completedPrefixes || []).some((prefix) => prefix && title.startsWith(prefix));
}

export function computeSlotPlan({
  candidates,
  harnessTasks,
  conversations,
  state,
  config,
  masterMergeStatus = null,
  localTaskIds = null,
  limitOverride = null,
}) {
  const maxParallel = Number(config?.max_parallel ?? 10);
  const rawMaxRunning = config?.max_running_conversations;
  const maxRunning =
    rawMaxRunning !== undefined && rawMaxRunning !== null && Number.isInteger(Number(rawMaxRunning)) && Number(rawMaxRunning) >= 0
      ? Number(rawMaxRunning)
      : null;
  const slotMode = config?.slot_mode || "active_wip";
  const wipCfg = config?.wip_detection || {};
  const terminalStatuses = new Set((wipCfg.harness_terminal_statuses || ["completed", "cancelled", "archived", "shelved"]).map(String));
  const abandonedStatuses = new Set(["cancelled", "archived", "shelved"]);
  const useTitleCompletion = Boolean(wipCfg.use_title_completion);
  const completedPrefixes = wipCfg.completed_title_prefixes || [];
  const verifyMasterMerge = Boolean(wipCfg.verify_master_merge) && masterMergeStatus && typeof masterMergeStatus === "object";
  const countAllProjectBbs = Boolean(wipCfg.count_all_project_bbs_conversations);
  const requireLocalTaskDir = wipCfg.require_local_task_dir !== false && localTaskIds !== null;

  const dispatchedMap = state?.dispatched || {};
  const ignoredMap = state?.ignored || {};
  const shelvedMap = state?.shelved || {};

  const activeSlots = new Map();
  const allHarnessIds = new Set();
  const completedHarnessIds = new Set();
  const excludedIds = new Map(); // id -> { id, source, status, reason, timestamp }
  const knownLocalIds = new Set(localTaskIds ? [...localTaskIds].map(normalizeBbsId).filter(Boolean) : []);
  const mergedTasks = [];
  const ignoredNoLocalDir = [];

  for (const [id, entry] of Object.entries(ignoredMap)) {
    const norm = normalizeBbsId(id);
    if (norm) {
      excludedIds.set(norm, {
        id: norm,
        source: "state_ignored",
        status: "ignored",
        reason: entry?.reason || "manual_ignore",
        timestamp: entry?.ignored_at || "",
      });
    }
  }
  for (const [id, entry] of Object.entries(shelvedMap)) {
    const norm = normalizeBbsId(id);
    if (norm && !excludedIds.has(norm)) {
      excludedIds.set(norm, {
        id: norm,
        source: "state_shelved",
        status: "shelved",
        reason: entry?.reason || "manual_shelve",
        timestamp: entry?.shelved_at || "",
      });
    }
  }

  for (const ht of harnessTasks || []) {
    const id = normalizeBbsId(ht.task_id);
    if (!id) continue;
    allHarnessIds.add(id);
    knownLocalIds.add(id);

    const statusStr = String(ht.status || "");
    const taskStatusStr = String(ht.task_status || "");

    if (excludedIds.has(id)) {
      // If Harness was resumed to active AFTER the stale state.json ignore/shelve timestamp, let Harness win.
      const ex = excludedIds.get(id);
      const htMs = Date.parse(ht.updated_at || "");
      const exMs = Date.parse(ex?.timestamp || "");
      if (statusStr === "active" && Number.isFinite(htMs) && Number.isFinite(exMs) && htMs > exMs) {
        excludedIds.delete(id);
      } else {
        continue;
      }
    }

    const isAbandoned = abandonedStatuses.has(statusStr) || abandonedStatuses.has(taskStatusStr);
    if (isAbandoned) {
      const resolvedStatus = abandonedStatuses.has(statusStr) ? statusStr : taskStatusStr;
      excludedIds.set(id, {
        id,
        source: "harness",
        status: resolvedStatus,
        reason: ht.status_reason || null,
      });
      continue;
    }

    const mergeInfo = verifyMasterMerge ? masterMergeStatus[id] : null;
    if (mergeInfo?.checked && mergeInfo.all_merged) {
      mergedTasks.push({ id, source: "master_merge", repos: mergeInfo.repos });
      continue;
    }

    const isTerminal = terminalStatuses.has(statusStr) || terminalStatuses.has(taskStatusStr);
    const unmergedInGit = Boolean(mergeInfo?.checked && !mergeInfo.all_merged);

    if (isTerminal && !unmergedInGit) {
      completedHarnessIds.add(id);
      continue;
    }

    if (slotMode === "active_wip" && wipCfg.count_harness_active !== false && (!isTerminal || unmergedInGit)) {
      activeSlots.set(id, {
        id,
        source: unmergedInGit && isTerminal ? "git_unmerged" : "harness",
        stage: ht.current_stage || null,
        status: statusStr || taskStatusStr || "active",
        ...(mergeInfo?.checked ? { master_merged: false, unmerged_repos: mergeInfo.unmerged_repos } : {}),
      });
    }
  }

  let runningCount = 0;
  for (const conv of conversations || []) {
    if (wipCfg.count_dispatched_conversations === false) continue;
    if (conv?.annotations?.archived) continue;
    const runState = String(conv?.state?.runState || "");
    const completed = isConversationCompleted(conv, completedPrefixes, useTitleCompletion);
    const bbsId = extractBbsIdFromConversation(conv, state);
    if (countAllProjectBbs && !bbsId) continue;
    if (runState === "RUN_STATE_RUNNING" && !completed) {
      runningCount += 1;
    }

    if (bbsId && (excludedIds.has(bbsId) || completedHarnessIds.has(bbsId))) {
      continue;
    }

    const mergeInfo = verifyMasterMerge && bbsId ? masterMergeStatus[bbsId] : null;
    if (mergeInfo?.checked && mergeInfo.all_merged) {
      if (!mergedTasks.some((m) => m.id === bbsId)) {
        mergedTasks.push({ id: bbsId, source: "master_merge", repos: mergeInfo.repos });
      }
      continue;
    }

    if (!completed && requireLocalTaskDir && bbsId && !knownLocalIds.has(bbsId) && runState !== "RUN_STATE_RUNNING") {
      ignoredNoLocalDir.push({
        id: bbsId,
        reason: "no_local_task_dir",
        conversation_id: conv.id,
        run_state: runState,
        title: conv?.annotations?.title || conv?.state?.summary || "",
      });
      continue;
    }

    const slotKey = bbsId || `conv:${conv.id}`;

    if (slotMode === "running_only") {
      if (runState === "RUN_STATE_RUNNING") {
        activeSlots.set(slotKey, {
          id: slotKey,
          source: "conversation",
          conversation_id: conv.id,
          run_state: runState,
          title: conv?.annotations?.title || conv?.state?.summary || "",
        });
      }
    } else if (!completed) {
      if (!activeSlots.has(slotKey)) {
        activeSlots.set(slotKey, {
          id: slotKey,
          source: "conversation",
          conversation_id: conv.id,
          run_state: runState,
          title: conv?.annotations?.title || conv?.state?.summary || "",
          ...(mergeInfo?.checked ? { master_merged: false, unmerged_repos: mergeInfo.unmerged_repos } : {}),
        });
      } else {
        const existing = activeSlots.get(slotKey);
        if (!existing.title) {
          existing.title = conv?.annotations?.title || conv?.state?.summary || "";
          existing.conversation_id = conv.id;
        }
      }
    }
  }

  const skipped = [];
  const eligible = [];

  const nowMs = Date.now();
  const PENDING_RESERVATION_TTL_MS = 10 * 60 * 1000;
  for (const task of candidates || []) {
    if (ignoredMap[task.id]) {
      skipped.push({ id: task.id, title: task.title, reason: "ignored" });
      continue;
    }
    if (shelvedMap[task.id]) {
      skipped.push({ id: task.id, title: task.title, reason: "shelved" });
      continue;
    }
    const dispEntry = dispatchedMap[task.id];
    if (dispEntry) {
      const dispMs = Date.parse(dispEntry.dispatched_at || "");
      const isExpiredPending =
        dispEntry.status === "pending" &&
        !dispEntry.conversation_id &&
        !activeSlots.has(task.id) &&
        Number.isFinite(dispMs) &&
        nowMs - dispMs > PENDING_RESERVATION_TTL_MS;
      if (!isExpiredPending) {
        skipped.push({
          id: task.id,
          title: task.title,
          reason: "already_dispatched",
          conversation_id: dispEntry.conversation_id || null,
        });
        continue;
      }
    }
    if (wipCfg.skip_existing_harness_tasks !== false && allHarnessIds.has(task.id)) {
      skipped.push({ id: task.id, title: task.title, reason: "exists_in_harness" });
      continue;
    }
    eligible.push(task);
  }

  const activeCount = activeSlots.size;
  let availableSlots = Math.max(0, maxParallel - activeCount);
  if (maxRunning !== null) {
    const runningAvailable = Math.max(0, maxRunning - runningCount);
    availableSlots = Math.min(availableSlots, runningAvailable);
  }
  if (limitOverride !== null && Number.isFinite(limitOverride)) {
    availableSlots = Math.min(availableSlots, Math.max(0, Number(limitOverride)));
  }

  const toDispatch = eligible.slice(0, availableSlots);
  const deferred = eligible.slice(availableSlots);

  return {
    max_parallel: maxParallel,
    max_running_conversations: maxRunning,
    running_count: runningCount,
    slot_mode: slotMode,
    verify_master_merge: Boolean(verifyMasterMerge),
    active_count: activeCount,
    available_slots: availableSlots,
    active_slots: [...activeSlots.values()],
    excluded_tasks: [...excludedIds.values()],
    merged_to_master: mergedTasks,
    ignored_no_local_dir: ignoredNoLocalDir,
    to_dispatch: toDispatch,
    deferred,
    skipped,
  };
}

export function renderTemplate(template, task) {
  return String(template || "").replace(/\{([a-z0-9_]+)\}/gi, (_, key) => {
    const val = task[key];
    return val === undefined || val === null ? "" : String(val);
  });
}

async function exists(p) {
  try {
    await access(p);
    return true;
  } catch {
    return false;
  }
}

export async function loadConfig(configPath = DEFAULT_CONFIG_PATH) {
  const raw = await readFile(configPath, "utf-8");
  const cfg = JSON.parse(raw);
  if (!Number.isInteger(cfg.max_parallel) || cfg.max_parallel < 0) {
    throw new Error(`Invalid max_parallel in ${configPath}: ${cfg.max_parallel}`);
  }
  const baseUrl = new URL(cfg?.bbs?.base_url || "https://bbs.senguo.cc");
  if (baseUrl.protocol !== "https:" || !ALLOWED_BBS_HOSTS.has(baseUrl.hostname)) {
    throw new Error(`Unsafe BBS host in config: ${baseUrl.hostname}`);
  }
  return cfg;
}

export async function loadState(statePath = DEFAULT_STATE_PATH) {
  if (!(await exists(statePath))) {
    return { version: 1, updated_at: null, dispatched: {}, ignored: {}, shelved: {}, last_auth_alert_at: null, last_auth_alert_status: null };
  }
  const raw = await readFile(statePath, "utf-8");
  const parsed = JSON.parse(raw);
  return {
    version: parsed.version || 1,
    updated_at: parsed.updated_at || null,
    dispatched: parsed.dispatched || {},
    ignored: parsed.ignored || {},
    shelved: parsed.shelved || {},
    last_auth_alert_at: parsed.last_auth_alert_at || null,
    last_auth_alert_status: parsed.last_auth_alert_status || null,
  };
}

export async function saveStateAtomic(state, statePath = DEFAULT_STATE_PATH) {
  await mkdir(dirname(statePath), { recursive: true, mode: 0o700 });
  state.updated_at = new Date().toISOString();
  const tmp = `${statePath}.${process.pid}.tmp`;
  await writeFile(tmp, `${JSON.stringify(state, null, 2)}\n`, { mode: 0o600 });
  await rename(tmp, statePath);
}

async function isStaleLockFile(lockPath, maxAgeMs = 120000) {
  try {
    const [rawPid, st] = await Promise.all([
      readFile(lockPath, "utf-8").catch(() => ""),
      stat(lockPath),
    ]);
    const ageMs = Date.now() - st.mtimeMs;
    const pid = Number(String(rawPid || "").trim());
    if (Number.isInteger(pid) && pid > 0) {
      try {
        process.kill(pid, 0);
        return ageMs > Math.max(maxAgeMs * 8, 15 * 60 * 1000);
      } catch (err) {
        if (err?.code === "ESRCH") return true;
      }
    }
    if (maxAgeMs > 0 && ageMs > maxAgeMs) return true;
  } catch (err) {
    if (err?.code === "ENOENT") return false;
  }
  return false;
}

async function withStateLock(statePath, fn) {
  const lockPath = `${statePath}.lock`;
  await mkdir(dirname(lockPath), { recursive: true, mode: 0o700 });
  const deadline = Date.now() + 15000;
  let handle = null;
  while (Date.now() < deadline) {
    try {
      handle = await open(lockPath, "wx", 0o600);
      await handle.writeFile(`${process.pid}\n`);
      break;
    } catch (err) {
      if (err?.code !== "EEXIST") throw err;
      if (await isStaleLockFile(lockPath, 120000)) {
        await unlink(lockPath).catch(() => {});
        continue;
      }
      await sleep(150);
    }
  }
  if (!handle) throw new Error(`Timed out acquiring state lock: ${lockPath}`);
  try {
    return await fn();
  } finally {
    await handle.close().catch(() => {});
    await unlink(lockPath).catch(() => {});
  }
}

export function getDispatchWorkspaceDirs(config) {
  const dirs = [];
  if (config?.dispatch?.workspace_dir) dirs.push(String(config.dispatch.workspace_dir).trim());
  for (const extra of config?.dispatch?.additional_workspace_dirs || []) {
    const clean = String(extra || "").trim();
    if (clean) dirs.push(clean);
  }
  const resolved = [...new Set(dirs.filter(Boolean).map((d) => resolve(d)))];
  for (const baseDir of [...resolved]) {
    const name = baseDir.split("/").filter(Boolean).pop() || "";
    if (!/^pf_ws\d+$/.test(name)) continue;
    const parent = dirname(baseDir);
    try {
      for (const sib of readdirSync(parent).sort()) {
        if (!/^pf_ws\d+$/.test(sib)) continue;
        const sibPath = resolve(parent, sib);
        if (!resolved.includes(sibPath) && existsSync(join(sibPath, ".harness", "workspace.yaml"))) {
          resolved.push(sibPath);
        }
      }
    } catch {}
  }
  return resolved;
}

export function extractBbsIdFromDirName(name) {
  const s = String(name ?? "").trim();
  const m = s.match(/^(?:BBS[-_\s]?)?(\d{4,6})(?=$|[-_\s]|[^\d])/i);
  return m ? m[1] : null;
}

export async function readLocalTaskDirIds(workspaceDirs) {
  const dirs = Array.isArray(workspaceDirs) ? workspaceDirs : workspaceDirs ? [workspaceDirs] : [];
  const ids = new Set();
  const relParents = [
    join(".harness", "tasks"),
    "docs",
    ".worktrees",
  ];
  for (const rawDir of dirs) {
    if (!rawDir) continue;
    const wsRoot = resolve(rawDir);
    for (const rel of relParents) {
      const targetDir = join(wsRoot, rel);
      if (!(await exists(targetDir))) continue;
      let entries = [];
      try {
        entries = await readdir(targetDir, { withFileTypes: true });
      } catch {
        continue;
      }
      for (const ent of entries) {
        if (!ent.isDirectory()) continue;
        const bid = extractBbsIdFromDirName(ent.name);
        if (bid) ids.add(bid);
      }
    }
  }
  return ids;
}

export async function readHarnessTasks(workspaceDirs) {
  const dirs = Array.isArray(workspaceDirs) ? workspaceDirs : workspaceDirs ? [workspaceDirs] : [];
  if (dirs.length === 0) return [];
  const byId = new Map();
  for (const rawDir of dirs) {
    if (!rawDir) continue;
    const wsRoot = resolve(rawDir);
    const tasksDir = join(wsRoot, ".harness", "tasks");
    if (!(await exists(tasksDir))) continue;
    const entries = await readdir(tasksDir, { withFileTypes: true });
    for (const ent of entries) {
      if (!ent.isDirectory()) continue;
      const yamlPath = join(tasksDir, ent.name, "task.yaml");
      if (!(await exists(yamlPath))) continue;
      const text = await readFile(yamlPath, "utf-8");
      const getField = (name) => {
        const m = text.match(new RegExp(`^${name}:\\s*(.+)$`, "m"));
        return m ? m[1].trim().replace(/^['"]|['"]$/g, "") : "";
      };
      const item = {
        task_id: getField("task_id") || ent.name,
        dir_name: ent.name,
        workspace_dir: wsRoot,
        status: getField("status"),
        task_status: getField("task_status"),
        status_reason: getField("status_reason"),
        current_stage: getField("current_stage"),
        updated_at: getField("updated_at"),
      };
      const key = normalizeBbsId(item.task_id) || item.task_id;
      const existing = byId.get(key);
      if (!existing) {
        byId.set(key, item);
      } else {
        const curMs = Date.parse(item.updated_at || "");
        const prevMs = Date.parse(existing.updated_at || "");
        if (Number.isFinite(curMs) && (!Number.isFinite(prevMs) || curMs > prevMs)) {
          byId.set(key, item);
        }
      }
    }
  }
  return [...byId.values()];
}

export async function readWorkspaceRepos(workspaceDir) {
  const repos = new Map();
  if (!workspaceDir) return repos;
  const wsRoot = resolve(workspaceDir);
  const wsYamlPath = join(wsRoot, ".harness", "workspace.yaml");
  if (!(await exists(wsYamlPath))) return repos;
  const text = await readFile(wsYamlPath, "utf-8");
  const lines = text.split(/\r?\n/);
  let inRepos = false;
  for (const line of lines) {
    if (/^repositories:\s*$/.test(line)) {
      inRepos = true;
      continue;
    }
    if (inRepos) {
      if (/^\S/.test(line)) break;
      const m = line.match(/^\s+([A-Za-z0-9_.-]+):\s*(.+?)\s*$/);
      if (m) {
        const repoName = m[1];
        const relPath = m[2].replace(/^['"]|['"]$/g, "");
        repos.set(repoName, resolve(wsRoot, relPath));
      }
    }
  }
  return repos;
}

export function extractTaskRepoTargets(eventsText, knownRepoNames) {
  const knownSet = new Set(knownRepoNames || []);
  const byRepo = new Map(); // repo -> { repo, branches: Set, mrIds: Set }
  const fallbackBranches = new Set();

  const ensureRepo = (repo) => {
    if (!knownSet.has(repo)) return null;
    if (!byRepo.has(repo)) byRepo.set(repo, { repo, branches: new Set(), mrIds: new Set() });
    return byRepo.get(repo);
  };

  let reopenedAt = null;

  for (const line of String(eventsText || "").split(/\r?\n/)) {
    if (!line.trim()) continue;
    let ev;
    try {
      ev = JSON.parse(line);
    } catch {
      continue;
    }
    if (ev?.type === "task.reopened") {
      byRepo.clear();
      fallbackBranches.clear();
      reopenedAt = String(ev?.occurred_at || ev?.timestamp || "").trim() || null;
      continue;
    }
    if (ev?.type !== "artifact.recorded") continue;
    const artType = ev?.payload?.type;
    const val = String(ev?.payload?.value || "").trim();
    if (!val) continue;

    if (artType === "master_mr") {
      // Scan both value and summary (multi-repo tasks put sibling MR URLs in summary)
      const combined = `${val} ${String(ev?.payload?.summary || "")}`;
      for (const m of combined.matchAll(/\/([A-Za-z0-9_.-]+)\/change\/(\d+)/g)) {
        const entry = ensureRepo(m[1]);
        if (entry) entry.mrIds.add(m[2]);
      }
    } else if (artType === "branch") {
      // Pattern 1: "repo=<id>,branch=<name>,worktree=<path>" or "branch=<name>; worktrees=.../repo1,.../repo2"
      const bm = val.match(/branch=([^\s;,]+)/);
      if (bm) {
        const branchName = bm[1].trim();
        fallbackBranches.add(branchName);
        for (const repo of knownSet) {
          if (val.includes(repo)) {
            ensureRepo(repo)?.branches.add(branchName);
          }
        }
        continue;
      }
      // Pattern 2: "repo1: branch1 (...); repo2: branch2"
      let matchedPair = false;
      for (const seg of val.split(/[;\n]+/)) {
        const pm = seg.match(/([A-Za-z0-9_.-]+)\s*:\s*([^\s(,;]+)/);
        if (pm && knownSet.has(pm[1])) {
          matchedPair = true;
          ensureRepo(pm[1])?.branches.add(pm[2].trim());
        }
      }
      if (!matchedPair) {
        // Pattern 3: plain branch name like "lxl/开票置顶按供货商拆分261210"
        const single = val.split(/\s+/)[0].trim();
        if (single) fallbackBranches.add(single);
      }
    }
  }

  // Attach fallback branch names to repos discovered from master_mr
  if (fallbackBranches.size > 0 && byRepo.size > 0) {
    for (const entry of byRepo.values()) {
      if (entry.branches.size === 0) {
        for (const b of fallbackBranches) entry.branches.add(b);
      }
    }
  }

  return {
    repos: [...byRepo.values()].map((e) => ({
      repo: e.repo,
      branches: [...e.branches],
      mrIds: [...e.mrIds],
    })),
    fallbackBranches: [...fallbackBranches],
    reopenedAt,
  };
}

async function runGit(repoPath, gitArgs, timeoutMs = 15000) {
  try {
    const { stdout } = await execFileAsync("git", ["-C", repoPath, ...gitArgs], {
      timeout: timeoutMs,
      maxBuffer: 1024 * 1024,
    });
    return { ok: true, stdout: stdout.trim() };
  } catch (err) {
    return { ok: false, stdout: String(err?.stdout || "").trim(), stderr: String(err?.stderr || err?.message || "").trim() };
  }
}

async function checkRepoMergedToMaster(repoPath, { taskId, branches, mrIds, masterRef, since = null }) {
  // 1. Direct ancestor check for each known branch (covers regular merge & fast-forward)
  // Once origin/<branch> exists, trust it and do not fall back to a potentially stale local branch.
  for (const branch of branches || []) {
    for (const ref of [`origin/${branch}`, branch]) {
      const rev = await runGit(repoPath, ["rev-parse", "--verify", "--quiet", ref]);
      if (rev.ok) {
        const anc = await runGit(repoPath, ["merge-base", "--is-ancestor", ref, masterRef]);
        if (anc.ok) {
          return { merged: true, evidence: `ancestor:${ref}` };
        }
        break;
      }
    }
  }

  // 2. Commit log check on masterRef (covers squash merge / rebase merge / deleted source branch)
  for (const mrId of mrIds || []) {
    const log = await runGit(repoPath, ["log", masterRef, "-n", "1", "--oneline", `--grep=Merge #${mrId} into master`, "--fixed-strings"]);
    if (log.ok && log.stdout) {
      return { merged: true, evidence: `mr:${log.stdout.slice(0, 80)}` };
    }
  }
  for (const branch of branches || []) {
    const logArgs = ["log", masterRef, "-n", "1", "--oneline", `--grep=from ${branch}`, "--fixed-strings"];
    if (since) logArgs.push(`--since=${since}`);
    const log = await runGit(repoPath, logArgs);
    if (log.ok && log.stdout) {
      return { merged: true, evidence: `branch_merge:${log.stdout.slice(0, 80)}` };
    }
  }
  if (taskId) {
    const logArgs = ["log", masterRef, "-n", "1", "--oneline", `--grep=#${taskId}#`, "--fixed-strings"];
    if (since) logArgs.push(`--since=${since}`);
    const log = await runGit(repoPath, logArgs);
    if (log.ok && log.stdout) {
      return { merged: true, evidence: `task_commit:${log.stdout.slice(0, 80)}` };
    }
  }

  return { merged: false, evidence: null };
}

export async function verifyTasksMasterMerge(workspaceDir, harnessTasks, config, { skipFetch = false } = {}) {
  if (!config?.wip_detection?.verify_master_merge || !workspaceDir) {
    return { statusMap: {}, warnings: [] };
  }
  const primaryWsDir = resolve(workspaceDir);
  const wsRepoMaps = new Map();
  const getWsRepoMap = async (wsDir) => {
    const key = resolve(wsDir);
    if (!wsRepoMaps.has(key)) {
      wsRepoMaps.set(key, await readWorkspaceRepos(key));
    }
    return wsRepoMaps.get(key);
  };
  const primaryRepoMap = await getWsRepoMap(primaryWsDir);

  const masterRef = config?.wip_detection?.master_ref || "origin/master";
  const parsedTasks = [];
  const repoPathsToFetch = new Map();

  for (const ht of harnessTasks || []) {
    const id = normalizeBbsId(ht.task_id);
    if (!id) continue;
    const statusStr = String(ht.status || "");
    const taskStatusStr = String(ht.task_status || "");
    if (["cancelled", "archived", "shelved"].includes(statusStr) || ["cancelled", "archived", "shelved"].includes(taskStatusStr)) {
      continue;
    }
    const taskWsDir = ht.workspace_dir ? resolve(ht.workspace_dir) : primaryWsDir;
    const taskRepoMap = (await getWsRepoMap(taskWsDir)).size > 0 ? await getWsRepoMap(taskWsDir) : primaryRepoMap;
    const eventsPath = join(taskWsDir, ".harness", "tasks", ht.dir_name || ht.task_id, "events.jsonl");
    if (!(await exists(eventsPath))) continue;
    const eventsText = await readFile(eventsPath, "utf-8");
    const parsed = extractTaskRepoTargets(eventsText, [...taskRepoMap.keys()]);
    const hasMasterMr = parsed.repos.some((r) => r.mrIds.length > 0);
    const isHarnessCompleted = statusStr === "completed" || taskStatusStr === "completed";

    // A freshly cut empty branch on an active task (before master_mr / harness completion)
    // is trivially an ancestor of origin/master — never treat it as merged.
    if (!hasMasterMr && !isHarnessCompleted) {
      continue;
    }

    // If only plain branch name exists without repo names, discover which local repos in taskWsDir have that branch
    if (parsed.repos.length === 0 && parsed.fallbackBranches.length > 0) {
      for (const [repoName, repoPath] of taskRepoMap.entries()) {
        for (const b of parsed.fallbackBranches) {
          const r1 = await runGit(repoPath, ["rev-parse", "--verify", "--quiet", `origin/${b}`]);
          const r2 = r1.ok ? r1 : await runGit(repoPath, ["rev-parse", "--verify", "--quiet", b]);
          if (r2.ok) {
            parsed.repos.push({ repo: repoName, branches: [b], mrIds: [] });
            break;
          }
        }
      }
    }

    if (parsed.repos.length > 0) {
      parsedTasks.push({ id, repos: parsed.repos, repoMap: taskRepoMap, reopenedAt: parsed.reopenedAt });
      for (const r of parsed.repos) {
        const rp = taskRepoMap.get(r.repo) || primaryRepoMap.get(r.repo);
        if (rp) repoPathsToFetch.set(rp, r.repo);
      }
    }
  }

  const warnings = [];
  if (!skipFetch) {
    await Promise.all(
      [...repoPathsToFetch.entries()].map(async ([repoPath, repoName]) => {
        if (!repoPath || !(await exists(repoPath))) return;
        const res = await runGit(repoPath, ["fetch", "origin", "master", "--quiet"], 15000);
        if (!res.ok) {
          warnings.push(`git fetch origin master failed in ${repoName}: ${res.stderr.slice(0, 120)}`);
        }
      })
    );
  }

  const statusMap = {};
  await Promise.all(
    parsedTasks.map(async (t) => {
      const repoResults = await Promise.all(
        t.repos.map(async (r) => {
          const repoPath = t.repoMap.get(r.repo) || primaryRepoMap.get(r.repo);
          if (!repoPath || !(await exists(repoPath))) {
            return { repo: r.repo, merged: false, evidence: "repo_path_missing" };
          }
          const res = await checkRepoMergedToMaster(repoPath, {
            taskId: t.id,
            branches: r.branches,
            mrIds: r.mrIds,
            masterRef,
            since: t.reopenedAt || null,
          });
          return { repo: r.repo, ...res };
        })
      );
      const unmergedRepos = repoResults.filter((x) => !x.merged).map((x) => x.repo);
      statusMap[t.id] = {
        checked: repoResults.length > 0,
        all_merged: repoResults.length > 0 && unmergedRepos.length === 0,
        unmerged_repos: unmergedRepos,
        repos: repoResults,
      };
    })
  );

  return { statusMap, warnings };
}

async function callConversationService(method, body) {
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

export async function listDispatchedConversations(config) {
  const countAllProjectBbs = Boolean(config?.wip_detection?.count_all_project_bbs_conversations);
  const tags = config?.dispatch?.tags || ["bbs-auto"];
  const projectId = config?.dispatch?.project_id || process.env.ANTIGRAVITY_PROJECT_ID || "";
  const all = [];
  let pageToken = "";
  for (let i = 0; i < 10; i += 1) {
    const req = { pageSize: 100, includeArchived: false };
    if (!countAllProjectBbs && tags.length > 0) req.tags = tags;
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

async function findFreePort() {
  return new Promise((resolvePort, reject) => {
    const srv = createServer();
    srv.unref();
    srv.on("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      const port = typeof addr === "object" && addr ? addr.port : 0;
      srv.close(() => resolvePort(port));
    });
  });
}

async function connectCdp(wsUrl) {
  const ws = new WebSocket(wsUrl);
  await new Promise((res, rej) => {
    ws.addEventListener("open", res, { once: true });
    ws.addEventListener("error", rej, { once: true });
  });
  let id = 0;
  const pending = new Map();
  ws.addEventListener("message", (ev) => {
    const msg = JSON.parse(String(ev.data));
    if (msg.id && pending.has(msg.id)) {
      const { resolve: ok, reject: fail } = pending.get(msg.id);
      pending.delete(msg.id);
      if (msg.error) fail(new Error(msg.error.message || JSON.stringify(msg.error)));
      else ok(msg.result);
    }
  });
  return {
    send(method, params = {}) {
      const reqId = ++id;
      return new Promise((ok, fail) => {
        pending.set(reqId, { resolve: ok, reject: fail });
        ws.send(JSON.stringify({ id: reqId, method, params }));
      });
    },
    close() {
      ws.close();
    },
  };
}

async function findCdpTarget(cdpHttpBase, preferHost = "", timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${cdpHttpBase.replace(/\/+$/, "")}/json/list`);
      if (res.ok) {
        const list = await res.json();
        const pages = list.filter((t) => t.type === "page" && t.webSocketDebuggerUrl);
        if (preferHost) {
          const matched = pages.find((t) => String(t.url || "").includes(preferHost));
          if (matched) return matched;
        }
        if (pages.length > 0) return pages[0];
      }
    } catch {}
    await sleep(300);
  }
  throw new Error(`Unable to connect to Chrome CDP at ${cdpHttpBase}`);
}

async function fetchBbsViaCdpTarget(wsUrl, config, navigateFirst) {
  const cdp = await connectCdp(wsUrl);
  try {
    await cdp.send("Page.enable");
    await cdp.send("Runtime.enable");
    if (navigateFirst) {
      await cdp.send("Page.navigate", { url: config.bbs.entry_url || "https://bbs.senguo.cc/feedbackadmin/" });
      await sleep(2500);
    }

    const bbsCfg = {
      shop_types: Array.isArray(config?.bbs?.shop_types) ? config.bbs.shop_types : [],
      workflow_statuses: Array.isArray(config?.bbs?.workflow_statuses) ? config.bbs.workflow_statuses : [2],
      page_size: config?.bbs?.page_size || 100,
      max_pages: config?.bbs?.max_pages || 5,
    };

    const expr = `(async (cfg) => {
      const href = location.href;
      if (location.hostname !== 'bbs.senguo.cc') {
        return { loggedIn: false, reason: 'wrong_host', url: href };
      }
      const userRes = await fetch('/api/user?method=get_user_info', {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-senguo-feedback-admin': '1' },
        body: '{}'
      }).then(r => r.json()).catch(() => null);
      const uid = userRes?.data?.user?.id;
      if (!uid) {
        return { loggedIn: false, reason: 'session_expired', url: href };
      }
      const shopTypes = cfg.shop_types.length ? cfg.shop_types : [null];
      const statuses = cfg.workflow_statuses.length ? cfg.workflow_statuses : [null];
      const combos = [];
      for (const st of shopTypes) {
        for (const ws of statuses) combos.push({ st, ws });
      }
      const chunks = await Promise.all(
        combos.map(async ({ st, ws }) => {
          const rows = [];
          for (let page = 0; page < cfg.max_pages; page += 1) {
            const payload = {
              page,
              pagesize: cfg.page_size,
              current_user_passport_id: uid,
              executor_ids: [uid],
              count_by_workflow_status: false,
              order_by: 'level',
              order_rule: 'desc'
            };
            if (st !== null) payload.shop_type = st;
            if (ws !== null) payload.workflow_status = ws;
            const listRes = await fetch('/api/demand/list?method=get_demand_list', {
              method: 'POST',
              headers: { 'content-type': 'application/json', 'x-senguo-feedback-admin': '1' },
              body: JSON.stringify(payload)
            }).then(r => r.json());
            const items = listRes?.data?.demand_infos || [];
            rows.push(...items);
            if (!listRes?.data?.has_more || items.length === 0) break;
          }
          return rows;
        })
      );
      const all = chunks.flat();
      return {
        loggedIn: true,
        user_id: uid,
        user_name: userRes?.data?.user?.realname || userRes?.data?.user?.nickname || '',
        raw_count: all.length,
        items: all
      };
    })(${JSON.stringify(bbsCfg)})`;

    const evalRes = await cdp.send("Runtime.evaluate", {
      expression: expr,
      awaitPromise: true,
      returnByValue: true,
    });
    if (evalRes.exceptionDetails) {
      throw new Error(evalRes.exceptionDetails.text || "BBS evaluate failed");
    }
    return evalRes.result?.value;
  } finally {
    cdp.close();
  }
}

async function withProfileLock(profileDir, fn, timeoutMs = 30000) {
  const lockPath = `${profileDir}.op.lock`;
  await mkdir(dirname(profileDir), { recursive: true, mode: 0o700 });
  const deadline = Date.now() + timeoutMs;
  let handle = null;
  while (Date.now() < deadline) {
    try {
      handle = await open(lockPath, "wx", 0o600);
      await handle.writeFile(`${process.pid}\n`);
      break;
    } catch (err) {
      if (err?.code !== "EEXIST") throw err;
      // Clean up stale lock if owning process is already dead.
      try {
        const rawPid = (await readFile(lockPath, "utf-8")).trim();
        const lockPid = Number(rawPid);
        if (Number.isInteger(lockPid) && lockPid > 0) {
          try {
            process.kill(lockPid, 0);
          } catch {
            await unlink(lockPath).catch(() => {});
            continue;
          }
        }
      } catch {}
      await sleep(250);
    }
  }
  if (!handle) {
    throw new Error(`Timed out waiting for BBS profile lock: ${lockPath}`);
  }
  try {
    return await fn();
  } finally {
    await handle.close().catch(() => {});
    await unlink(lockPath).catch(() => {});
  }
}

const SG_DEFAULT_BIN = "/Users/edy/.nvm/versions/node/v24.14.0/bin/sg";
const SG_STATUS_CODE_TO_LABEL = {
  1: "待排期",
  2: "排队中",
  3: "开发中",
  4: "测试中",
  5: "已上线",
};

export async function fetchBbsViaSgCli(config, { execFn = null } = {}) {
  const sgBin = config?.bbs?.sg_bin || SG_DEFAULT_BIN;
  const extraPaths = [dirname(sgBin), "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"];
  const env = {
    ...process.env,
    PATH: [...new Set([...extraPaths, ...(process.env.PATH || "").split(":")])].filter(Boolean).join(":"),
  };
  const runSg =
    execFn ||
    (async (args) => {
      const bin = (await exists(sgBin)) ? sgBin : "sg";
      return execFileAsync(bin, args, { env, timeout: 20000, maxBuffer: 8 * 1024 * 1024 });
    });

  const shopTypes = Array.isArray(config?.bbs?.shop_types) && config.bbs.shop_types.length > 0
    ? config.bbs.shop_types
    : [null];
  const statuses = Array.isArray(config?.bbs?.workflow_statuses) && config.bbs.workflow_statuses.length > 0
    ? config.bbs.workflow_statuses
    : [2];
  const pageSize = Number(config?.bbs?.page_size || 100);
  const maxPages = Number(config?.bbs?.max_pages || 5);

  const items = [];
  let userId = 0;
  let userName = "";

  try {
    for (const st of shopTypes) {
      for (const ws of statuses) {
        const statusArg = SG_STATUS_CODE_TO_LABEL[Number(ws)] || String(ws);
        for (let page = 0; page < maxPages; page += 1) {
          const args = ["bbs", "demand", "mine", "--pagesize", String(pageSize), "--page", String(page), "--json"];
          if (st) args.push("--shop-type", String(st));
          if (ws !== null && ws !== undefined) args.push("--status", statusArg);
          const { stdout } = await runSg(args);
          const parsed = JSON.parse(String(stdout || "{}").trim());
          const rows = Array.isArray(parsed) ? parsed : Array.isArray(parsed?.items) ? parsed.items : [];
          for (const r of rows) {
            if (!userId && r?.executor?.id) {
              userId = Number(r.executor.id);
              userName = String(r.executor.officialName || r.executor.realname || r.executor.name || "");
            }
            items.push(r);
          }
          if (rows.length < pageSize) break;
        }
      }
    }
    return {
      loggedIn: true,
      source: "sg_cli",
      user_id: userId,
      user_name: userName,
      raw_count: items.length,
      items,
    };
  } catch (err) {
    return {
      loggedIn: false,
      source: "sg_cli",
      status: "bbs_login_required",
      reason: err?.message || String(err),
    };
  }
}

const BBS_RELOGIN_CMD = "bbs-login";

async function fetchBbsTasks(config, opts = {}) {
  if (opts.inputJson) {
    const data = JSON.parse(await readFile(opts.inputJson, "utf-8"));
    return {
      loggedIn: true,
      source: "input_json",
      user_id: data.user_id || 0,
      user_name: data.user_name || "",
      items: Array.isArray(data) ? data : data.items || data.demand_infos || [],
    };
  }

  const preferSgCli = config?.bbs?.prefer_sg_cli !== false && !opts.cdpUrl;
  if (preferSgCli) {
    const cliRes = await fetchBbsViaSgCli(config);
    if (cliRes?.loggedIn) return cliRes;
  }

  const cdpUrl = opts.cdpUrl || config?.bbs?.fallback_cdp_url || "";
  const profileDir = config?.bbs?.profile_dir || join(homedir(), ".cache", "senguo-login-profiles", "bbs");
  const chromeBin = config?.bbs?.chrome_bin || "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";

  // 1. Isolated headless BBS profile (serialized via shared .op.lock with bbs_task_status.mjs)
  let profileFailure = null;
  if (!opts.cdpUrl && (await exists(profileDir))) {
    const profileRes = await withProfileLock(profileDir, async () => {
      try {
        const lockTarget = await readlink(join(profileDir, "SingletonLock"));
        const m = lockTarget.match(/-(\d+)$/);
        if (m) {
          const lockPid = Number(m[1]);
          try {
            process.kill(lockPid, 0);
            return {
              loggedIn: false,
              status: "bbs_profile_locked",
              reason: `BBS profile is currently in use by Chrome PID ${lockPid}`,
              profile_dir: profileDir,
              hint: `请先关闭占用独立 BBS Profile 的 Chrome 窗口（PID ${lockPid}），或直接重置并重登统一 CLI 登录态：\n${BBS_RELOGIN_CMD}`,
            };
          } catch {}
        }
      } catch {}
      const port = await findFreePort();
      const proc = spawn(
        chromeBin,
        [
          "--headless=new",
          `--remote-debugging-port=${port}`,
          `--user-data-dir=${profileDir}`,
          "--window-size=1280,900",
          "--disable-gpu",
          "--no-first-run",
          "--no-default-browser-check",
          "about:blank",
        ],
        { stdio: "ignore" }
      );
      try {
        const target = await findCdpTarget(`http://127.0.0.1:${port}`);
        const res = await fetchBbsViaCdpTarget(target.webSocketDebuggerUrl, config, true);
        if (res?.loggedIn) return { ...res, source: "bbs_profile" };
        if (!cdpUrl) {
          return {
            loggedIn: false,
            status: "bbs_login_required",
            reason: res?.reason || "session_expired",
            profile_dir: profileDir,
            hint: `BBS 登录态已过期，请直接复制执行以下命令重置缓存并扫码登录（避开 9222 冲突与旧 Cookie 残留）：\n${BBS_RELOGIN_CMD}`,
          };
        }
        return null;
      } finally {
        proc.kill("SIGTERM");
      }
    });
    if (profileRes?.loggedIn) return profileRes;
    profileFailure = profileRes;
  }

  // Fallback to sg bbs CLI if preferSgCli was false and Chrome profile failed/locked
  if (!preferSgCli && !opts.cdpUrl) {
    const cliFallback = await fetchBbsViaSgCli(config);
    if (cliFallback?.loggedIn) return cliFallback;
  }
  if (profileFailure) return profileFailure;

  // 2. Optional fallback CDP endpoint (e.g. user-specified --cdp-url)
  if (cdpUrl) {
    const target = await findCdpTarget(cdpUrl, "bbs.senguo.cc");
    const needNav = !String(target.url || "").includes("bbs.senguo.cc/feedbackadmin");
    const res = await fetchBbsViaCdpTarget(target.webSocketDebuggerUrl, config, needNav);
    if (res?.loggedIn) return { ...res, source: "cdp_url" };
    return {
      loggedIn: false,
      status: "bbs_login_required",
      reason: res?.reason || "cdp_not_logged_in",
      hint: "CDP 目标浏览器未登录 BBS，请登录后重试。",
    };
  }

  return {
    loggedIn: false,
    status: "bbs_login_required",
    reason: "profile_not_initialized",
    profile_dir: profileDir,
    hint: `首次使用请先执行以下命令扫码登录 BBS：\n${BBS_RELOGIN_CMD}`,
  };
}

function parseCliArgs(argv) {
  const args = {
    cmd: argv[0] || "run",
    dryRun: false,
    noFetch: false,
    workspaces: "",
    configPath: DEFAULT_CONFIG_PATH,
    statePath: DEFAULT_STATE_PATH,
    cdpUrl: "",
    inputJson: "",
    limit: null,
    id: "",
    reason: "",
    help: false,
  };
  if (args.cmd === "-h" || args.cmd === "--help") {
    args.help = true;
    return args;
  }
  for (let i = 1; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === "--dry-run") args.dryRun = true;
    else if (a === "--no-fetch") args.noFetch = true;
    else if (a === "--workspaces") args.workspaces = argv[++i];
    else if (a === "-h" || a === "--help") args.help = true;
    else if (a === "--config") args.configPath = argv[++i];
    else if (a === "--state") args.statePath = argv[++i];
    else if (a === "--cdp-url") args.cdpUrl = argv[++i];
    else if (a === "--input-json") args.inputJson = argv[++i];
    else if (a === "--limit") args.limit = Number(argv[++i]);
    else if (a === "--id") args.id = argv[++i];
    else if (a === "--reason") args.reason = argv[++i];
    else throw new Error(`Unknown argument: ${a}`);
  }
  return args;
}

export async function maybeSendAuthAlert({ bbsRes, config, statePath = DEFAULT_STATE_PATH, nowMs = Date.now(), execFn = null }) {
  const alertCfg = config?.alerts || {};
  if (alertCfg.enabled === false || !alertCfg.self_open_id) {
    return { alert_sent: false, alert_reason: "disabled" };
  }
  const status = String(bbsRes?.status || "bbs_login_required");
  const cooldownMs = Math.max(1, Number(alertCfg.auth_cooldown_minutes ?? 360)) * 60 * 1000;
  const dwsBin = alertCfg.dws_bin || "/Users/edy/.nvm/versions/node/v24.14.0/bin/dws";
  const extraPaths = [dirname(dwsBin), "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"];
  const env = {
    ...process.env,
    PATH: [...new Set([...extraPaths, ...(process.env.PATH || "").split(":")])].filter(Boolean).join(":"),
  };

  return withStateLock(statePath, async () => {
    const state = await loadState(statePath);
    const lastMs = state.last_auth_alert_at ? Date.parse(state.last_auth_alert_at) : NaN;
    if (Number.isFinite(lastMs) && nowMs - lastMs < cooldownMs && state.last_auth_alert_status === status) {
      return { alert_sent: false, alert_reason: "cooldown", last_auth_alert_at: state.last_auth_alert_at };
    }
    const text = [
      `⚠️ [BBS自动派发告警] ${status === "bbs_profile_locked" ? "独立 BBS Profile 被占用" : "BBS 登录态已过期"}`,
      `- 状态：${status}`,
      ...(bbsRes?.reason ? [`- 原因：${String(bbsRes.reason).slice(0, 200)}`] : []),
      `- 恢复方式（直接复制执行，已避开 9222 端口冲突与旧 Cookie 残留）：\n  \`${BBS_RELOGIN_CMD}\``,
    ].join("\n");
    const dwsArgs = [
      "chat",
      "+messages-send",
      "--as",
      "user",
      "--open-dingtalk-id",
      String(alertCfg.self_open_id),
      "--text",
      text,
      "--yes",
    ];
    try {
      if (execFn) {
        await execFn(dwsBin, dwsArgs, { env });
      } else {
        await execFileAsync(dwsBin, dwsArgs, { env, timeout: 15000, maxBuffer: 1024 * 1024 });
      }
      state.last_auth_alert_at = new Date(nowMs).toISOString();
      state.last_auth_alert_status = status;
      await saveStateAtomic(state, statePath);
      return { alert_sent: true, alerted_at: state.last_auth_alert_at };
    } catch (err) {
      return { alert_sent: false, alert_reason: "send_failed", alert_error: err?.message || String(err) };
    }
  });
}

async function cmdRun(args) {
  const config = await loadConfig(args.configPath);
  if (!config.enabled && !args.dryRun) {
    return { ok: true, status: "disabled", message: "Dispatcher is disabled in config.json" };
  }

  const bbsRes = await fetchBbsTasks(config, { cdpUrl: args.cdpUrl, inputJson: args.inputJson });
  if (!bbsRes.loggedIn) {
    const alertInfo = args.dryRun ? { alert_sent: false, alert_reason: "dry_run" } : await maybeSendAuthAlert({ bbsRes, config, statePath: args.statePath });
    process.exitCode = 2;
    return { ok: false, ...bbsRes, auth_alert: alertInfo };
  }

  const candidates = filterAndSortTasks(bbsRes.items, bbsRes.user_id, config);
  const wsDirs = getDispatchWorkspaceDirs(config);
  const [harnessTasks, localTaskIds] = await Promise.all([
    readHarnessTasks(wsDirs),
    readLocalTaskDirIds(wsDirs),
  ]);
  const [convRes, mergeCheck] = await Promise.all([
    listDispatchedConversations(config),
    verifyTasksMasterMerge(config?.dispatch?.workspace_dir, harnessTasks, config),
  ]);

  if (args.dryRun) {
    const state = await loadState(args.statePath);
    const plan = computeSlotPlan({
      candidates,
      harnessTasks,
      conversations: convRes.conversations,
      state,
      config,
      masterMergeStatus: mergeCheck.statusMap,
      localTaskIds,
      limitOverride: args.limit,
    });
    return {
      ok: true,
      mode: "dry_run",
      bbs_source: bbsRes.source,
      user: { id: bbsRes.user_id, name: bbsRes.user_name },
      conversation_api_available: convRes.available,
      git_fetch_warnings: mergeCheck.warnings,
      fetched_raw: bbsRes.items.length,
      matched_candidates: candidates.length,
      ...plan,
    };
  }

  if (!convRes.available) {
    process.exitCode = 1;
    return {
      ok: false,
      status: "conversation_api_unavailable",
      reason: convRes.reason,
      hint: "需要在 Antigravity Agent 会话或已注入 ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN 的环境中执行真实派发。",
    };
  }

  // Phase 1: Atomically compute plan and reserve pending dispatched entries under short state lock
  const plan = await withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    const computed = computeSlotPlan({
      candidates,
      harnessTasks,
      conversations: convRes.conversations,
      state,
      config,
      masterMergeStatus: mergeCheck.statusMap,
      localTaskIds,
      limitOverride: args.limit,
    });
    const nowIso = new Date().toISOString();
    for (const task of computed.to_dispatch) {
      state.dispatched[task.id] = {
        id: task.id,
        title: task.title,
        level: task.level,
        priority_label: task.priority_label,
        assigned_at: task.assigned_at,
        status: "pending",
        dispatched_at: nowIso,
        conversation_id: null,
      };
    }
    if (computed.to_dispatch.length > 0) {
      await saveStateAtomic(state, args.statePath);
    }
    return computed;
  });

  // Phase 2: Perform external CreateConversation RPCs OUTSIDE state lock so slow RPCs never block lock
  const dispatched = [];
  const errors = [];
  const projectId = config?.dispatch?.project_id || process.env.ANTIGRAVITY_PROJECT_ID || "";
  const model = config?.dispatch?.model || "pro";
  const baseTags = config?.dispatch?.tags || ["bbs-auto"];

  for (const task of plan.to_dispatch) {
    const templateVars = {
      ...task,
      workspace_dir: config?.dispatch?.workspace_dir || "",
    };
    const title = renderTemplate(config.dispatch.title_template, templateVars);
    const prompt = renderTemplate(config.dispatch.prompt_template, templateVars);
    const tags = [...new Set([...baseTags, `bbs:${task.id}`])];

    try {
      const payload = {
        title,
        model,
        tags,
        prompt: [{ text: prompt }],
      };
      if (projectId) payload.projectId = projectId;

      const created = await callConversationService("CreateConversation", payload);
      const convId = created?.conversation?.id || null;
      await withStateLock(args.statePath, async () => {
        const s = await loadState(args.statePath);
        if (s.dispatched[task.id]) {
          s.dispatched[task.id].status = "dispatched";
          s.dispatched[task.id].conversation_id = convId;
          await saveStateAtomic(s, args.statePath);
        }
      });
      dispatched.push({ id: task.id, title, conversation_id: convId, priority: task.priority_label, assigned_at: task.assigned_at });
    } catch (err) {
      await withStateLock(args.statePath, async () => {
        const s = await loadState(args.statePath);
        if (s.dispatched[task.id]?.status === "pending") {
          delete s.dispatched[task.id];
          await saveStateAtomic(s, args.statePath);
        }
      });
      errors.push({ id: task.id, title: task.title, error: err?.message || String(err) });
    }
  }

  return {
    ok: errors.length === 0,
    mode: "live",
    bbs_source: bbsRes.source,
    user: { id: bbsRes.user_id, name: bbsRes.user_name },
    max_parallel: plan.max_parallel,
    slot_mode: plan.slot_mode,
    active_before: plan.active_count,
    dispatched_count: dispatched.length,
    active_after: plan.active_count + dispatched.length,
    dispatched,
    deferred_count: plan.deferred.length,
    skipped_count: plan.skipped.length,
    errors,
  };
}

async function cmdStatus(args) {
  const config = await loadConfig(args.configPath);
  const state = await loadState(args.statePath);
  const wsDirs = args.workspaces
    ? String(args.workspaces)
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean)
        .map((s) => resolve(s))
    : getDispatchWorkspaceDirs(config);
  const primaryWsDir = wsDirs[0] || config?.dispatch?.workspace_dir;
  const [harnessTasks, localTaskIds] = await Promise.all([
    readHarnessTasks(wsDirs),
    readLocalTaskDirIds(wsDirs),
  ]);
  const [convRes, mergeCheck] = await Promise.all([
    listDispatchedConversations(config),
    verifyTasksMasterMerge(primaryWsDir, harnessTasks, config, { skipFetch: Boolean(args.noFetch) }),
  ]);
  const plan = computeSlotPlan({
    candidates: [],
    harnessTasks,
    conversations: convRes.conversations,
    state,
    config,
    masterMergeStatus: mergeCheck.statusMap,
    localTaskIds,
  });
  return {
    ok: true,
    config_path: args.configPath,
    state_path: args.statePath,
    max_parallel: plan.max_parallel,
    max_running_conversations: plan.max_running_conversations,
    running_count: plan.running_count,
    slot_mode: plan.slot_mode,
    verify_master_merge: plan.verify_master_merge,
    active_count: plan.active_count,
    available_slots: plan.available_slots,
    active_slots: plan.active_slots,
    excluded_tasks: plan.excluded_tasks,
    merged_to_master: plan.merged_to_master,
    ignored_no_local_dir: plan.ignored_no_local_dir,
    git_fetch_warnings: mergeCheck.warnings,
    dispatched_total: Object.keys(state.dispatched || {}).length,
    ignored_total: Object.keys(state.ignored || {}).length,
    shelved_total: Object.keys(state.shelved || {}).length,
    conversation_api_available: convRes.available,
  };
}

async function cmdReset(args) {
  const id = normalizeBbsId(args.id);
  if (!id) throw new Error("--id is required");
  return withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    const existedDispatched = Boolean(state.dispatched[id]);
    const existedIgnored = Boolean(state.ignored[id]);
    const existedShelved = Boolean(state.shelved[id]);
    delete state.dispatched[id];
    delete state.ignored[id];
    delete state.shelved[id];
    await saveStateAtomic(state, args.statePath);
    return {
      ok: true,
      id,
      removed_dispatched: existedDispatched,
      removed_ignored: existedIgnored,
      removed_shelved: existedShelved,
    };
  });
}

async function syncAntigravityTitleBestEffort(bbsId, status) {
  if (!process.env.ANTIGRAVITY_LS_ADDRESS || !process.env.ANTIGRAVITY_CSRF_TOKEN) return;
  const helperPath = join(homedir(), ".config", "agent-prefs", "collab_helper.py");
  if (!(await exists(helperPath))) return;
  try {
    await execFileAsync("python3", [helperPath, "set-status", status, "--bbs-id", String(bbsId)], {
      timeout: 5000,
    });
  } catch {
    // Best-effort visual title sync; never fail state update.
  }
}

async function cmdIgnore(args) {
  const id = normalizeBbsId(args.id);
  if (!id) throw new Error("--id is required");
  const res = await withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    delete state.shelved[id];
    state.ignored[id] = { id, reason: args.reason || "manual_ignore", ignored_at: new Date().toISOString() };
    await saveStateAtomic(state, args.statePath);
    return { ok: true, id, ignored: state.ignored[id] };
  });
  await syncAntigravityTitleBestEffort(id, "cancelled");
  return res;
}

async function cmdShelve(args) {
  const id = normalizeBbsId(args.id);
  if (!id) throw new Error("--id is required");
  const res = await withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    delete state.ignored[id];
    state.shelved[id] = { id, reason: args.reason || "manual_shelve", shelved_at: new Date().toISOString() };
    await saveStateAtomic(state, args.statePath);
    return { ok: true, id, shelved: state.shelved[id] };
  });
  await syncAntigravityTitleBestEffort(id, "shelved");
  return res;
}

async function cmdUnshelve(args) {
  const id = normalizeBbsId(args.id);
  if (!id) throw new Error("--id is required");
  const res = await withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    const existedShelved = Boolean(state.shelved[id]);
    delete state.shelved[id];
    await saveStateAtomic(state, args.statePath);
    return { ok: true, id, removed_shelved: existedShelved };
  });
  await syncAntigravityTitleBestEffort(id, "working");
  return res;
}

async function cmdLogin(args) {
  const config = await loadConfig(args.configPath);
  const sgBin = config?.bbs?.sg_bin || SG_DEFAULT_BIN;
  const bin = (await exists(sgBin)) ? sgBin : "sg";
  const extraPaths = [dirname(sgBin), "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"];
  const env = {
    ...process.env,
    PATH: [...new Set([...extraPaths, ...(process.env.PATH || "").split(":")])].filter(Boolean).join(":"),
  };

  const bbsCliDir = join(homedir(), ".senguo-cli", "bbs");
  const profileDir = join(bbsCliDir, "chrome-profile");
  const cookiesPath = join(bbsCliDir, "cookies.json");

  const killStaleCliChrome = async () => {
    try {
      await execFileAsync("pkill", ["-f", "senguo-cli/bbs/chrome-profile"]);
      await sleep(300);
    } catch {}
  };

  await killStaleCliChrome();
  await rm(profileDir, { recursive: true, force: true });
  await rm(cookiesPath, { force: true });

  const port = await findFreePort();
  const cdpUrl = `http://127.0.0.1:${port}`;
  process.stderr.write(`[bbs-login] 已清理旧缓存，正在使用空闲端口 ${port} 打开 BBS 扫码登录窗口...\n`);

  const exitCode = await new Promise((resolveExit, rejectExit) => {
    const child = spawn(bin, ["bbs", "auth", "login", "--cdp", cdpUrl, "--headed"], {
      env,
      stdio: "inherit",
    });
    child.on("error", rejectExit);
    child.on("close", (code) => resolveExit(code ?? 1));
  });
  if (exitCode !== 0) {
    throw new Error(`sg bbs auth login 退出异常 (code=${exitCode})`);
  }

  let whoami = null;
  try {
    const { stdout } = await execFileAsync(bin, ["bbs", "auth", "whoami", "--json"], { env, timeout: 15000 });
    whoami = JSON.parse(String(stdout || "{}").trim());
  } catch (err) {
    throw new Error(`登录态校验失败 (sg bbs auth whoami): ${err?.stderr || err?.message || String(err)}`);
  } finally {
    await killStaleCliChrome();
  }

  return {
    ok: true,
    cdp_port: port,
    whoami,
  };
}

async function main() {
  const args = parseCliArgs(process.argv.slice(2));
  if (args.help) {
    process.stdout.write(
      [
        "BBS Auto-Dispatcher",
        "",
        "Usage:",
        "  dispatcher.mjs run [--dry-run] [--limit N] [--config <path>] [--cdp-url <url>] [--input-json <file>]",
        "  dispatcher.mjs status [--config <path>]",
        "  dispatcher.mjs login [--config <path>]",
        "  dispatcher.mjs reset --id <bbs_id> [--state <path>]",
        "  dispatcher.mjs ignore --id <bbs_id> [--reason <text>] [--state <path>]",
        "  dispatcher.mjs shelve --id <bbs_id> [--reason <text>] [--state <path>]",
        "  dispatcher.mjs unshelve --id <bbs_id> [--state <path>]",
        "",
      ].join("\n")
    );
    return;
  }

  let result;
  if (args.cmd === "run") result = await cmdRun(args);
  else if (args.cmd === "status") result = await cmdStatus(args);
  else if (args.cmd === "login") result = await cmdLogin(args);
  else if (args.cmd === "reset") result = await cmdReset(args);
  else if (args.cmd === "ignore") result = await cmdIgnore(args);
  else if (args.cmd === "shelve") result = await cmdShelve(args);
  else if (args.cmd === "unshelve") result = await cmdUnshelve(args);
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
