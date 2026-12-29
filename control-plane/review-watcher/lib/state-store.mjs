/**
 * State store, config loader, atomic persistence & file locking for review-watcher.
 */
import { access, chmod, mkdir, open, readFile, rename, stat, unlink, writeFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join } from "node:path";

export const DEFAULT_CONFIG_DIR = join(homedir(), ".config", "review-watcher");
export const DEFAULT_CONFIG_PATH = join(DEFAULT_CONFIG_DIR, "config.json");
export const DEFAULT_STATE_PATH = join(DEFAULT_CONFIG_DIR, "state.json");
export const DEFAULT_DAEMON_PATH = join(DEFAULT_CONFIG_DIR, "daemon.json");
export const SIDECAR_ID = "dingtalk-review-watcher";
export const MAX_PROCESSED_IDS = 2000;
export const LOCK_STALE_MS = 30_000;
export const ACTIVE_TRIGGER_TTL_MS = 2 * 60 * 60 * 1000;

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function nowIso() {
  return new Date().toISOString();
}

export function logInfo(msg, extra = null) {
  const suffix = extra ? ` ${JSON.stringify(extra)}` : "";
  process.stderr.write(`[review-watcher] ${nowIso()} INFO ${msg}${suffix}\n`);
}

export function logWarn(msg, extra = null) {
  const suffix = extra ? ` ${JSON.stringify(extra)}` : "";
  process.stderr.write(`[review-watcher] ${nowIso()} WARN ${msg}${suffix}\n`);
}

export function logErr(msg, extra = null) {
  const suffix = extra ? ` ${JSON.stringify(extra)}` : "";
  process.stderr.write(`[review-watcher] ${nowIso()} ERROR ${msg}${suffix}\n`);
}

export async function fileExists(p) {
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
    pending_schema_approvals: {},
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
    listen: { direct_all: true, at_me: true, oa_approval: true, extra_group_ids: [], ...(raw.listen || {}) },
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
    stream_health: {
      enabled: true,
      interval_ms: 300_000,
      post_ready_delay_ms: 10_000,
      consecutive_failures: 2,
      heal_cooldown_ms: 300_000,
      ...(raw.stream_health || {}),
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
      pending_schema_approvals: parsed.pending_schema_approvals || {},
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

