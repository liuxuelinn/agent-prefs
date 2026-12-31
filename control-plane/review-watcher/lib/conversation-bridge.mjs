/**
 * Antigravity ConversationService routing, prompt builders, command runner & DingTalk DM bridge.
 */
import { createHash } from "node:crypto";
import { open, readFile, readdir, stat } from "node:fs/promises";
import { spawn } from "node:child_process";
import { dirname, join } from "node:path";
import {
  ACTIVE_TRIGGER_TTL_MS,
  DEFAULT_STATE_PATH,
  SIDECAR_ID,
  fileExists,
  loadState,
  logWarn,
  normalizeBbsNum,
  normalizeTaskId,
} from "./state-store.mjs";
import {
  getWorkspaceDirs,
} from "./task-index.mjs";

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

export function lookupHarnessSession(convId, harnessSessionByHash) {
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
    schemaApprovalTask = null,
    harnessSessionByHash = null,
    allowedProjectIds = null,
    preferredProjectId = "",
  } = {}
) {
  const num = normalizeBbsNum(bbsNum);
  if (!num) return null;

  const pinnedId = String(
    watchedTask?.antigravity_conversation_id ||
      releaseTask?.antigravity_conversation_id ||
      schemaApprovalTask?.antigravity_conversation_id ||
      ""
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

export async function loadConversationRoutingContext(config, stateOrNull = null, statePath = DEFAULT_STATE_PATH) {
  const [dispatcherState, harnessSessionByHash, resolvedState] = await Promise.all([
    readFile(config.bbs_dispatcher_state_path, "utf-8")
      .then((t) => JSON.parse(t))
      .catch(() => null),
    loadHarnessSessionBindings(getWorkspaceDirs(config)).catch(() => new Map()),
    stateOrNull ? Promise.resolve(stateOrNull) : loadState(statePath).catch(() => null),
  ]);
  return { config, dispatcherState, harnessSessionByHash, state: resolvedState };
}

export function pickConversationWithRoutingContext(bbsNum, conversations, routingCtx, { workspaceDir = "" } = {}) {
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
    schemaApprovalTask: taskId ? st?.pending_schema_approvals?.[taskId] || null : null,
    harnessSessionByHash: routingCtx?.harnessSessionByHash || null,
    allowedProjectIds,
    preferredProjectId,
  });
}

export async function resolveLiveConversation(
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

export function buildSchemaApprovalRejectedPrompt({
  taskId,
  entry,
  instanceId = "",
  isTerminated = false,
  rejectReason = "",
  workspaceDir = "",
}) {
  const ws = workspaceDir || entry?.workspace_dir || "";
  const actionLabel = isTerminated ? "已撤销/终止" : "已被拒绝";
  return [
    `【系统自动唤醒：数据变更申请${actionLabel}】`,
    `- 任务：${taskId}${entry?.task_name ? ` ${entry.task_name}` : ""}`,
    `- 审批单号：\`${instanceId}\``,
    ws ? `- 工作空间：\`${ws}\`` : "",
    rejectReason ? `- 审批意见/拒绝原因：${rejectReason}` : "- 审批意见/拒绝原因：（审批单未附文字备注，可查看钉钉审批详情）",
    "",
    "请按以下规则处理：",
    "1. **保持所有相关 MR 为 WIP（UNDER_DEV）不变**，严禁去除 WIP；",
    "2. 将对话状态切为 `[🤔 待拍板]`（`collab_helper.py set-status decide`）；",
    "3. 结合上述拒绝原因分析需要调整的 DDL/索引/表结构或代码方案，给出推荐调整方案与新版 SQL 预览，**经用户确认后再执行** `post_delivery_check.mjs --submit-schema-approval` 重新发起审批。",
  ]
    .filter((line) => line !== "")
    .join("\n");
}

export function buildSchemaApprovalPassedPrompt({
  taskId,
  entry,
  instanceId = "",
  targets = [],
  workspaceDir = "",
}) {
  const ws = workspaceDir || entry?.workspace_dir || "";
  const targetLines = (Array.isArray(targets) ? targets : [])
    .map((t) => {
      const db = t.database || "senguopf";
      const cols = Array.isArray(t.columns) && t.columns.length > 0 ? `字段: ${t.columns.join(", ")}` : "";
      const idxs = Array.isArray(t.indexes) && t.indexes.length > 0 ? `索引: ${t.indexes.join(", ")}` : "";
      const warn = t.has_unverifiable_ops ? "（含 MODIFY/DROP 等变更，需核对具体类型/定义）" : "";
      return `- \`${db}.${t.table}\`：${[cols, idxs].filter(Boolean).join("；") || "见审批 SQL"}${warn}`;
    })
    .join("\n");

  return [
    `【系统自动唤醒：数据变更申请已审批通过】`,
    `- 任务：${taskId}${entry?.task_name ? ` ${entry.task_name}` : ""}`,
    `- 审批单号：\`${instanceId}\`（钉钉 OA 状态：\`COMPLETED / agree\`）`,
    ws ? `- 工作空间：\`${ws}\`` : "",
    targetLines ? `- 待核验线上表变更清单：\n${targetLines}` : "",
    "",
    "请按以下硬规则立即执行（禁止猜测）：",
    "1. **只读连线上库核验表结构**：调用 `migrated-settings_mysql-senguopf-prod` 的 `read_table_schema`（若含索引变更同时调用 `list_indexes`），逐表核对上述目标字段/索引是否已在线上库真实生效。",
    "2. **若能直接验证线上表已全部变更完成（零缺失、无无法程序化确认项）**：**无需再询问用户**，直接执行：",
    `   \`node ~/.agents/skills/review-feedback-fix/scripts/post_delivery_check.mjs --task ${taskId}${ws ? ` --workspace "${ws}"` : ""} --submit-review --schema-db-verified "<逐表核验摘要>"\``,
    "   自动完成去 WIP、注册 Codeup 审查监听并切 `[🚀 待发版]`，完成后简短汇报。",
    "3. **若无法确认**（连库失败、线上表尚缺目标字段/索引、或包含无法单靠表结构确认的变更）：**严禁去除 WIP**，保持 MR 为 `UNDER_DEV`，切 `[🤔 待拍板]` 并清晰说明线上表实际核验状态，请用户确认后再操作。",
  ]
    .filter((line) => line !== "")
    .join("\n");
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
    "3. 在上述白名单 `shop_id` 内打开任务目录 `线上验收清单.md`（对照最终 MR diff 补齐待验收期调整项），逐条执行正式服读写闭环、真实页面截图与日志核查并原地勾选 `- [x]`（硬阻塞标 `- [!]`；存量老任务无此文件时兼容回退 `线上验收记录.md`）；",
    "4. 复用（或按需修正重跑）`bbs_online_broadcast.mjs prepare` 确认卡，将【上线手工操作提醒 + 线上验收结论 + 播报确认卡】一次性呈现给用户；",
    "5. **严禁自动执行 `publish --yes`**；必须等用户明确回复「确认播报」后，再执行 `publish --yes`（脚本会自动将标题切 `[✅ 已完成]`）并提示回收 worktree。",
  ].join("\n");
}

export async function loadProdTestShops(config) {
  const path = config?.post_deploy?.prod_test_shops_path;
  if (!path) return null;
  try {
    return JSON.parse(await readFile(path, "utf-8"));
  } catch (err) {
    logWarn("Failed to load prod_test_shops.json", { path, error: err?.message });
    return null;
  }
}

export async function runBroadcastPrepare(bbsNum, config) {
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

  const mrTokens = [];
  const seenMrTok = new Set();
  const pushMrTok = (tok) => {
    if (tok && !seenMrTok.has(tok)) {
      seenMrTok.add(tok);
      mrTokens.push(tok);
    }
  };
  for (const ref of [...(entry?.mr_refs || []), ...(watched?.mr_refs || [])]) {
    if (ref?.id) pushMrTok(ref.repo ? `${ref.repo}:${ref.id}` : String(ref.id));
  }
  for (const u of entry?.mr_urls || []) {
    const m = String(u).match(/\/([^/]+)\/change\/(\d+)/);
    if (m) pushMrTok(`${m[1]}:${m[2]}`);
  }
  const mrArg = mrTokens.length > 0 ? ` --mr "${mrTokens.join(",")}"` : "";

  return [
    ...headerLines,
    "",
    "### 触发说明（收到代码审查意见）",
    `请直接复用上方已绑定的任务双锚点、审查人上下文、水位线与 \`auto_fix_round\`，跳过重复搜索，立即按 \`review-feedback-fix\` 流程处理：`,
    `- ${modeHint}${mediaHint}`,
    `- 推送并回复审查人后，请调用 \`node /Users/edy/.config/review-watcher/watcher.mjs register --task ${taskId}${mrArg} --reviewer "${reviewerName || ""}" --reviewer-open-id "${reviewerOpenId || ""}" --conv-id "${conversationId || ""}" --chat-type "${chatType || "unknown"}" --last-msg-id "${latestMsgId}" --round <新轮次>\` 登记水位线，后续由 Watcher 自动唤醒。`,
    "",
    "### 收到的钉钉消息",
    msgBlocks,
  ].join("\n");
}

export function buildExecEnv(config) {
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

export async function sendToConversationViaAgentApi({ convId, prompt, config }) {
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

export async function sendSelfDm({ text, config }) {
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

