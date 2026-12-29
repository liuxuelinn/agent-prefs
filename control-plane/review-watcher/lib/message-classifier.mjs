/**
 * DingTalk & Codeup message normalization, anchor extraction, classification & burst debouncer.
 */
import {
  normalizeBbsNum,
  nowIso,
} from "./state-store.mjs";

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

export const ACTIVE_WATCH_STATUSES = new Set(["waiting_review", "processing", "verifying_pass", "awaiting_user"]);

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

export function lookupAppRepo(appRepoMap, appName) {
  const clean = String(appName || "").trim();
  if (!clean || !appRepoMap) return "";
  if (appRepoMap[clean]) return appRepoMap[clean];
  const norm = (s) => String(s || "").trim().replace(/[\s\-_]+/g, "").toLowerCase();
  const target = norm(clean);
  if (!target) return "";
  for (const [k, v] of Object.entries(appRepoMap)) {
    if (v && norm(k) === target) return v;
  }
  return "";
}

export function resolveRequiredRepos({
  declaredEnds = [],
  entryRepos = [],
  appRepoMap = {},
  fallbackRepo = "",
} = {}) {
  const cleanEntryRepos = [
    ...new Set((entryRepos || []).map((r) => String(r || "").trim()).filter(Boolean)),
  ];

  if (Array.isArray(declaredEnds) && declaredEnds.length > 0) {
    const out = [];
    const seen = new Set();
    const mappedRepos = [];
    let unmappedCount = 0;
    for (const end of declaredEnds) {
      const clean = String(end || "").trim();
      if (!clean) continue;
      const mapped = lookupAppRepo(appRepoMap, clean) || `unmapped:${clean}`;
      if (mapped.startsWith("unmapped:")) {
        unmappedCount += 1;
      } else if (!mappedRepos.includes(mapped)) {
        mappedRepos.push(mapped);
      }
      if (!seen.has(mapped)) {
        seen.add(mapped);
        out.push(mapped);
      }
    }
    if (out.length > 0) {
      // When exact MR repos (entryRepos) already cover every declared end count and contain
      // all successfully mapped repos, any unmapped labels are just Chinese aliases for those
      // exact repos (e.g. "批发管理后台" / "批发手机端"). Prefer the exact repo list instead
      // of blocking post_deploy on alias drift, while still failing safe when declaredEnds
      // introduces more ends than entryRepos knows about.
      if (unmappedCount > 0 && cleanEntryRepos.length > 0) {
        const entrySet = new Set(cleanEntryRepos);
        const allMappedKnown = mappedRepos.every((r) => entrySet.has(r));
        if (allMappedKnown && cleanEntryRepos.length >= out.length) {
          return cleanEntryRepos;
        }
      }
      return out;
    }
  }

  if (cleanEntryRepos.length > 0) {
    return cleanEntryRepos;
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
    const repo = lookupAppRepo(cfg.app_repo_map, appName);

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

