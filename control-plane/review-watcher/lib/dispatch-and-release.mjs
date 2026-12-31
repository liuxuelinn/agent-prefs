/**
 * Dispatch execution, unmatched review handling, catch-up & Codeup release-tracking core.
 */
import { mkdir, rename, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import {
  ACTIVE_TRIGGER_TTL_MS,
  DEFAULT_STATE_PATH,
  fileExists,
  loadState,
  logErr,
  logInfo,
  logWarn,
  normalizeBbsNum,
  nowIso,
  saveStateAtomic,
  withStateLock,
} from "./state-store.mjs";
import {
  ACTIVE_WATCH_STATUSES,
  formatReleaseTitle,
  mergeRequiredRepos,
  partitionDeployTargets,
  resolveRequiredRepos,
} from "./message-classifier.mjs";
import {
  buildExecEnv,
  buildPostDeployPrompt,
  buildSchemaApprovalPassedPrompt,
  buildSchemaApprovalRejectedPrompt,
  buildTriggerPrompt,
  callConversationService,
  evaluateDispatchGuard,
  listProjectConversations,
  loadConversationRoutingContext,
  loadProdTestShops,
  pickConversationWithRoutingContext,
  resolveLiveConversation,
  resolveUnknownMrViaCodeup,
  runBroadcastPrepare,
  runCommandSafe,
  sendSelfDm,
  sendToConversationViaAgentApi,
  shouldSkipPostDeployDispatch,
  unwrapConversation,
} from "./conversation-bridge.mjs";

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

export async function executeDispatchItem(item, { config, statePath, taskIndex }) {
  const {
    task_id: taskId,
    intent,
    reviewer_name: reviewerName,
    reviewer_open_id: reviewerOpenId,
    conversation_id: conversationId,
    chat_type: chatType,
    extra_mr_ref: extraMrRef = null,
  } = item;
  const messages = Array.isArray(item.messages) ? item.messages : [];
  const bbsNum = normalizeBbsNum(taskId);
  const entry = taskIndex.byBbsNum.get(bbsNum) || null;

  // Phase 1: All network I/O outside state lock
  const preState = await loadState(statePath);
  const liveRes = await resolveLiveConversation(bbsNum, config, preState, statePath, {
    workspaceDir: item.workspace_dir || entry?.workspace_dir || "",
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
        if (intent === "schema_approval_passed" || intent === "schema_approval_rejected") {
          existing.instance_id = item.instance_id || existing.instance_id;
          existing.targets = item.targets || existing.targets;
          existing.is_terminated = item.is_terminated ?? existing.is_terminated;
          existing.reject_reason = item.reject_reason ?? existing.reject_reason;
          existing.workspace_dir = item.workspace_dir || existing.workspace_dir;
        }
      } else {
        state.pending_queue.push({ ...item, messages, enqueued_at: nowIso() });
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
        existing.messages = Array.isArray(existing.messages) ? existing.messages : [];
        const seen = new Set(existing.messages.map((m) => m.message_id));
        for (const m of messages) {
          if (!m.message_id || !seen.has(m.message_id)) {
            existing.messages.push(m);
            if (m.message_id) seen.add(m.message_id);
          }
        }
        if (intent === "schema_approval_passed" || intent === "schema_approval_rejected") {
          existing.instance_id = item.instance_id || existing.instance_id;
          existing.targets = item.targets || existing.targets;
          existing.is_terminated = item.is_terminated ?? existing.is_terminated;
          existing.reject_reason = item.reject_reason ?? existing.reject_reason;
          existing.workspace_dir = item.workspace_dir || existing.workspace_dir;
        }
      } else {
        state.pending_queue.push({ ...item, messages, enqueued_at: nowIso() });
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
      : intent === "schema_approval_passed"
      ? buildSchemaApprovalPassedPrompt({
          taskId,
          entry,
          instanceId: item.instance_id || "",
          targets: item.targets || [],
          workspaceDir: item.workspace_dir || entry?.workspace_dir || "",
        })
      : intent === "schema_approval_rejected"
      ? buildSchemaApprovalRejectedPrompt({
          taskId,
          entry,
          instanceId: item.instance_id || "",
          isTerminated: Boolean(item.is_terminated),
          rejectReason: item.reject_reason || "",
          workspaceDir: item.workspace_dir || entry?.workspace_dir || "",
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
          : intent === "schema_approval_passed"
          ? `[🧪 待验收] ${taskId} 数据变更核验与提审`
          : intent === "schema_approval_rejected"
          ? `[🤔 待拍板] ${taskId} 数据变更审批被拒处理`
          : `[${reservation.isCircuitBreak ? "🤔 待拍板" : "⚙️ 进行中"}] ${taskId} 审查意见处理`;
      const created = await callConversationService("CreateConversation", {
        projectId: liveRes.fallbackProjectId || config.project_id || undefined,
        title: fallbackTitle,
        model: config?.dispatch?.fallback_model || "pro",
        tags: [
          intent === "post_deploy_verify"
            ? "post-deploy-auto"
            : intent === "schema_approval_passed" || intent === "schema_approval_rejected"
            ? "schema-approval-auto"
            : "review-auto",
          ...(bbsNum ? [`bbs:${bbsNum}`] : []),
        ],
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
    } else if (intent === "schema_approval_passed" || intent === "schema_approval_rejected") {
      const curSchema = state.pending_schema_approvals?.[taskId];
      if (curSchema) {
        if (dispatchedConvId) {
          curSchema.antigravity_conversation_id = dispatchedConvId;
        }
        if (curSchema.status === "pending" && (!item.instance_id || curSchema.instance_id === item.instance_id)) {
          curSchema.status =
            intent === "schema_approval_passed"
              ? "approved_dispatched"
              : item.is_terminated
              ? "terminated"
              : "refused";
          if (intent === "schema_approval_passed") curSchema.approved_at = ts;
        }
        curSchema.updated_at = ts;
      }
      if (dispatchedConvId && state.watched_tasks[taskId]) {
        resetWatchedIfStaleAfterReopen(state.watched_tasks[taskId], entry);
        state.watched_tasks[taskId].antigravity_conversation_id = dispatchedConvId;
        state.watched_tasks[taskId].updated_at = ts;
      }
    } else {
      const latestMsgId = messages[messages.length - 1]?.message_id || "";
      const prevWatched = state.watched_tasks[taskId] || null;
      const stalePrevWatched = isWatchedStaleForEntry(prevWatched, entry);
      const mergedMrRefs = [
        ...(stalePrevWatched ? [] : (prevWatched?.mr_refs || [])),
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

export async function handleUnmatchedReview(items, { config, statePath }) {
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
  const text = `[审查监听·待认领] 收到来自 ${first.sender || "未知"} 的疑似代码审查消息，但未匹配到唯一 BBS 任务/MR：\n${snippet}\n\n请确认对应任务号后手动触发处理，或补充登记 \`watcher.mjs register\`；如果确认无需处理，请忽略。`;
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

export async function writeDaemonHeartbeat({ daemonPath, streamReady, lsAvailable, startedAt }) {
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

export async function runCatchup({ config, statePath, reason, onEvent }) {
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

export async function enqueueOrDispatchPostDeploy({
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

export async function updateConversationTitleZeroToken(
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

export async function checkPrMergedInCodeup(repo, mrId, config, workspaceOverride = "") {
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

function isWatchedStaleForEntry(watched, entry) {
  return (
    Boolean(entry?.reopened_at && watched?.updated_at) &&
    Date.parse(entry.reopened_at) > Date.parse(watched.updated_at)
  );
}

function resetWatchedIfStaleAfterReopen(watched, entry) {
  if (!watched || !isWatchedStaleForEntry(watched, entry)) return false;
  watched.mr_refs = [...(entry?.mr_refs || [])];
  watched.auto_fix_round = 0;
  watched.last_message_id = "";
  return true;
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

      const prevWatched = preState.watched_tasks?.[taskId];
      const watchedRefs = isWatchedStaleForEntry(prevWatched, entry) ? [] : (prevWatched?.mr_refs || []);
      const uniqueRefs = [...(entry?.mr_refs || []), ...watchedRefs].filter(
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
        const isReopenedAfterPrev =
          Boolean(entry?.reopened_at && prevRec?.updated_at) &&
          Date.parse(entry.reopened_at) > Date.parse(prevRec.updated_at);
        const isNewCycleAfterComplete = prevRec?.status === "completed" || isReopenedAfterPrev;
        const seedPrev = (!prevRec || isNewCycleAfterComplete) ? entryRepos : (prevRec?.required_repos || []);
        const mergedReq = mergeRequiredRepos({
          prevRequired: seedPrev,
          prevStatus: isNewCycleAfterComplete ? "completed" : (prevRec?.status || ""),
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
          resetWatchedIfStaleAfterReopen(s.watched_tasks[taskId], entry);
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

      const prevWatched = preState.watched_tasks?.[taskId];
      const watchedRefs = isWatchedStaleForEntry(prevWatched, entry) ? [] : (prevWatched?.mr_refs || []);
      const entryRepos = [
        ...new Set([...(entry?.mr_refs || []), ...watchedRefs].map((r) => r.repo).filter(Boolean)),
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
        const isReopenedAfterPrev =
          Boolean(entry?.reopened_at && prevRec?.updated_at) &&
          Date.parse(entry.reopened_at) > Date.parse(prevRec.updated_at);
        const isNewCycleAfterComplete = prevRec?.status === "completed" || isReopenedAfterPrev;
        const seedPrev = (!prevRec || isNewCycleAfterComplete) ? entryRepos : (prevRec?.required_repos || []);
        const mergedReq = mergeRequiredRepos({
          prevRequired: seedPrev,
          prevStatus: isNewCycleAfterComplete ? "completed" : (prevRec?.status || ""),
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
          resetWatchedIfStaleAfterReopen(s.watched_tasks[taskId], entry);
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

// ============================================================================
// DWS Stream Subscription Health Check & Self-Healing
// ============================================================================

export function parseDwsEventControlLine(line) {
  const trimmed = String(line || "").trim();
  if (!trimmed) return null;
  const sidMatch = trimmed.match(/\bsubscribe_id=([^\s]+)/);
  const subscribeId = sidMatch?.[1] || "";

  if (/\[event\]\s+ready\b/.test(trimmed)) {
    return { type: "ready", subscribeId };
  }
  if (/\[event\]\s+subscription\s+stopped\b/i.test(trimmed)) {
    return subscribeId ? { type: "subscription_stopped", subscribeId } : null;
  }
  if (/\[event\]\s+subscription\b/.test(trimmed)) {
    return subscribeId ? { type: "subscription_added", subscribeId } : null;
  }
  return null;
}

export function evaluateDwsSubscriptionHealth({
  statusPayload,
  expectedEventKeys = [],
  ownedSubscribeIds = new Set(),
} = {}) {
  const expected = [...new Set((expectedEventKeys || []).map((k) => String(k || "").trim()).filter(Boolean))];
  if (expected.length === 0) {
    return { healthy: true, indeterminate: false, reason: "no_expected_keys", missingKeys: [] };
  }
  if (!statusPayload || typeof statusPayload !== "object" || !Array.isArray(statusPayload.subscriptions)) {
    return { healthy: true, indeterminate: true, reason: "invalid_status_payload", missingKeys: [] };
  }

  const activeKeys = new Set(
    statusPayload.subscriptions
      .filter((s) => s && typeof s === "object" && String(s.status || "active").toLowerCase() === "active" && s.event_key)
      .map((s) => String(s.event_key).trim())
  );
  const missingKeys = expected.filter((k) => !activeKeys.has(k));

  // Only trust live bus PID + live consumer list; never fall back to stale on-disk holder_pid.
  const rawLiveBusPid = Number(statusPayload?.bus?.live?.bus?.pid ?? 0);
  const liveBusPid = Number.isInteger(rawLiveBusPid) && rawLiveBusPid > 0 ? rawLiveBusPid : 0;
  const hasLiveConsumers = Array.isArray(statusPayload?.bus?.live?.consumers);
  const consumers = hasLiveConsumers ? statusPayload.bus.live.consumers : [];
  const ownedSet = ownedSubscribeIds instanceof Set ? ownedSubscribeIds : new Set(ownedSubscribeIds || []);
  const otherConsumers = hasLiveConsumers
    ? consumers.filter((c) => {
        const sid = String(c?.subscribe_id || "").trim();
        return !sid || !ownedSet.has(sid);
      })
    : [];
  const canResetBus = liveBusPid > 0 && hasLiveConsumers && otherConsumers.length === 0;
  const busPid = canResetBus ? liveBusPid : 0;

  if (missingKeys.length === 0) {
    return {
      healthy: true,
      indeterminate: false,
      reason: "all_active",
      missingKeys: [],
      activeKeys: [...activeKeys],
      busPid,
      canResetBus,
      otherConsumersCount: hasLiveConsumers ? otherConsumers.length : null,
    };
  }

  return {
    healthy: false,
    indeterminate: false,
    reason: "missing_cloud_subscriptions",
    missingKeys,
    activeKeys: [...activeKeys],
    busPid,
    canResetBus,
    otherConsumersCount: hasLiveConsumers ? otherConsumers.length : null,
  };
}

function finiteNumberOr(raw, fallback) {
  const n = Number(raw);
  return Number.isFinite(n) ? n : fallback;
}

export function createStreamHealthGuard({
  config,
  expectedEventKeys = [],
  getExpectedEventKeys = null,
  getOwnedSubscribeIds = () => new Set(),
  runDwsStatus = null,
  onHeal = async () => {},
  nowFn = () => Date.now(),
} = {}) {
  const healthCfg = config?.stream_health || {};
  const enabled = healthCfg.enabled !== false;
  const threshold = Math.max(1, Math.floor(finiteNumberOr(healthCfg.consecutive_failures, 2)));
  const cooldownMs = Math.max(0, finiteNumberOr(healthCfg.heal_cooldown_ms, 300_000));

  let consecutiveUnhealthy = 0;
  let lastHealAtMs = 0;
  let inFlight = false;

  const resolveExpectedKeys = () =>
    typeof getExpectedEventKeys === "function" ? getExpectedEventKeys() : expectedEventKeys;

  const fetchStatus =
    runDwsStatus ||
    (async () => {
      const { stdout } = await runCommandSafe(
        config.bins.dws,
        ["event", "status", "-f", "json"],
        { env: buildExecEnv(config), timeoutMs: 20_000, maxBuffer: 2 * 1024 * 1024 }
      );
      return JSON.parse(stdout || "{}");
    });

  const check = async (trigger = "periodic") => {
    if (!enabled) return { action: "disabled" };
    if (inFlight) return { action: "skipped_inflight" };
    const currentExpected = [...new Set((resolveExpectedKeys() || []).map((k) => String(k || "").trim()).filter(Boolean))];
    if (currentExpected.length === 0) return { action: "no_expected_keys" };
    inFlight = true;
    try {
      let statusPayload;
      try {
        statusPayload = await fetchStatus();
      } catch (err) {
        logWarn("Stream health check command failed (ignored)", { trigger, error: err?.message });
        return { action: "error_ignored", error: err?.message || String(err) };
      }

      const evalRes = evaluateDwsSubscriptionHealth({
        statusPayload,
        expectedEventKeys: currentExpected,
        ownedSubscribeIds: getOwnedSubscribeIds(),
      });

      if (evalRes.indeterminate) {
        logWarn("Stream health check returned indeterminate payload (ignored)", { trigger, reason: evalRes.reason });
        return { action: "indeterminate_ignored", evalRes };
      }

      if (evalRes.healthy) {
        if (consecutiveUnhealthy > 0) {
          logInfo("Stream subscription health recovered", { trigger, prevFailures: consecutiveUnhealthy });
        }
        consecutiveUnhealthy = 0;
        return { action: "healthy", evalRes };
      }

      consecutiveUnhealthy += 1;
      const requiredHits = trigger === "post_ready" ? 1 : threshold;
      const nowMs = nowFn();
      const sinceLastHealMs = lastHealAtMs > 0 ? nowMs - lastHealAtMs : Infinity;

      if (consecutiveUnhealthy < requiredHits) {
        logWarn("Stream cloud subscription missing; waiting for confirmation", {
          trigger,
          missingKeys: evalRes.missingKeys,
          consecutiveUnhealthy,
          requiredHits,
        });
        return { action: "warn_wait_confirm", consecutiveUnhealthy, evalRes };
      }

      if (sinceLastHealMs < cooldownMs) {
        logWarn("Stream cloud subscription missing but heal is in cooldown", {
          trigger,
          missingKeys: evalRes.missingKeys,
          cooldownRemainingMs: cooldownMs - sinceLastHealMs,
        });
        return { action: "cooldown_skipped", cooldownRemainingMs: cooldownMs - sinceLastHealMs, evalRes };
      }

      lastHealAtMs = nowMs;
      consecutiveUnhealthy = 0;
      logWarn("Triggering stream subscription self-heal", {
        trigger,
        missingKeys: evalRes.missingKeys,
        busPid: evalRes.busPid,
        canResetBus: evalRes.canResetBus,
        otherConsumersCount: evalRes.otherConsumersCount,
      });
      await onHeal({
        trigger,
        missingKeys: evalRes.missingKeys,
        busPid: evalRes.busPid,
        canResetBus: evalRes.canResetBus,
      });
      return { action: "healed", evalRes };
    } finally {
      inFlight = false;
    }
  };

  return {
    check,
    getState: () => ({ consecutiveUnhealthy, lastHealAtMs, inFlight }),
  };
}

// ============================================================================
// Native OA Approval Event Handler + Wake/Reconnect Catch-up
// ============================================================================

function extractRejectReasonFromDetail(detail) {
  const ops = Array.isArray(detail?.operationRecords) ? detail.operationRecords : [];
  return ops
    .filter((r) => {
      const res = String(r?.result || "").toUpperCase();
      const opType = String(r?.type || r?.operationType || "").toUpperCase();
      return (res === "REFUSE" || opType.includes("TERMINATE")) && String(r?.remark || "").trim();
    })
    .map((r) => String(r.remark).trim())
    .join("；");
}

export async function handleOaApprovalEvent({
  rawEvent,
  config,
  statePath = DEFAULT_STATE_PATH,
  taskIndex,
  runCmd = runCommandSafe,
  dispatchFn = executeDispatchItem,
} = {}) {
  const evType = String(rawEvent?.type || "");
  if (evType !== "user_oa_approval_instance_finished" && evType !== "user_oa_approval_instance_terminated") {
    return { handled: false };
  }
  const instanceId = String(rawEvent?.process_instance_id || "").trim();
  if (!instanceId) return { handled: false };

  const preState = await loadState(statePath);
  const matched = Object.values(preState.pending_schema_approvals || {}).find(
    (e) => e && e.status === "pending" && e.instance_id === instanceId
  );
  if (!matched) return { handled: false };

  let result = String(rawEvent?.result || "").toLowerCase();
  let status = String(rawEvent?.status || "").toUpperCase();
  let detailObj = null;

  // Verify authoritative detail when result is missing/ambiguous, refusing, or terminating (to fetch remark)
  const needsDetail =
    evType === "user_oa_approval_instance_terminated" ||
    (evType === "user_oa_approval_instance_finished" && result !== "agree");
  if (needsDetail) {
    try {
      const dwsBin = config?.bins?.dws || "dws";
      const detRes = await runCmd(dwsBin, ["oa", "approval", "detail", "--instance-id", instanceId], {
        env: buildExecEnv(config),
        timeoutMs: 15_000,
      });
      if (detRes.code === 0) {
        detailObj = JSON.parse(detRes.stdout)?.result || null;
        if (detailObj) {
          status = String(detailObj.status || status).toUpperCase();
          result = String(detailObj.processInstanceResult || result).toLowerCase();
        }
      }
    } catch {}
  }

  const isApproved = evType === "user_oa_approval_instance_finished" && result === "agree";
  const isTerminated = evType === "user_oa_approval_instance_terminated" || status === "TERMINATED";
  const isRefused = evType === "user_oa_approval_instance_finished" && result === "refuse";

  if (!isApproved && !isTerminated && !isRefused) {
    logWarn("OA approval event had indeterminate result; keeping pending for catch-up", {
      taskId: matched.task_id,
      instanceId,
      status,
      result,
    });
    return { handled: false, indeterminate: true };
  }

  if (isApproved) {
    let shouldDispatch = false;
    await withStateLock(statePath, async () => {
      const s = await loadState(statePath);
      const cur = s.pending_schema_approvals?.[matched.task_id];
      if (!cur || cur.status !== "pending" || cur.instance_id !== instanceId) return;
      cur.status = "approved_dispatched";
      cur.approved_at = nowIso();
      cur.updated_at = cur.approved_at;
      await saveStateAtomic(s, statePath);
      shouldDispatch = true;
    });
    if (shouldDispatch) {
      logInfo("OA approval finished event received; dispatching DB verify + auto-submit wakeup", {
        taskId: matched.task_id,
        instanceId,
      });
      try {
        await dispatchFn(
          {
            task_id: matched.task_id,
            intent: "schema_approval_passed",
            messages: [],
            instance_id: instanceId,
            targets: Array.isArray(matched.targets) ? matched.targets : [],
            workspace_dir: matched.workspace_dir || "",
            enqueued_at: nowIso(),
          },
          { config, statePath, taskIndex }
        );
      } catch (err) {
        logErr("Unexpected throw dispatching schema_approval_passed", {
          taskId: matched.task_id,
          error: err?.message || String(err),
        });
        await withStateLock(statePath, async () => {
          const s = await loadState(statePath);
          const alreadyQueued = (s.pending_queue || []).some(
            (q) => q.task_id === matched.task_id && q.intent === "schema_approval_passed"
          );
          const cur = s.pending_schema_approvals?.[matched.task_id];
          if (!alreadyQueued && cur && cur.instance_id === instanceId && cur.status === "approved_dispatched") {
            cur.status = "pending";
            cur.updated_at = nowIso();
            await saveStateAtomic(s, statePath);
          }
        });
        return { handled: false, error: err?.message || String(err) };
      }
      return { handled: true, action: "approved_dispatched", task_id: matched.task_id };
    }
    return { handled: true, action: "already_dispatched", task_id: matched.task_id };
  }

  const rejectReason = detailObj ? extractRejectReasonFromDetail(detailObj) : "";
  let shouldDispatchReject = false;
  await withStateLock(statePath, async () => {
    const s = await loadState(statePath);
    const cur = s.pending_schema_approvals?.[matched.task_id];
    if (!cur || cur.status !== "pending" || cur.instance_id !== instanceId) return;
    cur.status = isTerminated ? "terminated" : "refused";
    if (rejectReason) cur.reject_reason = rejectReason;
    cur.updated_at = nowIso();
    await saveStateAtomic(s, statePath);
    shouldDispatchReject = true;
  });
  if (shouldDispatchReject) {
    await dispatchFn(
      {
        task_id: matched.task_id,
        intent: "schema_approval_rejected",
        messages: [],
        instance_id: instanceId,
        is_terminated: isTerminated,
        reject_reason: rejectReason,
        workspace_dir: matched.workspace_dir || "",
        enqueued_at: nowIso(),
      },
      { config, statePath, taskIndex }
    ).catch((err) => {
      logErr("Failed dispatching schema_approval_rejected", { taskId: matched.task_id, error: err?.message });
    });
    await sendSelfDm({
      text: `[数据变更审批] ${matched.task_id} 的数据变更申请 (${instanceId}) 已${isTerminated ? "撤销/终止" : "被拒绝"}${rejectReason ? `（原因：${rejectReason}）` : ""}，MR 保持 WIP 不变，已唤醒会话待你拍板。`,
      config,
    }).catch(() => {});
  }
  return { handled: true, action: isTerminated ? "terminated" : "refused", task_id: matched.task_id, reject_reason: rejectReason };
}

export async function pollPendingSchemaApprovals({
  config,
  statePath = DEFAULT_STATE_PATH,
  taskIndex,
  runCmd = runCommandSafe,
  dispatchFn = executeDispatchItem,
} = {}) {
  const preState = await loadState(statePath);
  const pendingEntries = Object.values(preState.pending_schema_approvals || {}).filter(
    (e) => e && e.status === "pending" && e.instance_id && e.task_id
  );
  if (pendingEntries.length === 0) return { checked: 0, approved: 0, rejected: 0 };

  const dwsBin = config?.bins?.dws || "dws";
  const env = buildExecEnv(config);
  let approved = 0;
  let rejected = 0;

  for (const item of pendingEntries) {
    let res;
    try {
      res = await runCmd(dwsBin, ["oa", "approval", "detail", "--instance-id", String(item.instance_id)], {
        env,
        timeoutMs: 20_000,
      });
    } catch (err) {
      logWarn("Failed polling schema approval detail", {
        taskId: item.task_id,
        instanceId: item.instance_id,
        error: String(err?.message || err).slice(0, 200),
      });
      continue;
    }
    if (res.code !== 0) {
      logWarn("Failed polling schema approval detail", {
        taskId: item.task_id,
        instanceId: item.instance_id,
        error: (res.stderr || res.stdout || "").slice(0, 200),
      });
      continue;
    }
    let parsed = null;
    try {
      parsed = JSON.parse(res.stdout);
    } catch {
      continue;
    }
    const detail = parsed?.result;
    const status = String(detail?.status || "").toUpperCase();
    const result = String(detail?.processInstanceResult || "").toLowerCase();

    if (status === "COMPLETED" && result === "agree") {
      let shouldDispatch = false;
      await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        const cur = s.pending_schema_approvals?.[item.task_id];
        if (!cur || cur.status !== "pending" || cur.instance_id !== item.instance_id) return;
        cur.status = "approved_dispatched";
        cur.approved_at = nowIso();
        cur.updated_at = cur.approved_at;
        await saveStateAtomic(s, statePath);
        shouldDispatch = true;
      });
      if (shouldDispatch) {
        approved += 1;
        logInfo("Schema approval completed & agreed; dispatching DB verify + auto-submit wakeup", {
          taskId: item.task_id,
          instanceId: item.instance_id,
        });
        await dispatchFn(
          {
            task_id: item.task_id,
            intent: "schema_approval_passed",
            messages: [],
            instance_id: item.instance_id,
            targets: Array.isArray(item.targets) ? item.targets : [],
            workspace_dir: item.workspace_dir || "",
            enqueued_at: nowIso(),
          },
          { config, statePath, taskIndex }
        ).catch((err) => {
          logErr("Failed dispatching schema_approval_passed", {
            taskId: item.task_id,
            error: err?.message || String(err),
          });
        });
      }
    } else if (status === "TERMINATED" || (status === "COMPLETED" && result === "refuse")) {
      const isTerminated = status === "TERMINATED";
      const rejectReason = extractRejectReasonFromDetail(detail);
      let shouldDispatchReject = false;
      await withStateLock(statePath, async () => {
        const s = await loadState(statePath);
        const cur = s.pending_schema_approvals?.[item.task_id];
        if (!cur || cur.status !== "pending" || cur.instance_id !== item.instance_id) return;
        cur.status = isTerminated ? "terminated" : "refused";
        if (rejectReason) cur.reject_reason = rejectReason;
        cur.updated_at = nowIso();
        await saveStateAtomic(s, statePath);
        shouldDispatchReject = true;
      });
      if (shouldDispatchReject) {
        rejected += 1;
        await dispatchFn(
          {
            task_id: item.task_id,
            intent: "schema_approval_rejected",
            messages: [],
            instance_id: item.instance_id,
            is_terminated: isTerminated,
            reject_reason: rejectReason,
            workspace_dir: item.workspace_dir || "",
            enqueued_at: nowIso(),
          },
          { config, statePath, taskIndex }
        ).catch((err) => {
          logErr("Failed dispatching schema_approval_rejected during catch-up", {
            taskId: item.task_id,
            error: err?.message || String(err),
          });
        });
        await sendSelfDm({
          text: `[数据变更审批] ${item.task_id} 的数据变更申请 (${item.instance_id}) 已${isTerminated ? "撤销/终止" : "被拒绝"}${rejectReason ? `（原因：${rejectReason}）` : ""}，MR 保持 WIP 不变，已唤醒会话待你拍板。`,
          config,
        }).catch(() => {});
      }
    }
  }

  return { checked: pendingEntries.length, approved, rejected };
}


