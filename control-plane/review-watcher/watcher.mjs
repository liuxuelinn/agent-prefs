#!/usr/bin/env node
/**
 * DingTalk Code Review Watcher & Deterministic Task Router (watcher.mjs)
 *
 * Modularized entry point (daemon loop + CLI subcommands) re-exporting public APIs from ./lib/*.mjs.
 */
import { spawn } from "node:child_process";
import { realpathSync } from "node:fs";
import { readFile, unlink } from "node:fs/promises";
import { fileURLToPath } from "node:url";

export * from "./lib/state-store.mjs";
export * from "./lib/task-index.mjs";
export * from "./lib/message-classifier.mjs";
export * from "./lib/conversation-bridge.mjs";
export * from "./lib/dispatch-and-release.mjs";

import {
  DEFAULT_CONFIG_PATH,
  DEFAULT_DAEMON_PATH,
  DEFAULT_STATE_PATH,
  SIDECAR_ID,
  fileExists,
  loadConfig,
  loadState,
  logErr,
  logInfo,
  logWarn,
  normalizeBbsNum,
  normalizeTaskId,
  nowIso,
  saveStateAtomic,
  sleep,
  withStateLock,
} from "./lib/state-store.mjs";
import {
  buildTaskIndex,
  getWorkspaceDirs,
  resolveReviewerIdentity,
} from "./lib/task-index.mjs";
import {
  BurstAggregator,
  classifyMessage,
  flattenMessage,
  formatReleaseTitle,
} from "./lib/message-classifier.mjs";
import {
  buildExecEnv,
  callConversationService,
  evaluateDispatchGuard,
  extractBbsNumsFromText,
  listProjectConversations,
  loadConversationRoutingContext,
  loadHarnessSessionBindings,
  loadProdTestShops,
  lookupHarnessSession,
  parseBackoffDelay,
  pickConversationWithRoutingContext,
  querySidecarStatus,
  resolveLiveConversation,
  resolveUnknownMrViaCodeup,
  runCommandSafe,
  unwrapConversation,
} from "./lib/conversation-bridge.mjs";
import {
  computePrunedTriggerIds,
  createStreamHealthGuard,
  executeDispatchItem,
  handleCodeupEvent,
  handleOaApprovalEvent,
  handleUnmatchedReview,
  parseDwsEventControlLine,
  pollPendingSchemaApprovals,
  runCatchup,
  writeDaemonHeartbeat,
} from "./lib/dispatch-and-release.mjs";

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
  const ownedSubscribeIds = new Map();
  const readyLabels = new Set();
  let postReadyHealthTimer = null;

  const primaryKeys = [];
  if (config.listen.direct_all) primaryKeys.push("user_im_message_receive_o2o_all");
  if (config.listen.at_me) primaryKeys.push("user_im_message_receive_at");
  if (config.listen.oa_approval !== false) {
    primaryKeys.push("user_oa_approval_instance_finished", "user_oa_approval_instance_terminated");
  }
  const extraGroupIds = (config.listen.extra_group_ids || []).filter(Boolean);
  const configuredEventKeys = [
    ...primaryKeys,
    ...(extraGroupIds.length > 0 ? ["user_im_message_receive_group"] : []),
  ];

  const getActiveExpectedEventKeys = () => {
    const keys = [];
    if (readyLabels.has("primary")) keys.push(...primaryKeys);
    for (const lbl of readyLabels) {
      if (lbl.startsWith("group:")) {
        keys.push("user_im_message_receive_group");
        break;
      }
    }
    return keys;
  };

  const healthGuard = createStreamHealthGuard({
    config,
    getExpectedEventKeys: getActiveExpectedEventKeys,
    getOwnedSubscribeIds: () => {
      const merged = new Set();
      for (const sids of ownedSubscribeIds.values()) {
        for (const sid of sids) merged.add(sid);
      }
      return merged;
    },
    onHeal: async ({ busPid, canResetBus }) => {
      if (shuttingDown) return;
      if (canResetBus && busPid > 0) {
        try {
          process.kill(busPid, "SIGTERM");
        } catch {}
      }
      for (const proc of childProcs) {
        try {
          proc.kill("SIGTERM");
        } catch {}
      }
    },
  });

  await withStateLock(args.statePath, async () => {
    const s = await loadState(args.statePath);
    s.stats.started_at = startedAt;
    await saveStateAtomic(s, args.statePath);
  });

  const handleEvent = async (rawEvent) => {
    const rawType = String(rawEvent?.type || "");
    if (rawType === "user_oa_approval_instance_finished" || rawType === "user_oa_approval_instance_terminated") {
      const instId = String(rawEvent?.process_instance_id || "").trim();
      if (!instId) return;
      const preState = await loadState(args.statePath);
      const hasMatch = Object.values(preState.pending_schema_approvals || {}).some(
        (e) => e && e.status === "pending" && e.instance_id === instId
      );
      if (!hasMatch) return;
      const taskIndex = await buildTaskIndex(getWorkspaceDirs(config));
      await handleOaApprovalEvent({ rawEvent, config, statePath: args.statePath, taskIndex });
      return;
    }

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
      let stderrLineBuf = "";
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

      const handleStderrLine = (rawLine) => {
        const line = rawLine.trim();
        if (!line) return;
        const ctrl = parseDwsEventControlLine(line);
        if (ctrl?.subscribeId) {
          let sidSet = ownedSubscribeIds.get(proc);
          if (!sidSet) {
            sidSet = new Set();
            ownedSubscribeIds.set(proc, sidSet);
          }
          if (ctrl.type === "subscription_stopped") {
            sidSet.delete(ctrl.subscribeId);
          } else {
            sidSet.add(ctrl.subscribeId);
          }
        }
        if (ctrl?.type === "ready") {
          readySeen = true;
          readyLabels.add(label);
          streamReady = readyLabels.size > 0;
          const isReconnect = everReady;
          everReady = true;
          logInfo(`Stream ready [${label}]`, { line });
          runCatchup({
            config,
            statePath: args.statePath,
            reason: isReconnect ? "reconnect" : "startup",
            onEvent: handleEvent,
          }).catch((err) => logWarn("Catch-up error", { error: err?.message }));

          if (label === "primary") {
            loadState(args.statePath)
              .then((s) => {
                const hasPending = Object.values(s.pending_schema_approvals || {}).some((e) => e?.status === "pending");
                if (!hasPending) return null;
                return buildTaskIndex(getWorkspaceDirs(config)).then((taskIndex) =>
                  pollPendingSchemaApprovals({ config, statePath: args.statePath, taskIndex })
                );
              })
              .catch((err) => logWarn("Ready schema approval catch-up error", { error: err?.message }));
          }

          if (config.stream_health?.enabled !== false && configuredEventKeys.length > 0) {
            if (postReadyHealthTimer) clearTimeout(postReadyHealthTimer);
            const rawDelay = Number(config.stream_health?.post_ready_delay_ms);
            const delayMs = Math.max(1_000, Number.isFinite(rawDelay) ? rawDelay : 10_000);
            postReadyHealthTimer = setTimeout(() => {
              postReadyHealthTimer = null;
              if (!shuttingDown && readyLabels.size > 0) {
                healthGuard.check("post_ready").catch((err) =>
                  logWarn("Post-ready health check error", { error: err?.message })
                );
              }
            }, delayMs);
          }
        } else {
          logInfo(`[dws:${label}] ${line}`);
        }
      };

      proc.stderr.setEncoding("utf-8");
      proc.stderr.on("data", (chunk) => {
        stderrBuf += chunk;
        if (stderrBuf.length > 16_384) stderrBuf = stderrBuf.slice(-16_384);
        stderrLineBuf += chunk;
        const lines = stderrLineBuf.split(/\r?\n/);
        stderrLineBuf = lines.pop() || "";
        for (const line of lines) {
          handleStderrLine(line);
        }
      });
      proc.stderr.on("end", () => {
        if (stderrLineBuf.trim()) {
          handleStderrLine(stderrLineBuf);
        }
        stderrLineBuf = "";
      });

      proc.on("error", (err) => {
        logErr(`Failed to spawn dws [${label}]`, { error: err?.message });
      });

      proc.on("close", (code, signal) => {
        childProcs.delete(proc);
        ownedSubscribeIds.delete(proc);
        readyLabels.delete(label);
        streamReady = readyLabels.size > 0;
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
  if (primaryKeys.length > 0) {
    spawnDwsStream("primary", ["event", "consume", ...primaryKeys, "--flatten", "-f", "ndjson"]);
  } else {
    logWarn("Neither direct_all nor at_me enabled; only extra_group_ids will be listened");
  }

  for (const gid of extraGroupIds) {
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

  const rawHealthInterval = Number(config.stream_health?.interval_ms);
  const healthIntervalMs = Math.max(30_000, Number.isFinite(rawHealthInterval) ? rawHealthInterval : 300_000);
  const healthTimer =
    config.stream_health?.enabled !== false && configuredEventKeys.length > 0
      ? setInterval(() => {
          if (!shuttingDown && readyLabels.size > 0) {
            healthGuard.check("periodic").catch((err) =>
              logWarn("Periodic health check error", { error: err?.message })
            );
          }
        }, healthIntervalMs)
      : null;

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
      loadState(args.statePath)
        .then((s) => {
          const hasPending = Object.values(s.pending_schema_approvals || {}).some((e) => e?.status === "pending");
          if (!hasPending) return null;
          return buildTaskIndex(getWorkspaceDirs(config)).then((taskIndex) =>
            pollPendingSchemaApprovals({ config, statePath: args.statePath, taskIndex })
          );
        })
        .catch((err) => logWarn("Wake schema approval catch-up error", { error: err?.message }));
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
    if (healthTimer) clearInterval(healthTimer);
    if (postReadyHealthTimer) clearTimeout(postReadyHealthTimer);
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
    const prevRefs = prev.mr_refs || [];
    const prevRel = state.release_tracking[taskId];
    const hasNewMrForExistingRepo = mrRefs.some(
      (r) => r.repo && r.id && prevRefs.some((p) => p.repo === r.repo && p.id !== r.id)
    );
    const hasBrandNewMr = mrRefs.some(
      (r) => r.id && !prevRefs.some((p) => p.repo === r.repo && p.id === r.id)
    );
    const prevRepos = new Set(prevRefs.map((p) => p.repo).filter(Boolean));
    const incomingRepos = new Set(mrRefs.map((r) => r.repo).filter(Boolean));
    const coversAllPrevRepos =
      prevRepos.size > 0 && [...prevRepos].every((repo) => incomingRepos.has(repo));
    const prevRelPostRelease = Boolean(
      prevRel &&
        ["partially_deployed", "deployed", "completed", "post_deploy_verifying"].includes(
          prevRel.status
        )
    );
    const isNewIteration =
      mrRefs.length > 0 &&
      ((prevRefs.length > 0 &&
        (["merged", "deployed", "passed"].includes(prev.status) || prevRel?.status === "merged") &&
        hasBrandNewMr) ||
        (prevRelPostRelease && hasBrandNewMr) ||
        (hasNewMrForExistingRepo && coversAllPrevRepos));

    let mergedMr;
    if (isNewIteration) {
      mergedMr = mrRefs.filter(
        (r, idx, arr) => r.id && arr.findIndex((x) => x.repo === r.repo && x.id === r.id) === idx
      );
    } else if (hasNewMrForExistingRepo) {
      // Same-round single-repo MR replacement: replace only matching repo(s), preserve sibling repos
      const keptPrev = prevRefs.filter((p) => !p.repo || !incomingRepos.has(p.repo));
      mergedMr = [...keptPrev, ...mrRefs].filter(
        (r, idx, arr) => r.id && arr.findIndex((x) => x.repo === r.repo && x.id === r.id) === idx
      );
    } else {
      mergedMr = [...prevRefs, ...mrRefs].filter(
        (r, idx, arr) => r.id && arr.findIndex((x) => x.repo === r.repo && x.id === r.id) === idx
      );
    }

    const ts = nowIso();
    const lastMsgId = args.lastMsgId || (isNewIteration ? "" : (prev.last_message_id || ""));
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
      auto_fix_round: args.round !== null ? Number(args.round) : (isNewIteration ? 0 : Number(prev.auto_fix_round || 0)),
      antigravity_conversation_id: agConvId,
      registered_conv_at: callerAgConvId ? ts : (prev.registered_conv_at || ""),
      status: "waiting_review",
      updated_at: ts,
    };
    if (isNewIteration) {
      delete state.release_tracking[taskId];
      delete state.active_triggers[taskId];
      state.pending_queue = (state.pending_queue || []).filter((q) => q.task_id !== taskId);
    } else if (agConvId && state.release_tracking[taskId]) {
      state.release_tracking[taskId].antigravity_conversation_id = agConvId;
    }
    await saveStateAtomic(state, args.statePath);
    return { ok: true, task: state.watched_tasks[taskId], reset_release_tracking: isNewIteration };
  });
}

export async function cmdRegisterSchemaApproval(args) {
  const taskId = normalizeTaskId(args.task);
  const instanceId = String(args.instanceId || "").trim();
  if (!taskId) throw new Error("--task is required");
  if (!instanceId) throw new Error("--instance-id is required");
  const config = await loadConfig(args.configPath).catch(() => ({}));
  const callerAgConvId = await resolveCallerAntigravityConvId(
    taskId,
    args.antigravityConvId,
    config
  );
  let targets = [];
  if (args.targetsJson) {
    let parsed;
    try {
      parsed = JSON.parse(args.targetsJson);
    } catch (err) {
      throw new Error(`Invalid --targets-json: ${err?.message || err}`);
    }
    if (!Array.isArray(parsed)) {
      throw new Error("--targets-json must be a JSON array");
    }
    for (const item of parsed) {
      if (!item || typeof item !== "object" || typeof item.table !== "string" || !item.table.trim()) {
        throw new Error("--targets-json elements must be objects with a non-empty string 'table' field");
      }
    }
    targets = parsed;
  }

  return withStateLock(args.statePath, async () => {
    const state = await loadState(args.statePath);
    const ts = nowIso();
    const prev = state.pending_schema_approvals?.[taskId] || {};
    state.pending_schema_approvals[taskId] = {
      task_id: taskId,
      instance_id: instanceId,
      workspace_dir: args.workspace || prev.workspace_dir || "",
      targets,
      antigravity_conversation_id: callerAgConvId || prev.antigravity_conversation_id || "",
      status: "pending",
      registered_at: prev.instance_id === instanceId && prev.registered_at ? prev.registered_at : ts,
      updated_at: ts,
    };
    if (callerAgConvId && state.watched_tasks[taskId]) {
      state.watched_tasks[taskId].antigravity_conversation_id = callerAgConvId;
      state.watched_tasks[taskId].registered_conv_at = ts;
      state.watched_tasks[taskId].updated_at = ts;
    }
    await saveStateAtomic(state, args.statePath);
    return { ok: true, schema_approval: state.pending_schema_approvals[taskId] };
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
    pending_schema_approvals: state.pending_schema_approvals,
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
    else if (a === "--instance-id") args.instanceId = argv[++i];
    else if (a === "--workspace") args.workspace = argv[++i];
    else if (a === "--targets-json") args.targetsJson = argv[++i];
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
        "  watcher.mjs register-schema-approval --task <BBS-id> --instance-id <id> [--workspace <dir>] [--targets-json <json>] [--antigravity-conv-id <uuid>]",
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
  else if (args.cmd === "register-schema-approval") result = await cmdRegisterSchemaApproval(args);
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
