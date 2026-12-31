import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, mkdir, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  buildTaskIndex,
  parseTaskYaml,
  flattenMessage,
  extractAnchors,
  classifyMessage,
  BurstAggregator,
  pickTargetConversation,
  hashAntigravitySession,
  buildWorkspaceProjectMap,
  resolveFallbackProjectId,
  evaluateDispatchGuard,
  parseBackoffDelay,
  defaultState,
  buildTriggerPrompt,
  buildSelfDmArgs,
  extractBbsFromPrViewOutput,
  selectCatchupMessages,
  parseCodeupNotification,
  formatReleaseTitle,
  buildPostDeployPrompt,
  resolveRequiredRepos,
  unwrapConversation,
  computePrunedTriggerIds,
  shouldSkipPostDeployDispatch,
  mergeRequiredRepos,
  partitionDeployTargets,
  cmdCompleteBroadcast,
  cmdRegister,
  cmdRegisterSchemaApproval,
  executeDispatchItem,
  handleOaApprovalEvent,
  pollPendingSchemaApprovals,
  buildSchemaApprovalPassedPrompt,
  resolveReviewerIdentity,
  isReleaseReadyForPostDeploy,
  handleCodeupEvent,
  loadState,
  saveStateAtomic,
  getWorkspaceDirs,
  ACTIVE_WATCH_STATUSES,
  parseDwsEventControlLine,
  evaluateDwsSubscriptionHealth,
  createStreamHealthGuard,
} from "./watcher.mjs";

// Isolate tests from live Antigravity Language Server so mock Codeup/dispatch events never mutate real conversations.
delete process.env.ANTIGRAVITY_LS_ADDRESS;
delete process.env.ANTIGRAVITY_CSRF_TOKEN;
delete process.env.ANTIGRAVITY_CONVERSATION_ID;
delete process.env.ANTIGRAVITY_PROJECT_ID;

const BASE_CONFIG = {
  self: {
    open_dingtalk_id: "self_open_id",
    user_id: "self_uid",
    name: "刘学林",
  },
  max_concurrent: 2,
  max_auto_fix_rounds: 3,
  filter: {
    reviewer_whitelist: ["王审查"],
    ignore_senders: ["机器人播报"],
    review_keywords: [
      "审查",
      "review",
      "CR",
      "MR",
      "PR",
      "复审",
      "合入",
      "合并",
      "改动",
      "建议修改",
      "建议优化",
      "边界",
      "判空",
      "sql",
      "索引",
      "单测",
      "漏洞",
      "风险",
      "问题",
      "LGTM",
      "已过审",
      "过审",
      "通过",
      "可以合",
      "没问题",
      "P0",
      "P1",
      "P2",
    ],
    pass_keywords: [
      "已通过",
      "复审通过",
      "审查通过",
      "没问题",
      "可以合",
      "可以合并",
      "建议直接合并",
      "建议直接合",
      "建议合并",
      "建议合入",
      "LGTM",
      "lgtm",
      "过审",
      "已过审",
      "OK了",
      "ok了",
    ],
    reject_pass_if_contains: [
      "问题",
      "修改",
      "修复",
      "改一下",
      "还要",
      "但是",
      "不过",
      "漏了",
      "少了",
      "建议修改",
      "建议优化",
      "建议调整",
      "建议改",
      "建议修",
      "建议加",
      "建议补",
      "建议换",
      "建议删",
      "建议拆",
      "建议看下",
      "P0",
      "P1",
      "报错",
      "风险",
      "麻烦看下",
      "需处理",
    ],
  },
  dispatch: {
    auto_mode: "standard",
  },
};

test("parseTaskYaml handles single, multi-MR, and inline multi-line summary MRs", () => {
  const yaml = `
task_id: BBS-54339
name: 客户利润分析需要扣减对应的客户产生的费用
repositories:
  - pf-backend
  - senguo-pf-manage-frontend
status: completed
task_status: completed
updated_at: 2026-12-21T03:18:00.000Z
artifacts:
  - id: a1
    type: branch
    kind: text
    value: lxl/客户利润扣减费用261217
    summary: null
  - id: a2
    type: master_mr
    kind: url
    value: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3087
    summary: "pf-backend Master WIP MR #3087 (UNDER_DEV, 含 ix_shop_role_attr 上线前
      SQL); senguo-pf-manage-frontend Master WIP MR #776"
`;
  const parsed = parseTaskYaml(yaml, "BBS-54339");
  assert.equal(parsed.task_id, "BBS-54339");
  assert.equal(parsed.bbs_num, "54339");
  assert.equal(parsed.branch, "lxl/客户利润扣减费用261217");
  assert.deepEqual(parsed.mr_refs, [
    { repo: "pf-backend", id: "3087" },
    { repo: "senguo-pf-manage-frontend", id: "776" },
  ]);
});

test("buildTaskIndex supports repo-level disambiguation when two repos share an MR number", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-test-"));
  try {
    await mkdir(join(dir, ".harness/tasks/BBS-10001"), { recursive: true });
    await mkdir(join(dir, ".harness/tasks/BBS-10002"), { recursive: true });
    await writeFile(
      join(dir, ".harness/tasks/BBS-10001/task.yaml"),
      `task_id: BBS-10001
repositories:
  - pf-backend
status: active
updated_at: 2026-12-20T00:00:00Z
artifacts:
  - id: x1
    type: master_mr
    value: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/500
    summary: null
`
    );
    await writeFile(
      join(dir, ".harness/tasks/BBS-10002/task.yaml"),
      `task_id: BBS-10002
repositories:
  - senguo-pf-manage-frontend
status: active
updated_at: 2026-12-21T00:00:00Z
artifacts:
  - id: x2
    type: master_mr
    value: https://codeup.aliyun.com/senguo/senguo-pf/senguo-pf-manage-frontend/change/500
    summary: null
`
    );

    const index = await buildTaskIndex(dir, { useCache: false });
    const msg = flattenMessage({
      type: "user_im_message_receive_o2o_all",
      message_id: "m1",
      conversation_id: "c1",
      sender: "王审查",
      sender_open_dingtalk_id: "rev_1",
      content: "pf-backend !500 这里 SQL 需要加索引",
    });
    const res = classifyMessage({ msg, config: BASE_CONFIG, taskIndex: index, state: defaultState() });
    assert.equal(res.action, "trigger");
    assert.equal(res.intent, "review_feedback");
    assert.equal(res.target.task_id, "BBS-10001");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("extractAnchors extracts BBS, MR title tag, !id, MR #id, URL, quoted & forwarded content", () => {
  const msg = flattenMessage({
    type: "user_im_message_receive_group",
    message_id: "m2",
    conversation_id: "g1",
    sender: "李四",
    sender_open_dingtalk_id: "lisi",
    content: "看下 !3019",
    quoted_message: {
      sender: "张三",
      content: "WIP: #20261216#59445# 批次管理搜索",
    },
    forward_messages: [
      {
        sender: "王五",
        content: "https://codeup.aliyun.com/senguo/senguo-pf/senguo-pf-manage-frontend/change/756 麻烦补单测",
      },
    ],
  });
  const knownRepos = new Set(["pf-backend", "senguo-pf-manage-frontend"]);
  const anchors = extractAnchors(msg.combined_text, knownRepos);
  assert.ok(anchors.bbs_nums.includes("59445"));
  assert.ok(anchors.mr_ids.includes("3019"));
  assert.ok(anchors.mr_ids.includes("756"));
  assert.ok(anchors.repo_mr_refs.some((r) => r.repo === "senguo-pf-manage-frontend" && r.id === "756"));
});

test("classifyMessage ignores self messages, casual chat, and guards false-pass phrasing", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-cls-"));
  try {
    await mkdir(join(dir, ".harness/tasks/BBS-59445"), { recursive: true });
    await writeFile(
      join(dir, ".harness/tasks/BBS-59445/task.yaml"),
      `task_id: BBS-59445
repositories:
  - pf-backend
status: completed
artifacts:
  - id: m1
    type: master_mr
    value: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3019
    summary: pf-backend WIP MR #3019
`
    );
    const index = await buildTaskIndex(dir, { useCache: false });
    const state = defaultState();

    // 1. Self message ignored
    const selfRes = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "刘学林",
        sender_open_dingtalk_id: "self_open_id",
        content: "BBS-59445 已修复推送",
      }),
      config: BASE_CONFIG,
      taskIndex: index,
      state,
    });
    assert.equal(selfRes.action, "ignore");
    assert.equal(selfRes.reason, "self_message");

    // 2. Casual chat ignored
    const casualRes = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "同事A",
        sender_open_dingtalk_id: "a1",
        content: "中午吃什么？",
      }),
      config: BASE_CONFIG,
      taskIndex: index,
      state,
    });
    assert.equal(casualRes.action, "ignore");

    // 3. Clean pass detected ("没问题" must NOT be tripped by substring "问题")
    const passRes = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "王审查",
        sender_open_dingtalk_id: "rev_1",
        content: "BBS-59445 复审没问题了，可以合并",
      }),
      config: BASE_CONFIG,
      taskIndex: index,
      state,
    });
    assert.equal(passRes.action, "trigger");
    assert.equal(passRes.intent, "review_passed");
    assert.equal(passRes.target.task_id, "BBS-59445");

    // 4. False-pass guarded ("没问题，但是有个边界建议改一下" -> review_feedback)
    const falsePassRes = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "王审查",
        sender_open_dingtalk_id: "rev_1",
        content: "!3019 没问题，但是有个边界建议改一下",
      }),
      config: BASE_CONFIG,
      taskIndex: index,
      state,
    });
    assert.equal(falsePassRes.action, "trigger");
    assert.equal(falsePassRes.intent, "review_feedback");

    // 5. Unmatched whitelisted reviewer triggers self-DM claim reminder
    const unmatchedRes = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "王审查",
        sender_open_dingtalk_id: "rev_1",
        content: "你刚才那个改动有个判空风险，麻烦看下",
      }),
      config: BASE_CONFIG,
      taskIndex: index,
      state,
    });
    assert.equal(unmatchedRes.action, "unmatched_review");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("BurstAggregator merges rapid messages per key and isolates separate tasks", async () => {
  const flushed = [];
  const agg = new BurstAggregator({
    debounceMs: 60,
    maxWaitMs: 180,
    onFlush: (key, items) => flushed.push({ key, count: items.length, ids: items.map((i) => i.msg.message_id) }),
  });

  agg.add("cid::BBS-1", { msg: { message_id: "m1" } });
  agg.add("cid::BBS-1", { msg: { message_id: "m1" } }); // dup ignored
  agg.add("cid::BBS-1", { msg: { message_id: "m2" } });
  agg.add("cid::BBS-2", { msg: { message_id: "m3" } });

  await new Promise((r) => setTimeout(r, 120));
  assert.equal(flushed.length, 2);
  const b1 = flushed.find((x) => x.key === "cid::BBS-1");
  const b2 = flushed.find((x) => x.key === "cid::BBS-2");
  assert.deepEqual(b1.ids, ["m1", "m2"]);
  assert.deepEqual(b2.ids, ["m3"]);
});

test("pickTargetConversation prefers exact tag over title, skips archived, and falls back to dispatcher state", () => {
  const convs = [
    {
      id: "conv_archived",
      metadata: { tags: ["bbs:59445"] },
      annotations: { archived: true, title: "BBS-59445 old" },
      state: { updateTime: "2026-12-22T00:00:00Z" },
    },
    {
      id: "conv_title",
      metadata: { tags: [] },
      annotations: { archived: false, title: "BBS-59445 排查" },
      state: { updateTime: "2026-12-21T00:00:00Z" },
    },
    {
      id: "conv_tag",
      metadata: { tags: ["bbs-auto", "bbs:59445"] },
      annotations: { archived: false, title: "批次搜索" },
      state: { updateTime: "2026-12-20T00:00:00Z" },
    },
  ];
  const hit = pickTargetConversation("59445", convs);
  assert.equal(hit.conversation.id, "conv_tag");
  assert.equal(hit.source, "tag");

  const fallback = pickTargetConversation("99999", convs, {
    dispatched: { "99999": { conversation_id: "conv_from_state" } },
  });
  assert.equal(fallback.conversation.id, "conv_from_state");
  assert.equal(fallback.source, "bbs_dispatcher_state");
  assert.equal(fallback.needs_verify, true);
});

test("pickTargetConversation excludes forked conversations that inherited immutable bbs:<num> tag & summary", () => {
  const convOrig = {
    id: "c3df3796-orig",
    metadata: { tags: ["bbs-auto", "bbs:58805"] },
    annotations: { archived: false, title: "[🚀 待发版] BBS-58805 开票页面显示供货商信息", tags: ["bbs:58805"] },
    state: {
      summary: "请按本工作空间的默认研发流程（Project Dev Harness）独立推进以下 BBS 任务：\n- 任务编号：BBS-58805",
      updateTime: "2026-12-24T07:02:40Z",
    },
  };
  const convForkUnrelated = {
    id: "9574e83c-fork",
    metadata: { tags: ["bbs-auto", "bbs:58805"] },
    annotations: { archived: false, title: "[🚀 待发版] 本地并发服务与内存守护全局升级评审" },
    state: {
      summary: "请按本工作空间的默认研发流程（Project Dev Harness）独立推进以下 BBS 任务：\n- 任务编号：BBS-58805",
      updateTime: "2026-12-24T07:24:15Z",
    },
  };
  const convForkOtherBbs = {
    id: "fork-other-bbs",
    metadata: { tags: ["bbs-auto", "bbs:58805"] },
    annotations: { archived: false, title: "[⚙️ 进行中] BBS-59999 另一个关联需求" },
    state: {
      summary: "请按本工作空间的默认研发流程（Project Dev Harness）独立推进以下 BBS 任务：\n- 任务编号：BBS-58805",
      updateTime: "2026-12-24T07:30:00Z",
    },
  };

  // 1. Even without dispatcherState/harness/watchedTask, diverged forks never beat convOrig
  const hit1 = pickTargetConversation("58805", [convForkOtherBbs, convForkUnrelated, convOrig]);
  assert.equal(hit1.conversation.id, "c3df3796-orig");

  // 2. Even if convOrig was archived, diverged forks (via dispatcherState or bbs:none) must NOT be misrouted
  const archivedOrig = { ...convOrig, annotations: { ...convOrig.annotations, archived: true } };
  const hitArchived = pickTargetConversation("58805", [convForkOtherBbs, convForkUnrelated, archivedOrig], {
    dispatched: { "58805": { conversation_id: "c3df3796-orig" } },
  });
  assert.equal(hitArchived, null);

  // 3. T=0s immediate fork BEFORE title rename: pinned watched_conv and harness_session protect original owner
  const convForkJustCreated = {
    id: "fork-t0-unrenamed",
    metadata: { tags: ["bbs-auto", "bbs:58805"] },
    annotations: { archived: false, title: "[🚀 待发版] BBS-58805 开票页面显示供货商信息" },
    state: { updateTime: "2026-12-24T07:35:00Z" },
  };
  const harnessMap = new Map([
    [
      hashAntigravitySession("c3df3796-orig"),
      { task_id: "BBS-58805", bbs_num: "58805", workspace_dir: "/ws", mtime_ms: 1700000000000 },
    ],
  ]);
  const hitT0Harness = pickTargetConversation("58805", [convForkJustCreated, convOrig], null, {
    harnessSessionByHash: harnessMap,
  });
  assert.equal(hitT0Harness.conversation.id, "c3df3796-orig");
  assert.equal(hitT0Harness.source, "harness_session");

  const hitT0Pinned = pickTargetConversation("58805", [convForkJustCreated, convOrig], null, {
    watchedTask: { antigravity_conversation_id: "c3df3796-orig", registered_conv_at: "2026-12-24T07:02:00Z" },
  });
  assert.equal(hitT0Pinned.conversation.id, "c3df3796-orig");
  assert.equal(hitT0Pinned.source, "watched_conv");

  // 4. Same-task continuation fork that explicitly keeps BBS-54339 in title AND advances lifecycle stage (verify -> release) wins
  const oldVerify = {
    id: "old-54339",
    metadata: { tags: ["bbs-auto", "bbs:54339"] },
    annotations: { archived: false, title: "[🧪 待验收] BBS-54339 客户利润分析" },
    state: { updateTime: "2026-12-22T07:21:00Z" },
  };
  const contRelease = {
    id: "cont-54339",
    metadata: { tags: ["bbs-auto", "bbs:54339"] },
    annotations: { archived: false, title: "[🚀 待发版] BBS-54339 客户利润分析" },
    state: { updateTime: "2026-12-23T08:00:00Z" },
  };
  const oldHarnessMap = new Map([
    [
      hashAntigravitySession("old-54339"),
      { task_id: "BBS-54339", bbs_num: "54339", workspace_dir: "/ws", mtime_ms: 1690000000000 },
    ],
  ]);
  const hitCont = pickTargetConversation("54339", [oldVerify, contRelease], null, {
    harnessSessionByHash: oldHarnessMap,
  });
  assert.equal(hitCont.conversation.id, "cont-54339");
});

test("cmdRegister persists explicit --antigravity-conv-id into watched_tasks and release_tracking", async () => {
  const tmpDir = await mkdtemp(join(tmpdir(), "watcher-conv-pin-"));
  try {
    const statePath = join(tmpDir, "state.json");
    const cfgPath = join(tmpDir, "config.json");
    await writeFile(cfgPath, JSON.stringify(BASE_CONFIG));
    const init = defaultState();
    init.release_tracking["BBS-58805"] = {
      task_id: "BBS-58805",
      required_repos: ["pf-backend"],
      merged_repos: { "pf-backend": "2026-12-24T07:04:00Z" },
      deployed_apps: {},
      deployed_repos: {},
      status: "merged",
    };
    await saveStateAtomic(init, statePath);

    const regRes = await cmdRegister({
      configPath: cfgPath,
      statePath,
      task: "58805",
      mr: "pf-backend:3069,senguo-pf-easy-mobile:1702",
      reviewer: "郁晓骏",
      antigravityConvId: "c3df3796-93cd-400d-9f87-e9bc3feebba4",
      round: 1,
    });
    assert.equal(regRes.ok, true);
    assert.equal(regRes.task.antigravity_conversation_id, "c3df3796-93cd-400d-9f87-e9bc3feebba4");

    const saved = await loadState(statePath);
    assert.equal(
      saved.watched_tasks["BBS-58805"].antigravity_conversation_id,
      "c3df3796-93cd-400d-9f87-e9bc3feebba4"
    );
    assert.equal(
      saved.release_tracking["BBS-58805"].antigravity_conversation_id,
      "c3df3796-93cd-400d-9f87-e9bc3feebba4"
    );
  } finally {
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test("evaluateDispatchGuard enforces 3-round circuit breaker and max_concurrent queuing", () => {
  const state = defaultState();
  state.watched_tasks["BBS-59445"] = { task_id: "BBS-59445", auto_fix_round: 3 };
  const cb = evaluateDispatchGuard({
    taskId: "BBS-59445",
    intent: "review_feedback",
    state,
    config: BASE_CONFIG,
  });
  assert.equal(cb.decision, "circuit_break");

  const cbPass = evaluateDispatchGuard({
    taskId: "BBS-59445",
    intent: "review_passed",
    state,
    config: BASE_CONFIG,
  });
  assert.equal(cbPass.decision, "dispatch");

  const nowMs = Date.now();
  state.active_triggers["BBS-1"] = { triggered_at: new Date(nowMs).toISOString() };
  state.active_triggers["BBS-2"] = { triggered_at: new Date(nowMs).toISOString() };
  const queued = evaluateDispatchGuard({
    taskId: "BBS-3",
    intent: "review_feedback",
    state,
    config: BASE_CONFIG,
    nowMs,
  });
  assert.equal(queued.decision, "queue");
});

test("parseBackoffDelay honors terminal_hold, retry_after_seconds, cooldown, non-retryable", () => {
  assert.equal(parseBackoffDelay("status: terminal_hold", 1).delayMs, 3600_000);
  assert.equal(parseBackoffDelay("retry_after_seconds=42", 1).delayMs, 42_000);
  assert.equal(parseBackoffDelay("in cooldown", 1).delayMs, 300_000);
  assert.equal(parseBackoffDelay("retryable=false", 1).delayMs, 1800_000);
  assert.equal(parseBackoffDelay("socket reset", 1).delayMs, 5_000);
  assert.equal(parseBackoffDelay("socket reset", 3).delayMs, 60_000);
});

test("buildTriggerPrompt omits schedule hint and includes watcher register command", () => {
  const prompt = buildTriggerPrompt({
    taskId: "BBS-59445",
    entry: { name: "批次搜索", mr_urls: ["https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3019"], mr_refs: [], branch: "lxl/test" },
    watched: null,
    intent: "review_feedback",
    messages: [{ message_id: "m1", create_time: "2026-12-22T10:00:00Z", combined_text: "少了个判空", has_media: false }],
    reviewerName: "王审查",
    reviewerOpenId: "rev_1",
    conversationId: "cid_1",
    chatType: "direct",
    autoFixRound: 1,
    config: BASE_CONFIG,
  });
  assert.ok(prompt.includes("watcher.mjs register"));
  assert.ok(prompt.includes('--mr "pf-backend:3019"'));
  assert.ok(prompt.includes("1/3"));
  assert.ok(prompt.includes("后续由 Watcher 自动唤醒"));
  assert.ok(!prompt.includes("5 分钟"));
  assert.ok(!prompt.includes("schedule"));
});

test("buildSelfDmArgs includes --yes to avoid interactive hang", () => {
  const args = buildSelfDmArgs("open_123", "hello");
  assert.ok(args.includes("--yes"));
  assert.ok(args.includes("--open-dingtalk-id"));
  assert.ok(args.includes("open_123"));
});

test("extractBbsFromPrViewOutput extracts BBS ID from Codeup PR title and body URL", () => {
  const sampleTitle = "title:\t#20261222#59449#修复线上订货线索SLS查询SQL兼容性并支持分批全量推送【批发后端】";
  assert.equal(extractBbsFromPrViewOutput(sampleTitle), "59449");

  const sampleBody = "## 1. 任务链接\n[59449：线上订货用户点击行为](https://bbs.senguo.cc/api/s/d/59449?t=a&s=cms)";
  assert.equal(extractBbsFromPrViewOutput(sampleBody), "59449");

  assert.equal(extractBbsFromPrViewOutput("no task link here"), "");
});

test("selectCatchupMessages strictly cuts off at watermark and never replays older history", () => {
  const newestFirst = [
    { messageId: "m_r3", createTime: "2026-12-22 11:12:36", sender: "郁晓骏", senderId: "open_rev", text: "R3" },
    { messageId: "m_wm", createTime: "2026-12-22 11:04:01", sender: "刘学林", senderId: "open_self", text: "R2 reply" },
    { messageId: "m_r2", createTime: "2026-12-22 10:58:53", sender: "郁晓骏", senderId: "open_rev", text: "R2" },
    { messageId: "m_old", createTime: "2026-12-21 17:57:31", sender: "郁晓骏", senderId: "open_rev", text: "yesterday" },
  ];

  // 1. Watermark found: ONLY m_r3 returned, with senderId mapped
  const res1 = selectCatchupMessages(newestFirst, { watermarkId: "m_wm", processedIds: {} });
  assert.equal(res1.length, 1);
  assert.equal(res1[0].messageId, "m_r3");
  assert.equal(res1[0].senderOpenDingTalkId, "open_rev");

  // 2. Already processed skipped
  const res2 = selectCatchupMessages(newestFirst, {
    watermarkId: "m_wm",
    processedIds: { m_r3: "2026-12-22T03:12:48Z" },
  });
  assert.equal(res2.length, 0);

  // 3. Watermark missing: falls back strictly to sinceIso + maxAgeMs
  const res3 = selectCatchupMessages(newestFirst, {
    watermarkId: "m_missing",
    sinceIso: "2026-12-22T11:00:00+08:00",
    nowMs: Date.parse("2026-12-22T11:15:00+08:00"),
    processedIds: {},
  });
  assert.deepEqual(
    res3.map((m) => m.messageId),
    ["m_wm", "m_r3"]
  );

  // 4. Missing watermark AND missing sinceIso: returns empty safely
  const res4 = selectCatchupMessages(newestFirst, { watermarkId: "m_missing", sinceIso: "" });
  assert.equal(res4.length, 0);
});

const CODEUP_CONFIG = {
  ...BASE_CONFIG,
  codeup: {
    enabled: true,
    sender_names: ["Codeup"],
    sender_open_ids: ["DzGd0veMPK9h3X3fD7veQXMAFBGgGnPSs"],
    merge_target_branches: ["master"],
    ignore_other_notifications: true,
    mark_deployed_suffix: "（已上线）",
    app_repo_map: {
      "批发-后端": "pf-backend",
      "批发易前端": "senguo-pf-easy-mobile",
      "批发-后台-前端": "senguo-pf-manage-frontend",
    },
  },
};

test("parseCodeupNotification handles create ignore, develop ignore, master merged, and deployed batches", () => {
  // 1. Create notification ignored
  const createMsg = flattenMessage({
    type: "user_im_message_receive_o2o_all",
    sender: "Codeup",
    sender_open_dingtalk_id: "DzGd0veMPK9h3X3fD7veQXMAFBGgGnPSs",
    content: "合并请求创建通知\n•仓库: pf-backend\n•分支: lxl/foo -> master\n•标题: WIP: #20261222#59449#修复",
  });
  assert.equal(parseCodeupNotification(createMsg, CODEUP_CONFIG).action, "ignore");

  // 2. Non-master merge (develop) ignored
  const devMergeMsg = flattenMessage({
    type: "user_im_message_receive_o2o_all",
    sender: "Codeup",
    sender_open_dingtalk_id: "DzGd0veMPK9h3X3fD7veQXMAFBGgGnPSs",
    content: "合并请求合并通知\n•仓库: pf-backend\n•分支: lxl/foo -> develop\n•标题: #20261215#59054#结算表",
  });
  assert.equal(parseCodeupNotification(devMergeMsg, CODEUP_CONFIG).action, "ignore");

  // 3. Master merge -> mr_merged
  const masterMergeMsg = flattenMessage({
    type: "user_im_message_receive_o2o_all",
    sender: "Codeup",
    sender_open_dingtalk_id: "DzGd0veMPK9h3X3fD7veQXMAFBGgGnPSs",
    content:
      "合并请求合并通知\n•仓库: pf-backend\n•分支: lxl/代卖结算表优化261214 -> master\n•用户: 郁晓骏\n•作者: 刘学林\n•标题: #20261215#59054#代卖结算表",
  });
  const merged = parseCodeupNotification(masterMergeMsg, CODEUP_CONFIG);
  assert.equal(merged.action, "codeup_event");
  assert.equal(merged.intent, "mr_merged");
  assert.equal(merged.codeup.repo, "pf-backend");
  assert.deepEqual(merged.codeup.bbs_nums, ["59054"]);

  // 4. Deployed batch -> mr_deployed
  const deployedMsg = flattenMessage({
    type: "user_im_message_receive_o2o_all",
    sender: "Codeup",
    sender_open_dingtalk_id: "DzGd0veMPK9h3X3fD7veQXMAFBGgGnPSs",
    content:
      "「批发易前端」以下合并请求已上线：\n•#20261218#59449#线上订货用户点击行为推送【批发后端、批发易移动端、采购助手小程序】\n•#20261216#58804#新版批次管理【批发后端、批发易移动端前端】\n•#20261215#58689#开票搜索【批发后端、批发易移动端】",
  });
  const dep = parseCodeupNotification(deployedMsg, CODEUP_CONFIG);
  assert.equal(dep.action, "codeup_event");
  assert.equal(dep.intent, "mr_deployed");
  assert.equal(dep.codeup.repo, "senguo-pf-easy-mobile");
  assert.equal(dep.codeup.items.length, 3);
  assert.deepEqual(dep.codeup.items[0].declared_ends, ["批发后端", "批发易移动端", "采购助手小程序"]);
});

test("formatReleaseTitle maps merged to 待发版(已合并), deployed to 待播报, upgrades legacy 待同步, and protects completed", () => {
  assert.equal(
    formatReleaseTitle("[⚙️ 进行中] BBS-59054 结算表", { stage: "merged" }),
    "[🚀 待发版] BBS-59054 结算表（已合并）"
  );
  assert.equal(
    formatReleaseTitle("[🚀 待发版] BBS-59054 结算表（已合并）", { stage: "merged" }),
    null
  );
  assert.equal(
    formatReleaseTitle("[📣 待播报] BBS-59054 结算表", { stage: "merged" }),
    null
  );
  assert.equal(
    formatReleaseTitle("[🚀 待发版] BBS-59054 结算表（已合并）", { stage: "deployed" }),
    "[📣 待播报] BBS-59054 结算表"
  );
  assert.equal(
    formatReleaseTitle("[💬 待同步] BBS-59054 结算表", { stage: "deployed" }),
    "[📣 待播报] BBS-59054 结算表"
  );
  assert.equal(
    formatReleaseTitle("[✅ 已完成] BBS-59054 结算表", { stage: "deployed" }),
    null
  );
});

test("classifyMessage ignores casual human DM mentioning a BBS ID without review signal", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-tight-"));
  try {
    await mkdir(join(dir, ".harness/tasks/BBS-59445"), { recursive: true });
    await writeFile(
      join(dir, ".harness/tasks/BBS-59445/task.yaml"),
      `task_id: BBS-59445\nrepositories:\n  - pf-backend\nstatus: completed\nartifacts:\n  - id: m1\n    type: master_mr\n    value: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3019\n    summary: null\n`
    );
    const index = await buildTaskIndex(dir, { useCache: false });
    const casual = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "同事B",
        sender_open_dingtalk_id: "colleague_b",
        content: "BBS-59445 下午聊一下",
      }),
      config: CODEUP_CONFIG,
      taskIndex: index,
      state: defaultState(),
    });
    assert.equal(casual.action, "ignore");

    const realReview = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "同事B",
        sender_open_dingtalk_id: "colleague_b",
        content: "pf-backend !3019 这里边界少了个判空",
      }),
      config: CODEUP_CONFIG,
      taskIndex: index,
      state: defaultState(),
    });
    assert.equal(realReview.action, "trigger");
    assert.equal(realReview.intent, "review_feedback");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("formatReleaseTitle supports done stage without downgrading already done tasks", () => {
  assert.equal(
    formatReleaseTitle("[📣 待播报] BBS-59054 结算表", { stage: "done" }),
    "[✅ 已完成] BBS-59054 结算表"
  );
  assert.equal(
    formatReleaseTitle("[✅ 已完成] BBS-59054 结算表", { stage: "done" }),
    null
  );
});

test("buildPostDeployPrompt includes planPath, whitelisted shops, non-whitelist guard, and manual publish gate", () => {
  const prompt = buildPostDeployPrompt({
    taskId: "BBS-59445",
    entry: { name: "批次管理搜索", mr_urls: ["https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3019"] },
    deployedApps: ["批发-后端", "批发-后台-前端"],
    deployedRepos: ["pf-backend", "senguo-pf-manage-frontend"],
    prepareResult: {
      ok: true,
      stage: "ready_for_confirmation",
      planPath: "/tmp/release-broadcast-plan.json",
    },
    prodTestShops: {
      defaults: { new_goods: 14473, legacy_goods: 1602 },
      shops: [
        { shop_id: 14473, shop_name: "森果云批发新版演示店铺", goods_mode: "new_goods" },
        { shop_id: 1602, shop_name: "森果云演示店铺", goods_mode: "legacy_goods" },
      ],
    },
  });
  assert.ok(prompt.includes("/tmp/release-broadcast-plan.json"));
  assert.ok(prompt.includes("14473"));
  assert.ok(prompt.includes("1602"));
  assert.ok(prompt.includes("严禁操作任何非白名单正式服客户店铺"));
  assert.ok(prompt.includes("严禁自动执行 `publish --yes`"));
});

test("evaluateDispatchGuard bypasses 3-round circuit breaker for post_deploy_verify while keeping concurrency queue", () => {
  const state = defaultState();
  state.watched_tasks["BBS-59445"] = { task_id: "BBS-59445", auto_fix_round: 3 };
  assert.equal(
    evaluateDispatchGuard({ taskId: "BBS-59445", intent: "post_deploy_verify", state, config: BASE_CONFIG }).decision,
    "dispatch"
  );

  const nowMs = Date.now();
  state.active_triggers["BBS-1"] = { triggered_at: new Date(nowMs).toISOString() };
  state.active_triggers["BBS-2"] = { triggered_at: new Date(nowMs).toISOString() };
  assert.equal(
    evaluateDispatchGuard({ taskId: "BBS-59445", intent: "post_deploy_verify", state, config: BASE_CONFIG, nowMs }).decision,
    "queue"
  );
});

test("resolveRequiredRepos prioritizes MR declared_ends over stale task.yaml and fails safe on unmapped ends", () => {
  const map = {
    "批发后端": "pf-backend",
    "批发易移动端": "senguo-pf-easy-mobile",
    "采购助手小程序": "cg-helper-wxapp",
  };

  // BBS-58689: task.yaml stale single-repo, MR declares backend + mobile
  const r58689 = resolveRequiredRepos({
    declaredEnds: ["批发后端", "批发易移动端"],
    entryRepos: ["pf-backend"],
    appRepoMap: map,
    fallbackRepo: "pf-backend",
  });
  assert.deepEqual(r58689, ["pf-backend", "senguo-pf-easy-mobile"]);
  assert.equal(r58689.every((r) => Boolean({ "pf-backend": true }[r])), false);

  // BBS-59449 Hotfix: task.yaml has 3 old repos, Hotfix MR declares only backend
  const r59449 = resolveRequiredRepos({
    declaredEnds: ["批发后端"],
    entryRepos: ["pf-backend", "senguo-pf-easy-mobile", "cg-helper-wxapp"],
    appRepoMap: map,
    fallbackRepo: "pf-backend",
  });
  assert.deepEqual(r59449, ["pf-backend"]);

  // Unmapped end fail-safe: must NOT be dropped silently when declaredEnds exceeds entryRepos
  const rUnmapped = resolveRequiredRepos({
    declaredEnds: ["批发后端", "神秘新终端"],
    entryRepos: ["pf-backend"],
    appRepoMap: map,
    fallbackRepo: "pf-backend",
  });
  assert.deepEqual(rUnmapped, ["pf-backend", "unmapped:神秘新终端"]);

  // Exact MR repos fallback: when entryRepos already covers all declared end counts (e.g. alias drift in MR title)
  const rAliasCovered = resolveRequiredRepos({
    declaredEnds: ["批发后端", "批发移动端", "批发管理后台"],
    entryRepos: ["pf-backend", "senguo-pf-easy-mobile", "senguo-pf-manage-frontend"],
    appRepoMap: map,
    fallbackRepo: "pf-backend",
  });
  assert.deepEqual(rAliasCovered, ["pf-backend", "senguo-pf-easy-mobile", "senguo-pf-manage-frontend"]);

  // Fallback to entryRepos when MR title has no 【...】
  const rFallback = resolveRequiredRepos({
    declaredEnds: [],
    entryRepos: ["pf-backend", "senguo-pf-manage-frontend"],
    appRepoMap: map,
    fallbackRepo: "pf-backend",
  });
  assert.deepEqual(rFallback, ["pf-backend", "senguo-pf-manage-frontend"]);
});

test("parseCodeupNotification mr_merged extracts declared_ends from title line", () => {
  const msg = flattenMessage({
    type: "user_im_message_receive_o2o_all",
    sender: "Codeup",
    sender_open_dingtalk_id: "DzGd0veMPK9h3X3fD7veQXMAFBGgGnPSs",
    content:
      "合并请求合并通知\n•仓库: pf-backend\n•分支: lxl/test -> master\n•用户: 郁晓骏\n•作者: 刘学林\n•标题: #20261221#58689#新货品模式开票搜索【批发后端、批发易移动端】",
  });
  const parsed = parseCodeupNotification(msg, CODEUP_CONFIG);
  assert.equal(parsed.action, "codeup_event");
  assert.equal(parsed.intent, "mr_merged");
  assert.deepEqual(parsed.codeup.declared_ends, ["批发后端", "批发易移动端"]);
});

test("unwrapConversation and computePrunedTriggerIds handle top-level GetConversation payload and prune IDLE slots after 45s", async () => {
  // Top-level GetConversation response (no .conversation wrapper)
  const topLevel = { id: "conv-1", state: { runState: "RUN_STATE_IDLE" }, annotations: { title: "BBS-59445" } };
  const wrapped = { conversation: topLevel };
  assert.equal(unwrapConversation(topLevel)?.id, "conv-1");
  assert.equal(unwrapConversation(wrapped)?.id, "conv-1");
  assert.equal(unwrapConversation({ unavailable: true }), null);

  const nowMs = Date.parse("2026-12-22T10:00:00Z");
  const active = {
    "BBS-59445": {
      conversation_id: "conv-idle-top",
      triggered_at: "2026-12-22T09:58:00Z", // 120s ago (>45s)
      status: "running",
    },
    "BBS-59446": {
      conversation_id: "conv-empty-runstate",
      triggered_at: "2026-12-22T09:58:30Z", // 90s ago (>45s), omitted proto3 enum ""
      status: "running",
    },
    "BBS-59447": {
      conversation_id: "conv-still-running",
      triggered_at: "2026-12-22T09:58:00Z",
      status: "running",
    },
    "BBS-59448": {
      conversation_id: "conv-grace-period",
      triggered_at: "2026-12-22T09:59:40Z", // 20s ago (<45s grace)
      status: "running",
    },
  };
  const pruned = await computePrunedTriggerIds(active, {
    nowMs,
    fetchConversation: async (id) => {
      if (id === "conv-idle-top") return { id, state: { runState: "RUN_STATE_IDLE" } };
      if (id === "conv-empty-runstate") return { id, state: {} };
      if (id === "conv-still-running") return { id, state: { runState: "RUN_STATE_RUNNING" } };
      return { id, state: { runState: "RUN_STATE_IDLE" } };
    },
  });
  assert.deepEqual(pruned.sort(), ["BBS-59445", "BBS-59446"]);
});

test("shouldSkipPostDeployDispatch blocks stale queued post_deploy_verify after broadcast while allowing newer hotfix deploys", () => {
  const state = defaultState();
  state.release_tracking["BBS-59054"] = {
    task_id: "BBS-59054",
    status: "completed",
    broadcasted_at: "2026-12-22T09:13:12.877Z",
  };

  // Stale item enqueued at 08:21 before 09:13 broadcast -> MUST skip
  const staleSkip = shouldSkipPostDeployDispatch({
    taskId: "BBS-59054",
    item: {
      intent: "post_deploy_verify",
      enqueued_at: "2026-12-22T08:21:23.000Z",
    },
    state,
    targetConv: { annotations: { title: "[✅ 已完成] BBS-59054 结算表" } },
  });
  assert.equal(staleSkip.skip, true);

  // Brand-new hotfix item enqueued at 11:00 after 09:13 broadcast (when release_tracking reset to deployed) -> MUST allow
  state.release_tracking["BBS-59054"].status = "deployed";
  const hotfixAllow = shouldSkipPostDeployDispatch({
    taskId: "BBS-59054",
    item: {
      intent: "post_deploy_verify",
      enqueued_at: "2026-12-22T11:00:00.000Z",
    },
    state,
    targetConv: { annotations: { title: "[📣 待播报] BBS-59054 结算表" } },
  });
  assert.equal(hotfixAllow.skip, false);
});

test("mergeRequiredRepos and partitionDeployTargets accumulate active repos and separate mini-program/tablet manual ends", () => {
  // Active uncompleted release accumulates repos instead of letting a partial hotfix overwrite
  assert.deepEqual(
    mergeRequiredRepos({
      prevRequired: ["pf-backend", "senguo-pf-easy-mobile", "cg-helper-wxapp"],
      prevStatus: "partially_deployed",
      nextRequired: ["pf-backend"],
    }),
    ["pf-backend", "senguo-pf-easy-mobile", "cg-helper-wxapp"]
  );

  // Completed release resets cleanly for a subsequent single-repo hotfix
  assert.deepEqual(
    mergeRequiredRepos({
      prevRequired: ["pf-backend", "senguo-pf-easy-mobile", "cg-helper-wxapp"],
      prevStatus: "completed",
      nextRequired: ["pf-backend"],
    }),
    ["pf-backend"]
  );

  const part = partitionDeployTargets(
    ["pf-backend", "senguo-pf-easy-mobile", "cg-helper-wxapp"],
    ["cg-helper-wxapp", "pf-owner-wxapp", "pf_cashier_tablet"]
  );
  assert.deepEqual(part.autoDeployRepos, ["pf-backend", "senguo-pf-easy-mobile"]);
  assert.deepEqual(part.manualRepos, ["cg-helper-wxapp"]);

  const prompt = buildPostDeployPrompt({
    taskId: "BBS-59449",
    entry: { name: "线上订货点击推送", mr_urls: [] },
    deployedApps: ["批发-后端", "批发易前端"],
    deployedRepos: ["pf-backend", "senguo-pf-easy-mobile"],
    manualReleaseRepos: part.manualRepos,
  });
  assert.ok(prompt.includes("cg-helper-wxapp"));
  assert.ok(prompt.includes("需人工确认发版的客户端/小程序仓库"));
});

test("cmdCompleteBroadcast atomically marks release completed and clears active_triggers & pending_queue", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-cb-"));
  const statePath = join(dir, "state.json");
  try {
    const s = defaultState();
    s.watched_tasks["BBS-59054"] = { task_id: "BBS-59054", status: "waiting_review", auto_fix_round: 1 };
    s.release_tracking["BBS-59054"] = { task_id: "BBS-59054", status: "post_deploy_verifying" };
    s.active_triggers["BBS-59054"] = { conversation_id: "c1", triggered_at: new Date().toISOString(), status: "running" };
    s.pending_queue = [
      { task_id: "BBS-59054", intent: "post_deploy_verify" },
      { task_id: "BBS-59999", intent: "review_feedback" },
    ];
    await saveStateAtomic(s, statePath);

    const res = await cmdCompleteBroadcast({ task: "59054", statePath });
    assert.equal(res.ok, true);
    assert.equal(res.cleared_active_trigger, true);
    assert.equal(res.removed_from_queue, 1);

    const after = await loadState(statePath);
    assert.equal(after.release_tracking["BBS-59054"].status, "completed");
    assert.ok(after.release_tracking["BBS-59054"].broadcasted_at);
    assert.equal(after.watched_tasks["BBS-59054"].status, "passed");
    assert.equal(after.active_triggers["BBS-59054"], undefined);
    assert.equal(after.pending_queue.length, 1);
    assert.equal(after.pending_queue[0].task_id, "BBS-59999");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("classifyMessage treats '没问题，建议直接合并' & 'LGTM，建议合入 master' as review_passed while catching '建议改'", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-pass-"));
  try {
    await mkdir(join(dir, ".harness/tasks/BBS-59445"), { recursive: true });
    await writeFile(
      join(dir, ".harness/tasks/BBS-59445/task.yaml"),
      `task_id: BBS-59445\nrepositories:\n  - pf-backend\nstatus: completed\nartifacts:\n  - id: m1\n    type: master_mr\n    value: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3019\n    summary: null\n`
    );
    const index = await buildTaskIndex(dir, { useCache: false });
    const state = defaultState();

    for (const text of ["!3019 看完了，整体没问题，建议直接合并", "BBS-59445 LGTM，建议合入 master"]) {
      const res = classifyMessage({
        msg: flattenMessage({
          type: "user_im_message_receive_o2o_all",
          sender: "王审查",
          sender_open_dingtalk_id: "rev_1",
          content: text,
        }),
        config: BASE_CONFIG,
        taskIndex: index,
        state,
      });
      assert.equal(res.action, "trigger", text);
      assert.equal(res.intent, "review_passed", text);
    }

    const fbRes = classifyMessage({
      msg: flattenMessage({
        type: "user_im_message_receive_o2o_all",
        sender: "王审查",
        sender_open_dingtalk_id: "rev_1",
        content: "!3019 整体没问题，这里命名建议改清晰一点",
      }),
      config: BASE_CONFIG,
      taskIndex: index,
      state,
    });
    assert.equal(fbRes.intent, "review_feedback");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("buildTaskIndex indexes multiple workspaces and cmdRegister auto-fills reviewer identity from directory", async () => {
  const ws1 = await mkdtemp(join(tmpdir(), "rw-ws1-"));
  const ws2 = await mkdtemp(join(tmpdir(), "rw-ws2-"));
  const cfgDir = await mkdtemp(join(tmpdir(), "rw-cfg-"));
  try {
    await mkdir(join(ws1, ".harness/tasks/BBS-11111"), { recursive: true });
    await mkdir(join(ws2, ".harness/tasks/BBS-22222"), { recursive: true });
    await writeFile(join(ws1, ".harness/tasks/BBS-11111/task.yaml"), "task_id: BBS-11111\nupdated_at: 2026-12-20T00:00:00Z\n");
    await writeFile(join(ws2, ".harness/tasks/BBS-22222/task.yaml"), "task_id: BBS-22222\nupdated_at: 2026-12-21T00:00:00Z\n");

    const idx = await buildTaskIndex([ws1, ws2], { useCache: false });
    assert.equal(idx.byBbsNum.get("11111")?.workspace_dir, ws1);
    assert.equal(idx.byBbsNum.get("22222")?.workspace_dir, ws2);

    const configPath = join(cfgDir, "config.json");
    const statePath = join(cfgDir, "state.json");
    await writeFile(
      configPath,
      JSON.stringify({
        reviewer_directory: {
          "郁晓骏": {
            open_dingtalk_id: "open_yuxiaojun",
            dingtalk_conversation_id: "cid_yuxiaojun",
          },
        },
      })
    );
    const reg = await cmdRegister({
      configPath,
      statePath,
      task: "BBS-22222",
      mr: "pf-backend:3100",
      reviewer: "郁晓骏",
      reviewerOpenId: "",
      convId: "",
      chatType: "direct",
      lastMsgId: "",
      round: 0,
    });
    assert.equal(reg.ok, true);
    assert.equal(reg.task.reviewer_open_id, "open_yuxiaojun");
    assert.equal(reg.task.dingtalk_conversation_id, "cid_yuxiaojun");
    assert.deepEqual(
      resolveReviewerIdentity("郁晓骏", { reviewer_directory: { "郁晓骏": { open_dingtalk_id: "open_yuxiaojun" } } }, {}),
      { reviewer_open_id: "open_yuxiaojun", dingtalk_conversation_id: "" }
    );
  } finally {
    await rm(ws1, { recursive: true, force: true });
    await rm(ws2, { recursive: true, force: true });
    await rm(cfgDir, { recursive: true, force: true });
  }
});

test("isReleaseReadyForPostDeploy handles mixed auto-deploy + manual-release repos and classifyMessage matches processing tasks", () => {
  const manual = ["cg-helper-wxapp", "pf_cashier_tablet"];
  // Mixed: server deployed, client NOT merged -> false
  assert.equal(
    isReleaseReadyForPostDeploy({
      requiredRepos: ["pf-backend", "cg-helper-wxapp"],
      mergedRepos: { "pf-backend": "t1" },
      deployedRepos: { "pf-backend": "t2" },
      manualReleaseRepos: manual,
    }),
    false
  );
  // Mixed: client merged, server NOT deployed -> false
  assert.equal(
    isReleaseReadyForPostDeploy({
      requiredRepos: ["pf-backend", "cg-helper-wxapp"],
      mergedRepos: { "pf-backend": "t1", "cg-helper-wxapp": "t2" },
      deployedRepos: {},
      manualReleaseRepos: manual,
    }),
    false
  );
  // Mixed: server deployed AND client merged -> true
  assert.equal(
    isReleaseReadyForPostDeploy({
      requiredRepos: ["pf-backend", "cg-helper-wxapp"],
      mergedRepos: { "pf-backend": "t1", "cg-helper-wxapp": "t2" },
      deployedRepos: { "pf-backend": "t3" },
      manualReleaseRepos: manual,
    }),
    true
  );
  // Unmapped end -> fail-safe false
  assert.equal(
    isReleaseReadyForPostDeploy({
      requiredRepos: ["pf-backend", "unmapped:新应用"],
      mergedRepos: { "pf-backend": "t1" },
      deployedRepos: { "pf-backend": "t2" },
      manualReleaseRepos: manual,
    }),
    false
  );

  // Follow-up reviewer message without explicit anchor still matches task in 'processing' status
  const state = defaultState();
  state.watched_tasks["BBS-59999"] = {
    task_id: "BBS-59999",
    mr_refs: [{ repo: "pf-backend", id: "3999" }],
    reviewer_name: "郁晓骏",
    reviewer_open_id: "open_yuxiaojun",
    dingtalk_conversation_id: "cid_direct_yxj",
    chat_type: "direct",
    status: "processing",
  };
  const taskIndex = {
    entries: [{ task_id: "BBS-59999", bbs_num: "59999", mr_refs: [{ repo: "pf-backend", id: "3999" }] }],
    byBbsNum: new Map([["59999", { task_id: "BBS-59999", bbs_num: "59999", mr_refs: [{ repo: "pf-backend", id: "3999" }] }]]),
    byRepoMr: new Map(),
    byMrId: new Map(),
    knownRepos: new Set(["pf-backend"]),
  };
  const msg = flattenMessage({
    type: "user_im_message_receive_o2o_all",
    message_id: "m_followup",
    conversation_id: "cid_direct_yxj",
    sender: "郁晓骏",
    sender_open_dingtalk_id: "open_yuxiaojun",
    content: "另外第三处事务回滚边界也麻烦顺便修一下",
    chat_type: "direct",
  });
  const verdict = classifyMessage({ msg, config: BASE_CONFIG, taskIndex, state });
  assert.equal(verdict.action, "trigger");
  assert.equal(verdict.target?.task_id, "BBS-59999");
});

test("handleCodeupEvent processes mr_merged cleanly without ReferenceError and records merged_repos & processed_message_ids", async () => {
  const dir = await mkdtemp(join(tmpdir(), "watcher-codeup-merged-"));
  try {
    const statePath = join(dir, "state.json");
    const taskIndex = {
      entries: [{ task_id: "BBS-59888", bbs_num: "59888", mr_refs: [{ repo: "pf-backend", id: "3200" }, { repo: "cg-helper-wxapp", id: "90" }] }],
      byBbsNum: new Map([
        [
          "59888",
          {
            task_id: "BBS-59888",
            bbs_num: "59888",
            mr_refs: [
              { repo: "pf-backend", id: "3200" },
              { repo: "cg-helper-wxapp", id: "90" },
            ],
          },
        ],
      ]),
      byRepoMr: new Map(),
      byMrId: new Map(),
      knownRepos: new Set(["pf-backend", "cg-helper-wxapp"]),
    };
    const cfg = {
      ...BASE_CONFIG,
      project_id: "proj_test",
      workspace_dir: dir,
      workspace_dirs: [dir],
      bbs_dispatcher_state_path: "",
      codeup: {
        enabled: true,
        sender_names: ["Codeup"],
        merge_target_branches: ["master"],
        app_repo_map: { "批发后端": "pf-backend", "采购助手小程序": "cg-helper-wxapp" },
        manual_release_repos: ["cg-helper-wxapp"],
      },
      post_deploy: { enabled: false, mode: "off" },
    };
    const msg = {
      message_id: "msg_merged_3200",
      sender: "Codeup",
      sender_open_id: "bot_codeup",
      conversation_id: "cid_codeup",
      chat_type: "direct",
    };
    await handleCodeupEvent({
      msg,
      verdict: {
        action: "codeup_event",
        intent: "mr_merged",
        codeup: {
          repo: "pf-backend",
          author: "刘学林",
          merger: "郁晓骏",
          bbs_nums: ["59888"],
          declared_ends: ["批发后端", "采购助手小程序"],
        },
      },
      config: cfg,
      statePath,
      taskIndex,
    });
    const saved = await loadState(statePath);
    assert.ok(saved.processed_message_ids["msg_merged_3200"]);
    assert.deepEqual(saved.release_tracking["BBS-59888"].required_repos.sort(), ["cg-helper-wxapp", "pf-backend"]);
    assert.equal(saved.release_tracking["BBS-59888"].status, "partially_merged");

    // Also test Codeup mr_merged notification WITHOUT BBS ID in title, resolved via byRepoMr
    taskIndex.byRepoMr.set("cg-helper-wxapp:90", {
      task_id: "BBS-59888",
      bbs_num: "59888",
      mr_refs: [
        { repo: "pf-backend", id: "3200" },
        { repo: "cg-helper-wxapp", id: "90" },
      ],
    });
    const noBbsMsg = {
      message_id: "msg_merged_90_nobbs",
      sender: "Codeup",
      sender_open_id: "bot_codeup",
      conversation_id: "cid_codeup",
      chat_type: "direct",
      combined_text: [
        "合并请求合并通知",
        "仓库：cg-helper-wxapp",
        "分支：lxl/fix -> master",
        "作者：刘学林",
        "用户：郁晓骏",
        "标题：补充小程序手工上线改动 (!90)",
      ].join("\n"),
    };
    const parsedNoBbs = parseCodeupNotification(noBbsMsg, cfg);
    assert.equal(parsedNoBbs?.action, "codeup_event");
    assert.equal(parsedNoBbs?.intent, "mr_merged");
    await handleCodeupEvent({
      msg: noBbsMsg,
      verdict: parsedNoBbs,
      config: cfg,
      statePath,
      taskIndex,
    });
    const saved2 = await loadState(statePath);
    assert.equal(saved2.release_tracking["BBS-59888"].status, "merged");
    assert.ok(saved2.release_tracking["BBS-59888"].merged_repos["cg-helper-wxapp"]);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("buildWorkspaceProjectMap & resolveFallbackProjectId combine static config with harness inference", () => {
  const convWs3 = "conv-ws3-harness";
  const harnessByHash = new Map([
    [
      hashAntigravitySession(convWs3),
      { task_id: "BBS-60001", bbs_num: "60001", workspace_dir: "/work/pf_ws3", mtime_ms: 2000 },
    ],
  ]);
  const conversations = [
    { id: convWs3, metadata: { projectId: "proj-ws3" }, state: { updateTime: "2026-12-25T06:00:00Z" } },
    { id: "conv-outside", metadata: { projectId: "outside-of-project" }, state: {} },
  ];
  const cfg = {
    workspace_dir: "/work/pf_ws2",
    project_id: "proj-ws2",
    workspace_projects: {
      "/work/pf_ws2": "proj-ws2",
      "/work/pf_ws1": "proj-ws1",
    },
  };

  const { byWorkspace, allowedProjectIds } = buildWorkspaceProjectMap(cfg, conversations, harnessByHash);
  assert.equal(byWorkspace.get("/work/pf_ws2"), "proj-ws2");
  assert.equal(byWorkspace.get("/work/pf_ws1"), "proj-ws1");
  assert.equal(byWorkspace.get("/work/pf_ws3"), "proj-ws3");
  assert.ok(allowedProjectIds.has("proj-ws1"));
  assert.ok(allowedProjectIds.has("proj-ws2"));
  assert.ok(allowedProjectIds.has("proj-ws3"));
  assert.ok(!allowedProjectIds.has("outside-of-project"));

  assert.equal(
    resolveFallbackProjectId({ config: cfg, workspaceDir: "/work/pf_ws1", conversations, harnessSessionByHash: harnessByHash }),
    "proj-ws1"
  );
  assert.equal(
    resolveFallbackProjectId({ config: cfg, workspaceDir: "/work/pf_ws3", conversations, harnessSessionByHash: harnessByHash }),
    "proj-ws3"
  );
  assert.equal(
    resolveFallbackProjectId({ config: cfg, workspaceDir: "/work/unknown", conversations, harnessSessionByHash: harnessByHash }),
    "proj-ws2"
  );
});

test("pickTargetConversation guards weak title matches by allowedProjectIds while passing harness-bound cross-project sessions", () => {
  const allowed = new Set(["proj-ws2", "proj-ws1"]);

  // 1) Unrelated audit project mentioning 58138 in title must NOT hijack weak title matching
  const onlyAudit = [
    {
      id: "conv-audit",
      metadata: { projectId: "proj-audit", tags: [] },
      annotations: { title: "排查 58138 派发异常", archived: false },
      state: { updateTime: "2026-12-25T06:40:00Z" },
    },
  ];
  assert.equal(
    pickTargetConversation("58138", onlyAudit, null, { allowedProjectIds: allowed, preferredProjectId: "proj-ws1" }),
    null
  );

  // 2) Cross-project pf_ws1 conversation is matched and preferred over pf_ws2 on equal title tier
  const multiWs = [
    ...onlyAudit,
    {
      id: "conv-ws2-title",
      metadata: { projectId: "proj-ws2", tags: [] },
      annotations: { title: "[⚙️ 进行中] 58138 讨论", archived: false },
      state: { updateTime: "2026-12-25T06:45:00Z" },
    },
    {
      id: "conv-ws1-orig",
      metadata: { projectId: "proj-ws1", tags: [] },
      annotations: { title: "[🚀 待发版] 58138 到货质检场景", archived: false },
      state: { updateTime: "2026-12-25T06:10:00Z" },
    },
  ];
  const hitWs1 = pickTargetConversation("58138", multiWs, null, {
    allowedProjectIds: allowed,
    preferredProjectId: "proj-ws1",
  });
  assert.equal(hitWs1?.conversation?.id, "conv-ws1-orig");

  // 3) Unconfigured future pf_ws3 session with strong .harness binding bypasses allowedProjectIds
  const ws3ConvId = "conv-ws3-bound";
  const harnessByHash = new Map([
    [
      hashAntigravitySession(ws3ConvId),
      { task_id: "BBS-61111", bbs_num: "61111", workspace_dir: "/work/pf_ws3", mtime_ms: 5000 },
    ],
  ]);
  const ws3Convs = [
    {
      id: ws3ConvId,
      metadata: { projectId: "proj-ws3-unconfigured", tags: [] },
      annotations: { title: "[⚙️ 进行中] 61111 新需求", archived: false },
      state: { updateTime: "2026-12-25T06:50:00Z" },
    },
  ];
  const hitWs3 = pickTargetConversation("61111", ws3Convs, null, {
    harnessSessionByHash: harnessByHash,
    allowedProjectIds: allowed,
    preferredProjectId: "proj-ws2",
  });
  assert.equal(hitWs3?.conversation?.id, ws3ConvId);
  assert.equal(hitWs3?.source, "harness_session");
});


test("getWorkspaceDirs discovers sibling pf_ws* workspaces and ACTIVE_WATCH_STATUSES is exported", async () => {
  assert.ok(ACTIVE_WATCH_STATUSES instanceof Set);
  assert.ok(ACTIVE_WATCH_STATUSES.has("waiting_review"));
  const root = await mkdtemp(join(tmpdir(), "rw-ws-"));
  try {
    const ws1 = join(root, "pf_ws1");
    const ws2 = join(root, "pf_ws2");
    await mkdir(join(ws1, ".harness"), { recursive: true });
    await mkdir(join(ws2, ".harness"), { recursive: true });
    await writeFile(join(ws1, ".harness", "workspace.yaml"), "schema_version: 1\n", "utf8");
    await writeFile(join(ws2, ".harness", "workspace.yaml"), "schema_version: 1\n", "utf8");
    const dirs = getWorkspaceDirs({ workspace_dir: ws2 });
    assert.ok(dirs.includes(ws2));
    assert.ok(dirs.includes(ws1));
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test("evaluateDwsSubscriptionHealth detects missing cloud subscriptions and protects shared bus", () => {
  const activePayload = {
    bus: {
      live: {
        bus: { pid: 61826 },
        consumers: [{ pid: 61816, subscribe_id: "subId-own-1" }],
      },
    },
    subscriptions: [
      { subscribe_id: "subId-own-1", event_key: "user_im_message_receive_o2o_all", status: "active" },
    ],
  };
  const ok = evaluateDwsSubscriptionHealth({
    statusPayload: activePayload,
    expectedEventKeys: ["user_im_message_receive_o2o_all"],
    ownedSubscribeIds: new Set(["subId-own-1"]),
  });
  assert.equal(ok.healthy, true);
  assert.equal(ok.indeterminate, false);

  // Silent drop: bus alive, consumer attached, but cloud subscriptions is []
  const droppedPayload = {
    bus: {
      live: {
        bus: { pid: 3299 },
        consumers: [{ pid: 23023, subscribe_id: "subId-own-1" }],
      },
    },
    subscriptions: [],
  };
  const droppedSolo = evaluateDwsSubscriptionHealth({
    statusPayload: droppedPayload,
    expectedEventKeys: ["user_im_message_receive_o2o_all"],
    ownedSubscribeIds: new Set(["subId-own-1"]),
  });
  assert.equal(droppedSolo.healthy, false);
  assert.equal(droppedSolo.reason, "missing_cloud_subscriptions");
  assert.deepEqual(droppedSolo.missingKeys, ["user_im_message_receive_o2o_all"]);
  assert.equal(droppedSolo.busPid, 3299);
  assert.equal(droppedSolo.canResetBus, true);

  // Shared bus with another consumer -> must NOT reset bus
  const sharedPayload = {
    bus: {
      live: {
        bus: { pid: 3299 },
        consumers: [
          { pid: 23023, subscribe_id: "subId-own-1" },
          { pid: 99999, subscribe_id: "subId-other-tool" },
        ],
      },
    },
    subscriptions: [],
  };
  const droppedShared = evaluateDwsSubscriptionHealth({
    statusPayload: sharedPayload,
    expectedEventKeys: ["user_im_message_receive_o2o_all"],
    ownedSubscribeIds: new Set(["subId-own-1"]),
  });
  assert.equal(droppedShared.healthy, false);
  assert.equal(droppedShared.canResetBus, false);
  assert.equal(droppedShared.otherConsumersCount, 1);

  // Non-active subscription status must be treated as missing
  const inactivePayload = {
    bus: {
      live: {
        bus: { pid: 3299 },
        consumers: [
          { pid: 23023, subscribe_id: "subId-own-1" },
          { pid: 23023, subscribe_id: "subId-own-2" },
        ],
      },
    },
    subscriptions: [
      { subscribe_id: "subId-own-1", event_key: "user_im_message_receive_o2o_all", status: "inactive" },
      { subscribe_id: "subId-own-2", event_key: "user_im_message_receive_at", status: "active" },
    ],
  };
  const inactiveRes = evaluateDwsSubscriptionHealth({
    statusPayload: inactivePayload,
    expectedEventKeys: ["user_im_message_receive_o2o_all", "user_im_message_receive_at"],
    ownedSubscribeIds: new Set(["subId-own-1", "subId-own-2"]),
  });
  assert.equal(inactiveRes.healthy, false);
  assert.deepEqual(inactiveRes.missingKeys, ["user_im_message_receive_o2o_all"]);
  assert.equal(inactiveRes.canResetBus, true);
  assert.equal(inactiveRes.otherConsumersCount, 0);

  // Missing bus.live / consumers with stale entry.holder_pid -> must NOT reset bus (prevents killing reused PID)
  const staleEntryPayload = {
    bus: {
      entry: { holder_pid: 12345, meta: { bus_pid: 12345 } },
      live: null,
    },
    subscriptions: [],
  };
  const staleEntryRes = evaluateDwsSubscriptionHealth({
    statusPayload: staleEntryPayload,
    expectedEventKeys: ["user_im_message_receive_o2o_all"],
    ownedSubscribeIds: new Set(["subId-own-1"]),
  });
  assert.equal(staleEntryRes.healthy, false);
  assert.equal(staleEntryRes.canResetBus, false);
  assert.equal(staleEntryRes.busPid, 0);
  assert.equal(staleEntryRes.otherConsumersCount, null);

  // Invalid payload -> fail-safe indeterminate (never kill)
  const invalid = evaluateDwsSubscriptionHealth({
    statusPayload: { error: "timeout" },
    expectedEventKeys: ["user_im_message_receive_o2o_all"],
  });
  assert.equal(invalid.healthy, true);
  assert.equal(invalid.indeterminate, true);
});

test("createStreamHealthGuard enforces post_ready immediate heal, periodic 2-strike confirm, error ignore, and cooldown", async () => {
  let nowMs = 1_000_000;
  let statusMode = "missing";
  const healedCalls = [];

  const guard = createStreamHealthGuard({
    config: {
      stream_health: {
        enabled: true,
        consecutive_failures: 2,
        heal_cooldown_ms: 300_000,
      },
    },
    expectedEventKeys: ["user_im_message_receive_o2o_all"],
    getOwnedSubscribeIds: () => new Set(["subId-own-1"]),
    nowFn: () => nowMs,
    runDwsStatus: async () => {
      if (statusMode === "error") throw new Error("network timeout");
      if (statusMode === "healthy") {
        return {
          bus: { live: { bus: { pid: 5000 }, consumers: [{ subscribe_id: "subId-own-1" }] } },
          subscriptions: [{ event_key: "user_im_message_receive_o2o_all", status: "active" }],
        };
      }
      return {
        bus: { live: { bus: { pid: 5000 }, consumers: [{ subscribe_id: "subId-own-1" }] } },
        subscriptions: [],
      };
    },
    onHeal: async (info) => {
      healedCalls.push(info);
    },
  });

  // Periodic strike 1 -> wait confirm
  const r1 = await guard.check("periodic");
  assert.equal(r1.action, "warn_wait_confirm");
  assert.equal(healedCalls.length, 0);

  // Transient CLI error -> ignored, does not increment strike count
  statusMode = "error";
  const rErr = await guard.check("periodic");
  assert.equal(rErr.action, "error_ignored");
  assert.equal(healedCalls.length, 0);

  // Periodic strike 2 -> triggers heal
  statusMode = "missing";
  const r2 = await guard.check("periodic");
  assert.equal(r2.action, "healed");
  assert.equal(healedCalls.length, 1);
  assert.equal(healedCalls[0].canResetBus, true);
  assert.equal(healedCalls[0].busPid, 5000);

  // Within cooldown -> skipped even for post_ready
  nowMs += 60_000;
  const rCool = await guard.check("post_ready");
  assert.equal(rCool.action, "cooldown_skipped");
  assert.equal(healedCalls.length, 1);

  // After cooldown -> post_ready heals on first strike
  nowMs += 300_000;
  const rPost = await guard.check("post_ready");
  assert.equal(rPost.action, "healed");
  assert.equal(healedCalls.length, 2);

  // Healthy check resets state cleanly
  statusMode = "healthy";
  const rOk = await guard.check("periodic");
  assert.equal(rOk.action, "healthy");
  assert.equal(guard.getState().consecutiveUnhealthy, 0);

  // Concurrent call while inFlight is skipped
  let releaseStatus;
  const slowGuard = createStreamHealthGuard({
    config: { stream_health: { enabled: true } },
    expectedEventKeys: ["user_im_message_receive_o2o_all"],
    runDwsStatus: () =>
      new Promise((resolve) => {
        releaseStatus = () =>
          resolve({
            subscriptions: [{ event_key: "user_im_message_receive_o2o_all", status: "active" }],
          });
      }),
  });
  const p1 = slowGuard.check("periodic");
  const p2 = await slowGuard.check("periodic");
  assert.equal(p2.action, "skipped_inflight");
  releaseStatus();
  const p1Res = await p1;
  assert.equal(p1Res.action, "healthy");

  // Dynamic getExpectedEventKeys & invalid numeric config fallback
  const dynGuard = createStreamHealthGuard({
    config: {
      stream_health: {
        enabled: true,
        consecutive_failures: "bad",
        heal_cooldown_ms: NaN,
      },
    },
    getExpectedEventKeys: () => [],
    runDwsStatus: async () => {
      throw new Error("should not run when no streams ready");
    },
  });
  const dynRes = await dynGuard.check("periodic");
  assert.equal(dynRes.action, "no_expected_keys");
});

test("parseDwsEventControlLine parses single-event ready, multi-event subscription, and stopped lines", () => {
  assert.deepEqual(
    parseDwsEventControlLine("[event] ready event_key=user_im_message_receive_o2o_all bus_pid=3299 subscribe_id=subId-1"),
    { type: "ready", subscribeId: "subId-1" }
  );
  assert.deepEqual(
    parseDwsEventControlLine("[event] ready event_count=2 bus_pid=3299"),
    { type: "ready", subscribeId: "" }
  );
  assert.deepEqual(
    parseDwsEventControlLine("[event] subscription event_key=user_im_message_receive_at subscribe_id=subId-2"),
    { type: "subscription_added", subscribeId: "subId-2" }
  );
  assert.deepEqual(
    parseDwsEventControlLine("[event] subscription stopped event_key=user_im_message_receive_at subscribe_id=subId-2"),
    { type: "subscription_stopped", subscribeId: "subId-2" }
  );
  assert.equal(parseDwsEventControlLine("[event] transport {\"state\":\"idle\"}"), null);
});

test("cmdRegisterSchemaApproval and pollPendingSchemaApprovals dispatch wakeup once OA reaches COMPLETED+agree", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-schema-"));
  const statePath = join(dir, "state.json");
  const cfgPath = join(dir, "config.json");
  await writeFile(cfgPath, JSON.stringify({ bins: { dws: "dws" } }), "utf8");

  const reg = await cmdRegisterSchemaApproval({
    task: "BBS-58488",
    instanceId: "INST-58488",
    workspace: "/tmp/pf_ws2",
    targetsJson: JSON.stringify([{ database: "senguopf", table: "storage_allocate_goods", columns: ["unit_type_no"], indexes: [] }]),
    statePath,
    configPath: cfgPath,
  });
  assert.equal(reg.ok, true);
  assert.equal(reg.schema_approval.status, "pending");

  const dispatched = [];
  // 1) Still RUNNING -> no dispatch
  const r1 = await pollPendingSchemaApprovals({
    config: { bins: { dws: "dws" } },
    statePath,
    taskIndex: {},
    runCmd: async () => ({ code: 0, stdout: JSON.stringify({ result: { status: "RUNNING", processInstanceResult: "" } }), stderr: "" }),
    dispatchFn: async (item) => dispatched.push(item),
  });
  assert.equal(r1.checked, 1);
  assert.equal(r1.approved, 0);
  assert.equal(dispatched.length, 0);

  // 2) COMPLETED + agree -> dispatches once and transitions to approved_dispatched
  const r2 = await pollPendingSchemaApprovals({
    config: { bins: { dws: "dws" } },
    statePath,
    taskIndex: {},
    runCmd: async () => ({ code: 0, stdout: JSON.stringify({ result: { status: "COMPLETED", processInstanceResult: "agree" } }), stderr: "" }),
    dispatchFn: async (item) => dispatched.push(item),
  });
  assert.equal(r2.approved, 1);
  assert.equal(dispatched.length, 1);
  assert.equal(dispatched[0].intent, "schema_approval_passed");
  assert.equal(dispatched[0].instance_id, "INST-58488");

  // 3) Next poll -> 0 pending, no duplicate dispatch
  const r3 = await pollPendingSchemaApprovals({
    config: { bins: { dws: "dws" } },
    statePath,
    taskIndex: {},
    runCmd: async () => { throw new Error("should not call dws when no pending entries"); },
    dispatchFn: async (item) => dispatched.push(item),
  });
  assert.equal(r3.checked, 0);

  const prompt = buildSchemaApprovalPassedPrompt({
    taskId: "BBS-58488",
    entry: { task_name: "调拨单支持选择二级单位" },
    instanceId: "INST-58488",
    targets: [{ database: "senguopf", table: "storage_allocate_goods", columns: ["unit_type_no"], indexes: [] }],
    workspaceDir: "/tmp/pf_ws2",
  });
  assert.ok(prompt.includes("migrated-settings_mysql-senguopf-prod"));
  assert.ok(prompt.includes("--schema-db-verified"));

  // Native real-time OA event path (handleOaApprovalEvent)
  await cmdRegisterSchemaApproval({
    task: "BBS-59999",
    instanceId: "INST-59999",
    workspace: "/tmp/pf_ws2",
    targetsJson: JSON.stringify([{ database: "senguopf", table: "goods", columns: ["foo"], indexes: [] }]),
    statePath,
    configPath: cfgPath,
  });
  const evDispatched = [];
  const evRes = await handleOaApprovalEvent({
    rawEvent: {
      type: "user_oa_approval_instance_finished",
      process_code: "PROC-65DA5009-9696-4169-9B61-874C092DDF79",
      process_instance_id: "INST-59999",
      status: "COMPLETED",
      result: "agree",
    },
    config: { bins: { dws: "dws" } },
    statePath,
    taskIndex: {},
    dispatchFn: async (item) => evDispatched.push(item),
  });
  assert.equal(evRes.handled, true);
  assert.equal(evRes.action, "approved_dispatched");
  assert.equal(evDispatched.length, 1);
  assert.equal(evDispatched[0].intent, "schema_approval_passed");

  // Native OA refusal event extracts rejection remark and dispatches schema_approval_rejected wakeup
  await cmdRegisterSchemaApproval({
    task: "BBS-59998",
    instanceId: "INST-59998",
    workspace: "/tmp/pf_ws2",
    targetsJson: JSON.stringify([{ database: "senguopf", table: "goods", columns: ["bar"], indexes: [] }]),
    statePath,
    configPath: cfgPath,
  });
  const rejDispatched = [];
  const rejRes = await handleOaApprovalEvent({
    rawEvent: {
      type: "user_oa_approval_instance_finished",
      process_code: "PROC-65DA5009-9696-4169-9B61-874C092DDF79",
      process_instance_id: "INST-59998",
      status: "COMPLETED",
      result: "refuse",
    },
    config: { bins: { dws: "dws" } },
    statePath,
    taskIndex: {},
    runCmd: async () => ({
      code: 0,
      stdout: JSON.stringify({
        result: {
          status: "COMPLETED",
          processInstanceResult: "refuse",
          operationRecords: [{ result: "REFUSE", remark: "大表加字段需改为停服窗口执行" }],
        },
      }),
      stderr: "",
    }),
    dispatchFn: async (item) => rejDispatched.push(item),
  });
  assert.equal(rejRes.handled, true);
  assert.equal(rejRes.action, "refused");
  assert.equal(rejRes.reject_reason, "大表加字段需改为停服窗口执行");
  assert.equal(rejDispatched.length, 1);
  assert.equal(rejDispatched[0].intent, "schema_approval_rejected");
  assert.equal(rejDispatched[0].reject_reason, "大表加字段需改为停服窗口执行");

  // Real executeDispatchItem path (without messages array) must NOT throw TypeError when ConversationService is unavailable -> queues cleanly
  const q1 = await executeDispatchItem(
    {
      task_id: "BBS-58488",
      intent: "schema_approval_passed",
      instance_id: "INST-58488",
      targets: [],
      workspace_dir: "/tmp/pf_ws2",
    },
    { config: { bins: { dws: "dws" } }, statePath, taskIndex: { byBbsNum: new Map() } }
  );
  assert.equal(q1.status, "queued");
  // Second call exercises existing.messages merge path without throwing
  const q2 = await executeDispatchItem(
    {
      task_id: "BBS-58488",
      intent: "schema_approval_passed",
      instance_id: "INST-58488",
      targets: [],
      workspace_dir: "/tmp/pf_ws2",
    },
    { config: { bins: { dws: "dws" } }, statePath, taskIndex: { byBbsNum: new Map() } }
  );
  assert.equal(q2.status, "queued");

  // Indeterminate finished event (empty result + detail fails) stays pending rather than approving
  await cmdRegisterSchemaApproval({
    task: "BBS-59997",
    instanceId: "INST-59997",
    workspace: "/tmp/pf_ws2",
    targetsJson: JSON.stringify([{ database: "senguopf", table: "goods", columns: ["baz"], indexes: [] }]),
    statePath,
    configPath: cfgPath,
  });
  const indetRes = await handleOaApprovalEvent({
    rawEvent: {
      type: "user_oa_approval_instance_finished",
      process_instance_id: "INST-59997",
      status: "COMPLETED",
      result: "",
    },
    config: { bins: { dws: "dws" } },
    statePath,
    taskIndex: {},
    runCmd: async () => ({ code: 1, stdout: "", stderr: "timeout" }),
    dispatchFn: async () => { throw new Error("must not dispatch indeterminate approval"); },
  });
  assert.equal(indetRes.handled, false);
  assert.equal(indetRes.indeterminate, true);

  // pollPendingSchemaApprovals catches runCmd rejections without aborting remaining entries
  await cmdRegisterSchemaApproval({
    task: "BBS-59996",
    instanceId: "INST-59996",
    workspace: "/tmp/pf_ws2",
    targetsJson: JSON.stringify([{ database: "senguopf", table: "goods", columns: ["qux"], indexes: [] }]),
    statePath,
    configPath: cfgPath,
  });
  const pollThrowDispatched = [];
  const pollThrowRes = await pollPendingSchemaApprovals({
    config: { bins: { dws: "dws" } },
    statePath,
    taskIndex: {},
    runCmd: async (_bin, args) => {
      if (args.includes("INST-59997")) throw new Error("timeout");
      return { code: 0, stdout: JSON.stringify({ result: { status: "COMPLETED", processInstanceResult: "agree" } }), stderr: "" };
    },
    dispatchFn: async (item) => pollThrowDispatched.push(item),
  });
  assert.equal(pollThrowRes.approved, 1);
  assert.equal(pollThrowDispatched[0].task_id, "BBS-59996");

  // pickTargetConversation honors schemaApprovalTask.antigravity_conversation_id pinning
  const pinnedPick = pickTargetConversation(
    "59996",
    [{ id: "conv-schema-pin", annotations: { title: "unrelated" }, state: {} }],
    null,
    { schemaApprovalTask: { antigravity_conversation_id: "conv-schema-pin" } }
  );
  assert.equal(pinnedPick?.conversation?.id, "conv-schema-pin");

  await rm(dir, { recursive: true, force: true });
});

test("parseCodeupNotification normalizes hyphenated app names like 批发-微前端 without matching -grey", () => {
  const cfg = {
    codeup: {
      enabled: true,
      sender_names: ["Codeup"],
      sender_open_ids: [],
      app_repo_map: {
        批发微前端: "senguo-pf-micro-front",
        "批发-后端": "pf-backend",
      },
    },
  };
  const prodRes = parseCodeupNotification(
    {
      sender: "Codeup",
      combined_text:
        "「批发-微前端」以下合并请求已上线：\n• #20261210#59052#收银结算单支持会员承担未付款垫付费用（含0元单）【批发后端、批发微前端、批发易移动端】",
    },
    cfg
  );
  assert.equal(prodRes?.intent, "mr_deployed");
  assert.equal(prodRes?.codeup?.app_name, "批发-微前端");
  assert.equal(prodRes?.codeup?.repo, "senguo-pf-micro-front");

  const greyRes = parseCodeupNotification(
    {
      sender: "Codeup",
      combined_text:
        "「批发-微前端-grey」以下合并请求已上线：\n• #20261210#59052#收银结算单支持会员承担未付款垫付费用（含0元单）【批发后端、批发微前端、批发易移动端】",
    },
    cfg
  );
  assert.equal(greyRes?.intent, "mr_deployed");
  assert.equal(greyRes?.codeup?.repo, "");
});

test("cmdRegister resets stale release_tracking and replaces old mr_refs on reopened task new iteration", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-reopen-"));
  try {
    const statePath = join(dir, "state.json");
    const configPath = join(dir, "config.json");
    await writeFile(configPath, JSON.stringify({}), "utf-8");
    const init = defaultState();
    init.watched_tasks["BBS-58805"] = {
      task_id: "BBS-58805",
      mr_refs: [
        { repo: "pf-backend", id: "3069" },
        { repo: "senguo-pf-easy-mobile", id: "1702" },
      ],
      reviewer_name: "郁晓骏",
      auto_fix_round: 2,
      status: "deployed",
    };
    init.release_tracking["BBS-58805"] = {
      task_id: "BBS-58805",
      required_repos: ["pf-backend", "senguo-pf-easy-mobile"],
      merged_repos: {},
      deployed_repos: { "pf-backend": "2026-12-24T09:48:36.539Z" },
      status: "partially_deployed",
    };
    await saveStateAtomic(init, statePath);

    const res = await cmdRegister({
      task: "BBS-58805",
      mr: "pf-backend:3243,senguo-pf-easy-mobile:1798",
      reviewer: "郁晓骏",
      round: null,
      statePath,
      configPath,
      antigravityConvId: "conv-58805",
    });
    assert.equal(res.ok, true);
    assert.equal(res.reset_release_tracking, true);
    assert.deepEqual(res.task.mr_refs, [
      { repo: "pf-backend", id: "3243" },
      { repo: "senguo-pf-easy-mobile", id: "1798" },
    ]);
    assert.equal(res.task.auto_fix_round, 0);
    assert.equal(res.task.status, "waiting_review");

    const after = await loadState(statePath);
    assert.equal(after.release_tracking["BBS-58805"], undefined);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("parseTaskYaml skips invalidated artifacts from reopened rounds and extracts reopened_at", () => {
  const yaml = `
task_id: BBS-58805
name: 开票页面需要显示供货商信息
status: completed
repositories:
  - pf-backend
  - senguo-pf-easy-mobile
artifacts:
  - id: old-mr
    stage: S5
    type: master_mr
    value: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3069
    invalidated: true
    invalidation_reason: task_reopened
  - id: old-branch
    stage: S1
    type: branch
    value: branch=lxl/old261217
    invalidated: true
  - id: new-branch
    stage: S1
    type: branch
    value: branch=lxl/new261230
  - id: new-mr
    stage: S5
    type: master_mr
    value: https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3243
reopened_at: 2026-12-30T03:52:10.679Z
`;
  const parsed = parseTaskYaml(yaml, "BBS-58805");
  assert.equal(parsed.reopened_at, "2026-12-30T03:52:10.679Z");
  assert.equal(parsed.branch, "branch=lxl/new261230");
  assert.deepEqual(parsed.mr_refs, [{ repo: "pf-backend", id: "3243" }]);
});

test("cmdRegister preserves sibling repo MR on mid-round single-repo replacement and clears pending_queue on new iteration", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-midround-"));
  try {
    const statePath = join(dir, "state.json");
    const configPath = join(dir, "config.json");
    await writeFile(configPath, JSON.stringify({}), "utf-8");
    const init = defaultState();
    init.watched_tasks["BBS-58805"] = {
      task_id: "BBS-58805",
      mr_refs: [
        { repo: "pf-backend", id: "3069" },
        { repo: "senguo-pf-easy-mobile", id: "1702" },
      ],
      reviewer_name: "郁晓骏",
      last_message_id: "old-msg-1",
      auto_fix_round: 1,
      status: "waiting_review",
    };
    init.pending_queue = [{ task_id: "BBS-58805", intent: "post_deploy_verify" }, { task_id: "BBS-99999", intent: "review_feedback" }];
    await saveStateAtomic(init, statePath);

    // Mid-round single-repo MR replacement: keep sibling easy-mobile:1702 & auto_fix_round=1
    const r1 = await cmdRegister({
      task: "BBS-58805",
      mr: "pf-backend:3100",
      reviewer: "郁晓骏",
      round: null,
      statePath,
      configPath,
    });
    assert.equal(r1.reset_release_tracking, false);
    assert.deepEqual(r1.task.mr_refs, [
      { repo: "senguo-pf-easy-mobile", id: "1702" },
      { repo: "pf-backend", id: "3100" },
    ]);
    assert.equal(r1.task.auto_fix_round, 1);

    // Mid-round single-repo replacement while release_tracking is partially_merged must preserve release_tracking & sibling repo
    const mid = await loadState(statePath);
    mid.release_tracking["BBS-58805"] = {
      task_id: "BBS-58805",
      required_repos: ["pf-backend", "senguo-pf-easy-mobile"],
      merged_repos: { "pf-backend": "2026-12-30T08:00:00Z" },
      deployed_apps: {},
      deployed_repos: {},
      status: "partially_merged",
    };
    await saveStateAtomic(mid, statePath);
    const r1b = await cmdRegister({
      task: "BBS-58805",
      mr: "senguo-pf-easy-mobile:1750",
      reviewer: "郁晓骏",
      round: null,
      statePath,
      configPath,
    });
    assert.equal(r1b.reset_release_tracking, false);
    assert.deepEqual(r1b.task.mr_refs, [
      { repo: "pf-backend", id: "3100" },
      { repo: "senguo-pf-easy-mobile", id: "1750" },
    ]);
    const midAfter = await loadState(statePath);
    assert.equal(midAfter.release_tracking["BBS-58805"]?.status, "partially_merged");

    // Full new iteration covering all repos: clears pending_queue & resets last_message_id
    const r2 = await cmdRegister({
      task: "BBS-58805",
      mr: "pf-backend:3243,senguo-pf-easy-mobile:1798",
      reviewer: "郁晓骏",
      round: null,
      statePath,
      configPath,
    });
    assert.equal(r2.reset_release_tracking, true);
    assert.equal(r2.task.last_message_id, "");
    assert.equal(r2.task.auto_fix_round, 0);
    const after = await loadState(statePath);
    assert.deepEqual(after.pending_queue.map((q) => q.task_id), ["BBS-99999"]);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("handleCodeupEvent mr_deployed resets stale watched_tasks mr_refs after reopen without prior cmdRegister", async () => {
  const dir = await mkdtemp(join(tmpdir(), "rw-reopen-deploy-"));
  try {
    const statePath = join(dir, "state.json");
    const init = defaultState();
    init.watched_tasks["BBS-58805"] = {
      task_id: "BBS-58805",
      mr_refs: [
        { repo: "pf-backend", id: "3069" },
        { repo: "senguo-pf-easy-mobile", id: "1702" },
      ],
      reviewer_name: "郁晓骏",
      auto_fix_round: 2,
      last_message_id: "old-msg-round1",
      status: "deployed",
      updated_at: "2026-12-24T09:48:36.539Z",
    };
    init.release_tracking["BBS-58805"] = {
      task_id: "BBS-58805",
      required_repos: ["pf-backend", "senguo-pf-easy-mobile"],
      merged_repos: { "pf-backend": "2026-12-24T09:00:00Z" },
      deployed_apps: {},
      deployed_repos: { "pf-backend": "2026-12-24T09:48:36.539Z" },
      status: "partially_deployed",
      updated_at: "2026-12-24T09:48:36.539Z",
    };
    await saveStateAtomic(init, statePath);

    const taskIndex = {
      byBbsNum: new Map([
        [
          "58805",
          {
            task_id: "BBS-58805",
            bbs_num: "58805",
            reopened_at: "2026-12-30T03:52:10.679Z",
            mr_refs: [{ repo: "pf-backend", id: "3243" }],
            workspace_dir: dir,
          },
        ],
      ]),
    };

    const cfg = {
      ...BASE_CONFIG,
      self: { name: "刘学林" },
      workspace_dir: dir,
      workspace_dirs: [dir],
      bbs_dispatcher_state_path: "",
      codeup: {
        app_repo_map: { "批发-后端": "pf-backend" },
        manual_release_repos: [],
      },
      post_deploy: { enabled: false },
    };

    await handleCodeupEvent({
      msg: {
        message_id: "msg-deploy-r2",
        sender_open_id: "codeup-bot",
        conversation_id: "cid-codeup",
        chat_type: "group",
      },
      verdict: {
        intent: "mr_deployed",
        codeup: {
          repo: "pf-backend",
          app_name: "批发-后端",
          items: [{ bbs_num: "58805", task_id: "BBS-58805", declared_ends: ["批发后端"] }],
        },
      },
      config: cfg,
      statePath,
      taskIndex,
    });

    const after = await loadState(statePath);
    assert.equal(after.release_tracking["BBS-58805"].status, "deployed");
    assert.deepEqual(after.release_tracking["BBS-58805"].required_repos, ["pf-backend"]);
    assert.deepEqual(after.watched_tasks["BBS-58805"].mr_refs, [{ repo: "pf-backend", id: "3243" }]);
    assert.equal(after.watched_tasks["BBS-58805"].auto_fix_round, 0);
    assert.equal(after.watched_tasks["BBS-58805"].last_message_id, "");
    assert.equal(after.watched_tasks["BBS-58805"].status, "deployed");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
