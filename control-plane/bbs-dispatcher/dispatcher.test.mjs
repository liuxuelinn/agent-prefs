import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  normalizeBbsId,
  extractAssignedAt,
  extractBbsIdFromConversation,
  filterAndSortTasks,
  computeSlotPlan,
  extractTaskRepoTargets,
  renderTemplate,
  fetchBbsViaSgCli,
  readHarnessTasks,
  readLocalTaskDirIds,
  extractBbsIdFromDirName,
  maybeSendAuthAlert,
} from "./dispatcher.mjs";

const BASE_CONFIG = {
  max_parallel: 10,
  slot_mode: "active_wip",
  bbs: {
    base_url: "https://bbs.senguo.cc",
    shop_types: ["pf"],
    workflow_statuses: [2],
    demand_types: [],
    include_tags: [],
    exclude_tags: [],
    exclude_ids: [],
    assign_dynamic_type: 19,
    priority_labels: { "4": "P0", "3": "P1", "2": "P2", "1": "P3", "0": "无优先级" },
  },
  sort: [
    { field: "level", order: "desc" },
    { field: "assigned_at", order: "desc" },
    { field: "id", order: "desc" },
  ],
  wip_detection: {
    count_harness_active: true,
    harness_terminal_statuses: ["completed", "cancelled", "archived"],
    skip_existing_harness_tasks: true,
    count_dispatched_conversations: true,
    completed_title_prefixes: ["[✅ 已完成]"],
  },
};

test("normalizeBbsId strips BBS- prefix", () => {
  assert.equal(normalizeBbsId("BBS-58418"), "58418");
  assert.equal(normalizeBbsId("bbs-59445"), "59445");
  assert.equal(normalizeBbsId(54339), "54339");
});

test("extractAssignedAt picks latest type=19 assignment to current user", () => {
  const item = {
    create_time: "2026-12-14 14:23:50",
    update_time: "2026-12-16 09:58:18",
    dynamics_list: [
      { type: 19, create_time: "2026-12-15 18:39:07", demand_label_value: "\u241f2587134" },
      { type: 19, create_time: "2026-12-16 09:43:30", demand_label_value: "2587134\u241f8690318" },
      { type: 8, create_time: "2026-12-16 09:56:57", demand_label_value: "attachments" },
    ],
  };
  assert.equal(extractAssignedAt(item, 8690318, 19), "2026-12-16 09:43:30");
});

test("filterAndSortTasks filters pf & status=2 and sorts P0 first then assigned_at desc", () => {
  const raw = [
    {
      id: 1001,
      title: "产地P0应被过滤",
      shop_type: "producer",
      workflow_status: 2,
      level: 4,
      update_time: "2026-12-16 10:00:00",
      dynamics_list: [{ type: 19, create_time: "2026-12-16 10:00:00", demand_label_value: "\u241f8690318" }],
    },
    {
      id: 58804,
      title: "批发P2较早指派",
      shop_type: "pf",
      workflow_status: 2,
      level: 2,
      update_time: "2026-12-16 09:59:07",
      dynamics_list: [{ type: 19, create_time: "2026-12-16 09:43:09", demand_label_value: "\u241f8690318" }],
    },
    {
      id: 59445,
      title: "批发P2较晚指派",
      shop_type: "pf",
      workflow_status: 2,
      level: 2,
      update_time: "2026-12-16 09:58:18",
      dynamics_list: [{ type: 19, create_time: "2026-12-16 09:43:30", demand_label_value: "2587134\u241f8690318" }],
    },
    {
      id: 54339,
      title: "批发P0",
      shop_type: "pf",
      workflow_status: 2,
      level: 4,
      update_time: "2026-11-25 17:12:39",
      dynamics_list: [{ type: 19, create_time: "2026-11-18 11:44:31", demand_label_value: "\u241f8690318" }],
    },
    {
      id: 99999,
      title: "已上线应过滤",
      shop_type: "pf",
      workflow_status: 5,
      level: 4,
      update_time: "2026-12-16 11:00:00",
    },
  ];
  const sorted = filterAndSortTasks(raw, 8690318, BASE_CONFIG);
  assert.deepEqual(
    sorted.map((t) => t.id),
    ["54339", "59445", "58804"]
  );
  assert.equal(sorted[0].priority_label, "P0");
  assert.equal(sorted[1].assigned_at, "2026-12-16 09:43:30");
  assert.equal(sorted[2].assigned_at, "2026-12-16 09:43:09");
});

test("filterAndSortTasks supports exclude_shop_types when shop_types is empty", () => {
  const cfg = {
    ...BASE_CONFIG,
    bbs: {
      ...BASE_CONFIG.bbs,
      shop_types: [],
      exclude_shop_types: ["producer"],
    },
  };
  const raw = [
    { id: 1001, title: "产地应过滤", shop_type: "producer", workflow_status: 2, level: 4, update_time: "2026-12-16 10:00:00" },
    { id: 1002, title: "批发保留", shop_type: "pf", workflow_status: 2, level: 2, update_time: "2026-12-16 09:00:00" },
    { id: 1003, title: "CMS保留", shop_type: "cms", workflow_status: 2, level: 3, update_time: "2026-12-16 09:30:00" },
  ];
  const sorted = filterAndSortTasks(raw, 8690318, cfg);
  assert.deepEqual(
    sorted.map((t) => `${t.id}:${t.shop_type}`),
    ["1003:cms", "1002:pf"]
  );
});

test("computeSlotPlan enforces max_parallel=10, deduplicates active WIP across harness & conversations", () => {
  const candidates = Array.from({ length: 12 }, (_, i) => ({
    id: String(60000 + i),
    title: `Task ${i}`,
    level: 3,
    assigned_at: `2026-12-16 10:${String(i).padStart(2, "0")}:00`,
  }));

  const harnessTasks = [
    { task_id: "BBS-53907", status: "active", task_status: "executing", current_stage: "S9" },
    { task_id: "BBS-58418", status: "active", task_status: "executing", current_stage: "S1" },
    { task_id: "BBS-60000", status: "completed", task_status: "completed", current_stage: null },
  ];

  // 1 overlapping with BBS-58418 (deduped), 1 new active dispatched conv, 1 completed conv (not counted)
  const conversations = [
    { id: "c1", metadata: { tags: ["bbs-auto", "bbs:58418"] }, annotations: { title: "[⚙️ 进行中] BBS-58418" }, state: { runState: "RUN_STATE_IDLE" } },
    { id: "c2", metadata: { tags: ["bbs-auto", "bbs:77777"] }, annotations: { title: "[🤔 待拍板] BBS-77777" }, state: { runState: "RUN_STATE_IDLE" } },
    { id: "c3", metadata: { tags: ["bbs-auto", "bbs:88888"] }, annotations: { title: "[✅ 已完成] BBS-88888" }, state: { runState: "RUN_STATE_IDLE" } },
  ];

  const state = {
    dispatched: { "60001": { id: "60001", conversation_id: "c_old" } },
    ignored: { "60002": { id: "60002", reason: "manual" } },
  };

  const plan = computeSlotPlan({ candidates, harnessTasks, conversations, state, config: BASE_CONFIG });
  // Active WIP = 53907, 58418, 77777 => 3 active => 10 - 3 = 7 available slots
  assert.equal(plan.active_count, 3);
  assert.equal(plan.available_slots, 7);
  // Skipped: 60000 (exists_in_harness), 60001 (already_dispatched), 60002 (ignored)
  assert.deepEqual(
    plan.skipped.map((s) => `${s.id}:${s.reason}`),
    ["60000:exists_in_harness", "60001:already_dispatched", "60002:ignored"]
  );
  // Eligible: 60003..60011 (9 items), top 7 dispatched, 2 deferred
  assert.equal(plan.to_dispatch.length, 7);
  assert.equal(plan.deferred.length, 2);
  assert.equal(plan.to_dispatch[0].id, "60003");
});

test("renderTemplate interpolates task placeholders", () => {
  const out = renderTemplate("[⚙️ 进行中] BBS-{id} {title} ({priority_label})", {
    id: "54339",
    title: "客户利润分析",
    priority_label: "P0",
  });
  assert.equal(out, "[⚙️ 进行中] BBS-54339 客户利润分析 (P0)");
});

test("extractBbsIdFromConversation ignores stale fork metadata.tags and summary when title diverged", () => {
  const state = {
    dispatched: { "58805": { id: "58805", conversation_id: "c3df3796-orig" } },
  };
  const forkedNonBbs = {
    id: "9574e83c-fork",
    metadata: { tags: ["bbs-auto", "bbs:58805"] },
    annotations: { title: "[🚀 待发版] 本地并发服务与内存守护全局升级评审" },
    state: { summary: "请按本工作空间的默认研发流程推进 BBS-58805" },
  };
  assert.equal(extractBbsIdFromConversation(forkedNonBbs, state), null);

  const forkedDetached = {
    ...forkedNonBbs,
    annotations: { title: "[🚀 待发版] 本地并发服务与内存守护全局升级评审", tags: ["bbs:none"] },
  };
  assert.equal(extractBbsIdFromConversation(forkedDetached, null), null);

  const forkedOtherBbs = {
    ...forkedNonBbs,
    annotations: { title: "[⚙️ 进行中] BBS-59999 新需求" },
  };
  assert.equal(extractBbsIdFromConversation(forkedOtherBbs, state), "59999");
});

test("extractTaskRepoTargets parses master_mr URLs and branch formats", () => {
  const events = [
    JSON.stringify({
      type: "artifact.recorded",
      payload: { type: "branch", value: "branch=lxl/test261216; worktrees=/ws/.worktrees/BBS-1/pf-backend,/ws/.worktrees/BBS-1/senguo-pf-manage-frontend" },
    }),
    JSON.stringify({
      type: "artifact.recorded",
      payload: { type: "master_mr", value: "https://codeup.aliyun.com/senguo/senguo-pf/pf-backend/change/3019" },
    }),
    JSON.stringify({
      type: "artifact.recorded",
      payload: { type: "master_mr", value: "https://codeup.aliyun.com/senguo/senguo-pf/senguo-pf-manage-frontend/change/756" },
    }),
  ].join("\n");
  const parsed = extractTaskRepoTargets(events, ["pf-backend", "senguo-pf-manage-frontend"]);
  assert.equal(parsed.repos.length, 2);
  assert.deepEqual(parsed.repos[0], { repo: "pf-backend", branches: ["lxl/test261216"], mrIds: ["3019"] });
  assert.deepEqual(parsed.repos[1], { repo: "senguo-pf-manage-frontend", branches: ["lxl/test261216"], mrIds: ["756"] });
});

test("computeSlotPlan uses masterMergeStatus as authoritative completion signal", () => {
  const cfg = {
    ...BASE_CONFIG,
    wip_detection: {
      ...BASE_CONFIG.wip_detection,
      count_all_project_bbs_conversations: true,
      verify_master_merge: true,
    },
  };
  const harnessTasks = [
    // Harness completed, NOT merged to master => MUST count
    { task_id: "BBS-58209", status: "completed", task_status: "completed", current_stage: null },
    // Harness completed, ALL merged to master => MUST NOT count (even if conv title is still 待发版)
    { task_id: "BBS-59170", status: "completed", task_status: "completed", current_stage: null },
    // Harness active, no branch yet => MUST count
    { task_id: "BBS-54339", status: "active", task_status: "executing", current_stage: "S1" },
  ];
  const conversations = [
    { id: "c1", annotations: { title: "[🧪 待验收] BBS-58209 货品详情" }, state: { runState: "RUN_STATE_IDLE" } },
    { id: "c2", annotations: { title: "[🚀 待发版] BBS-59170 已上线但未改标题" }, state: { runState: "RUN_STATE_IDLE" } },
    { id: "c3", annotations: { title: "普通工具讨论无BBS编号" }, state: { runState: "RUN_STATE_IDLE" } },
  ];
  const masterMergeStatus = {
    "58209": { checked: true, all_merged: false, unmerged_repos: ["pf-backend"], repos: [] },
    "59170": { checked: true, all_merged: true, unmerged_repos: [], repos: [] },
  };
  const plan = computeSlotPlan({
    candidates: [],
    harnessTasks,
    conversations,
    state: { dispatched: {}, ignored: {} },
    config: cfg,
    masterMergeStatus,
  });
  assert.deepEqual(
    plan.active_slots.map((s) => s.id).sort(),
    ["54339", "58209"]
  );
  assert.equal(plan.active_count, 2);
  assert.equal(plan.available_slots, 8);
  assert.deepEqual(
    plan.merged_to_master.map((m) => m.id),
    ["59170"]
  );
});

test("fetchBbsViaSgCli + filterAndSortTasks normalizes camelCase sg bbs demand mine payloads cleanly", async () => {
  const cliRes = await fetchBbsViaSgCli(BASE_CONFIG, {
    execFn: async () => ({
      stdout: JSON.stringify({
        items: [
          {
            id: 59579,
            fid: "59579",
            shopType: "pf",
            title: "希望支持设置批次号不能重复",
            workflowStatus: 2,
            level: 3,
            createTime: "2026-12-16 17:46:08",
            updateTime: "2026-12-22 10:53:35",
            executor: { id: 8690318, officialName: "刘学林" },
            tags: [],
          },
        ],
      }),
    }),
  });
  assert.equal(cliRes.loggedIn, true);
  assert.equal(cliRes.source, "sg_cli");
  assert.equal(cliRes.user_id, 8690318);
  const sorted = filterAndSortTasks(cliRes.items, cliRes.user_id, BASE_CONFIG);
  assert.equal(sorted.length, 1);
  assert.equal(sorted[0].id, "59579");
  assert.equal(sorted[0].shop_type, "pf");
  assert.equal(sorted[0].priority_label, "P1");
  assert.equal(sorted[0].assigned_at, "2026-12-22 10:53:35");
});

test("computeSlotPlan enforces max_running_conversations peak-shaving cap independently of max_parallel", () => {
  const cfg = {
    ...BASE_CONFIG,
    max_parallel: 12,
    max_running_conversations: 3,
    wip_detection: {
      ...BASE_CONFIG.wip_detection,
      count_all_project_bbs_conversations: true,
    },
  };
  const candidates = [
    { id: "61001", title: "C1", level: 3, assigned_at: "2026-12-23 09:00:00" },
    { id: "61002", title: "C2", level: 3, assigned_at: "2026-12-23 09:01:00" },
    { id: "61003", title: "C3", level: 3, assigned_at: "2026-12-23 09:02:00" },
  ];
  const conversations = [
    { id: "r1", annotations: { title: "[⚙️ 进行中] BBS-60101" }, state: { runState: "RUN_STATE_RUNNING" } },
    { id: "r2", annotations: { title: "[⚙️ 进行中] BBS-60102" }, state: { runState: "RUN_STATE_RUNNING" } },
    { id: "i1", annotations: { title: "[🧪 待验收] BBS-60103" }, state: { runState: "RUN_STATE_IDLE" } },
  ];
  const plan = computeSlotPlan({
    candidates,
    harnessTasks: [],
    conversations,
    state: { dispatched: {}, ignored: {} },
    config: cfg,
  });
  assert.equal(plan.active_count, 3);
  assert.equal(plan.running_count, 2);
  assert.equal(plan.available_slots, 1);
  assert.deepEqual(plan.to_dispatch.map((t) => t.id), ["61001"]);
  assert.equal(plan.deferred.length, 2);
});

test("readHarnessTasks deduplicates across multiple workspaces and maybeSendAuthAlert respects cooldown", async () => {
  const root = mkdtempSync(join(tmpdir(), "bbs-disp-multi-"));
  const ws2 = join(root, "pf_ws2");
  const ws1 = join(root, "pf_ws1");
  mkdirSync(join(ws2, ".harness", "tasks", "BBS-59001"), { recursive: true });
  mkdirSync(join(ws1, ".harness", "tasks", "BBS-59001"), { recursive: true });
  mkdirSync(join(ws1, ".harness", "tasks", "BBS-58000"), { recursive: true });
  writeFileSync(join(ws2, ".harness", "tasks", "BBS-59001", "task.yaml"), "task_id: BBS-59001\nstatus: active\n");
  writeFileSync(join(ws1, ".harness", "tasks", "BBS-59001", "task.yaml"), "task_id: BBS-59001\nstatus: completed\n");
  writeFileSync(join(ws1, ".harness", "tasks", "BBS-58000", "task.yaml"), "task_id: BBS-58000\nstatus: active\n");

  const tasks = await readHarnessTasks([ws2, ws1]);
  assert.equal(tasks.length, 2);
  assert.equal(tasks.find((t) => t.task_id === "BBS-59001").status, "active");
  assert.equal(tasks.find((t) => t.task_id === "BBS-58000").workspace_dir, ws1);

  const statePath = join(root, "state.json");
  let sendCount = 0;
  const alertCfg = {
    alerts: {
      enabled: true,
      dws_bin: "/usr/bin/true",
      self_open_id: "open_self",
      auth_cooldown_minutes: 360,
    },
  };
  const first = await maybeSendAuthAlert({
    bbsRes: { status: "bbs_login_required", reason: "token expired" },
    config: alertCfg,
    statePath,
    nowMs: 1_000_000,
    execFn: async () => {
      sendCount += 1;
    },
  });
  assert.equal(first.alert_sent, true);
  assert.equal(sendCount, 1);

  const second = await maybeSendAuthAlert({
    bbsRes: { status: "bbs_login_required", reason: "token expired" },
    config: alertCfg,
    statePath,
    nowMs: 1_000_000 + 60_000,
    execFn: async () => {
      sendCount += 1;
    },
  });
  assert.equal(second.alert_sent, false);
  assert.equal(second.alert_reason, "cooldown");
  assert.equal(sendCount, 1);
});

test("computeSlotPlan excludes idle conversations without local task directories (e.g. relate-only BBS-56359) while keeping running ones", async () => {
  const root = mkdtempSync(join(tmpdir(), "bbs-disp-localdir-"));
  const ws = join(root, "pf_ws2");
  mkdirSync(join(ws, "docs", "BBS-58805-开票页面"), { recursive: true });
  mkdirSync(join(ws, ".worktrees", "BBS-54339"), { recursive: true });
  mkdirSync(join(ws, ".harness", "tasks", "58138"), { recursive: true });
  mkdirSync(join(ws, "docs", "20261223-日报草稿"), { recursive: true });

  assert.equal(extractBbsIdFromDirName("BBS-58805-开票页面"), "58805");
  assert.equal(extractBbsIdFromDirName("58138-到货质检"), "58138");
  assert.equal(extractBbsIdFromDirName("20261223-日报草稿"), null);

  const localIds = await readLocalTaskDirIds([ws]);
  assert.deepEqual([...localIds].sort(), ["54339", "58138", "58805"]);

  const cfg = {
    ...BASE_CONFIG,
    wip_detection: {
      ...BASE_CONFIG.wip_detection,
      count_all_project_bbs_conversations: true,
      require_local_task_dir: true,
    },
  };
  const conversations = [
    // Idle conversation with NO local directory (only linked to existing task) => MUST NOT occupy slot
    { id: "c-relate", annotations: { title: "[🚀 待发版] BBS-56359 批次管理增加子批次号筛选" }, state: { runState: "RUN_STATE_IDLE" } },
    // Idle conversation WITH local docs/ directory => MUST occupy slot
    { id: "c-docs", annotations: { title: "[🧪 待验收] BBS-58805 开票页面显示供货商" }, state: { runState: "RUN_STATE_IDLE" } },
    // Freshly dispatched RUNNING conversation not yet initialized on disk => MUST STILL occupy slot & running_count
    { id: "c-fresh", annotations: { title: "[⚙️ 进行中] BBS-60999 刚派发初始化中" }, state: { runState: "RUN_STATE_RUNNING" } },
  ];
  const plan = computeSlotPlan({
    candidates: [{ id: "56359", title: "已派发过不应重派", level: 2, assigned_at: "2026-12-21 10:00:00" }],
    harnessTasks: [],
    conversations,
    state: { dispatched: { "56359": { id: "56359", conversation_id: "c-relate", status: "dispatched" } }, ignored: {} },
    config: cfg,
    localTaskIds: localIds,
  });

  assert.deepEqual(plan.active_slots.map((s) => s.id).sort(), ["58805", "60999"]);
  assert.equal(plan.active_count, 2);
  assert.equal(plan.running_count, 1);
  assert.deepEqual(plan.ignored_no_local_dir.map((x) => x.id), ["56359"]);
  // Still skipped in state.dispatched so it won't re-dispatch
  assert.deepEqual(plan.skipped.map((s) => `${s.id}:${s.reason}`), ["56359:already_dispatched"]);
});
