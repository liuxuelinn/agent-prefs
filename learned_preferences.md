# 已沉淀的个人决策偏好与纠偏原则

本文件由协作纠偏机制维护（仅记录跨技能、未下沉为硬门禁的已确认长期原则；已归属具体 `SKILL.md` / `GEMINI.md` / `policy.js` 的执行细则不在此重复堆叠）。支持按域查询：`python3 ~/.config/agent-prefs/collab_helper.py prefs --domain ui,backend`。

- **[global | ui]** 新往来/财务能力优先融入现有单据列表、支付方式筛选与单据详情（内嵌关联块+直接联动操作），避免在高频后台菜单新增独立记录 Tab 增加用户认知负担（触发：设计财务/往来新能力入口）
- **[global | backend]** 非现金账务抵减项（如往来抵扣、预付款抵扣、抹零）不应伪造为新的资金支付方式枚举；全额抵减复用已有无需付款通道（`pay_type=14/fund_account_id=-4`），部分抵减保留剩余现金的真实支付方式，并在单据详情披露完整构成公式（触发：设计账务抵减/结算数据结构）
- **[global | ui]** 单据详情页严禁堆砌对侧明细表与冗余解释框，保持原页面简洁美观与最小侵入；对侧信息仅展示极简摘要与可点击跳转的关联单据入口（触发：设计关联单据详情展示）
- **[global | ui]** 移动端/Web 端多选一律使用圆角方形复选框（`border-radius: 4px`），严禁用圆形（圆形仅用于单选）（触发：设计或修改多选交互样式）
- **[global | ui]** 涉及 UI 设计或参考既有功能时，先对齐现有页面实景；收到单页风格或交互对齐反馈时，按该功能全视图清单（含主/子页、设置与编辑页）一次性全量排查修复，禁止逐页挤牙膏；组件复用检索除 `components/base` 外须按交互形态全仓扫描 `views/` 并优先复用高频事实标准组件（含收银/组合支付的分段切换、弹层选账户与明细预览范式）；截图交付前确认数据加载完毕、无异常聚焦/换行/撞色，更新预览图递增文件名防缓存（触发：UI 改造、复刻或样式对齐）
- **[global | plan]** 交付 `方案公示.md` 等含本地截图的 Markdown 文档时，截图与标注图文件名一律使用纯 ASCII（如 `screenshots/01-feature-annotated.png`），直接用相对路径引用即可三端原生正常显示，无需双轨复制；截图坐标在 Playwright 采集阶段用 DOM `getBoundingClientRect` 直出，视觉复核子代理仅纯看图核验、严禁跑像素扫描脚本（触发：产出含本地截图或红框标注的文档）
- **[global | review]** 自动化调用 ChatGPT/OpenAI 模型时一律优先走官方按量 `OPENAI_API_KEY`（如 `multi_model_review`），严禁通过 `codex exec` 包月订阅通道做自动化循环调用，避免订阅风控风险（触发：配置或编写自动化 OpenAI 模型调用）
- **[global | review]** 对批发后端（`pf-backend`）执行代码盲审时（外部多模型引擎 `--review-skills` 与主模型独立盲审子智能体均适用），必须显式附加 `~/.agents/skills/backend-change-guard/SKILL.md` 作为审查技能（触发：批发后端代码盲审）
- **[global | review]** 多模型评审/脑暴优化时，严禁以牺牲上下文深度和参考质量为代价换取省 token；应先验证预算与质量相关性，优先通过流式防超时、429 退避、JSON/DSML 抢救与精准淘汰低质模型提升成功率（触发：调优多模型评审或脑暴引擎）
- **[global | test]** 本地与测试服的功能验收默认执行完整读写闭环（建单/编辑/状态流转/模板配置/外链校验），仅在正式服非白名单店铺禁止写操作，绝不把只读截图习惯套用到功能验收中（触发：执行本地或测试服功能验收）
- **[global | general]** 子代理防泄漏纪律：① 多轮审查/实现换轮或覆盖旧任务时，若上一轮同角色子代理仍处于 `running/waiting_for_dependents`，立即 `manage_subagents(kill)` 回收；② 切到待拍板/待验收/已完成交棒给用户前，必做一次 `manage_subagents(list)` 与 `manage_task(list)` 巡检，清理所有非 `browser` 的残留挂起子代理与临时后台任务（`idle` 状态的 `browser` 保留）（触发：换轮派发子代理或交棒给用户前）
- **[project | general]** 在途任务与自动派发槽位统一以存在本地任务目录（`.harness/tasks`、`docs`、`.worktrees`）且代码尚未合入 `origin/master` 为准（运行态初始化中会话除外）；任务看板默认按 `[待验收/待拍板/待发版与进行中]` 三段式连续编号单行列表展示（触发：统计在途任务槽位或输出任务看板）
- **[project | pf]** 批发业务 S1 方案定界默认原则：① 已有手机端（`senguo-pf-easy-mobile`）入口的高频财务能力，新特性默认优先评估与 PC 后台双端同步支持；② 新功能与新导出改造默认仅面向新货品模式店铺（`goods_catalogue==1`），不扩大影响老货品模式店铺（触发：批发需求分析与 S1 方案范围定界）
- **[global | general]** Chrome 136+ 每次新建 CDP 连接都会弹出 Allow remote debugging 确认框；已有常驻 chrome-devtools MCP 连接时禁止反复调用 cdp_screenshot.mjs，优先复用已授权会话或最少次数截图（纠偏依据：不要反复调用 cdp_screenshot.mjs 触发 Chrome 136+ 的 Allow remote debugging 授权弹窗）
- **[global | general]** 流转 BBS 任务状态优先使用或回退使用全局 sg bbs demand transition CLI，禁止因浏览器 Profile session_expired 跳过状态更新（纠偏依据：立即可回退使用已登录的 sg bbs demand transition <id> --to <状态> --yes 完成状态流转并读回核验）
