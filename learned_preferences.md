# 已沉淀的个人决策偏好与纠偏原则

本文件由协作纠偏机制维护（仅记录已确认的长期原则；可随时手工编辑或删减）。

- **[global | 方案文档与钉钉同步]** 进入 Harness S8 方案文档阶段或同步钉钉方案说明文档前，必须先读取并执行 product-report 技能（含 screenshot-spec.md 红色虚线框 2.5px dashed #FF3B30 + 右上角编号气泡 + 底部红框图例，以及 check_report.py 校验），严禁跳过技能直接上传未标注原图（纠偏依据：方案说明文档截图必须按 product-report/screenshot-spec.md 对改动及重点区域添加红色虚线框+编号气泡与图例）
- **[global | product-ui-design]** 新往来/财务能力优先融入现有单据列表、支付方式筛选与单据详情（内嵌关联块+直接联动操作），避免在高频后台菜单新增独立记录Tab增加用户认知负担（纠偏依据：砍掉独立往来抵扣记录Tab，直接融入现有货款结算单/付款记录和会员还款单详情中体现关联抵扣与联动撤销）
- **[global | finance-ledger-design]** 非现金账务抵减项（如往来抵扣、预付款抵扣、抹零）不应伪造为新的资金支付方式枚举；全额抵减复用已有无需付款通道，部分抵减保留剩余现金的真实支付方式，在单据详情中披露完整构成公式（纠偏依据：不新增支付方式，将往来抵扣作为与抹零/预付款抵扣同级的账务抵减项：有剩余现金显示真实资金方式，全额抵扣复用既有无需付款(pay_type=14/fund_account_id=-4)，单据详情展示完整金额计算公式）
- **[global | product-ui-design]** 单据详情页严禁堆砌对侧明细表与冗余解释框，保持原页面简洁美观与最小侵入；对侧信息仅展示极简摘要与可点击跳转的关联单据入口（纠偏依据：保持原有单据详情简洁美观、最小侵入，只在本方详情内嵌极简的关联抵扣3行信息（抵扣金额/关联对象/查看关联单据入口），对侧明细点击进入关联单据查看）
- **[global | mr-delivery]** 创建或编辑 MR 前必须先读取 create-pr/SKILL.md，新建 MR 默认一律传 --wip 并读回确认 UNDER_DEV/开发中状态，除非用户明确要求可合并/ready（纠偏依据：必须严格遵循 create-pr 技能：新建 MR 默认传 --wip 标记开发中，按规范格式生成标题与正文并读回核对 UNDER_DEV 状态）
- **[global | model-invocation]** 自动化调用 ChatGPT/OpenAI 模型时一律优先走官方按量 OPENAI_API_KEY（如 multi_model_review），严禁通过 codex exec 包月订阅通道做自动化循环调用，避免订阅风控风险（纠偏依据：改用 multi_model_review 配置的官方按量 OPENAI_API_KEY 调用，不碰 Codex 包月订阅通道）
- **[global | code-review]** 对批发后端（pf-backend）执行代码盲审时（无论外部多模型引擎 --review-skills 还是当前主模型独立盲审子智能体），必须显式附加 ~/.agents/skills/backend-change-guard/SKILL.md 作为审查技能之一（与 code-review-excellence 配合生效，已同步进 ~/.codex/review-projects.json）
- **[global | multi-model]** 所有多模型能力（代码审查、开发方案脑暴等）均必须包含当前主模型作为核心轨道（代码审查并行派发 Model='inherit' 干净只读子智能体，方案脑暴以当前主模型核心研判为主），并通过 record-primary-review + verify-round 门禁与 metrics.db 统一记账；外部多模型定位为相互验证与查漏补缺。
- **[global | skill-authoring]** 创建或优化任意技能与契约时，在保证效果前提下严禁技能膨胀与硬编码：不枚举单次故障原因、借口或写死具体场景值，统一抽象为正交原则、肯定式唯一验收标准或可配置参数（纠偏依据：避免技能规则膨胀与硬编码，以通用原则覆盖全部未知场景）
- **[global | multi-model-review]** 多模型评审/脑暴优化时，严禁以牺牲上下文深度和参考质量为代价换取省 token 或降白烧；应先验证预算与质量的真实相关性，优先通过流式防超时、429 退避、JSON/DSML 抢救与精准淘汰低质模型来提高成功率（纠偏依据：不能为了降低白烧而盲目收紧上下文预算，必须优先保证多模型调用有足够上下文和参考质量，通过工程手段提升成功率）
- **[global | ui]** 移动端/Web 端多选一律使用圆角方形复选框（border-radius: 4px），严禁用圆形（圆形仅用于单选）（纠偏依据：圆形看着像单选框，多选应使用圆角方形复选框）
- **[global | review]** 交付 product-update.md 等含本地截图的 Markdown 文档时，双轨输出：工作区原版保留相对路径兼容 check_report.py 与 dingtalk-doc-sync，同时自动将标注图拷入当前会话 Artifact 目录（ASCII 文件名）并生成 Artifact 图文预览版（绝对路径引用），确保在 Antigravity 内点击即可直接看全图（纠偏依据：每次生成含本地截图的 product-update.md（或同类图文交付文档）后，保留工作区原版相对路径以兼容 check_report.py 与 dingtalk-doc-sync，同时自动将标注图拷入当前会话 Artifact 目录（ASCII 文件名）并生成一份带绝对路径内嵌图片的 Artifact 预览版供 Antigravity 内直接查看全图）
- **[global | test]** 准备与执行本地验收时统一遵循 local-acceptance 三段式闭环：① 隔离空闲端口启动相关前后端并确认 HTTP 200 后，按固定顺序输出前端相关服务页面直达链接与覆盖优先的核心验收场景表（不唯少而漏，100% 覆盖改动页面/入口、核心逻辑与关键边界）；② 验收期间主控保持非阻塞轻调度，按文件/仓边界并行派发子代理快修连续发来的问题、主控统一合并重载后端并用单表看板回执；③ 全部验收通过且存在代码改动时，强制调用 iterative-code-review 对任务全量基线做双轨盲审至 review_clean（涉及可见变化则提示抽检），并联动更新 Harness 证据与 product-update.md / WIP MR（纠偏依据：既保证验收场景完整覆盖，又通过非阻塞并行快修提升验收效率，并在验收收尾用双轨盲审兜底确保不引入新问题）
