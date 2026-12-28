# 前沿技术与框架追踪台账（Frontier Watchlist）

> 由 `skill-evolution-manager` 月度前沿雷达与日常技术调研共同维护，用于防重复推荐、追踪「观察中」项目演进，以及记录否决理由。

| 日期 | 框架 / 能力 | 一手来源 | 映射架构层 | 状态 | 结论与核心理由 |
|---|---|---|---|---|---|
| 2026-12-28 | **Harness²** (`google-research/harness2`) | [GitHub](https://github.com/google-research/harness2) / [arXiv:2610.14224](https://arxiv.org/pdf/2610.14224) | 记忆与评测 / Skill 体系 / Always-On 预算 | **已部分采纳 + 观察中** | **已采纳**：Always-On 字节预算探针（16KB）、Skill 内部资源断链探针、`learned_preferences` 去重瘦身 + `cue` 与按域查询。<br>**观察中**：匿名盲选 + 允许 `Kept Base` 的离线 `ab-eval`（待下次大改 Skill/Preset 时接入 `multi_model_review`）。<br>**已否决**：任务内在线 `4k` 次 Propose-Probe-Compose 重跑（5~10x 成本且业务开发无法无副作用重跑）、每任务存完整 Harness 文件树快照（已有 Git 版本化）。 |
