# Frontend Contract: Review Console & Feature Grouping

沿用共享 orchestration client 与 Feature console ACP catalog prompts；Web 与 VS Code 共用以下契约，宿主差异只在导航与连接。所有 task list/detail/trace 均只包含 Feature children。

## Control Panel：feature 分组（US5）

- 任务树新增 `Features` 分组层：feature 行 = 标题 + rollup 徽标（`3/7 · 1 running`，与 `--console/features` 数字同源）；展开后按现有状态分组列子任务行；子任务点击走现有 task detail。
- The Feature group is always part of the public control panel; there is no Feature enable flag. The task catalog comes from `--console/orchestration/tasks` and `goworker_orchestration_task_list`, containing Feature children only with `feature_id` and `feature_task_key`.

## Review Console（US3，A 方案主形态）

信息架构 = 已批准设计稿（[design/feature-review-designs.html](../design/feature-review-designs.html)）：

| 区块 | 契约 |
| --- | --- |
| Header | 标题、`feat_` id（可复制）、来源 spec 链接、rollup 分段条 + 数字（`n 合入 · m 待审 · k 未完成`），数字与 rail 同一次 `feature_console` 载荷计算，不允许本地拼两个来源 |
| Rail（左） | 分组：待审查（置顶）/ 运行中 / 未开始 / 已合入 + 各组计数；行 = key + 标题 + worker 徽标 + diffstat；选中态与键盘上下导航 |
| 审查材料（右） | 按 rail 选中任务渲染：待审 → commit 清单（sha/标题/diff_stat）+ 动作行（批准仅 ff / 拒绝 / 人工合并后收尾 / 打开完整 trace）；运行中 → 最近输出摘要 + 取消 + 打开 trace；blocked → 阻塞原因 + 上游状态 + 级联/移除依赖入口（operator）；已合入 → 一行式。动作全部驱动现有 ACP 指令，成功后刷新同一次载荷并**自动跳到下一个待审** |
| DAG tab | 由 `dag[]` 边列表渲染 SVG（节点色 = 状态，同全局状态色 token）；点节点高亮上下游；≤100 节点全量渲染 |
| 聚合 diff 入口 | 调 `--console/feature-diff`；全终态前显示 `pending` 占位 |

- Feature actions are scoped by `feature_id + task_key` and shown only when permitted by daemon `allowed_actions`; frontend visibility is not authorization. The action prompt is `--orchestration/action {JSON}` with `{feature_id, action, task_key?, upstream_key?}` and actions approve/reject/cancel/cascade/detach/finalize.
- 状态迁移：rail 分组跳变时保留当前选中任务；选中项被他人处理完则切到下一个待审或落回原分组，不闪空。
- 审查台打开一个 feature = 一次 catalog 载荷 + 断线重取；不逐任务开 `--attach`，点「打开完整 trace」才进现有 task detail。

## Host message and ACP prompt contract

Feature list, detail, diff, and task catalog use ACP console prompts. The task catalog prompt is `--console/orchestration/tasks`; its update discriminator is `goworker_orchestration_task_list`, and every returned task has `feature_id` and `feature_task_key`. Feature mutations use `--orchestration/action {JSON}` with `{feature_id, action, task_key?, upstream_key?}`; the daemon validates the action against `allowed_actions`.

Opening a child trace uses the existing task-scoped read-only task detail/trace surface, which accepts Feature-owned tasks only. There is no generic task-action channel. On reconnect, refresh the complete Feature console snapshot rather than merging stale incremental state.
