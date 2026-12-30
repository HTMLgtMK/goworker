# Data Model & State Transitions

The public task model is Feature-owned: every submitted task belongs to a Feature and is identified by `feature_id + task_key`. Standalone persisted task/event records remain untouched test data and are not migrated, rewritten, deleted, or recovered. Internal paths and the worker ACP substrate remain unchanged.

## 实体

| Entity | 字段与语义 |
| --- | --- |
| **Feature** | `id`（`feat_<16hex>`）、`title`、`source`（spec 路径或 `manual`）、`manifest_fingerprint`（SHA-256 over 归一化 manifest）、`request_key`、`created_by`、`created_at/updated_at`、`task_map`（`key → task_id`，如 `T003 → task_9f31`）、`finalize`（收尾记录，见下）、additive JSONL 快照。存 `<DispatchDir>/features.jsonl`，重放规则同 `tasks.jsonl`（同 ID 后行覆盖前行、半行跳过）。 |
| **Task (Feature child)** | Existing `task.Task` adds `feature_id`, `depends_on` (Feature task keys), `blocked_reason`, and `diff_stat`. Feature children are keyed by Feature ID plus task key; existing standalone persisted rows remain unmodified test data and are not recovered as work. |
| **Manifest** | 导入输入：`{title, source?, tasks: [{key, title, prompt, worker?, kind, depends_on?}]}`。校验规则：key 非空且唯一、格式 `T\d{3}` 风格可读即可；`depends_on` 引用清单内存在的 key；无环、无自依赖；标题非空；1..100 任务；worker 若给必须已配置且被 feature 调度允许。**整单拒绝，报首个错误**（含 key 与行号）。 |
| **Review Console 投影** | 读时计算：分组（待审查置顶 / 运行中 / 未开始 / 已合入）、rollup 数字、DAG 边、每任务材料（状态、worker、commits、diff_stat、blocked_reason）。不落盘。 |

## Rollup 规则（确定性投影）

- 计数：`已合入 = 子任务 done 数`；`待审 = awaiting_review 数`；`运行中 = working+dispatching 数`；`未完成 = queued+blocked（因依赖）数 + 其余非终态`；`失败/拒绝` 单独列出。
- **feature 完成当且仅当**：全部子任务 `done` 且已执行收尾。含 `rejected/failed/cancelled` 子任务的 feature 收尾后进入 `closed_partial`（显式标注），永不显示为「完成」。
- 数字来自 store 单次快照读，与列表项同源；console 载荷带 `catalog_revision`，迁移后与 cursor 语义同 011 前的现有 catalog 做法（状态变化才变）。

## 调度状态机

- **派生状态 `ready`**：`Status == queued` 且 `depends_on` 全部映射到 `done` 的子任务。其余 queued 任务派生为 `blocked`，`blocked_reason` = 「等待 T003、T005」。
- **就绪语义**：上游 `done`（approve/complete 之后）才解锁下游；`awaiting_review` 不解锁（见 spec Assumptions）。
- **tick 恰好一次**：事件（审批完成/任务终态/取消/导入完成/启动恢复）→ 调度循环在 `mu` 持锁段内：重算就绪集 → 取 `min(就绪, 剩余并行槽)` → 逐个 `launch`。launch 前沿用现有 store fresh 检查；两个上游同时完成只产生一次 tick 合并（channel 合并信号，非逐事件派发）。
- **上游非 done 终态**（rejected/failed/cancelled）：下游保持 blocked，`blocked_reason` 标注「上游 T003 已拒绝」。操作者二选一（均需确认 + 审计）：**级联取消**——把仅因该上游（传递闭包内）阻塞且无其他活路的下游转 `cancelled`；**移除依赖**——修订下游任务快照的 `depends_on`（仅未开始任务可改），重新计算就绪。
- **重启恢复**：启动时对每个未收尾 feature 跑一次 tick：`running` 表内任务不动；`queued+ready` 补派；blocked 重算原因。不重派已派任务（现有 store 恢复机制已保证）。

## 收尾（finalize）记录

- 前置：全部子任务终态。操作者显式执行：计算聚合 diff（code 任务：最早 BaseCommit → 目标分支 HEAD；混排时只聚合 code 部分，general 产物逐任务列出）→ 确认 → 清理全部子任务 worktree/分支（复用现有清理路径）→ 落 `finalize{actor, decided_status: done|closed_partial, aggregate_diff_stat, cleaned, at}` + 审计。
- 清理失败的子任务：`finalize.cleaned` 记 `pending`，可重复执行收尾（只补清理，不重算 diff）；终态判定不可逆但可重复展示。
- feature 历史可回放：拆解（manifest 指纹）、每次审批、级联/移除依赖、收尾全部在 audit + feature 快照内。

## 幂等与并发

- 导入幂等键 = `(profile, actor, manifest_fingerprint)`；同指纹重复导入返回同一 feature；同 `request_key` 不同指纹 → `idempotency_conflict`。
- 全部写路径共享现有 `transitionMu`（任务迁移）与新增 feature 写锁；调度循环只经既有 `launch`/`updateTask` 写任务，不自造第二条写路径。
- Every task mutation is addressed by `feature_id + task_key` and accepted only when the daemon lists the action in `allowed_actions`. The frontend never treats a task ID alone as authority.
