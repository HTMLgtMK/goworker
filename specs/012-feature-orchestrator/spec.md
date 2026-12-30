# Feature Specification: Feature Orchestrator & Review Console

**Feature Branch**: `feat/prepare-model-input`（仅规划，未切分支）
**Created**: 2026-12-22
**Status**: Approved architecture; implementation validation pending
**Input**: Feature manifest import, dependency-based scheduling, and Feature-scoped review. No direct or generic task submission surface is part of this feature.

## User Scenarios & Testing

### US1 — 把一份任务清单立成一个 feature（P1）

用户给一份带依赖关系的任务清单，系统校验后立成 feature，任务按依赖进入排队/阻塞初始态。第一版**不做智能拆解**：清单来自人手写或 spec-kit `tasks.md` 这类既有产物，Agent 起草清单要人批准——拆解方案本身是审查对象。

- 清单支持从 spec-kit `tasks.md`（或同构文件）导入，也可在 frontend 表单手填；每条任务有标题、可选 prompt 正文、worker、依赖项。导入前必须展示**拆解预览**：任务数、依赖图是否合法、每个任务初始状态（排队/阻塞）。
- 确认后落盘：feature 记录 + 全部子任务；重复导入同一清单幂等（同 key 返回同一 feature，内容不同报冲突），不会立出第二个。
- 非法清单被整单拒绝并给出第一个错误位置：循环依赖、引用不存在的任务、空标题、超出并行/任务数上限。半合法清单**不允许部分导入**。

### US2 — orchestrator 按依赖自动编排（P1）

feature 立起来之后不需要人守着派发：就绪的任务自动派发，额度、依赖、取消语义全部由编排层裁决。

- 依赖就绪（上游进入允许下游开始的状态）即自动派发，尊重现有 `max_parallel`；同一个 feature 内外共用额度，编排不搞特权。
- 阻塞中的任务必须能看到**阻塞原因和它等的是谁**；上游被拒绝/失败/取消时下游不静默跟着动——保持阻塞并标注原因，用户可显式选择「级联取消」或「移除该依赖后继续」。
- 重启恢复：崩溃后不重派已派任务、不漏派就绪任务、不给已终态任务重新解锁；恢复结果可查。
- 调度正确性可证：并发竞争（两个上游同时完成、取消与解锁撞车）下不出现超并发、重复派发或死锁。

### US3 — 在审查台审完一个 feature（P1）

用户打开 feature 审查视图，把「该我审的东西」一次审完。**已选设计稿 A 方案为主形态**（[design/feature-review-designs.html](design/feature-review-designs.html)）：左侧任务栏 + 右侧审查材料，DAG 依赖图作为辅助 tab（C 方案融入）。

- 左侧任务栏**待审查永远置顶**，其余按运行中/未开始/已合入分组；选中任务右侧展示审查材料：任务摘要、commit 清单（sha + 标题 + diffstat）、批准（仅 ff）/拒绝/人工合并后收尾/打开完整 trace。批准完一项自动跳到下一个待审查项。
- Header 是 feature 级 rollup：分段进度条 + `n 合入 · m 待审 · k 未完成` 数字 + 来源/spec 链接；数字与列表永远一致。
- DAG tab 点节点高亮上下游，回答「拆得对不对、卡在哪」；聚合 diff 入口回答「一共改了什么」。
- 单任务审查动作复用现有 Task Detail 的完整 trace 与审批语义，审查台不发明第二套审批；只读角色能看全视图但不能点任何动作。

### US4 — feature 级收尾（P2）

- 全部子任务进入终态后出现 feature 收尾门：聚合验收 diff（跨全部子任务的 BaseCommit..HEAD 视图）、feature 终态判定（全部 done 才算 done；含 rejected/failed 的终态必须显式标注，不静默算完成）、统一清理全部 worktree。
- 收尾是显式操作且可审计；清理失败的子任务保留待重试，不阻塞其他子任务的清理结果展示。
- feature 的历史可回放：事后仍能查到当时的拆解、每个子任务的产物与决策。

### US5 — 控制面板分组与兼容（P2）

- 现有 Control Panel 任务树加一层 feature 分组：feature 行显示 rollup 进度（`3/7 · 1 running`），展开看子任务；子任务详情/trace/审批全部复用现有页面。
- Existing standalone persisted task/event records are fixture data only. They are not migrated, rewritten, deleted, or recovered as standalone work; no worktrees or branches are touched. Feature children remain the supported task records, and the worker ACP substrate is retained.
- The worker plugin can be omitted by a build-time no-dispatcher profile without affecting chat. Runtime Feature orchestration itself is default-on and has no enable gate.

### Edge Cases

- 循环依赖 / 自依赖 / 引用清单里不存在的任务 ID；同 key 重复导入但清单已改。
- 两个上游同时完成的解锁竞争；解锁瞬间用户取消下游；max_parallel 恰好被其他 feature 任务占满。
- 上游 awaiting_review 时下游算不算就绪（算：合入前不派下游——默认下游等的是 approve 完成，不是 worker 跑完）。
- 全部任务终态但其中含 rejected：feature 收尾门如何标注；feature 里混着 code 和 general 任务。
- 审查台打开时任务状态迁移（rail 分组跳变、选中项被别人批掉）；同一任务两个窗口并发 approve。
- 重启时 feature 有任务停在 working（复用现有 ACP 恢复）；`tasks.md` 导入后原文件又被编辑（以落盘的 feature 为准，提示 drift）。

## Requirements

### Functional Requirements

| ID | Requirement |
|---|---|
| FR-001 | 系统必须支持 feature 实体：标题、来源（spec 链接/清单指纹）、创建者、状态、子任务集合与聚合产物；子任务持久化复用现有任务存储并记录 feature 与依赖关系，不建第二份任务库。 |
| FR-002 | 任务清单导入必须先校验后落盘：依赖图合法性（无环、引用完整）、字段完整性、规模上限；校验失败整单拒绝并定位首个错误；同 key 重复导入幂等，清单内容变化时报告冲突而非覆盖。 |
| FR-003 | 编排调度必须满足：依赖就绪自动派发、尊重全局并发上限、派发与解锁在并发竞争下恰好一次；上游被拒绝/失败/取消时下游保持阻塞并展示原因，级联动作必须显式确认。 |
| FR-004 | 系统必须提供 feature 审查视图：待审查置顶的任务栏、选中任务的审查材料（摘要、commit 与 diffstat、现有审批动作）、rollup header 与 DAG 依赖图、聚合 diff 入口；单任务审批复用现有 Task Detail 语义，不出现第二套审批实现。 |
| FR-005 | feature 状态必须是子任务状态的确定性 rollup，且列表数字、进度条与实际任务状态永不矛盾；部分终态（含 rejected/failed）的 feature 不显示为完成。 |
| FR-006 | 全部子任务终态后必须提供显式收尾门：聚合验收 diff、终态判定标注、统一清理与审计；清理失败可重试且不虚报成功。 |
| FR-007 | 重启恢复必须保持编排正确：不重派、不漏派、不错误解锁；恢复后的调度与崩溃前决策一致。 |
| FR-008 | Feature creation, cascade, detach, and finalize are operator actions. Child actions are scoped by `feature_id + task_key` and must be authorized by daemon-provided `allowed_actions`; read-only views expose no action path. |
| FR-009 | Feature orchestration is default-on with no public enable gates. The old public `dispatch:` configuration and generic task APIs are removed; internal `ai-dispatch` paths and worker ACP substrate remain. Standalone persisted task/event rows are left untouched and are not recovered. |
| FR-010 | 关键决策必须审计：feature 创建（含清单指纹）、拆解批准、级联动作、收尾与终态判定，均可追溯 actor 与 reason code。 |

### Key Entities

- **Feature**：一个完整交付目标；标题、来源与清单指纹、状态 rollup、聚合产物引用、审计链。
- **Task (Feature child)**: a persisted task with `feature_id` and `task_key`; task actions and read-only trace are accepted only when the task is owned by the referenced Feature.
- **Dependency Edge**：feature 内任务间的有向约束；就绪语义 = 上游任务通过审批进入允许下游开始的状态。
- **Review Console 投影**：审查视图的分组/置顶/材料聚合，读时计算，不落第二份状态。

## Success Criteria

- **SC-001**：从真实 `tasks.md` 导入 7 任务含 3 层依赖的 feature → 全程无人工派发干预跑完（审批除外），两端（Web/VS Code）审查台可复现「导入→调度→审查→收尾」全链路。
- **SC-002**：并发夹具（双上游同时完成 ×50、取消与解锁竞争 ×50、重启打断 ×10）下，超并发/重复派发/死锁/漏派出现次数为 **0**。
- **SC-003**：任意时刻抽查 rollup 数字与任务真实状态偏差为 **0**；审查台打开期间发生状态迁移，视图刷新后无过期数字残留。
- **SC-004**：10k 事件子任务在审查台内打开完整 trace 与现有 Task Detail 逐条一致（同源映射，不重不漏）。
- **SC-005**: Feature children remain visible and recoverable across restart; standalone persisted task/event fixture rows remain byte-for-byte untouched and are not recovered as work; no unrelated worktree or branch changes.

## Assumptions

- This release is Feature-manifest import, dependency orchestration, and review console only. No dynamic decomposition, cross-machine scheduling, standalone task submission, or second task API. Agent-generated manifest submission through MCP is not in scope.
- 下游就绪的默认语义 = 上游**审批完成**（approve/complete），不是 worker 执行结束；single feature 内 code/general 任务可混排。
- 持久化沿用现有 JSONL 单写宿主与文件布局，feature 记录是新增同风格文件；不为编排引入数据库或第二写者。
- 设计以已选定的 A 方案审查台 + DAG tab 为准（见 [design/feature-review-designs.html](design/feature-review-designs.html)）；后续视觉细化不改变信息架构。
