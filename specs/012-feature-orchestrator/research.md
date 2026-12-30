# Decisions & Repository Evidence

## 编排核心落 `ai-dispatch`，不落 daemon

- **Decision**: 依赖图校验、就绪计算、恰好一次派发的调度核心做成 `ai-dispatch` 的纯函数与状态机（`scheduler.go` + `task` 包的 schema 扩展），stdlib-only 边界不变；`daemon/internal/plugins/dispatcher` 只做装配、命令与 console 投影。
- **Evidence**: [ai-dispatch/orchestrator.go](../../ai-dispatch/orchestrator.go) 现为单任务生命周期；任务 store/EventLog 都在 `ai-dispatch/task`。dispatcher 插件已持有 `running` 表与 `launch`，调度要与其合并而不是另起并发池。
- **Rejected**: 调度写进 daemon 插件（`ai-dispatch` 无法独立测试与复用，违背模块边界）；引入数据库或内存 DAG 库（清单 ≤100 任务，手写拓扑校验足够）。

## 传输走现有 ACP console 通道，MCP 不动

- **Decision**: Feature console data uses ACP console prompts (`--console/features`, `--console/feature <id>`, `--console/feature-diff <id>`, and `--console/orchestration/tasks`); mutations use `--orchestration/action {JSON}`. The task-list update is `goworker_orchestration_task_list` and includes Feature children only. Direct-task MCP spec 011 is superseded.
- **Evidence**: 011（MCP 面）按用户决定冻结；[packages/core/src/acp/dispatcherClient.ts](../../../goworker-vscode-extension/packages/core/src/acp/dispatcherClient.ts) 的 catalogQuery 模式可直接挂新 prompt；`--attach` trace 通道照旧承载完整轨迹。
- **Rejected**: 为 012 提前接 MCP（半套 011 依赖面）；frontend 读 `tasks.jsonl`（双写语义、越权面）。

## Public configuration and persistence boundary

- **Decision**: The public runtime model is default-on and configured under `orchestration:`. Keep internal `ai-dispatch` paths and worker ACP substrate; do not migrate, rewrite, delete, or standalone-recover persisted task/event rows. They are test data only, and no worktrees or branches are touched.
- **Evidence**: `task/store.go`'s append-snapshot model remains the internal storage mechanism; Feature ownership is the public boundary.
- **Rejected**: introducing a runtime enable gate or recovering unowned rows as standalone tasks.

## Feature 是新增 JSONL 单写文件，任务只加 additive 字段

- **Decision**: `<DispatchDir>/features.jsonl` 存 Feature 快照（含 manifest 指纹、task key→task_id 映射、收尾记录），风格对齐 `tasks.jsonl`；`task.Task` 追加 `feature_id`、`depends_on`、`blocked_reason`，rollup 读时计算。Standalone persisted task/event rows are unchanged test data and are not recovered as standalone work.
- **Evidence**: spec-kit `tasks.md` 的依赖信息在人类正文里，机器猜依赖 = 编造调度约束。清单指纹（SHA-256 over 归一化 manifest）做幂等键。
- **Rejected**: 解析 tasks.md 正文猜依赖；半合法清单部分导入（原子性是调度正确性的前提）。

## 导入格式：manifest JSON + tasks.md 草稿提取

- **Decision**: The authoritative input is a manifest JSON (`{title, source, tasks:[{key,title,prompt,worker,kind,depends_on}]}`); `/orchestration import <tasks.md>` extracts checkbox rows as a no-dependency draft. Validate the whole manifest before persisting and report the first error; idempotency is based on normalized content.
- **Rejected**: parsing task prose to infer dependencies or partially importing an invalid manifest.

## 调度线程模型：事件驱动 tick，复用 running 表

- **Decision**: 单 goroutine 调度循环吃事件（任务审批完成/终态/取消/启动恢复）后重算就绪集；派发仍走现有 `launch`（同一 `running` 表、同一 `max_parallel` 槽位），解锁与派发在持锁段内完成，保证恰好一次。下游就绪 = 全部上游 `done`。
- **Evidence**: `plugin.go` 的 `transitionMu`/`mu` 已有串行化先例；`launch` 的排队窗口检查（store fresh 状态）已有。事件源就是 `orch.SetStatusListener` 的现有回调。
- **Rejected**: 定时轮询（唤醒延迟与空转二选一）；每个任务一个 watcher goroutine（N 任务 N goroutine + 竞态面）。

## 审查台 = A 方案 + DAG tab，组件全复用

- **Decision**: Review-console mutations use `--orchestration/action {JSON}` and are scoped by `feature_id + task_key`; the daemon-provided `allowed_actions` is authoritative. Read-only child trace continues through the existing task-scoped surface, only for Feature-owned tasks.
- **Evidence**: 设计稿 A 已获用户批准（[design/feature-review-designs.html](design/feature-review-designs.html)）；`acp-ui` control-panel/task detail 组件、`packages/core` 映射层全部可复用；diffstat 需 daemon 在 ff 合并前从 worktree 计算（合入后 worktree 即清理，事后无法补）。
- **Rejected**: 审查台内嵌第二套 trace/审批实现；前端自行 git 求聚合 diff（不可信且 worktree 可能已清理）。
