# Implementation Plan: Feature Orchestrator & Review Console

**Branch**: `feat/prepare-model-input` | **Date**: 2026-12-24 | **Spec**: [spec.md](spec.md)

**Input**: `/specs/012-feature-orchestrator/spec.md` 及已批准审查台设计稿（A 方案 + DAG tab）。

## Summary

Feature manifest/tasks.md import → dependency validation → Feature plus child tasks → event-driven scheduling (ready children launch automatically, exactly once, sharing the worker capacity limit) → Feature Review Console (review-first rail, review material, DAG tab, rollup) → finalize after all children are terminal. ACP console carries Feature queries and Feature-scoped actions. The frozen direct-task MCP proposal in spec 011 is superseded; no standalone task submission or generic task management surface is introduced.

## Technical Context

| Area | Plan |
| --- | --- |
| Language / build | Go 1.27.1 workspace；`ai-dispatch`（1.27）/`daemon`（1.26）不抬 floor；Node 22 前端仓。no-dispatcher 裁剪构建必须保持可编译。 |
| Dependencies | 零新增外部依赖：拓扑校验、JSONL、SVG DAG 均手写。 |
| Storage | Existing internal `dispatch` directory and `ai-dispatch` paths stay; `features.jsonl` stores Feature snapshots and child tasks use additive ownership/dependency fields. Standalone persisted task/event rows are not rewritten or deleted and do not participate in recovery. |
| Scope | Single local profile; ≤100 tasks per Feature; no standalone task API, no public enable gate; worker ACP substrate retained. |
| Performance | 调度 tick 事件驱动；console 载荷单次快照读；DAG ≤100 节点全量渲染。 |
| Testing | Go 表驱动 + 竞争夹具（双上游并发完成 ×50、取消/解锁竞争 ×50、重启打断 ×10）；前端 node:test + fixture 对拍；真实 daemon + Web + VS Code 宿主验收；受影响逻辑覆盖率 ≥80%。 |

## Constitution Check

- **I 模块边界**：调度核心（依赖图、就绪集、恰好一次）在 `ai-dispatch`（stdlib-only）；daemon 插件只装配、投影与命令。`ai-runtime`、agent 零改动。
- **II 无重依赖**：不引入 DAG/图库、数据库、前端框架；拓扑排序与 SVG 均手写（≤100 节点）。
- **III 安全默认**：导入整单拒绝不部分落盘；级联取消/移除依赖/收尾均显式确认 + 审计；下游不因上游失败静默变动；审查台只读角色无动作路径；权限判定只在 daemon。
- **IV Test-first**: scheduler invariants in [contracts/feature-orchestration.md](contracts/feature-orchestration.md) have failure fixtures before implementation; preservation and build-time trim profiles remain regression coverage.
- **V 可观测性**：feature 创建（指纹）、级联、移除依赖、收尾与终态判定全部落 `audit/dispatch.jsonl`，稳定 reason code。
- **Post-design gate**：无宪法违规，不需要 Complexity Tracking 表。

## Project Structure

### Documentation

```text
specs/012-feature-orchestrator/
├── spec.md / plan.md / research.md / data-model.md / quickstart.md / tasks.md
├── design/feature-review-designs.html   # 已批准 UX 稿
├── checklists/requirements.md
└── contracts/{feature-orchestration,frontend}.md
```

### Source Code

```text
ai-dispatch/
├── task/{task,store}.go        # Task additive 字段 + feature store（features.jsonl）
├── manifest.go                  # manifest 解析/归一化/校验（无环、引用、规模）
├── scheduler.go                 # 依赖图、就绪集、tick 恰好一次（纯逻辑，可独立测）
└── scheduler_test.go 等

daemon/internal/plugins/dispatcher/
├── feature.go                   # /orchestration Feature lifecycle commands
├── scheduler_wiring.go          # event source to scheduler, worker slots, recovery
└── feature_console.go           # --console/features|feature|feature-diff projections

../goworker-vscode-extension/
├── packages/core/src/acp/dispatcherClient.ts   # 新 catalog prompt + 类型
├── packages/core/src/views/featureConsole/    # rollup/rail 投影、DAG 边布局
└── packages/acp-ui/webview/feature-console/    # A 方案审查台组件（rail/材料/DAG tab）
```

**Structure Decision**：调度正确性的全部可判定逻辑进 `ai-dispatch` 纯函数；投影与动作分发留在 daemon 插件；UI 纯投影无权限判断，与既有 task detail 不分叉。

## Complexity Tracking

无违规，不需要。

## Delivery & Release

| PR | 交付 | Gate |
| --- | --- | --- |
| **1 — schema 与调度核心** | Task 字段、feature store、manifest 校验、scheduler + 不变量夹具 | 竞争夹具全绿（超并发/重复派发/死锁 = 0）；旧快照/裁剪构建回归 |
| **2 — daemon wiring and commands** | event source → tick, `/orchestration` commands, recovery, audit | recovery converges consistently; cascade/detach/finalize paths are auditable |
| **3 — console 投影与审查台** | `--console/feature*` + 前端审查台 + 分组 | 双端审查台与 store 状态零偏差；trace 与既有 task detail 逐条一致 |
| **4 — End-to-end validation** | Documentation and acceptance gates | Validate against the approved Feature-only contract; default-on, no enable flag, no generic task surface |
