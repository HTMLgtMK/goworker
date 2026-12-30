# Quickstart & Acceptance Gates

> 实现完成后的验收手册；命令对照两仓 README 的既有构建/启动路径。

## 环境准备

- 同级 `goworker`、`goworker-vscode-extension`、`vscode-acp-ui`（先 `npm run build:sdk`）。
- 临时 profile（`GOWORKER_CONFIG_DIR`）+ 临时 Git 仓库；配置一个可控 fake ACP worker（可控产出 commit、耗时、失败）与一个真实 worker 的隔离测试仓库。
- daemon uses the public `orchestration:` configuration block; there is no `dispatch.enabled` or Feature enable flag. Use an isolated profile and a controllable fake ACP worker; validate with real workers only in a separate authorized test repository.

## 构建与启动

```bash
# goworker 根目录
cmake -B build && cmake --build build
GOWORKER_CONFIG_DIR="$TEST_PROFILE" ./build/bin/goworker --daemon
```

```bash
# goworker-vscode-extension 根目录
npm install && npm run typecheck && npm test && npm run build
npm run build --workspace @goworker/web
sh ../goworker/specs/012-feature-orchestrator/check-fixture-sync.sh
npm run dev  --workspace @goworker/web-host     # 浏览器开 http://127.0.0.1:5177
# 另一终端起 VS Code Extension Development Host（见该仓 README 快速上手）
```

## 验收矩阵

| Gate | 操作 | Pass condition |
| --- | --- | --- |
| **G1 Import** | `/orchestration import <manifest.json> --dry-run`; repeat with `--confirm`; test cyclic, missing-reference, empty-title, and changed-content manifests. | Valid manifest previews readiness/blocking, then creates one Feature; invalid manifests are rejected atomically; repeated identical import returns the same Feature ID; changed content returns `idempotency_conflict`. |
| **G2 Scheduling** | Import a 7-child, 3-layer Feature; run concurrently with another Feature and cascade a failed branch. | Dependencies launch in order, shared worker capacity is never exceeded, no child is dispatched twice, blocked children identify dependencies, and cascade has no effect before confirmation. |
| **G3 竞争与恢复** | 跑 Go 竞争夹具（双上游同时完成 ×50、取消×解锁竞争 ×50、kill -9 重启 ×10） | [contracts/feature-orchestration.md](contracts/feature-orchestration.md) 五条不变量零违例；重启后 tick 收敛到崩溃前相同就绪集 |
| **G4 Review Console** | Open one Feature in Web and VS Code; select a review child, a blocked child, and a DAG node; open a child trace. | Rollup and children match; allowed actions are Feature-scoped and agree with daemon `allowed_actions`; trace is available only for Feature-owned tasks; viewer has no actions. |
| **G5 Finalize** | After children become terminal, query `--console/feature-diff` and finalize the Feature; also test a rejected child. | Finalize is explicit, aggregate diff is code-child-only, partial outcomes are labeled, and cleanup failures remain retryable without repeating completed merge effects. |
| **G6 Data preservation** | Seed standalone task/event rows as test data and a Feature with children; exercise import, list, show, actions, restart, and finalize. | Feature children remain supported; standalone rows are not migrated, rewritten, deleted, or recovered as work. No unrelated worktree or branch is touched. |

## 收尾验证命令

```bash
# Go 端（根目录）
go test -race ./ai-dispatch/... ./daemon/...
cmake -B build -DGOWORKER_NO_PLUGINS=dispatcher && cmake --build build   # 裁剪构建
# 前端仓
npm test && npm run typecheck
```

## Historical validation notes

Earlier test runs exercised a prior `/feature` command and opt-in configuration. Those results are not acceptance evidence for the approved `/orchestration` Feature-only contract. Re-run the gates above against the current daemon and extension before reporting completion; no implementation checklist status is implied here.
