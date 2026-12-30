# Feature Orchestration Contract

## Manifest（导入输入）

```json
{
  "title": "Dispatcher MCP 接入",
  "source": "specs/011-dispatcher-mcp/tasks.md",
  "tasks": [
    { "key": "T001", "title": "协议夹具与互操作 spike", "prompt": "…", "worker": "claude", "kind": "code", "depends_on": [] },
    { "key": "T003", "title": "角色授权与配置开关", "kind": "code", "depends_on": ["T002"] }
  ]
}
```

- `kind` 省略为 `code`；`prompt` 省略时用 `title` 派发；`worker` 省略走现有路由。校验规则与整单拒绝语义见 [data-model.md](../data-model.md)。
- `tasks.md` 导入：提取 `- [ ] T0xx …` 复选框行为**无依赖草稿**（key、title、`[P]`/`[USx]` 标记剥离），依赖必须经预览或 manifest 补齐。**不解析正文猜测依赖**。

## Public command surface

All operations use `/orchestration`: `import`, `list`, `show`, `cascade`, `detach`, `finalize`, and `workers`. There is no `/dispatch`, free-text task submission, `--detach` task submission mode, or generic task approve/reject/cancel/complete command.

Feature actions are authorized by `feature_id + task_key` and daemon `allowed_actions`. The action prompt is `--orchestration/action {JSON}` with `{feature_id, action, task_key?, upstream_key?}`; accepted actions are `approve`, `reject`, `cancel`, `cascade`, `detach`, and `finalize`. A task action requires both Feature ownership and an allowed action in the daemon projection.

## ACP console contract

| Prompt | Payload (`goworker_*` SessionUpdate) |
| --- | --- |
| `--console/features` | Feature list |
| `--console/feature <id>` | Feature snapshot with owned children, `allowed_actions`, and finalize summary |
| `--console/feature-diff <id>` | Aggregate diff; `pending` until all children are terminal |
| `--console/orchestration/tasks` | `goworker_orchestration_task_list`; Feature children only, each with `feature_id` and `feature_task_key` |

Read-only task detail/trace remains task-scoped, but only Feature-owned tasks are accepted. No standalone task catalog, ingress, or recovery is exposed. The internal worker ACP socket remains `<config-dir>/dispatch/acp.sock`; it is not a public task submission endpoint.

