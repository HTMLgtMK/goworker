# MemoryService 管理 API 参考

**请求前缀**：`/api/v1/memory`。下文路径均相对此前缀。**传输**：`<config-dir>/memory.sock`（Unix socket），没有 TCP 端口，默认关闭。**认证**：每个请求都需 `Authorization: Bearer <token>`，包括 `/health`。非空 `Origin` 会被拒绝。owner 由宿主绑定，不能通过请求切换。启用选项见[运维契约](../specs/010-memory-service/contracts/operations.md#configuration-names-to-implement)。

**请求与响应约定**：有 JSON 请求体时发送 `Content-Type: application/json`，上限 64 KiB，不接受未知字段。`{id}` 是对应资源的字符串 ID，作为一个 URL 路径段传递。成功响应为 `{"data": ...}`，有后续版本页时附带 `meta.next_cursor`；`204` 无响应体。失败响应为 `{"error":{"code":"...","message":"..."}}`。所有响应带 `Cache-Control: no-store`。

## 记忆

### `GET /items` — 列表

| Query 参数 | 类型 | 默认值 / 说明 |
| --- | --- | --- |
| `category` | string | 不限分类；可用值见 [Item](#item)。 |
| `scope` | string | `global`；也可传 `session`。 |
| `scope_id` | string | `scope=session` 时必填；`global` 时不传。 |
| `status` | string | 默认只返回 `active`；传 `archived` 时额外包含已归档的 `task`，不是只查归档。 |
| `limit` | integer | `50`，范围 `1–100`。 |

**响应 `200`**：`data` 为 [Item](#item) 数组。过滤过期记录，按更新时间倒序、ID 升序排列。没有游标，不做文本过滤；文本查询用 `POST /search`。

### `POST /items` — 创建

**请求体**：[记忆写入字段](#记忆写入字段)。可选请求头 `Idempotency-Key`，最多 128 字节。同一进程内，同键同请求返回原 `201` 响应；同键不同请求返回 `409 idempotency_conflict`。重放缓存上限 1,024 条，TTL 24 小时；条目遗忘后失效，重启后不保留。

**响应 `201`**：`{"data":{"id":"m_example","revision":1}}`，响应头 `ETag: "1"`。留意这里是 `id`，不是完整 [Item](#item) 的 `item_id`。

### `GET /items/{id}` — 详情

**参数**：路径 `id`；无 query 或请求体。**响应 `200`**：`data` 为 [Item](#item)，响应头 `ETag: "<revision>"`。归档后仍可按 ID 读取；不存在或已遗忘返回 `404`。

### `PATCH /items/{id}` — 编辑

**参数**：路径 `id`；必需请求头 `If-Match: "<revision>"`，值为详情返回的 ETag，含双引号。

| JSON 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `content` | string | 否 | 替换正文。 |
| `value` | JSON | 否 | 替换结构化值。 |
| `tags` | string[] | 否 | 替换标签；传 `[]` 清空。 |

省略字段或传 `null` 时保留原值。不接受 `key`、`category`、`scope` 或 `locked`；`legacy` 分类不可编辑。标签约束同创建。

**响应 `200`**：`{"data":{"id":"m_example","revision":2}}`，带更新后的 ETag。缺失 `If-Match` → `428`；格式错误 → `422`；版本不匹配 → `412`。

### `POST /items/{id}/archive` — 归档

**参数**：路径 `id`；必需 `If-Match: "<revision>"`；无请求体。**响应 `200`**：`data` 为 `{id, revision}`，带当前 ETag。归档后不出现在常规列表或搜索结果中，但详情和历史保留。版本错误同 PATCH。

### `DELETE /items/{id}` — 遗忘

**参数**：路径 `id`；必需 `If-Match: "<revision>"`；无请求体。**响应 `204`**：无响应体。清除服务内的条目及历史，后续读详情或历史返回 `404`；不删除原始会话或外部备份。版本错误同 PATCH。

### `GET /items/{id}/revisions` — 版本历史

| 参数 | 位置 | 类型 | 默认值 / 说明 |
| --- | --- | --- | --- |
| `id` | path | string | 必填，记忆 ID。 |
| `limit` | query | integer | `50`，范围 `1–200`。 |
| `cursor` | query | string | 默认从开头读取；下一页传上一页的 `meta.next_cursor`（正整数版本号的十进制字符串）。 |

**响应 `200`**：`data` 为 [Item](#item) 快照数组，按 `revision` 升序；`meta.next_cursor` 仅在有下一页时返回，例如 `"meta":{"next_cursor":"2"}`。不存在或已遗忘返回 `404`。

### `POST /search` — 搜索

| JSON 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `query` | string | 否 | 搜索词；为空或未传时读 `text`。 |
| `text` | string | 否 | `query` 的备选字段；没有非空搜索词时返回空数组。 |
| `scope` | [Scope](#scope) | 是 | 搜索范围。 |
| `categories` | string[] | 否 | 不传或传 `[]` 时不限分类；可用值见 [Item](#item)。 |
| `limit` | integer | 否 | 缺省或 `0` 使用 `20`；显式上限 `100`。 |
| `include_history` | boolean | 否 | 默认 `false`；`true` 时额外搜索已归档的 `task`。 |

**响应 `200`**：`data` 为按相关性排序的 [Item](#item) 数组，无评分或匹配理由字段。

## 冲突

| 接口 | 请求参数 | 成功响应 |
| --- | --- | --- |
| `GET /conflicts` | Query：`status`（`open` 默认、`resolved`、`dismissed`），`cursor`（string），`limit`（integer，默认 `50`，`1–200`）。 | `200`，`data` 为 [Conflict](#conflict) 数组。 |
| `GET /conflicts/{id}` | Path：`id`（冲突 ID）。无请求体。 | `200`，`data` 为 [Conflict](#conflict)。 |
| `POST /conflicts/{id}/resolve` | Path：`id`；JSON 请求体见下表。不使用 `If-Match`。 | `200`，`data` 为裁决后的 [Conflict](#conflict)，不是被修改的记忆条目。 |

冲突列表按 `id` 升序。若一页已满，下一页将末条 `id` 传入 `cursor`，保留原过滤条件；不返回 `meta.next_cursor`。

| 裁决请求体字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `resolution` | string | 是 | `KEEP_EXISTING`、`DISMISS`、`ACCEPT_CANDIDATE` 或 `MERGE`。 |
| `expected_conflict_revision` | integer | 是 | 冲突详情的 `revision`。 |
| `expected_target_revision` | integer | 有 `target_id` 时 | 取冲突详情的同名字段；无目标时省略。 |
| `input` | object | 视裁决而定 | `ACCEPT_CANDIDATE`、`MERGE` 必填，结构见[记忆写入字段](#记忆写入字段)；有目标条目时必须保持其 `key`、`category`、`scope`。`KEEP_EXISTING`、`DISMISS` 不传。 |

冲突已非 `open`、或冲突或目标版本不匹配时返回 `412 revision_mismatch`。

## 后台任务

| 接口 | 请求参数 | 成功响应 |
| --- | --- | --- |
| `GET /jobs` | Query：`kind`（string），`state`（string，别名 `status`），`cursor`（string），`limit`（integer，默认 `50`，`1–200`）。`kind` 和 `state` 的可用值见 [Job](#job)，默认均不过滤。 | `200`，`data` 为 [Job](#job) 数组。 |
| `GET /jobs/{id}` | Path：`id`（任务 ID）。无请求体。 | `200`，`data` 为 [Job](#job)。 |
| `POST /jobs` | JSON：`kind`（必填 string，桌面 worker 支持 `extract`），`session_id`（必填 string，实际会话 ID，最多 512 字节，不接受首尾空白）。`extract` 不接受非空 `batch_id`。 | `202`，`{"data":{"job_id":"job_example"}}`。 |
| `POST /jobs/{id}/retry` | Path：`id`。无请求体。只接受处于 `retry_wait` 的任务；不会重置尝试次数。 | `202`，`{"data":{"job_id":"job_example"}}`。 |

任务列表的翻页规则与冲突列表相同：按 `id` 升序，把上一页末条 ID 作为 `cursor`，不返回 `meta.next_cursor`。`202` 仅表示受理，处理结果看详情的 `status`。自动处理关闭时读取仍可用，提交或重试返回 `503`；会话不存在或没有合格证据返回 `404`；重试终态任务等非 `retry_wait` 状态返回 `412`。`kind=consolidate` 可出现在历史里，但桌面 worker 不支持手工触发；对符合 `consolidate` 请求格式（仅 `kind` 与 `batch_id`）的调用返回 `503`。

## 状态与分类

这些接口均为 `GET`，无 path/query 参数或请求体，仍需 Bearer 认证。

| 路径 | 响应 `200` |
| --- | --- |
| `/health` | `{"data":{"ready":true}}`。只表示管理服务能够读取统计，不表明自动处理已启用。 |
| `/categories` | `{"data":{"categories":["profile","preference","knowledge","experience","task"],"counts":{"preference":1}}}`。`categories` 是可创建分类；`counts` 为当前 owner 的各分类计数，只计 `active` 和 `disputed`，可能包含导入的 `legacy`。 |
| `/stats` | `data` 为 [Stats](#stats)。 |

## 数据结构

### Scope

| JSON 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `kind` | string | 是 | `global` 或 `session`；不支持 `project`、`workspace`。 |
| `id` | string | `kind=session` 时 | 会话 ID；`global` 时省略。 |

每次查询只匹配指定 scope；查询 `session` 不会合并 `global` 的结果。

### 记忆写入字段

用于 `POST /items` 和冲突裁决的 `input`。至少提供非空 `content` 或 `value`。

| JSON 字段 | 类型 | 必填 | 说明 |
| --- | --- | --- | --- |
| `category` | string | 是 | `profile`、`preference`、`knowledge`、`experience` 或 `task`。 |
| `scope` | [Scope](#scope) | 是 | 记忆作用域。 |
| `content` | string | 条件必填 | 正文；不传 `value` 时必填。 |
| `value` | JSON | 条件必填 | 结构化值；无非空正文时必传。 |
| `key` | string | 否 | 规范化后最多 256 字节；同分类、同 scope 下，`active` 和 `disputed` 条目的非空键不能重复。 |
| `tags` | string[] | 否 | 最多 32 个标签，每个最多 128 字节；不能是空串或包含控制字符。 |

### Item

| JSON 字段 | 类型 | 说明 |
| --- | --- | --- |
| `item_id`, `owner_id` | string | 记忆 ID、所属 owner。 |
| `category` | string | `profile`、`preference`、`knowledge`、`experience`、`task` 或 `legacy`（只用于导入）。 |
| `scope` | [Scope](#scope) | 记忆作用域。 |
| `status` | string | `active`、`disputed`、`superseded` 或 `archived`。 |
| `revision` | integer | 条目版本。 |
| `locked` | boolean | 是否锁定。 |
| `key`, `content` | string | 规范键、正文；可省略。 |
| `value` | JSON | 结构化值；可省略。 |
| `tags` | string[] | 标签；可省略。 |
| `evidence` | [EvidenceRef](#evidenceref)[] | 来源引用；可省略。 |
| `created_at`, `updated_at` | RFC 3339 string | 创建与更新时间。 |
| `valid_until` | RFC 3339 string | 有效期截止时间；可省略。 |

### EvidenceRef

`owner_id`、`session_id`、`incarnation`、`message_id` 均为字符串；`head_offset` 为整数；`published_at` 为 RFC 3339 时间字符串。来源引用不包含原始消息正文。

### Conflict

| JSON 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id`, `candidate_id` | string | 冲突 ID、候选 ID。响应不包含候选正文。 |
| `target_id` | string | 目标记忆 ID；无目标时省略。 |
| `expected_target_revision` | integer | 裁决时需匹配的目标版本；无目标时省略。 |
| `source_refs` | [EvidenceRef](#evidenceref)[] | 来源引用；可省略。 |
| `reason_code` | string | 冲突原因码。 |
| `status` | string | `open`、`resolved` 或 `dismissed`。 |
| `resolution` | string | 已记录的裁决；未裁决时可省略。 |
| `revision` | integer | 冲突自身的版本。 |
| `created_at`, `updated_at` | RFC 3339 string | 创建与更新时间。 |

### Job

| JSON 字段 | 类型 | 说明 |
| --- | --- | --- |
| `id` | string | 任务 ID。 |
| `kind` | string | `extract`、`consolidate` 或 `manual_trigger`。 |
| `status` | string | `queued`、`running`、`retry_wait`、`succeeded`、`failed` 或 `cancelled`。 |
| `attempts` | integer | 已尝试次数。 |
| `usage_tokens` | integer | 任务记录的 token 用量。 |
| `reason_code` | string | 原因码；可省略。不返回原始 provider 错误。 |
| `retry_at` | RFC 3339 string | 计划重试时间；未设置时可能是 `0001-01-01T00:00:00Z`。 |
| `created_at`, `updated_at` | RFC 3339 string | 创建与更新时间。 |

### Stats

| JSON 字段 | 类型 | 说明 |
| --- | --- | --- |
| `category_counts` | object（分类 → integer） | 各分类 `active`、`disputed` 条目数。 |
| `backlog` | integer | `queued`、`running`、`retry_wait` 任务总数。 |
| `open_conflicts` | integer | 待处理冲突数。 |
| `failed_jobs` | integer | 终态 `failed` 任务数。 |
| `usage_tokens` | integer | 已记录的任务 token 用量总和。 |
| `oldest_backlog` | RFC 3339 string | 最早待处理任务的创建时间；无积压时省略。 |

## 错误响应

客户端按 HTTP 状态和 `error.code` 分支，不解析 `error.message`。例如 `412`：

```json
{"error":{"code":"revision_mismatch","message":"item revision changed"}}
```

| HTTP 状态 | `error.code` | 含义 |
| --- | --- | --- |
| `400` | `invalid_json` | JSON 解析失败、包含未知字段或有多余数据。 |
| `401` | `unauthorized` | Bearer 凭据缺失或无效。 |
| `403` | `forbidden`、`browser_origin_not_allowed` | 未获授权，或请求带非空 `Origin`。 |
| `404` | `not_found` | 路由、资源或所需的会话证据不存在。 |
| `405` | `method_not_allowed` | 路由不支持该请求方法。 |
| `409` | `conflict`、`idempotency_conflict` | 创建状态冲突，或已使用的幂等键与请求不匹配。 |
| `412` | `revision_mismatch` | 记忆或冲突版本不匹配，或任务不处于可重试状态。 |
| `413` | `request_too_large` | JSON 请求体超过 64 KiB。 |
| `415` | `unsupported_media_type` | JSON 接口缺少或未使用 `application/json`。 |
| `422` | `invalid_request`、`invalid_limit`、`invalid_cursor`、`invalid_if_match`、`invalid_idempotency_key` | 字段、分页参数或请求头无效。 |
| `428` | `if_match_required` | PATCH、归档或遗忘缺少 `If-Match`。 |
| `429` | `rate_limited`、`queue_full`、`idempotency_capacity` | 超过每凭据每分钟 1,000 次请求、任务队列已满或幂等缓存已满。 |
| `500` | `internal_error` | 服务内部错误。 |
| `503` | `unavailable` | 服务或所需能力不可用；也用于后台关闭或提交类型未实现。 |
