# Contract: Local Memory HTTP Management

Base path: `/api/v1/memory`. Local Unix socket at `<config-dir>/memory.sock`, private parent/0600 socket, disabled by default. Explicit enable is required on the desktop host; Android embedded and independent ACP workers do not open this listener. No TCP listener, cookie, browser origin or CORS support in v1.

All methods, including health, require a bearer credential loaded from the configured private token file; missing, invalid or insufficient trust fails closed. Authenticated local admin maps to this host’s one bound owner. Ownership is not accepted in a query, body, bearer claims, or `ChangeSet`. Enforce method/media type, body limit, pagination, per-credential rate/queue limits and timeout. Do not log bearer, query text, memory content, sensitive values or full evidence. Detail responses expose provenance references, not the raw session transcript.

## Items and retrieval

| Method | Relative path | Semantics |
| --- | --- | --- |
| GET | `/categories` | Supported categories and owner-local counts. |
| GET | `/items?category=&scope=&status=&q=&cursor=&limit=` | Cursor page for authorized scopes; list active by default; explicit archived/disputed/superseded history. Never return forgotten items. |
| GET | `/items/{id}` | Item, revision, state, provenance references, lock and valid-until metadata. Returns strong ETag `"<revision>"`. |
| POST | `/items` | Explicit remember; bounded content, category, valid scope and optional host-supported stable key/value/tags. Returns `201` + created ID, revision and ETag. Repeat the same opt-in `Idempotency-Key` safely; mismatch with the same key returns `409`. |
| PATCH | `/items/{id}` | Explicit edit content/value/tags/scope/lock; validate target identity/collisions before changing scope; `If-Match` required. |
| DELETE | `/items/{id}` | Explicit forget, not archive. `If-Match` required. Return `204` only after data purge and durable barrier. |
| POST | `/items/{id}/archive` | Retain history and hide from ordinary recall; `If-Match` required. |
| GET | `/items/{id}/revisions` | Page of retained revisions subject to same authorization. Forgotten history is absent. |
| POST | `/search` | Bounded body with query, applicable scope context, categories and limits. Uses shared Retriever; returns effective records, revision, provenance and match reason. Archived tasks require explicit history intent. |

## Conflicts, jobs and status

| Method | Relative path | Semantics |
| --- | --- | --- |
| GET | `/conflicts?status=&cursor=&limit=` | Owner-local conflict queue, default `open`, no purged payloads. |
| GET | `/conflicts/{id}` | Authorized pending details, source refs and expected target revision (if a target exists). |
| POST | `/conflicts/{id}/resolve` | `KEEP_EXISTING`, `ACCEPT_CANDIDATE`, `MERGE` or `DISMISS`. Resolve identified conflict against its current revision and require matching target revision where applicable. Explicit use case, not a direct `ChangeSet` write. |
| GET | `/jobs?kind=&state=&cursor=&limit=` | Bounded job history without raw inputs/outputs. |
| GET | `/jobs/{id}` | ID/state/attempts, timing, use, stable failure code; no raw provider errors. |
| POST | `/jobs` | Request authorized extract for a canonical session or consolidate for an existing bounded batch. No raw evidence/path or arbitrary range override. De-dupe; enforce auto/processing policy and budget. Returns `202` + `job_id` (not a result). |
| POST | `/jobs/{id}/retry` | Bounded retry for a retryable failed job, `202` + `job_id`; no replay of old write decisions. Reject invalidated or terminal non-retryable work. |
| GET | `/stats` | Category counts, backlog and age, conflicts, usage and failures. |
| GET | `/health` | Service/store readiness and background status without content or infrastructure secrets. |

## Status and version semantics

- Mutating an existing item requires `If-Match: "<revision>"`; missing → `428`, invalid → `422`, stale → `412`. Conflict resolution uses an equivalent required `expected_revision` field for the target (plus its own conflict revision). Domain state conflict → `409`.
- `400` malformed JSON/schema encoding; `401` no valid credential; `403` credential accepted but operation not authorized; `404` unknown/unavailable item, scope or job without revealing another owner; `413` request too large; `422` invalid domain inputs; `429` request/worker limit; `503` unavailable memory service/storage. Successful updates return actual committed revision, not a proposed one.
- JSON responses use `data`, `error: {code, message}`, and optional `meta: {next_cursor}`; `204` has no body. No unauthorized cache reuse (`Cache-Control: no-store`). `error.code` is stable and response details are redacted. Reject unknown input fields, including `owner_id`.
- Default page size 50, maximum 200; JSON maximum 64 KiB and search input bounded. Expose the opt-in listener outside isolated test profiles only after the phase-4 gate; APIs above are the v1 surface, not functionality available during specification.
- On App shutdown, reject new requests and drain already admitted handlers before the plugin may close either store. On grace timeout, cancel and join remaining handlers. An admitted mutation returns its actual committed state or is cancelled without partial writes; context expiration does not authorize closing a borrowed store.
