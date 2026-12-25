# Scheduler V1

## Scope

A Schedule is a persistent user-defined once/cron trigger, bound to an **existing
canonical Session ID**. An Execution is one occurrence of the schedule; an Agent
Run is the existing execution mechanism. Scheduled prompts become ordinary user
messages in the target session's history, with structured origin metadata. Never
switch the current frontend session, create an implicit session, or insert a
schedule into an active Run. No new session queue, dispatcher task state machine,
provider path, or permission implementation.

Cron is a built-in capability of the persistent Agent host. It starts
automatically with the Agent and persisted sessions (session persistence is
enabled by default); there is no separate Scheduler configuration switch.

The application Service Registry starts the scheduler after Agent plugin
initialization, before ACP; shutdown closes frontend admission, cancels and
closes the scheduler, then shuts down the existing Agent manager. No-agent
builds and in-memory sessions do not register Cron or advertise its methods.
If the session repository cannot be opened, Cron is unavailable rather than
admitting non-durable tasks. An exclusively locked or corrupt scheduler store
disables Cron and logs the cause without preventing ordinary Agent/ACP startup.
The store is not reset or replaced; Cron methods and tools are unavailable, and
`/cron` reports the error. Empty-session cleanup conservatively preserves
possible targets until a subsequent restart restores authoritative scheduler
state.

## Module boundaries

```text
Agent Tools / ACP Cron methods
                 |
    daemon/internal/scheduler.Service
        | definition store + occurrence ledger
        | once / cron trigger calculation
        | timer / recovery / bounded admission
        v
    RunExecutor port (AgentPlugin adapter)
        | retain or reopen canonical Session
        | normal agentcontrol.InternalRunner
        v
    SessionManager.StartRun -> Run Journal / EventHub -> Agent
```

- Scheduler has no ACP, Provider or Agent dependency. App composes the narrow
  RunExecutor port. The runtime owns Run identity and authoritative execution
  state. Both user and scheduled turns enter through the same serializable
  `core.AgentInput{Metadata, Content}` in RunRequest. Metadata is generic
  provenance; Content is an ordered slice of typed blocks. The current model
  pipeline supports text blocks and rejects other block types explicitly.
  ai-core has no scheduler dependency or per-input Agent construction option.
  The ACP/CLI command and worker adapters still parse their current text
  protocol, then construct a typed input at submission; multimodal provider
  support is not part of this change. An admitted input is copied before
  asynchronous execution, and request idempotency hashes the full envelope.
- The host-internal reference retains a target runtime only while validating or
  executing; it is not a transport connection, device capability, control
  lease, or approval grant. Do not reload an already active runtime.
- Session history remains the model's context. Source metadata is durably stored
  on the user message as first-class `Message.InputMetadata`; History and
  queued Run Journal records both persist the same `input_metadata` type.
  Compaction copies that field into retained messages. The metadata is not
  serialized as model input or stored in Provider Custom. Both scheduled and
  user history replay expose `_meta["x-goworker.input"]` containing the same
  metadata at the ACP transport boundary. The generic
  `run.started` payload contains `input_metadata` (source/source_id/request_id);
  the Scheduler adapter opts into publishing the input text using
  `PublishInputOnStart`. Scheduler correlation is expressed as
  `{source:"scheduled",source_id:<schedule ID>,request_id:<execution ID>}`.
  Journal recovery uses `FindRunByInputMetadata` with the complete origin;
  the adapter alone maps Scheduler identities to that metadata and requests
  durable admission. No legacy Scheduler journal format
  or Scheduler-specific runtime branches remain.

## Schedule / Execution

Schedule: immutable ID and session ID, name, prompt, Trigger (once time or
five-field Cron expression with explicit IANA time zone), enabled/deleted,
revision, next_run_at, grace_seconds, timeout_seconds, created/updated timestamps,
pause reason. Next run time is stored UTC. Fall-back DST can generate two
distinct UTC occurrences for the same local wall time; spring-forward gaps
follow the cron parser's behavior. User-driven edits are CAS revision-fenced.

Execution: immutable occurrence ID derived from schedule ID + scheduled UTC time,
or schedule ID + client-supplied manual request ID. Stores a snapshot of the
definition revision, session ID, prompt, host tool restrictions, deadline,
timeout and retry time; links to existing run_id after admission. Terminal
records remove the saved prompt; actual conversation lives in session history.

```text
pending -> dispatching -> accepted -> completed / failed / cancelled
   |           |              |
   |           |-> pending (explicit admission busy only)
   |           |-> failed / interrupted
   |                          |-> interrupted (recovery unknown)
   +-> skipped (expired/paused/changed)
```

Accepted may represent queued, running, waiting_input or waiting_capability;
use the existing Run API/EventHub for detailed live states. Completion and
success come from the existing RunResult, not from ACP transport success.

The TUI attaches to the selected session's EventHub, including when a Run is
already active. The runtime pairs its pre-run durable history with the event
cursor at Run start, so `/resume <session_id>` can render prior history and
in-flight events without waiting for the Run or duplicating committed messages.
A detached Run requiring HITL appears as a pending approval in that session;
use `/approval` to list requests and `/approval approve <request_id>` or
`/approval reject <request_id>` to resolve one. These are local frontend
commands routed through the same session-scoped approval manager as ACP, not
Agent-callable tools. The synchronous TUI approval dialog remains unchanged.
The TUI warns on known incomplete event integrity even if the cursor is caught
up; after Run completion, explicitly reselect the session to reload durable
history.

- Once and cron defaults: 300s and 60s grace respectively, 300s timeout;
  configurable grace 1–86400s, timeout 1–3600s. Cron timer uses the existing
  robfig/cron/v3 parser (five fields, IANA zone, embedded timezone data for mobile).
- Due within grace runs; expired is skipped. Default cron misfire_policy=skip records one missed trigger and advances the cursor. Optional fire_once coalesces one occurrence still within the grace window; never performs an unbounded historical burst. overlap_policy=skip is the sole V1 overlap behavior. The next eligible recurrence
  is not shifted by busy/retry delay.
- Same Schedule never overlaps. Durable claims remain serialized, but accepted Runs
  are waited independently. The SessionRuntime FIFO accepts user and scheduled Runs
  with the same RunRequest and RunHandle; different sessions can progress independently.
  Queue capacity exhaustion is a definite rejection and retries after 3s within grace.
- An occurrence must actually start before its grace deadline; a queued timeout is
  recorded as skipped. Execution timeout begins at Run start, not at admission.
  An accepted occurrence is never submitted again. No priority or preemption.
- Pause/delete/update drop not-yet-claimed pending executions. Dispatching or
  accepted executions already own their admission attempt and are not silently
  cancelled by edits. Cancel an accepted Run via the existing run/cancel API.
  A new run-now requires an enabled, nondeleted schedule + stable requestId.
  Retrying the same requestId returns its retained execution, even if the
  schedule was subsequently deleted. Once definitions are automatically retired
  (soft-deleted, prompt cleared) once their natural trigger is consumed and all
  active occurrences have settled. They then release schedule capacity and
  session protection; retained execution history remains queryable by ID.
  A manual run-now before the natural trigger does not consume it, and edits
  that install a new future trigger are not retired by an older execution.
- Explicit archive pauses target schedules; invalid/deleted/workspace-invalid
  sessions pause on admission. The cleanup service preserves empty sessions
  referenced by nondeleted schedules; there is no implicit session creation.
- Scheduler timer sleeps until the earliest trigger/retry/deadline, rechecking
  wall clock at most every 30s while idle. Host suspension delays wake; missed
  opportunities follow the grace/skip rule.

## Persistence and recovery

Single-host file store under `<configDir>/scheduler/state.json` (0700 dir,
0600 files). Permanent advisory lock file protects against multiple writers.
Snapshot atomically records occurrence and cursor together, using temp file,
fsync, rename, and directory fsync. 256 nondeleted schedules, 4096 executions
(retain active records, evict oldest terminal history at capacity; prune deleted
definitions without execution history). Manual request-id deduplication is
bounded by retained history. No guarantee of exactly-once external side effects.

The immutable scheduler correlation is added to the **queued** Run Journal
record before the existing manager starts execution, with optional fields for
backwards compatibility. This permits reconciliation across the gap between
Run acceptance and scheduler linkage update. On restart:

- Pending that has never reached claim can still be dispatched if eligible.
- Claimed/accepted occurrences are reconciled through the target Run Journal
  using execution ID. Known terminal state is recovered, uncertain/no-correlated
  Run is interrupted. Never automatically re-execute a possibly accepted action.
- Admission busy alone may return to pending. A definitive non-retryable
  rejection is failed. Uncertain admission is interrupted.
- Storage errors after rename or an unpersistable terminal/retry transition
  disable further admission until reopen. On shutdown, cancel accepted Runs;
  if their terminal result isn't yet observed, leave accepted linkage for the
  next-start journal reconciliation rather than misreporting completion.

## ACP and Agent tools

When the persistent Agent host is available, x-goworker/capabilities advertises
these methods. Explicitly create/load the target session on the current ACP
connection before using its schedules. Read/archive access can list/history
and pause/delete scheduler metadata; create/update/resume/run-now require a
writable loaded session. No other session is selected implicitly. Management
APIs do not permit changing session_id or bypassing session permission policy.

| Method (prefix `x-goworker/cron/`) | Params |
|---|---|
| create | sessionId, definition |
| list | sessionId |
| get | sessionId, scheduleId |
| update | sessionId, scheduleId, expectedRevision, definition |
| pause/resume/delete | sessionId, scheduleId, expectedRevision |
| run-now | sessionId, scheduleId, requestId |
| executions | sessionId, scheduleId |

Create example:

```json
{
  "sessionId": "sess_...",
  "definition": {
    "name": "每日出行简报",
    "prompt": "查询天气和通勤路况，生成简报",
    "trigger": {"type": "cron", "expression": "0 8 * * *", "timezone": "Asia/Shanghai"},
    "graceSeconds": 300,
    "timeoutSeconds": 120,
    "misfirePolicy": "skip",
    "overlapPolicy": "skip"
  }
}
```

Once trigger: `{"type":"once","at":"2027-01-01T08:00:00+08:00"}`.
A valid optional IANA timezone is accepted for a once trigger, but the absolute
instant is determined solely by the RFC3339 timestamp; it is stored in UTC
without redundant timezone metadata. Cron requires the expression and IANA
timezone inside the trigger object, not at definition level.
The server returns ID/revision/nextRunAt. Execute lists retain status and
runId, but no duplicate prompt body. Session-attached clients receive the
existing session/events live notification with type `cron.updated` and
seq=0; refresh list/executions. Missed invalidations are recovered by querying
durable data, not advancing a Run replay cursor.

Agent tools: cron_create/list/update/pause/resume/delete. The tool target is
the immutable manager-issued current Run's session; no model-supplied other
session. Cron management tools declare low risk and use the normal approval policy
without forcing HITL. Strict/read-only restrictions remain enforced. Scheduled and interactive Runs receive the same Cron management tools and
evaluate actual tool calls using the current session policy. ACP's user-initiated
management is scoped to its loaded session. Existing session approval/config
snapshot is taken at actual Run execution. Scheduled Runs never manufacture
a client connection or bypassing existing policy. A mobile input's suppression
of default native tools is carried durably into its background execution and
can only tighten on schedule edits. Android always suppresses default native
tools. V1 has no persisted connection-scoped device ToolSource.

## TUI management and live Runs

In `goworker --tui`, the current session is selected by the CLI binding. After
creating/selecting a persistent session, the TUI subscribes to its existing
EventHub independently of command submission. Interactive and scheduled Runs
use the same token renderer; `run.started` displays autonomous input and a Cron
source label. The line editor temporarily removes and redraws its editable
region while background output is rendered, preserving text, cursor, and
completion state. Changing sessions closes the previous subscription. Ordinary
inputs are echoed by the line editor; no duplicate WriteToken callback is used
when the event stream is enabled. Memory-only sessions retain the legacy callback.

`/resume` (or `/resume list`) lists the 50 most recently updated persisted
sessions without changing the selection, displaying five rows per page in a
compact table (full session ID, width-limited title, local date/time).
Press `n` (next), `b` (back), or `q` (quit) in the pager; these are local
navigation keys and do not submit prompts. `/resume <session_id>` loads that
exact session with its original conversation/workspace and switches the CLI
binding only after success, releasing the previous session reference. Archived
sessions cannot be resumed for writing. The TUI replays the durable active
conversation as finalized user, assistant, thinking, and tool blocks, then
observes the live EventHub. The existing session gate protects the history
snapshot and cursor capture together: if a Run is active, replay waits for its
completion (Esc cancels the wait). No terminal rendering occurs while the gate
is held, and events published after the cursor are delivered through normal
replay/live subscription even while the TUI is idle. `/history` remains
available for inspecting stored messages.

Commands act directly on SchedulerService, scoped to the selected session:

- `/cron` or `/cron list`: list tasks, status, next run time and revision.
- `/cron show <id>`: view definition.
- `/cron history <id>`: list execution history, even after deletion.
- `/cron pause <id> [revision]`, `/cron resume <id> [revision]`, and
  `/cron delete <id> [revision]`: revision-fenced management; omitted revisions
  are read immediately before the operation. Pause/delete do not cancel an
  accepted Run.
- `/cron run <id>`: request one immediate execution under the existing admission
  and overlap policy.
- `/cron help`: usage.

Creation and definition edits still use the Agent's Cron tools or ACP API. No extra
LLM round is needed for any of the commands above.

## PC / Android and future scope

The same application composition supports PC daemon and Android AAR Host while
the process runs. System kill, sleep or vehicle off does **not** guarantee a Go
timer wakes a stopped Host. On host restart recover according to the persisted
trigger/deadline and journal. Device commands requiring a live client connection
are not a V1 promised capability; do not synthesize/reuse stale device routes.
Android system wake / cloud executor, GeoFence and other event triggers,
availability-aware device tools, full session queue, notification UX, and
OpenTelemetry middleware integration are later independent iterations.

## Validation

Tests cover durable store isolation/corruption, time zones, once/cron and missed
occurrences, overlapping/busy retries, pause/delete/revision, archive/empty
session retention, shutdown, idempotent manual execution, recovery without
replay, real persisted target session history + metadata, foreground isolation,
and ACP request/response over an in-memory connection. Run normal CI, the
no-agent/no-dispatcher variants, and Android cross compilation before shipping.
