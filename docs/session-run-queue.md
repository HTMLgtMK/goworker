# Session Run Queue (V1)

This supersedes the same-session busy/retry policy in the earlier multi-session plan.
The generic identity manager in ai-session and the Agent engine in ai-core remain unchanged.

## Admission and execution

* TUI/ACP prompt, detached Run API and Cron submit the same AgentInput via RunRequest.
* StartRun (host-facing SubmitRun) snapshots the input and allocates a RunID. With persistence,
  the existing RunJournal records queued before the handle is returned. One runtime owns
  a FIFO of accepted followers plus an active head. No waiting follower holds a gate or
  execution slot. A single drain loop per nonempty Session executes heads sequentially.
* The global pending capacity counts all admitted not-running items (including heads waiting
  for the global slot). The per-session cap counts followers. Defaults are 4 global running,
  16 global pending, 4 per-session followers. Both capacity failures use ErrTooManyPending.

```yaml
session:
  max_concurrent_runs: 4
  max_pending_runs: 16
  max_session_pending_runs: 4
```

The runtime gate still protects conversation and maintenance operations. Acquire the gate before
the global execution slot, then check the host workspace, current security revision, config and
queue deadline. Security and config snapshots are now taken at actual execution instead of
admission: a queued request cannot retain revoked authority. The executing Run remains on that
revision. Tools resolve capabilities during execution as before. Pending inputs are not inserted
into history until Session.Run executes. No priorities, input merging, or preemption in V1.

The per-runtime queueMu serializes admission (including journal acceptance), removal and handoff.
The manager registry mutex is not held while waiting for the queue, gate, slot, or I/O. The head
pins the runtime during admission and execution; after event/head-journal finalization and gate
release, handoff installs the next head before closing the previous handle. Lifecycle hooks
that recheck host references run outside queueMu. A legacy RecordRun never overwrites a
managed active head. Same-session recursive synchronous prompts fail rather than waiting
on themselves.

## Cancellation, recovery, events

CancelRun and RunStatus address every live accepted Run by ID (head or follower).
Cancelling a waiting follower immediately releases its admission token, records cancelled,
and does not alter the active head or conversation. The active head is cancelled cooperatively.
Archive/retire reject while accepted work remains. Replacement closes admission; its old
hub stays alive through the drain completion barrier. Manager.Close freezes submission,
cancels and waits for accepted work before closing hubs. The existing journal recovery marks
unsettled runs interrupted and never replays inputs automatically.

EventHub.BeginRun/EndRun scope only the executing head. A waiting follower emits
`run.queued` with its explicit RunID and metadata (not content), and an unstarted
terminal event carries `started: false, persisted: false`. The existing run.started/
run.finished events and session-wide sequence remain. Journal reads order interleaved
records by Seq. TUI does not close the head's output stream on an unstarted follower's
terminal event. Existing lifecycle middleware observes queue duration from accepted until
started or terminal without extra Agent business logic.

## ACP and Cron

A standard ACP session/prompt still awaits completion and uses session/update and
session/request_permission. The existing single in-flight ACP prompt per Session per
connection is unchanged; a second connection or detached Run/Cron can submit concurrently.
The host adapter cancels its own queued Run on request cancellation. Existing x-goworker
run/start deduplication and run/status, run/cancel remain compatible. Queue observation is
read from the subscribed `SessionRuntime` (`PendingRuns` for followers, `Active` for the head).
Wire-protocol pending-list and per-item cancel controls for other clients remain subsequent
work.

The scheduler serializes durable dispatch claims but no longer waits globally for an
accepted Run to finish before submitting unrelated occurrences. Same-schedule overlap policy
is unchanged. Only a definite admission refusal is retried; accepted RunIDs remain linked.
The grace deadline is a start deadline, including time waiting in the Session FIFO and
global slots. ExecutionTimeout starts at actual Run execution. An expired follower is
skipped in Cron history; actual execution timeout is cancelled. Accepted occurrences
are not implicitly revoked by later schedule edits (explicit run/cancel remains available).
The scheduler's existing started_at field still denotes dispatch claim; actual Run start
is recorded by run.started and the Run journal.

**TUI queue editor:** prompts are admitted through the model `PromptSubmitSource` capability;
`AgentPlugin.SubmitPrompt` shares the exact admission path and callbacks of `/agent` and returns
immediately with a `RunHandle`. The line editor stays live while the active head executes, later
prompts queue behind it, and admission shows the prompt's FIFO position (`queued (n/m)`) from the
subscribed runtime's pending snapshot; `run.started` marks when a queued prompt is promoted.
While editing a non-empty line, Esc clears only the line; on an empty line it cancels the most
recently submitted live foreground prompt (a queued follower is removed immediately without
disturbing the active head; an executing head is cancelled cooperatively). Modal approval takes
exclusive input ownership: the editor is paused/hidden, only the modal receives editing keys,
and Esc aborts only the modal and the run that requested it. Switching sessions (`/resume` /
`/new`) cancels this frontend's prompts for the old session and gates callbacks so old runs
cannot write output or open modals into the new session. Slash commands remain synchronous. A
full pending-list UI with per-item cancel controls belongs to the next frontend phase.
