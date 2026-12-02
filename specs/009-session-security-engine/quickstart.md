# Quickstart: Session Security Engine

**Date**: 2026-11-30<br>
**Status**: Implementation is in progress; the full acceptance suite has not been completed. The design-stage gate and ledger below are historical, not a statement that implementation has not started.

This feature does not provide OS/process isolation. The engine decides whether a tool call may proceed; the executing host/tool remains responsible for actual filesystem, network, and device boundaries. A reviewer verdict is not a security guarantee.

## CLI session security

Start a conversation to create a session, then run `/security help`. An empty draft has no session security state. All operations use the currently selected session; acquiring control explicitly can take the lease from another client. Viewing or changing state never silently takes control.

```text
/security take-control
/security status
/security mode auto <revision>
/security rules
/security legacy
/security import <revision> <legacy-id> [legacy-id ...]
/security revoke <rule-id> <revision>
/security release
```

Use the revision displayed by `status` or the previous result; a stale revision is rejected. Inspect each legacy candidate's scope, effects, risk and importability before selecting its ID. Imported rules belong only to the selected session. A failed multi-rule import can be partial: inspect the returned results and query state before retrying. Mode changes apply to subsequent runs, not one already admitted. `accept_edits` is currently rejected by the shared control plane and the CLI reports that error. Auto can send review data to the configured reviewer provider and may incur cost; missing or failed review is denied, not silently approved. CLI disconnect or `/new` releases the connection's control leases.

## ACP and mobile verification

Use the JSON-RPC examples and capability negotiation in [`daemon/mobile/PROTOCOL.md`](../../daemon/mobile/PROTOCOL.md). With a fake ACP client, initialize and check both `x-goworker.session-security` version 1 and the advertised method list. Create sessions A and B, then explicitly attach as controller to A before querying `x-goworker/session/security/get`. Set A to `auto` using the returned revision; query again and verify a stale revision is rejected. Attach as controller to B and verify B is still `manual`. Check that `accept_edits` is rejected rather than reported as active.

On A, preview legacy rules, inspect their scopes, and import only selected IDs using the current revision. List A's rules and verify B is unchanged; revoke the imported rule with A's latest revision. After an error during a multi-rule import, query A again before retrying because an earlier item may already have been persisted. Do not assume that revision confers control: each connection must hold the session's control lease.

The Android mode/rule-management UI is not complete. A fake client can exercise the wire protocol, but that does not demonstrate the mobile UI. Device/emulator testing remains separately authorized work.

## Gate before implementation (historical)

1. The amendment was explicitly approved on 2026-11-30 and applied locally as Constitution v2.0.0. Its adopted wording and migration impact are recorded in [`constitution-amendment-proposal.md`](constitution-amendment-proposal.md). The constitution file is Git-ignored and untracked; confirm that the versioned 009 record is accepted and distributed as the portable authority.
2. `spec.md` and both T003 contract files now exist, but their task-list entries remain unchecked. Review and approve those contracts, including the risk/mode matrix, legacy `sandbox.mode=off` interaction, trusted capability mapping, reviewer request bounds, protocol fencing, and migration contracts.
3. T006+ is gated on that review/sign-off. Constitution approval itself is no longer pending. No 009 implementation or acceptance checks have run in this documentation work.

## Configuration and defaults

The historical gate and proposed matrix below describe design intent. The current shared control plane rejects `accept_edits`; do not treat the matrix as a statement that it can be enabled. In daemon/mobile and ACP worker, an omitted reviewer uses the current chat provider/model from the run snapshot with independent review requests and default limits (15 seconds, 4096 input bytes, 1024 output bytes, 2 concurrent calls). To select another model from the shared provider registry:

```yaml
llm:
  current: {provider: openai, model: chat-model}
  providers:
    openai:
      type: openai
      endpoint: http://127.0.0.1:8001/v1
      models:
        chat-model: {}
        review-model: {}
reviewer:
  provider_name: openai
  model: review-model
```

Both `provider_name` and `model` must be supplied and resolve in `llm.providers`; neither may be supplied alone. The explicit selection remains fixed across chat model changes, and missing references fail closed. Registry selections use default limits when all four are omitted; when customizing, `timeout_seconds`, `max_input_bytes`, `max_output_bytes`, and `max_concurrent` must all be positive. The legacy inline `reviewer.provider` remains supported with all four limits explicitly positive, but cannot be mixed with `provider_name`. Configure credentials using the deployment's established secret-management mechanism; do not check them into the repository. For eligible Auto requests the reviewer receives the complete bash command, or the tool name, description and complete arguments for other tools, plus fixed review instructions. Tool descriptions and arguments may contain secrets. Inputs exceeding the limit are rejected rather than truncated. The reviewer does not receive tool execution capability. Remote providers can retain this data and charge for calls. `max_output_bytes` is checked after the response arrives, not a transport size limit.

### Audit behavior

`sandbox.audit_log: true` enables a lazily opened `audit/audit.jsonl`. Session-engine tool decisions use redacted records with session/run/tool identifiers where available, risk, reason, decision and elapsed time; command, arguments and reviewer context are excluded. `outcome: executed` means the pre-execution decision permitted the call, **not** that the tool actually ran or succeeded. Explicit legacy middleware/API use may still write the old record containing raw commands. Opening or writing the audit log can fail; a warning is logged and the tool decision remains unchanged, so audit availability is not guaranteed. Restrict access and manage retention externally.

## Configuration contract notes

- Session `approval_mode` is independent of `sandbox.mode`; a new or legacy session with no valid security record starts as `manual`.
- Existing `sandbox.mode`, old global `allow_rules` and `tool_allow_rules` remain intact for compatibility. They are not silently copied into new session grants.
- In daemon/mobile and ACP worker hosts, Auto uses the run's chat provider/model by default; a complete explicit reviewer configuration overrides it. Partial reviewer configuration fails validation, never silently falls back. Other hosts must inject a reviewer factory or review-eligible calls fail closed.
- Reviewer calls have bounded input/output, timeout and concurrency, configured with the keys above.
- Review data leaves the host for the selected provider/model, which defaults to the chat selection. Disclose provider, model, data categories and cost implications before enabling Auto.

## Expected operation matrix (contract still to be finalized in T003)

| Condition | Manual | Accept edits | Auto |
|---|---|---|---|
| Explicit hard deny / host boundary / strict-readonly prohibition | deny | deny | deny; no reviewer |
| Trusted, deterministic low-risk operation | allow when current rules establish it | allow when within explicit policy | allow when current rules establish it |
| Trusted, structured in-workspace file create/modify | ask unless exact session grant/rule allows | may allow within validated workspace limits | deterministic allow if policy permits; otherwise review if eligible |
| Delete, sensitive/out-of-scope path, unknown or complex command | ask or deny by hard policy | ask or deny by policy; never infer safe from tool name | deny if force-human/non-reviewable; otherwise review may be attempted |
| Explicit force-human tool | human approval path; no `Allow always` | human approval path or policy denial | deny; never ask a human and never send to reviewer |
| Legacy device `always` / MCP tool | human approval path | human approval path or policy denial | review unless a hard restriction denies it |
| Reviewer returns strict `allow` | not used | not used | allow only if request was review-eligible and no higher-priority deny applies |
| Reviewer denies/uncertain, malformed, unavailable, timeout, error or cancellation | not used | not used | deny as tool result; zero human permission requests |
| Durable grant persistence fails | no durable grant; do not execute under it | same | same |

This table states the approved design direction, not verified implementation behavior. T003 must specify exact tool/risk/effects mappings, unclassified handling, strict/readonly × legacy `off` behavior, and which operations are reviewer-eligible.

## Planned local verification

Run these only after implementation tasks exist and the governance gate is approved. From the root checkout, test each module independently because the repository uses multiple Go modules:

```bash
# ai-sandbox
(cd ai-sandbox && go test ./...)
(cd ai-sandbox && go test -race ./...)

# ai-runtime
(cd ai-runtime && go test ./...)
(cd ai-runtime && go test -race ./...)

# Run the same focused and race checks from ai-acp, ai-session and daemon
# when those modules are affected by the final implementation.
```

Use `go test -race ./...` in each affected module, as specified by the approved plan and T059. Add focused suites for engine contract/mode matrices, strict reviewer parsing, runtime no-HITL routing, session recovery/isolation/fencing, protocol capabilities and compatibility. Run `go vet ./...` per affected module as an additional check where supported.

For Android, from `/Users/tinguo/AndroidStudioProjects/goworkerclient` after its implementation tasks:

```bash
./gradlew test
./gradlew assembleDebug
```

Do not run a device/emulator E2E check unless separately authorized. Fake ACP/Host checks are required even when device testing is unavailable.

## End-to-end acceptance procedure (future implementation)

Use a fake reviewer and fake ACP/Host; do not call a real model for the deterministic acceptance suite.

- Create sessions A and B. Query both; confirm both default to Manual. Set A to Accept edits and B to Auto. Restart/reopen and confirm the states are restored independently.
- Start a run in A, then switch A's mode while that run is active. Confirm the active run retains its admission snapshot and the next run sees the new revision. External rule imports and revocations likewise take effect on the next run; a scoped command grant approved and successfully persisted by this run is the exception and may apply to its subsequent calls.
- Confirm command `Allow always` is offered only for known effects and an unambiguous bounded token scope. Commands containing quotes, escapes, or unsupported whitespace remain eligible for one-time approval but do not create or match a persistent command grant.
- Submit representative trusted workspace create/modify, delete, out-of-workspace/sensitive path, safe read, normal network GET/HEAD, unknown destination, simple shell, compound shell, redirect/substitution, unknown tool, force-human, and hard-deny requests. Assert exact outcome and reason against the finalized T003 matrix.
- In Auto, fake reviewer `allow` may execute only for an eligible review request. Fake `deny`, `uncertain`, malformed/oversized output, missing config, timeout, cancellation, network error and concurrency rejection must return a bounded tool result; assert the ACP permission-request count remains zero in every Auto case.
- Assert hard deny, strict/readonly restrictions and force-human never call the reviewer. Confirm reviewer cannot create grants or alter policy state.
- In Manual/Accept edits, verify only eligible ask outcomes reach the existing human permission flow. Confirm force-human permission prompts do not offer `Allow always`.
- Import one legacy rule into A. Verify preview is read-only, only the selected rule enters A, B is unchanged, global config is unchanged, repeated import deduplicates, revoke works, malformed/overbroad/complex grants fail, and ownership/fencing errors are returned.
- Force storage failures, partial tail recovery and archive state. Confirm no durable grant is reported or applied on failure; archive is read-only; rewind/compact does not revert security state.
- Check audit defaults and configured failure behavior. Inspect records to confirm session/run/tool correlation and that raw arguments/secrets/reviewer context are absent by default.
- On Android fake ACP, switch sessions, import/revoke, exercise old capability downgrade, and verify the UI displays exact grant scope, reviewer outbound-data disclosure, and no `Allow always` for force-human tools. Device execution remains separate opt-in.

## Results ledger

### Go repository checks on 2026-12-02

- `go test -race ./...` passed in all five affected Go modules. The runtime and ACP packages were rerun after their later changes; some unchanged packages used cached results.
- Coverage was also measured before the subsequent audit review fixes with `go test -coverpkg=./... -coverprofile=... ./...` per module, comparing tracked Go changes since `629e3a0^` with deduplicated Go coverage blocks that intersect added/modified lines. Approximate statement coverage for those blocks: sandbox 616/706 (87.3%), runtime 985/1161 (84.8%), ACP 20/24 (83.3%), daemon 527/620 (85.0%); ai-session has no intersecting changed blocks in that diff. A block can contain unchanged statements, so this is not exact changed-line coverage and is not proof that every newly added non-UI path meets the target. Cross-module coverage is not aggregated. T059 remains open pending an exact changed-code assessment.
- `daemon/internal/core/model/TestACPFeedbackAbortsToolAndReachesModel` uses an in-memory ACP connection, real session middleware and fake provider/tool. The `reject_once` + `content` response aborted the call, executed the tool zero times, and appeared in the next model request as a tool result. It does not exercise an Android UI.
- `ai-runtime/agent/TestManagedAutoReviewerDenialReachesModelWithoutHuman` uses a managed Run and fake reviewer: the denial reached the next model request and the human decision callback was never invoked. This does not evaluate a real model or cover the entire ACP control plane.
- ACP legacy-rule preview/import/revoke and reconnect tests, runtime session isolation, and control-lease tests pass in their respective module suites. These are separate tests, not one combined two-session acceptance. The requested Accept edits end-to-end scenario remains unavailable because the shared control plane rejects that mode.
- Session security audit now covers the documented policy paths and emits a warning if a write fails; see the scope and legacy exceptions above. No device/emulator or live reviewer evaluation was performed.

### Interim checks on 2026-12-02

- `go test -race -cover ./...` passed in `ai-sandbox` (84.9% package coverage), `ai-runtime` (reviewer 84.4%, session 80.0%, agent 79.5%, middlewares 77.0%), `ai-acp` (76.7% and protocol 86.7%), and `ai-session` (88.2%). These are package-level figures, not coverage of changed lines.
- The daemon command initially failed because the reconnect integration test fixture omitted the host tool registry and timed out waiting for `run.state_changed`. After fixing the fixture, the focused race test and the full `go test -race -cover ./...` rerun passed (unchanged packages used cached results). ACP package coverage was 82.4%, agent plugin 81.2%, and stdin 68.9%. The changed-code coverage requirement remains unverified.
- Focused CLI/control package race tests passed. Shell scope, metadata, session-scope and reviewer injection fuzz targets ran for 5–10 seconds each without finding a failure; these short fuzz runs do not establish complete coverage.
- Android `gradlew test assembleDebug` failed at `:client:checkDebugAarMetadata`: `client-base` and `storage-kit` require compile SDK 37 but `client` compiles against 35. The combined command did not complete all tests or the build. The Android worktree contains other ongoing changes and was not modified to address this.
- No device/emulator E2E or real reviewer model evaluation has been run. Mobile feature work is not complete.

### Historical design-stage ledger

At the documentation stage, no 009 acceptance had been executed. The following table records that historical state, not current implementation progress.

| Check | Status at 2026-11-30 | Notes |
|---|---|---|
| T002/T004 documentation | Complete | Research/model/plan/quickstart drafted; no implementation acceptance inferred. |
| T005 amendment approval | Approved locally; portability pending | Constitution v2.0.0 applied by team lead; source file is Git-ignored/untracked. Approved wording and migration record are in `constitution-amendment-proposal.md`. |
| T001/T003 spec and contracts | Artifacts present; sign-off not confirmed | `spec.md`, `contracts/decision.md` and `contracts/session-control.md` exist; tasks checklist remains unchecked. |
| Go unit/race/vet suites for 009 | Not run | Implementation is gated. |
| Fake reviewer integration/evaluation | Not run | No reviewer implementation exists in this task. |
| Session persistence and ACP protocol integration | Not run | No 009 implementation exists in this task. |
| Android Gradle tests/build | Not run | Android work is a later task in a separate repository. |
| Device/emulator E2E | Not run | Requires separate user authorization. |
| Real reviewer model evaluation | Not run | Must be explicit opt-in and reported separately from fake tests. |
