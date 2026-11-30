# Quickstart: Session Security Engine

**Date**: 2026-11-30<br>
**Status**: Design-stage runbook. 009 behavior is not implemented in this checkout; no command below has been run as acceptance for 009.

This feature does not provide OS/process isolation. The engine decides whether a tool call may proceed; the executing host/tool remains responsible for actual filesystem, network, and device boundaries. A reviewer verdict is not a security guarantee.

## Gate before implementation

1. The amendment was explicitly approved on 2026-11-30 and applied locally as Constitution v2.0.0. Its adopted wording and migration impact are recorded in [`constitution-amendment-proposal.md`](constitution-amendment-proposal.md). The constitution file is Git-ignored and untracked; confirm that the versioned 009 record is accepted and distributed as the portable authority.
2. `spec.md` and both T003 contract files now exist, but their task-list entries remain unchecked. Review and approve those contracts, including the risk/mode matrix, legacy `sandbox.mode=off` interaction, trusted capability mapping, reviewer request bounds, protocol fencing, and migration contracts.
3. T006+ is gated on that review/sign-off. Constitution approval itself is no longer pending. No 009 implementation or acceptance checks have run in this documentation work.

## Configuration and defaults (proposed contract)

- Session `approval_mode` is independent of `sandbox.mode`; a new or legacy session with no valid security record starts as `manual`.
- Existing `sandbox.mode`, old global `allow_rules` and `tool_allow_rules` remain intact for compatibility. They are not silently copied into new session grants.
- Auto requires an explicitly configured independent provider/model; it does not use the executing agent as fallback. Missing reviewer configuration is a fail-closed result for calls requiring review.
- Reviewer calls have bounded input/output, timeout and concurrency. The eventual configuration key names and defaults must be defined in T024; they are not invented by this runbook.
- Review data leaves the host for the separately selected provider/model. Disclose provider, model, data categories and cost implications before enabling it.

## Expected operation matrix (contract still to be finalized in T003)

| Condition | Manual | Accept edits | Auto |
|---|---|---|---|
| Explicit hard deny / host boundary / strict-readonly prohibition | deny | deny | deny; no reviewer |
| Trusted, deterministic low-risk operation | allow when current rules establish it | allow when within explicit policy | allow when current rules establish it |
| Trusted, structured in-workspace file create/modify | ask unless exact session grant/rule allows | may allow within validated workspace limits | deterministic allow if policy permits; otherwise review if eligible |
| Delete, sensitive/out-of-scope path, unknown or complex command | ask or deny by hard policy | ask or deny by policy; never infer safe from tool name | deny if force-human/non-reviewable; otherwise review may be attempted |
| Force-human tool (including legacy Android `always`) | human approval path; no `Allow always` | human approval path or policy denial | deny; never ask a human and never send to reviewer |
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
- Start a run in A, then switch A's mode while that run is active. Confirm the active run retains its admission snapshot and the next run sees the new revision.
- Submit representative trusted workspace create/modify, delete, out-of-workspace/sensitive path, safe read, normal network GET/HEAD, unknown destination, simple shell, compound shell, redirect/substitution, unknown tool, force-human, and hard-deny requests. Assert exact outcome and reason against the finalized T003 matrix.
- In Auto, fake reviewer `allow` may execute only for an eligible review request. Fake `deny`, `uncertain`, malformed/oversized output, missing config, timeout, cancellation, network error and concurrency rejection must return a bounded tool result; assert the ACP permission-request count remains zero in every Auto case.
- Assert hard deny, strict/readonly restrictions and force-human never call the reviewer. Confirm reviewer cannot create grants or alter policy state.
- In Manual/Accept edits, verify only eligible ask outcomes reach the existing human permission flow. Confirm force-human permission prompts do not offer `Allow always`.
- Import one legacy rule into A. Verify preview is read-only, only the selected rule enters A, B is unchanged, global config is unchanged, repeated import deduplicates, revoke works, malformed/overbroad/complex grants fail, and ownership/fencing errors are returned.
- Force storage failures, partial tail recovery and archive state. Confirm no durable grant is reported or applied on failure; archive is read-only; rewind/compact does not revert security state.
- Check audit defaults and configured failure behavior. Inspect records to confirm session/run/tool correlation and that raw arguments/secrets/reviewer context are absent by default.
- On Android fake ACP, switch sessions, import/revoke, exercise old capability downgrade, and verify the UI displays exact grant scope, reviewer outbound-data disclosure, and no `Allow always` for force-human tools. Device execution remains separate opt-in.

## Results ledger

At this documentation stage, no 009 acceptance has been executed. Record results here after implementation, including exact module/repository, command, exit status, test counts, and exceptions. Do not mark skipped checks as passing.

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
