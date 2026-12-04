# Implementation Plan: Session Security Engine

**Branch**: `feat/x-device-call-session-run-id` (current checkout; no branch change requested)<br>
**Date**: 2026-11-30<br>
**Input**: approved [`ai-sandbox-structured-finch.md`](/Users/tinguo/.claude/plans/ai-sandbox-structured-finch.md), [`tasks.md`](tasks.md), current constitution, and 001/005 baselines.

## Summary

Add a host-independent security decision engine to the existing `ai-sandbox` Go module, then wire it through runtime, durable session state, daemon control/protocol, Android, and CLI. The session-level `manual` / `accept_edits` / `auto` approval preference is separate from existing `sandbox.mode`. Deterministic policy, explicit hard denials, host restrictions, and strict/readonly constraints take precedence. Only unresolved, reviewer-eligible Auto requests go to a separately configured tool-less reviewer. Auto never emits a human permission request: only a strict valid reviewer `allow` permits execution; all other reviewer outcomes fail closed. Durable grants and mode are isolated to one session, and old global allow rules are imported only by explicit per-rule user action.

This is not an OS/process sandbox and does not claim that a rules engine or reviewer can identify every malicious action. Actual filesystem, network, and device enforcement remains with host/tool execution.

## Technical Context

**Language/Version**: Go 1.27.1 workspace and a separate Android client project (Kotlin/Gradle).<br>
**Primary Dependencies**: Existing Go modules and provider registry/factory; no new policy dependency proposed. Reviewer provider/model is separately configured.<br>
**Storage**: Existing `ai-runtime/session.Store` append-only JSONL session records; global legacy sandbox config remains unchanged.<br>
**Protocol**: New versioned capability-gated `x-goworker` session-security operations; do not repurpose provider/model `x-goworker/session/modes`.<br>
**Testing**: Table-driven and integration tests, fake reviewer, storage recovery/concurrency tests, `go test -race` in affected Go modules, Android Gradle tests/build. Device/E2E testing requires user authorization.<br>
**Target Platform**: Existing daemon/runtime hosts and Android client; no new OS containment platform.<br>
**Project Type**: Reusable Go policy module + Go runtime/daemon and separate Android UI/client.<br>
**Performance Goals**: Deterministic policy remains pure and bounded; reviewer calls have explicit timeout, request/response size and concurrency limits. No new numeric latency target is established by the approved plan.<br>
**Constraints**: Preserve legacy APIs/config behavior where explicitly required; fail closed for the new path; no global-to-session implicit grant migration; session state independent from conversation rewind/compact; no unreviewed constitution change.<br>
**Scale/Scope**: Single-host session lifecycle across ACP/mobile/CLI clients, with run snapshots and session fencing; not a distributed policy service.

## Constitution Check

**Governance status: amendment approved and applied locally; contracts reviewed against the approved plan.** The user explicitly approved the Core Principle III change on 2026-11-30. The team lead updated local Constitution v2.0.0 (last amended 2026-11-30); the approved text and migration impact are recorded in [`constitution-amendment-proposal.md`](constitution-amendment-proposal.md). The constitution file is Git-ignored and untracked, so that local file is not distributed by an ordinary commit. Reviewers and downstream checkouts must use the versioned 009 record as the amendment authority until repository governance makes the constitutional revision portable.

T001/T003 artifacts (`spec.md` and the two contract files) have been reviewed against the user-approved plan. The accepted exception is narrow: Auto only, Policy-authorized independent reviewer, valid allow for an eligible unresolved request; unknown is not silently safe, hard deny/host constraints/force-human cannot be overridden, reviewer failure denies. Further implementation findings must be resolved before a security-sensitive change is committed.

Other design checks:

- **Module boundary**: Keep deterministic request/policy/decision types in `ai-sandbox`; no dependency from it on runtime, daemon, ACP, provider, or Android.
- **Security default**: New engine validation and hard-deny checks precede allow rules/reviewer. Legacy `off` bypass remains a compatibility behavior only and must not be mistaken for protection.
- **Compatibility**: Retain legacy `sandbox.Mode`, `Evaluate`/`Check`, bash `AllowRule`, old global configuration, and Android `never/mode/always` mapping; document and test migration boundaries rather than claiming all behavior is unchanged.
- **Persistence**: Security state is append-only per-session data, not mutable immutable metadata. Durable grant failure means no grant and no execution under that grant.
- **Privacy/observability**: Explicitly configured auditing must expose write failures; do not persist raw arguments/reviewer context by default. Resolve existing audit permissions/default compatibility before asserting a security guarantee.
- **Verification**: Acceptance matrix, cross-module race tests, reviewer fake tests, migration, session isolation, recovery, and Android compatibility are planned but not yet run.

## Project Structure and Change Areas

```text
specs/009-session-security-engine/
├── tasks.md                              # Existing task list; not modified in this work
├── research.md                           # T002
├── data-model.md                         # T004
├── plan.md                               # T004
├── quickstart.md                         # T004; verification status kept explicit
└── constitution-amendment-proposal.md    # T005 approved amendment record; constitutional source remains Git-ignored

ai-sandbox/                               # Independent deterministic core
├── engine_types.go                       # Proposed typed request, mode, trusted scope, snapshot, decision
├── engine.go                             # Proposed pure decision entry point and priority ordering
├── tool_policy.go, normalize.go,
│   policy.go                             # Capability mapping and conservative complete-command grant matching
├── audit.go, spec.go                     # Bounded session/run/tool audit fields and error semantics
└── *_test.go                             # Contract, mode matrix, compatibility, fuzz and audit tests

ai-runtime/                               # Runtime adapter and session storage
├── reviewer/                             # New reviewer adapter/parser/config bounds
├── middlewares/hitl.go                   # Route deterministic allow/deny/ask/review; no Auto HITL
├── agent/session.go, spec.go             # Session state, per-run snapshot, scoped grants
└── session/record.go, store.go           # Versioned append-only security records and recovery

daemon/                                   # Host control and protocol
├── internal/agentcontrol/                # Fenced session state operations
├── internal/plugins/agent/               # Grant persistence and explicit legacy import
├── internal/core/service/acp/             # Capability-gated routing and status notifications
├── internal/core/model/permission.go     # Permission option capabilities
├── xgoworker/protocol/                    # Typed versioned session-security messages
├── internal/core/acpworker/              # Injected session storage; no fake durable grant
└── mobile/PROTOCOL.md                     # Negotiation, examples, migration, downgrade behavior

/Users/tinguo/AndroidStudioProjects/goworkerclient/
├── client/.../agent/acp/                  # Typed API and capability negotiation
├── client/.../agent/GoworkerTools.kt      # Versioned trusted capability declarations
├── app/.../viewmodels/                    # Current-session state and control
└── app/.../ui/                            # Mode, data-outbound disclosure and exact grant scope
```

The concrete implementation is split into the existing task phases; do not merge unrelated storage/control surfaces into a second policy authority. Android work is in a separate repository and is explicitly outside this checkout's five-file documentation change.

## Execution Sequence and Gates

The authoritative task breakdown and dependencies remain in [`tasks.md`](tasks.md); this section summarizes the planned order without changing it.

### Phase 0 — Complete governance and contracts (T001–T005)

- Finish the feature spec and decision/session-control contracts (T001/T003; assigned elsewhere).
- Record research and data/storage/run-snapshot design (T002/T004).
- The Core Principle III amendment is approved and recorded (T005); verify the versioned record is accepted as portable authority because the constitutional source file is ignored by Git.
- The T001/T003 contracts have been reviewed against the approved plan; re-review any subsequent contract change before relying on it.
- Freeze mode/risk/capability matrix, legacy `off` cross-product, tool metadata trust adapter, reviewer failure behavior, and session-control fencing semantics.

### Phase 1 — Independent deterministic core (T006–T019)

Start with RED contract tests: request validation, immutable snapshot, hard-deny precedence, invalid mode, legacy compatibility including `off`, Manual/Accept edits risk/effects matrix, compound command grant scope, trusted file/network capabilities, force-human, and duplicate-approval regression. Then add typed engine request/snapshot/decision and pure policy. Preserve old shims with explicit tests. Fuzz shell compositions and untrusted metadata before considering the core contract stable.

### Phase 2 — Reviewer routing (T020–T028)

Write fake-reviewer and parser tests first. Define a narrow runtime boundary and separately configured provider/model; do not fall back to the executing model. Bound context, response size, timeout and concurrency. Implement strict verdict parsing and fail-closed behavior. Wire runtime so Auto's review/deny results return as tool results without a permission request; preserve Manual/Accept edits' human path. Capture policy at run admission. Add offline evaluation fixtures; real model use is opt-in and not a substitute for fake tests.

### Phase 3 — Session persistence (T029–T035)

Test dual-session isolation, append/recovery, invalid legacy data, archive read-only behavior, failed persistence, tail corruption, rewind/compact independence, concurrent updates and current-run snapshots before implementation. Extend the existing session JSONL record stream and locking boundary; do not alter immutable metadata. Migrate user Allow always writes from global config to current-session state. Do not offer durable choices where the host cannot persist them; update state only after a successful append.

### Phase 4 — Fenced controls and explicit migration (T036–T043)

Use existing session routing/control lease and `WithControl` fencing as the authorization boundary for mode/grant changes and imports. Preview old rules read-only; import only explicitly selected and validated rules into the controlled session; deduplicate and support revoke. Add versioned capability-gated protocol operations and notifications without changing provider/model mode semantics. Specify old-client downgrade behavior.

### Phase 5 — Android path (T044–T052)

In the Android repository, test capability negotiation, old backend fallback, session separation, exact import/revoke, and legacy permission semantics with fakes. Use typed APIs and host-verifiable capabilities. Show current session, effective mode, authorization scope, and reviewer data-outbound disclosure. Force-human tools must not show `Allow always`. Keep device-side workspace/network enforcement. Run Gradle checks; do not use a device/emulator absent user authorization.

### Phase 6 — CLI and end-to-end acceptance (T053–T061)

Expose session mode/grant inspection, change, revoke and selected legacy import via shared control-plane calls. Exercise fake ACP/Host across multiple sessions and failure/reconnect paths. Run race tests in each affected module, coverage analysis for new non-UI logic, fuzz targets, Android tests/build, and offline reviewer evaluation as applicable. Record every test result and every unavailable/opt-in check in the quickstart; no fake-reviewer result may be described as model security evidence.

## Risk Controls and Unresolved Contract Details

| Concern | Required resolution before implementation |
|---|---|
| `sandbox.mode=off` vs hard deny/new engine | Keep legacy bypass behavior on compatibility API; define exact new-engine precedence and test the complete legacy-mode × approval-mode matrix. |
| Unclassified tool/command | Never auto-allow by default. State precisely which mode routes to ask/review/deny and which inputs cannot be reviewed. |
| Accept edits scope | Specify canonical workspace path rules, sensitive paths, deletes, symlink/path traversal handling, network methods/targets, and low-risk shell allowlist in T003. |
| Trust boundary | Host creates trusted tool identity/scope; metadata and client claims alone do not grant authority. Execution adapter retains its own path/network/device checks. |
| Reviewer leakage/injection | Bound and minimize context, disclose outbound provider/model, delimit untrusted data, no tools, strict parser, privacy-aware audit and opt-in real-model evaluation. |
| Grant scope | No broad or ambiguous grants; command prefix alone is insufficient for compound shell; grant UI presents exact scope. |
| State concurrency | Atomic control-lease check + append; current run snapshot is fixed; later revision applies at next admission. |
| Audit behavior | Resolve secure file permissions and optional/default compatibility; configured write failure is explicit, never reported as success. |
| Constitution / portable authority | Amendment approval is recorded and local Constitution v2.0.0 is active; because that file is Git-ignored, distribute the versioned amendment record with this specification. Contracts were reviewed against the approved plan. |

## Verification Commands (planned, not run by this documentation task)

```bash
# Run in each affected Go module after implementation; do not infer a pass here.
go test -race ./...

# Focused packages during implementation.
go test ./...
go vet ./...

# Android repository, after Android tasks are implemented.
./gradlew test
./gradlew assembleDebug
```

The approved plan requires `go test -race ./...` for each affected Go module (`ai-sandbox`, `ai-runtime`, `ai-acp`, `ai-session`, `daemon` as applicable), fake-reviewer integration, session persistence/control concurrency and compatibility checks, and Android Gradle verification. This plan has not run those commands. Actual module boundaries and package patterns should be confirmed against the final changed set before execution; never treat a command listed here as a result.
