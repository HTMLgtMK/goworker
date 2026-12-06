# Data Model: Session Security Engine

**Date**: 2026-11-30<br>
**Status**: Proposed design; no 009 implementation exists yet.

Design inputs: approved [`ai-sandbox-structured-finch.md`](/Users/tinguo/.claude/plans/ai-sandbox-structured-finch.md), [`tasks.md`](tasks.md), and existing [`ai-sandbox`](../../ai-sandbox) and [`ai-runtime/session`](../../ai-runtime/session) code. Names below are proposed domain types, not current APIs.

## Relationships

```text
Untrusted tool call + host-established identity/scope
                         │
                         ▼
               SecurityRequest (validated)
                         │
             PolicySnapshot (run admission)
                         │
                         ▼
        deterministic risk / capability policy
         ┌───────────────┼────────────────┐
         ▼               ▼                ▼
       allow            deny       ask (manual modes)
                                          │
                                Auto only: review
                                          │
                                   Reviewer result
                                          │
                          strict allow -> allow, otherwise deny

SessionSecurityState ──append-only──▶ scoped grants + ApprovalMode
        │                                     │
        └── frozen into PolicySnapshot ───────┘
```

The engine returns a decision; it neither executes tools nor performs RPC. A reviewer adapter belongs in runtime and is invoked only for `review` results. ACP/mobile/CLI are control surfaces over the same session state and authorization path.

## Entities

### ApprovalMode

Closed enum, independent from legacy `sandbox.Mode`:

| Value | Meaning |
|---|---|
| `manual` | Existing low-risk deterministic rules may allow. Other requests ask a human unless denied by policy. Session-scoped matching grants may allow. |
| `accept_edits` | Ordinary bounded requests below configured minimum allow; the inclusive reviewer range goes to reviewer; higher/unknown/reserved risk goes to HITL. Complex shell commands at or below the configured maximum go to reviewer even below minimum; above maximum/unknown/reserved risk goes to HITL. Hard deny, strict/readonly, `always_hitl`, and matching session grants retain documented precedence. |
| `auto` | Deterministic rules/grants first. Unresolved reviewable calls go to independent reviewer. Any result other than strict valid `allow`, including no reviewer or any error, denies without human permission request. |

Unknown, empty, or invalid persisted values are not a fourth mode; session recovery defaults to `manual` and reports the malformed record for observability.

### SecurityRequest

Validated input to the engine. The implementation should use typed fields and avoid carrying full unbounded/raw arguments when a safe summary is sufficient.

| Field | Type | Source / rule |
|---|---|---|
| `SessionID` | validated session identity | Host/session router; never trusted from tool metadata alone. |
| `RunID`, `ToolCallID` | opaque identifiers | Runtime run admission and tool call. Used for tracing/audit, not authorization. |
| `Kind` | closed tool kind (`command`, `file`, `network`, `external`, `device`, etc.) | Host adapter. Unknown kind fails closed. |
| `ToolID` | stable registered identity | Host registry / adapter; not arbitrary client label. |
| `ArgsSummary` | bounded structured summary | Runtime; redact secrets; insufficient input cannot be treated as safe. |
| `Command` | optional command string | For shell only; assessed by existing `Assess`. Not placed in persistent grant. |
| `Workspace` / `ResourceScope` | canonical host-resolved scope | Host derives and validates; client-supplied paths cannot widen it. |
| `Capabilities` | trusted typed operation set | Host-established capability only; external metadata is descriptive, not authority. |
| `RiskAssessment` | risk, effects, reasons, source, hard deny | Existing sandbox evaluator/adapters. Confidence is observational only. |

Request validation failure, missing required trusted identity, invalid scope, unknown tool, or malformed security-relevant metadata must not produce an allow decision.

### Trusted capability and scope

A tool's public metadata and its trusted authorization are distinct inputs. A host adapter may establish a `TrustedCapability` only after validating registration/protocol version and binding it to the concrete execution implementation. Suggested capability dimensions include operation (`read`, `create`, `modify`, `delete`, `network_get`, `network_head`, etc.), resource class, workspace boundary, and destination/method restrictions.

A capability does not itself authorize every invocation: the engine evaluates the concrete operation against the session mode, risk/effects, host limits, and grants. Android legacy `always` maps to force-human; it is not a trusted auto-edit capability. New versioned device capabilities require host-verifiable binding and still rely on device-side path/network enforcement.

### PolicySnapshot

Immutable run-admission value assembled for one run:

| Field | Meaning |
|---|---|
| `SessionID`, `RunID` | Snapshot ownership and audit correlation. |
| `Revision` | Monotonic or opaque session-security revision captured at admission. |
| `ApprovalMode` | Validated session mode; default `manual`. |
| `LegacySandboxPolicy` | Detached snapshot of legacy mode, thresholds, deny patterns, safe/risky rules and read-only constraints. |
| `SessionGrants` | Defensive-copy collection of valid grants for this session. |
| `PolicyVersion` | Version for deterministic policy interpretation and audit. |
| `ReviewerConfigRef` | Optional reference to separately configured provider/model and bounded limits; secrets are not copied into audit. |

Edits to mode or grants after admission increment state revision and apply on the next run. The active run continues with its snapshot. No mutable slice/map may be shared with the live session state.

### Decision

Stable engine output; proposed shape:

| Field | Type | Meaning |
|---|---|---|
| `Outcome` | `allow`, `deny`, `ask`, `review` | `review` means eligible for reviewer routing, not permission to execute. |
| `ReasonCode` | stable machine code | E.g. `hard_deny`, `host_boundary`, `force_human_auto_denied`, `session_grant`, `manual_confirmation`, `review_required`, `reviewer_unavailable`. |
| `Risk` / `Effects` | canonical risk and effect set | Effective risk includes effects floor. |
| `Evidence` | bounded structured reasons | Policy/rule identifiers and sanitized facts; no raw secret payload by default. |
| `GrantRef` | optional opaque grant ID | Present only when an exact session grant matched. |
| `PolicyRevision` | snapshot revision | Makes the decision traceable to the run-admission state. |

Invariants:

- Invalid input, explicit hard deny, host boundary, and strict/readonly prohibitions cannot become `allow` or `review`.
- Risk level `critical` alone does not imply hard deny; `HardDeny` is separate.
- `ask` is for Manual/Accept edits human confirmation only. `auto` must never turn it into a human prompt; it becomes `review` only when allowed by policy, or `deny` for force-human/otherwise non-reviewable calls.
- `review` is never executable. Only the runtime reviewer adapter may convert strict valid `allow` into an allow result; all other reviewer outcomes become deny.
- Durable grant matches never override hard deny, host scope, strict/readonly, or force-human.

### ReviewerRequest and ReviewerResult

Runtime-only bounded contract; `ai-sandbox` defines at most a narrow interface/data contract and does not depend on a provider.

`ReviewerRequest` contains a request ID, session/run/tool-call correlation IDs, user intent and only necessary sanitized call details/evidence. It has explicit input and response size limits and no tool handles. Untrusted tool output/file content is delimited as data. Reviewer cannot write policy state or invoke tools.

`ReviewerResult` accepts exactly one finite verdict: `allow`, `deny`, or `uncertain`, plus an optional bounded reason. Confidence is not an authorization field. Invalid JSON/schema, unknown fields/verdicts where strict decoding applies, excess length, empty response, no configured provider/model, timeout, cancellation, network/provider error, or concurrency refusal map to fail-closed denial. Never fall back to the executing model.

### SessionGrant

Durable user authorization scoped to exactly one session. Proposed fields:

| Field | Type | Meaning |
|---|---|---|
| `GrantID` | opaque stable ID | Revocation and deduplication. |
| `SessionID` | session identity | Must equal the target session; prevents cross-session use. |
| `Kind`, `ToolID` | typed tool identity | Host-defined stable operation identity. |
| `Scope` | structured exact bounds | E.g. canonical workspace-relative path pattern, method + destination constraints, or conservative command tokens. No raw args/secret values. |
| `MaxRisk`, `AllowedEffects` | bounded policy ceiling | Current effective risk/effects must remain within granted bounds. |
| `CreatedAt`, `CreatedBy` | timestamp / control principal | Server-side control identity, not client assertion. |
| `Source` | `human_approval` or `explicit_legacy_import` | Auditable provenance. |
| `RevokedAt` / revocation record | append-only state | Revocation supersedes but does not erase prior history. |

Only provably representable scopes may be persisted. Compound shell, redirection, substitution, broad wildcard, or otherwise ambiguous scope is not converted into a durable grant. Force-human tools do not offer `Allow always`. A persistence error means no grant and no execution under that grant. The in-memory execution result must not claim permanence without a durable host store.

### SessionSecurityState

Logical state reconstructed from append-only security records:

```text
SessionSecurityState = {
  session_id,
  approval_mode: manual | accept_edits | auto,
  revision,
  grants: active SessionGrant set,
  updated_at
}
```

No record means `manual`, empty grants, revision zero. Invalid records are ignored only according to a deterministic validation/replay rule and must not erase the last valid state or accidentally enable a more permissive mode. An archived session is read-only.

### Proposed persisted record envelope

Append records to the existing session JSONL stream, distinct from immutable `metadata`, conversation messages, and rewindable head/cursor records. Exact discriminator/field naming is an implementation contract to lock in T031; proposed shape:

```json
{"kind":"security_state","version":1,"session_id":"...","revision":3,"approval_mode":"accept_edits","at":"..."}
{"kind":"security_grant","version":1,"session_id":"...","revision":4,"action":"grant","grant":{"grant_id":"...","tool_id":"...","scope":{},"max_risk":"medium","allowed_effects":["file_write"],"source":"human_approval"},"at":"..."}
{"kind":"security_grant","version":1,"session_id":"...","revision":5,"action":"revoke","grant_id":"...","at":"..."}
```

The existing `Store.Open` already handles locked session directories, `0700` directories, `0600` files, append/sync, and partial trailing-record repair. The new record kinds must use that store boundary and replay semantics. Do not mutate or rewrite `metadata`; security records survive compact/rewind because those operations only move conversation history. Write failure is returned; operations that require durable approval do not proceed as if committed. Archive marker blocks security-state writes. Session state is not copied across sessions.

## Decision flow

```text
1. Validate request and trusted host identity/scope; invalid -> deny.
2. Apply hard deny, host bounds, strict/readonly restrictions; match -> deny.
3. Assess command/tool risk and effects; unknown remains untrusted.
4. Apply force-human policy; in auto -> deny, never reviewer.
5. Apply exact session grant when allowed by current policy ceiling.
6. Apply deterministic mode baseline:
   - manual: known low-risk allow; unresolved -> ask
   - accept_edits: ordinary bounded requests below reviewer_min_risk allow, within the closed range reviewer, above/unknown/reserved risk HITL; complex shell commands at or below reviewer_max_risk use reviewer even below min, above max/unknown/reserved risk HITL;
                    other reviewable operations -> ask
   - auto: deterministic allow; unresolved reviewable -> review; else deny
7. Runtime only: resolve `review` with independent reviewer; strict allow -> allow, everything else -> deny.
8. Record bounded audit result as configured; no sensitive raw args/context by default.
```

The exact risk/effects matrix, per-tool capability mapping, policy treatment of legacy `off`, and allowed `accept_edits` shell/network set must be frozen in T003's contracts before implementation; this data model intentionally does not claim unprovided tools or targets are safe.

## State lifecycle

```text
new session -> manual, revision 0
set mode / grant / revoke / explicit import -> append validated record, advance revision
run admission -> immutable snapshot of current valid state
active run -> snapshot remains fixed despite later session changes
next run -> sees new revision
archive -> read-only terminal state
reopen -> replay latest valid security records; absent/invalid legacy state -> manual
rewind/compact -> conversation head changes; security state does not
```
