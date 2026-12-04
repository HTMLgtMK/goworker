# Research: Session Security Engine

**Date**: 2026-11-30<br>
**Inputs**: approved design `/Users/tinguo/.claude/plans/ai-sandbox-structured-finch.md`; [`tasks.md`](tasks.md); [001 plan](../001-command-decision-engine/plan.md); [005 plan](../005-unified-tool-risk-policy/plan.md); current local `.specify/memory/constitution.md` v2.0.0 (ratified 2026-11-30; see [`constitution-amendment-proposal.md`](constitution-amendment-proposal.md)).

This is a design-stage comparison. No implementation or acceptance tests for 009 have run; recommendations below are not evidence that the proposed behavior exists.

## 1. Reuse the `ai-sandbox` risk engine; do not confuse it with the new approval mode

`ai-sandbox` is already a standalone Go module with `Assess`, `RiskAssessment`, `Effects`, `Policy.Decide`, `AllowRuleForCommand`, and compatibility entry points `Evaluate`/`Check`. `Assess` uses deny patterns, injection heuristics, a safe-command classifier, structured write-command patterns, read-only checks, and risky patterns. Unclassified input gets `RiskUnclassified`; effects impose a risk floor. `RiskAssessment.HardDeny` separates explicit deny rules from a high risk level.

This is a useful deterministic foundation, not the entire policy. `Policy.Decide` resolves legacy `sandbox.Mode` (`normal`, `auto`, `strict`, `readonly`, `off`); legacy auto is fixed at benign/low and has no configurable `auto_max_risk`. Session `ApprovalMode` is separate: `manual`, `accept_edits`, and `auto` describe how a user wants approval handled, while `sandbox.Mode` remains a legacy execution constraint. `accept_edits` uses `reviewer_min_risk` / `reviewer_max_risk` in the run policy snapshot; the removed `auto_max_risk` field is rejected at config load.

The current `Policy.Decide` and `Evaluate` also preserve a compatibility-sensitive legacy `off` bypass: `Evaluate` returns allow before `Assess`, and `Decide` returns allow before testing `HardDeny`. The new engine must not silently inherit that bypass as a claim of safety. Preserve legacy API behavior behind its existing compatibility path; define and test the new engine's hard-deny and host-boundary ordering independently. The meaning and interaction of legacy `off` with `strict`/`readonly` must be explicit in the cross-product contract.

`AllowRuleForCommand` and policy matching currently derive tokens from the first shell segment and apply token-prefix matching. The 001/005 plans establish bash rules as a separate domain from external `ToolAllowRule`; 009 should retain those types while making uncertain compound commands ineligible for durable authorization. A matching prefix is not proof that every segment, redirection, substitution, or effect is covered.

## 2. Metadata is currently normalized, not an authority boundary

`NormalizeToolMetadata` converts tool metadata into `ToolPolicyMetadata`, defaults missing/invalid risk to `unclassified`, and recognizes `requires_permission`, `allow_always_key`, and `permission_policy=always_hitl` (`ForceHITL`). 005's contract keeps this metadata out of provider tool schemas and uses bridge/adapters for legacy system-tool declarations.

That normalization is valuable but does not establish who is entitled to assert a capability or scope. The 009 design therefore separates untrusted descriptive metadata from host-created trusted identity, capability, and resource scope. Client metadata alone must not authorize workspace writes, network access, or persistent rules. Missing metadata on an external/unknown tool must fail closed in the new policy path; legacy internal tools may retain pass-through only when explicitly adapted as trusted and safe. The actual path, network, and device boundaries remain responsibilities of the executing host/tool.

## 3. Reviewer is a new policy route, not a replacement for deterministic rules

Existing policy and 005 intentionally make Auto a risk-threshold policy: over-threshold calls go to HITL, and absence of a responder rejects. `ai-runtime/middlewares/hitl.go` is where sandbox evaluation, external-tool metadata, audit, and permission handling currently meet; `ApprovalManager` in `ai-runtime/agent/approval.go` is process-local and rejects timeout/cancellation. No independent reviewer contract or Auto-without-HITL path is established by those baselines.

009 proposes a narrow `Reviewer` interface outside `ai-sandbox`'s runtime/provider dependencies. Deterministic policy runs first. Only an unresolved request in session `auto` can be sent to a separately configured provider/model with no tools. A strictly parsed `allow` may resolve that request; `deny`, `uncertain`, malformed/oversized response, missing configuration, timeout, network error, or cancellation all reject as a tool result without emitting `session/request_permission`. `HardDeny`, host boundaries, strict/readonly denial, and explicit force-human policy never reach the reviewer. Reviewer output cannot edit policy, mint durable grants, or override a deny. Its confidence value, if any, is never authorization evidence.

The reviewer is a probabilistic decision aid and is not a process sandbox. It cannot guarantee detection of all harmful intent, prompt injection, exfiltration, or tool implementation bugs. Inputs sent to a separately selected provider are an outbound privacy and cost boundary; configuration and UI must disclose the destination and bounded context. Real-model evaluation must remain opt-in and report false allows, false denials, latency, and cost; fake-reviewer tests prove routing and failure behavior only.

## 4. Session security state belongs beside conversation records, not in immutable metadata

`ai-runtime/session.Store` already writes a JSONL record stream under a session directory restricted to `0700`, with files restricted to `0600`, a directory lock on supported Unix platforms, append/sync behavior, and recovery for a partial trailing record. Metadata is written once; `DeclareWorkspace` demonstrates a last-record-wins append-only state pattern. `MarkArchived` is terminal, and archive views are read-only.

The proposed implementation adds versioned security-state and scoped-rule records to this existing append-only journal rather than mutating metadata or attaching policy to rewindable conversation history. Replay takes the latest valid record; absent or invalid legacy state means `manual`. Security state remains independent of compact/rewind. An archived session cannot be changed. A failed persistence operation cannot return success or allow the current operation under a purported durable grant. In-memory-only hosts must not advertise a durable `always` option.

Approval mode and rules are captured at run admission. A mid-run toggle updates the persisted session state for the next run, not the active run's immutable policy snapshot. Human approval for the current call may update the current session's subsequent-call rule view only after successful persistence and exact scope validation.

## 5. Global allow rules need deliberate migration, not implicit inheritance

005 stores bash `allow_rules` and external `tool_allow_rules` in global sandbox configuration. That is useful for existing hosts but violates the new per-session isolation contract if silently copied into every session. The proposal leaves the legacy configuration untouched and inactive for new sessions. A user can inspect a read-only legacy-rule preview, select individual candidates, review command/tool identity, parameter scope, risk and effects, then explicitly import into the currently controlled session. Reject invalid, broad, or unprovable shell scopes; de-duplicate repeated imports; support revocation. Do not import administrator hard-deny rules as user grants.

This preserves old configuration data and makes privilege expansion explicit. Import must be fenced to the target session's current controller, and it must not change another session or the source global config.

## 6. Existing audit and compatibility constraints

`ai-sandbox.AuditLogger` appends JSONL and calls `Sync`, but `OpenAudit` currently creates the directory/file with `0755`/`0644`, `Record(nil, ...)` is a no-op, and 005 describes audit as optional. 001's plan also documents an older command-engine audit default/behavior. These facts are not sufficient for the 009 proposed privacy/security guarantee. T011 must define secure permissions, bounded structured fields, omission of raw arguments/reviewer context by default, and an explicit error path when configured audit persistence fails. The implementation must preserve compatibility where required, while docs state whether auditing is enabled and what failure does.

The current permission registry is process-local, while persistent session security state is a separate proposed concern. Existing `x-goworker/session/modes` describes provider/model selection; 009 must use a new capability-gated protocol extension rather than repurposing it. Legacy Android `never/mode/always` remains conservative: `always` continues to mean force-human, is not offered `Allow always`, and is denied in Auto rather than silently reinterpreted as trusted automatic editing.

The repository pages were checked from their public README content on 2026-11-30. This is a high-level design comparison, not a code audit or security endorsement.

| Reference | Relevant approach | Why not directly reuse |
|---|---|---|
| [opencode-permission-reviewer](https://github.com/warc0s/opencode-permission-reviewer) | Unofficial TypeScript/Bun OpenCode plugin reviews requests that remain `ask`; documented flow includes tool-restricted model review, deterministic constraints, JSONL audit, and unresolved escalation/deny options. README reports Apache-2.0 licensing and CI checks, but the fetched page did not establish current CI results. | OpenCode- and TypeScript/Bun-specific integration; not a Go package or session-security engine. Adopting it would add a second host-specific policy path and has not been evaluated beyond its public README. |
| [allowlister](https://github.com/nickderobertis/allowlister) | Rust CLI gate for shell and non-shell tool calls; README describes Bash-AST fragment roles, argument/tool-parameter rules, deny/ask/allow/defer outcomes, and harness adapters. README reports MIT licensing and hermetic unit/integration/E2E tests in CI, but the fetched page did not establish current CI results. | Rust command-gate architecture and host adapters differ from this Go module's existing `Assess`/`Policy` and session-scoped persistence requirements. Do not import or port code without a separate parser/security/compatibility review. |

These projects support the general pattern of separating deterministic policy from a constrained reviewer and of applying structural rules to commands. They do not change the chosen implementation: reuse the existing `ai-sandbox` Go engine, add no external dependency, and implement the narrowly-scoped session and reviewer contracts in the repository's own module boundaries. The public README facts above should not be treated as evidence that either project is safe for direct integration.

## Decisions

| Question | Decision | Reason |
|---|---|---|
| Replace `sandbox.Mode`? | No. Add session `ApprovalMode` independently. | Preserve existing host policy and make migration explicit. |
| Reuse existing risk assessment? | Yes, as the deterministic command/risk/effects layer. | Reuse a tested standalone module; add unified request and tool policy semantics around it. |
| Let reviewer replace deterministic policy? | No. Reviewer is only a final bounded route for unresolved Auto requests. | Hard boundaries and explicit denials must remain deterministic. |
| Treat missing/unknown metadata as benign? | No. New policy path fails closed or routes by mode; never silently allows. | Metadata is not proof of authority or safety. |
| Keep legacy `off` behavior? | Yes, for legacy APIs only; document/test the new-engine boundary separately. | Avoid an unannounced compatibility break without importing bypass into the new contract. |
| Move legacy allow rules automatically? | No. Preview and explicit per-rule import into one controlled session. | Avoid silently propagating global privileges. |
| Claim OS/process isolation? | No. | This design centralizes decisions; it does not contain a process. |

## Rejected alternatives

- **Reuse `sandbox.Mode` for approval preference**: mixes execution constraints with user interaction preference; existing `auto` already has threshold/HITL semantics.
- **Let reviewer handle hard-deny or force-human requests**: violates deterministic high-priority constraints and falsely substitutes model judgment for a required human.
- **Fall back to the main agent/model if reviewer is unavailable**: couples reviewer and executor, may grant tool-capable context, and changes no-configuration into a hidden allow path.
- **Automatically copy global allow rules to each session**: defeats session isolation and turns an upgrade into implicit privilege expansion.
- **Call this an OS sandbox**: no operating-system process, filesystem, network, or device isolation is introduced.
