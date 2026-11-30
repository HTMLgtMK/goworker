# Constitution Amendment Record: Auto Reviewer Authorization

**Status**: Approved and locally ratified; the updated constitution is active in this checkout.<br>
**Approval**: Explicit user approval, communicated 2026-11-30.<br>
**Constitution**: `.specify/memory/constitution.md` v2.0.0, ratified 2026-07-13, last amended 2026-11-30.<br>
**Scope**: Core Principle III and the affected old-regression migration rule in Principle IV. The constitution file was updated by the team lead; this record does not edit the constitution.

**Distribution caveat**: `.specify/memory/constitution.md` is ignored by Git and is not tracked. The amendment is locally active but will not be included by an ordinary commit. This versioned 009 specification records the approved authority change and migration gate so it can be reviewed and distributed with the feature; do not infer that the ignored constitution itself has shipped to other checkouts.

## Why an amendment is required

Constitution III currently requires:

- Unknown commands enter HITL and may not be silently allowed.
- `deny > hitl > allow`, with strict/readonly overriding all allow rules.
- Model output is evidence only; authorization is decided by Policy.
- HITL timeout rejects.

The approved 009 design introduces a distinct Auto path: eligible unresolved calls may be reviewed by an independent model, and a strict valid `allow` verdict can authorize execution without human interaction. This cannot honestly be described as merely preserving the current “model output only as evidence” rule, nor can Auto's required no-HITL behavior be implemented under an unconditional Unknown→HITL rule. The decision therefore needs a narrow, explicit policy exception and updated migration tests, not an undocumented interpretation.

## Adopted amendment

The user approved the amendment on 2026-11-30. The team lead applied the following actual wording to Core Principle III in the local constitution. This is the authoritative text now in `.specify/memory/constitution.md`; it is quoted here so the feature specification preserves the amendment even though the constitution file is Git-ignored.

> - Unknown ≠ Safe：无法分类的操作禁止静默放行；人工审批模式默认进入 HITL。
> - deny > hitl > allow：决策严格度降序；strict/readonly 模式覆盖一切 allow rule；强制人工策略不可由自动审查替代。
> - Auto 模式不请求人工审批。仅当 Policy 明确允许自动审查时，才可由独立 reviewer 的有效 allow 作为 Policy 放行的依据；deny、无法判断、无效响应、超时或错误一律拒绝，且不可覆盖 hard deny、宿主约束或强制人工策略。
> - confidence 永不可单独作为裁决依据；最终授权只由 Policy 决定。
> - HITL 决策永不静默超时放行：超时默认拒绝。

Principle IV was also amended to clarify that old regression assertions may change only for approved contract changes, and that the new specification must record migration and add regression tests. The adopted wording is: “重构迁移期：保持旧回归测试通过；已批准的契约变更可修改受影响的断言，必须在新规格中记录原因、迁移方案并增加新回归测试。”

The adopted text is narrower/shorter than the proposed draft above. Operational details such as request validation, host-derived capability/scope, strict/readonly priority, force-human routing, reviewer failure cases, and legacy `sandbox.mode=off` must therefore be fully specified in this feature's contracts and tests; do not claim they are all literal constitution clauses.

## Compatibility and migration impact

The behavior change must be reflected explicitly in specs/tests before implementation:

- 001's existing Unknown→HITL contract remains for its legacy/manual path. Do not rewrite its historical claim or silently change `Evaluate`/`Check` compatibility semantics.
- 005 currently describes Auto as threshold-based and above-threshold requests as HITL, with no responder rejecting. For the new session-security engine only, eligible unresolved requests instead go to independent review; no reviewer or any non-allow reviewer result rejects with a tool result and emits no HITL. Keep 005's legacy API/config contract unless a separate change is approved.
- Add matrix tests for all three approval modes, each relevant legacy sandbox mode (especially `off`), hard deny, strict/readonly, force-human, missing/invalid trusted metadata, reviewer allow/deny/uncertain/error/timeout/cancel, and persisted session grants.
- Update any regression test that previously asserted every Auto over-threshold case requests HITL only when it specifically tests the 005 legacy path. New-engine tests must assert zero human permission requests in Auto.
- Legacy Android `never/mode/always` retains its existing conservative mapping; `always` stays force-human and is not made Auto-eligible by this amendment.
- No global `allow_rules` or `tool_allow_rules` auto-migration is permitted. Explicit per-rule import into one authorized session is a separate user action.

## Version and ratification record

The approved revision is Constitution **v2.0.0**, effective 2026-11-30. This is a MAJOR behavior change under the governance rule: a Policy-authorized independent reviewer can provide an Auto allow verdict, where v1.0.0 treated model output as evidence only. The local constitution records `Version: 2.0.0`, `Last Amended: 2026-11-30`, and a revision note. Its prior `Ratified` date remains 2026-07-13; the amendment date is not a new initial-ratification date.

## Approval record

- Decision: **Approved**
- Approver: **User (explicit approval communicated to the team lead)**
- Approval / effective date: **2026-11-30**
- Constitution version after ratification: **2.0.0**
- Actual constitution modification: **Applied locally by the team lead; this agent did not edit the constitution**
- Git distribution: **Not tracked; `.specify/` is ignored, so ordinary commits will not distribute the amended constitution**
- Migration contract: **Record the old 001/005 behavior boundaries and changed assertions in the versioned 009 specification; add replacement regression tests before implementation**

The amendment approval satisfies the constitution-approval part of T005. The implementation gate still requires the decision and session-control contracts to be finalized/reviewed. Do not treat the local ignored file alone as portable authority: reviewers and downstream checkouts must receive the approved v2.0.0 amendment through versioned specification/repository governance.
