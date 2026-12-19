---
description: "MemoryService implementation tasks"
---

# Tasks: MemoryService

**Input**: `/specs/010-memory-service/` — [spec](spec.md), [plan](plan.md), [research](research.md), [data model](data-model.md), [contracts](contracts/), [quickstart](quickstart.md).

**Tests**: RED before implementation, GREEN with targeted table/contract/integration fixtures, then race and coverage. Fake provider only by default. Task paths are repo-relative; new files are proposed paths. `[P]` indicates separate work after the dependencies listed for that phase, not a worktree requirement.

## Phase 1: Setup

- [X] T001 Review current memory/search, build tags and release baselines; record chosen compatible driver version candidate and dependency footprint in `specs/010-memory-service/research.md` using `ai-memory/go.mod`, `go.work`, `.github/workflows/ci.yml`, and `.github/workflows/release.yml`.
- [X] T002 Add temporary SQLite open/write/rollback/reopen probes in `ai-memory/store/sqlite/driver_test.go`, `daemon/cmd/goworker/memory_sqlite_smoke.go`, and `daemon/mobile/memory_sqlite_smoke.go`; verify the driver-linked CLI and four-ABI AAR, dependency closure, and Android runtime. The isolated pinned `gomobile` and `gobind` built the actual AAR with CGO off; `go list -deps` included `modernc.org/sqlite`; the `goworkerclient` instrumentation test passed on Redmi Note 8 Pro (Android 11) using app-private storage. T003 then pinned the verified driver and module sums.
- [X] T003 Pin `modernc.org/sqlite@v1.64.0` in `ai-memory/go.mod` and `ai-memory/go.sum`; probes remain build-tagged and absent from default CLI/AAR closures. Default and tagged module builds/tests, race tests, Android arm64 CGO-off build, and independent module checks pass; Go floor remains 1.26.1 and `ai-core` has no driver dependency (T002).

## Phase 2: Foundational (PR1 prerequisites)

- [X] T004 [P] Add RED tests for identity persistence, wrong-owner/corrupt/missing manifest, same-directory alias/process admission, and private file modes in `daemon/internal/app/memory_profile_test.go` and `ai-memory/store/sqlite/open_test.go` (FR-001/002, SC-001). Compile-time RED is confirmed on the not-yet-implemented `openMemoryProfile` and `sqlite.Open` paths.
- [X] T005 [P] Add RED tests for schema version, transactional rollback, idempotent CAS and owner-composite constraints in `ai-memory/store/sqlite/transaction_test.go` (FR-009, SC-003/004). Compile-time RED confirms the missing SQLite store/open/transaction implementation.
- [X] T006 [P] Add RED default/validation/config precedence tests in `ai-runtime/config/memory_service_test.go` and `daemon/internal/app/config/memory_service_test.go` (FR-005/011/013). Compile-time RED confirms the missing service fields/defaults on both runtime and host configuration paths.
- [X] T007 Define typed domain models, scopes, actors, errors and narrow use-case/Store ports in `ai-memory/{model,ports,service}.go`; reserve unsupported scope kinds; make app capabilities explicit and do not expose raw change application. `go test -race ./ai-memory`, `go vet ./ai-memory`, and package tests pass (90% coverage) (FR-001/002/003/008).
- [X] T008 Implement profile metadata, cutover manifest parsing and lifetime profile/data-dir locks in `daemon/internal/app/memory_profile.go` and `ai-memory/store/sqlite/open.go`; enforce owner binding on open/query/targets and leave legacy selected by default. Owner/profile, lock symlink/alias/contention, manifest and SQLite owner-binding tests pass under `-race`; `go vet ./daemon/internal/app` and Android arm64 app test-binary cross-build pass (T004, T007).
- [X] T009 Implement SQLite schema and shared write transactions in `ai-memory/store/sqlite/{schema,transaction}.go`; bounded busy/cancel, owner keys, revisions, job/candidate/conflict tables, forget fences and metadata-only audit; make T005 GREEN. `go test -race ./ai-memory/...`, `go vet ./ai-memory/...`, and Android arm64 SQLite cross-build pass; SQLite package coverage is 78.6%, with the 80% gate still tracked at T017 (T007).
- [X] T010 Add the backend selector and validated defaults (automatic/HTTP off, explicit model config, limits) in `ai-runtime/config/{spec,config}.go` and `daemon/internal/app/config/config.go`; service remains opt-in. Config tests enforce explicit provider/model, legacy defaults, bounded quotas, and a private regular HTTP token file with minimum-length/diversity checks; ai-runtime and app race suites and vet pass (T006).
- [X] T011 Add RED cases then implement dry-run owner-bound import (interruption, retry, stale staging, unknown Fact classification, open/closed Task projection) in `ai-memory/store/sqlite/{import,import_test}.go` with real-format fixtures in `ai-memory/store/sqlite/testdata/`; do not publish backend routing (T008–T009; FR-012/SC-006).

## Phase 3: US1 — Manual memory within a local profile (P1, MVP)

**Independent test**: Manual operation suite uses one isolated service and two profile identities, no scheduler/provider. Verify restart/reconnect, query filtering, explicit history, CRUD, protection, archive vs. forget, metadata-only audit and stale revision. Test access/handler consistency again after integration in Phases 5–6.

- [X] T012 [P] [US1] Add RED service tests for scoped CRUD, canonical key uniqueness, category validation, lock, unauthorized scope/actor precedence and timestamps in `ai-memory/service_test.go` (FR-001–004/009/014).
- [X] T013 [P] [US1] Add RED projection and ranking tests for `global/session`, known-key override, relevance, expiry, archived-task opt-in and no cross-owner query in `ai-memory/retriever/retriever_test.go` (FR-003/004, SC-001/004).
- [X] T014 [P] [US1] Add RED manual revision/archive/forget and purged-revision tests against real SQLite in `ai-memory/store/sqlite/mutation_test.go` (FR-004/009/010, SC-005).
- [X] T015 [US1] Implement authorized use cases and policy in `ai-memory/{service,policy}.go`; stable keys/value validation, manual operations and transactional CAS, archive/forget and metadata-only audit in `ai-memory/store/sqlite/mutation.go` (T012, T014).
- [X] T016 [US1] Implement one bounded keyword/filter/ranking implementation in `ai-memory/retriever/retriever.go`; connect active and explicit-history query variants via `ai-memory/service.go`; make T013 GREEN without changing prompt assembly.
- [X] T017 [US1] Verify the PR1 gate: targeted race and coverage, owner/lock and driver matrix, isolated manual smoke and import tests in `ai-memory/store/sqlite/` and `daemon/internal/app/`; record results in the PR or `specs/010-memory-service/quickstart.md`. Legacy remains the sole live backend.

## Phase 4: US2 — Recoverable background evidence and consolidation (P2)

**Independent test**: Run two-phase model pipeline with a fake provider and real temporary session JSONL, no HTTP. Check dropped hints, published-message boundaries, compaction/rebranch, cancellation/restart, valid empty extraction, quotas, corrections and ambiguity. PR2 ends at candidates; PR3 adds formal apply only in isolated tests/fixtures.

### PR2: Real evidence before scheduler/extraction

- [X] T018 [P] [US2] Add RED raw journal fixtures and reader tests for partial publish/compact, repeated compact IDs, `CloneOf` ancestry, lower-seq reactivation, unavailable source, delete vs close and new incarnation in `ai-runtime/session/evidence_test.go` (FR-006, SC-003).
- [X] T019 [P] [US2] Add RED recovery/limits tests for lost hint, empty batch, partial DB completion, dirty generation, bounded retries/idle/quotas, cancellation and no repeat model call on committed candidate in `ai-memory/scheduler/scheduler_test.go` and `ai-memory/store/sqlite/extraction_test.go` (FR-005/006/013/014).
- [X] T020 [P] [US2] Add RED extractor tests in `ai-memory/extractor/extractor_test.go` that inspect serialized provider input: allowlisted typed fields only; synthetic secrets in trusted free text, partial matches, unverified roles, injected memory and tool payload never leave the host. Verify invalid result fields/aliases are rejected and no provider call occurs if nothing can be projected (FR-006/007).
- [X] T021 [US2] Implement trusted persisted owner/incarnation/source and admission-eligibility metadata plus bounded read-only EvidenceReader and short source fence in `ai-runtime/session/{evidence,record,repository}.go`, testing published original refs via T018. Exclude legacy and paused-period records without retroactive labelling. Do not change compression, rewind semantics or raw request construction.
- [X] T022 [US2] Add RED parity tests in `daemon/internal/core/service/acp/memory_admission_test.go` and `ai-runtime/agent/memory_evidence_test.go`: trusted vs unknown connections for both `session/prompt` and async `x-goworker/run/start`, same session across grants, reconnect/queue, command permissions, and enabled → paused → re-enabled evidence. Then bind memory-specific grants in `daemon/internal/app/service.go` and `daemon/mobile/host.go` and run the same admission policy in `daemon/internal/core/service/acp/{handler,xgw}.go` and `daemon/internal/plugins/agent/runcontrol.go`. Carry the immutable grant to `ai-runtime/agent/{spec,session}.go` for recall and persisted original evidence; notifier nonblocking and no provider-write authorization reuse (T021, FR-002/005–007/013).
- [ ] T023 [US2] Implement the single-worker scheduler, startup/periodic repair and budget/trigger admission in `ai-memory/scheduler/scheduler.go`; implement T1 conditional reservation/final empty ack and job recovery in `ai-memory/store/sqlite/extraction.go` (T019, T021).
- [X] T024 [US2] Implement the shared host-defined typed outbound allowlist in `ai-memory/internal/projection/projection.go` and use it in `ai-memory/extractor/extractor.go` for a single bounded structured extract call; no raw text, no eligible projection means no call, and no direct Store writes (T020, T021).
- [ ] T025 [US2] Verify PR2 with real log recovery and fake provider end-to-end in `daemon/internal/plugins/agent/memory_background_test.go`; retain candidate-only isolated operation and do not wake background service on default legacy or on shutdown (T022–T024, SC-002/003).

### PR3: Consolidation and shared recall

- [ ] T026 [P] [US2] Add RED consolidation cases for bounded inputs, stable-key violations and nontrusted authority, duplicate/typed correction/supersede, task state and ambiguous conflict in `ai-memory/consolidation/consolidation_test.go`; capture actual provider payload and prove free-form legacy/managed memory and candidate bodies cannot be sent even when retrieved (FR-003/007–009, SC-004).
- [ ] T027 [P] [US2] Add RED transactional tests for candidate dispositions, stale CAS, branch invalidation, write replay and lost T2 results in `ai-memory/store/sqlite/consolidation_test.go` (FR-008–010/014, SC-003–005).
- [ ] T028 [P] [US2] Add RED foreground compatibility tests for active/history policy, source projections, and unchanged prompt render and call counts in `ai-runtime/agent/memory_adapter_test.go` and `daemon/internal/plugins/agent/memory_tools_test.go` (FR-002/004/005/012).
- [ ] T029 [US2] Implement fixed-candidate retrieval and bounded proposal parsing in `ai-memory/consolidation/consolidation.go`, using the shared outbound allowlist from T024. Enforce deterministic policy/authority and complete dispositions in `ai-memory/{policy,service}.go`. Retain complete input lineage separately from model-cited refs; apply T2 via `ai-memory/store/sqlite/consolidation.go` and replan CAS; no model tool loop (T024, T026–T027).
- [ ] T030 [US2] Implement the shared Retriever adapters in `ai-runtime/agent/{spec,memory_adapter}.go` and `daemon/internal/plugins/agent/tools.go`, preserving separate active/history intent, no front-end refactor (T016, T028). Verify PR3 in isolated tests; the production backend selector stays legacy.

## Phase 5: US4 — Upgrade and single-write routing (P2, PR4 part A)

**Independent test**: Use synthetic but real-format legacy data with a manually switched host; no model or HTTP needed for this test. Try crash before/after the marker, independent CLI EOF and plugin Stop, compatibility for explicit commands, cross-process admission and refusal to revert.

- [ ] T031 [P] [US4] Add RED switch/restart/rollback, same-file ownership, command parity and post-cutover legacy refusal tests in `daemon/internal/app/memory_cutover_test.go` and `daemon/internal/plugins/agent/memory_compat_test.go` (FR-001/012/013, SC-001/006).
- [ ] T032 [P] [US4] Add RED lifecycle coverage for `/compact`, `/new`, `/task checkpoint`, `/rewind`, stdin EOF, in-flight work and failure during init/stop in `ai-runtime/agent/memory_checkpoint_test.go`, `daemon/internal/plugins/agent/memory_lifecycle_test.go`, and `daemon/internal/cli/stdin/memory_stop_test.go` (FR-005/012/013).
- [ ] T033 [US4] Implement marker/routing on locked staged import and initial evidence eligibility in `daemon/internal/app/{memory_profile,plugins}.go` and `daemon/internal/plugins/agent/memory_service.go`; preserve app root/plugin subassembly and bind the shared typed management capability, disabled by default (T008/T011/T031).
- [ ] T034 [US4] Route legacy explicit memory/task commands, active recall and tools to the service in selected mode in `daemon/internal/plugins/agent/{memory_cmd,tools,plugin}.go` and `ai-runtime/agent/memory_adapter.go`; keep `USER.md` separate and preserve old SDK entrypoints for legacy mode (T030–T033).
- [ ] T035 [US4] Update `ai-runtime/agent/{session,checkpoint}.go`, `daemon/internal/plugins/agent/{plugin,commands}.go`, and `daemon/internal/cli/stdin/stdin.go` to stop old model calls in service mode, queue only explicit eligible jobs, preserve `/rewind`, cancel/wait worker before both stores close, and roll back init failures. Verify T032 with `-race`. Real-profile cutover remains gated on Phase 6.

## Phase 6: US3 — Manage, resolve and forget (P3, PR4 part B)

**Independent test**: httptest on an owner-bound service and synthetic conflict/job fixtures, no live model. Validate authorize/read/edit, stale revision, conflict disposition, fallback prevention after a forget, budget-controlled retries, protected admin transport and consistent command reads.

- [ ] T036 [P] [US3] Add RED HTTP contract tests for disabled listener, authorization, no browser Origins, request/body/rate/page caps, CRUD, errors, ETags, typed session scopes, cross-entry visibility, jobs/statistics and redacted diagnostics in `ai-memory/server/server_test.go` and `daemon/internal/app/memory_service_test.go` (FR-002/004/011/014).
- [ ] T037 [P] [US3] Add RED conflict resolution and in-flight forget tests in `ai-memory/management_test.go` and `ai-memory/store/sqlite/forget_test.go`: stale target; original EvidenceRef reused via alternate key, alias and compacted view; mixed candidate whose cited refs omit a revoked original in the input; stale dispatch/commit; restart, disjoint-work preservation and explicit re-remember without un-revoking lineage (FR-008–011, SC-004/005).
- [ ] T038 [US3] Implement conflict/expected-revision use cases, job query/manual bounded trigger and retry, status and usage in `ai-memory/management.go`; implement transactional content purge, owner-scoped revoked-original lookup, generation dispatch/commit fence and explicit reauthorization in `ai-memory/store/sqlite/{mutation,consolidation}.go` and `ai-memory/service.go`. Make T037 GREEN without granting model delete rights (T029).
- [ ] T039 [US3] Add a RED regression to `daemon/internal/app/memory_service_test.go` with a handler blocked in an authenticated write while shutdown begins, including grace-timeout cancellation. Implement HTTP management handlers in `ai-memory/server/{server,memory_handler,conflict_handler,job_handler}.go` and wire the borrowing listener in `daemon/internal/app/{application,service}.go`: stop ingress and background admissions, join admitted HTTP handlers, then allow plugin shutdown. Hard-fail bad auth config; no listener in default/mobile/worker compositions (T033, T036, T038).
- [ ] T040 [US3] Verify PR4 gate in `daemon/internal/app/memory_service_test.go` and `daemon/internal/plugins/agent/memory_compat_test.go`: authenticate and edit over HTTP, read via CLI/recall, resolve/retry, forget + replay, and shut down concurrently with an admitted HTTP mutation. Assert no new admission during drain, one atomic commit or cancellation with no partial write, and no service/worker use of resources after close. Verify single writer and startup rollback before allowing isolated-profile opt-in.

## Final Phase: Validation and rollout (PR5)

- [ ] T041 [P] Update operator examples, migration/restore limits and rollout instructions in `daemon/config.yaml.example`, `README.md`, and `specs/010-memory-service/quickstart.md` (FR-011–014).
- [ ] T042 [P] Exercise multi-session owner isolation, concurrent background/HTTP and crash/forget recovery plus privacy checks using `daemon/internal/app/memory_e2e_test.go` and the fixture matrix in `specs/010-memory-service/quickstart.md` (SC-001–006).
- [ ] T043 Verify module race/coverage target, plugin-tag builds, driver-linked Darwin/Linux cross-builds, gomobile AAR and rollback-smoke from `.github/workflows/{ci,release}.yml`, `daemon/mobile/build-aar.sh`, and `specs/010-memory-service/quickstart.md`. This time exercise the SQLite path through actual service-mode mobile host startup with the probe tag off; document unavailable checks as open gates, not passes.
- [ ] T044 Compare extraction/recall outcomes and token/call counts to legacy with synthetic quality fixtures in `ai-memory/consolidation/quality_test.go`; exercise manual-only rollback posture and document the authorized opt-in/stop conditions in `specs/010-memory-service/quickstart.md`. Do not enable automation by default.

## Dependencies & Execution Order

- Setup → Foundation → US1 (T017 = PR1 gate). US2 evidence waits on the PR1 gate, then T025 = PR2, T030 = PR3. US4 routing uses the PR3 adapters; US3 backend red tests can start before US4 finishes, but publishing the HTTP listener/cutover waits for the typed service and T040. PR5 starts after T040.
- Per-phase order: RED fixtures → domain/ports → transaction/service → transport/assembly → gate. The HTTP and migration code can be individually integration-tested against isolated profiles. Do not publish US4 routing before US3 can supervise conflicts and forget.
- Parallel examples: US1 T012/T013/T014 work on separate service/search/store tests; US2 T018/T019/T020 review ledger/queue/provider fixtures independently; US4 T031/T032 independently verify migration versus shutdown; US3 T036/T037 split transport boundary from data transaction tests. Missing implementation may fail RED; never treat a `-run` match of zero tests as passing.

## Implementation Strategy

MVP is the isolated owner-bound manual service and validated import (PR1, US1); it proves value without exposing an incomplete cutover in production. Add real source recovery before model consolidation. Opt into a scratch profile only after read/write routing and management controls are verified together. Keep automation disabled unless compatibility, privacy, recovery and quality gates pass.
