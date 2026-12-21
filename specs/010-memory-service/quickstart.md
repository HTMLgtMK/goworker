# Quickstart: Validate MemoryService

These checks are for **after the corresponding implementation PRs land**. This spec does not start a daemon, run a model, migrate existing user data, or build an AAR. Use synthetic content and a dedicated profile, not your regular config or provider credentials.

## Build and test from the repo root

```bash
GW_TEST=$(mktemp -d /tmp/gwm.XXXXXX)
PROFILE="$GW_TEST/profile-a"
mkdir -m 700 "$PROFILE"
cp daemon/config.yaml.example "$PROFILE/config.yaml"
cmake -B "$GW_TEST/build" && cmake --build "$GW_TEST/build"
GW_BIN="$GW_TEST/build/bin/goworker"

for mod in ai-memory ai-runtime daemon; do
  (cd "$mod" && go test -race ./...) || break
done
```

Release gate: run the plugin-tag matrix from `.github/workflows/ci.yml` and build the Linux/Darwin amd64/arm64 matrix from `.github/workflows/release.yml` with the candidate driver actually linked and no target CGO toolchain required. **PR1 Android probe (T002):** use `GOWORKER_MOBILE_GO_TAGS='goworker_no_dispatcher,memory_sqlite_smoke' bash daemon/mobile/build-aar.sh` with the planned test-only probe. Confirm `go list -deps` for the same tagged `./mobile` target includes the driver, and call the bound probe from an authorized Android test harness to open, write, roll back and reopen in app-private storage. A base AAR build is not evidence that the driver compiles or runs. **PR5:** repeat service-mode smoke with the probe tag off through the normal mobile host. If prerequisites or authorization are unavailable, report the checks as unrun and leave the gate open.

## PR1 validation record (2026-12-19)

- `go test -race ./ai-memory/... -count=1` and `go vet ./ai-memory/...` pass. Coverage: `ai-memory` 86.6%, `ai-memory/retriever` 95.2%, `ai-memory/store/sqlite` 81.9%.
- `go test -race ./daemon/internal/app ./daemon/internal/app/config -count=1` passes. SQLite test binaries cross-compile with CGO disabled for Darwin arm64, Linux arm64, and Android arm64.
- Owner-bound import, cancellation/rollback/retry, stale staging, manual CRUD/CAS/archive/forget, scoped retrieval, and profile-lock tests use isolated temporary stores and pass.
- The actual driver-linked AAR runtime probe was completed under T002 on an Android 11 device using app-private storage; T017 did not rebuild the AAR. At that implementation stage, the service remained staged and legacy was the only live backend.

## Rollout and recovery guard

`memory.backend: service` is the default after completion of T040–T044. Keep automatic processing and the local HTTP listener disabled unless they are explicitly authorized for an isolated profile after reviewing the recorded validation evidence. The checked-in example uses service in manual-only mode.

Each service database belongs to exactly one profile owner. Never copy `service.sqlite` between profiles, remove its manifest, or change the owner to bypass a mismatch. For backup/restore, stop all writers and restore the database and its matching profile manifest together from the same point-in-time backup. Missing or mismatched ownership must fail closed. Once the service cutover marker is active, do not switch back to legacy; restore a verified pre-cutover whole-profile backup only through the documented operator procedure.

Manual-only means `backend: service` with `automatic: false`: manual reads/writes remain available, but extraction/consolidation triggers and checkpoints must not call a provider. If that invariant, privacy, recovery, or quality gate fails, stop the profile and keep the service data intact; do not flip the selector to legacy. Enabling automation or HTTP still requires recorded T040–T044 evidence, an explicitly authorized isolated profile, and a clean-stop/recovery path.

## Isolated-profile smoke after all PR5 gates

Run these commands only after T040–T044 pass. Use a throwaway profile; never modify your normal config. Keep automatic processing disabled for the first manual smoke:

```yaml
memory:
    enabled: true
    backend: service
    service:
        automatic: false
        http:
            enabled: false
```

```bash
GOWORKER_CONFIG_DIR="$PROFILE" "$GW_BIN" --tui
```

- Run `/memory add spec-kit-local-sample`, then `/memory list`. Stop cleanly and rerun the same command above: the original ID is present. A trusted local connection to the same profile lists it too. Repeat with `profile-b` copied from the *example* but pointing `memory.dir` to A’s memory directory: it must report the owner mismatch, not expose or edit A’s data. Starting a second process against the same live profile/store must be refused for memory.
- To exercise local HTTP, enable `memory.service.http.enabled` in the scratch profile and point `token_file` at `$PROFILE/memory.token` (write the expanded absolute path in YAML). Generate a scratch credential and header file before restart; don't put the token on the command line:

  ```bash
  umask 077
  openssl rand -hex 32 > "$PROFILE/memory.token"
  { printf 'Authorization: Bearer '; tr -d '\n' < "$PROFILE/memory.token"; printf '\n'; } > "$PROFILE/memory.auth"
  ```

  With the isolated host running again (use the same `PROFILE` in another shell):

  ```bash
  curl -i --unix-socket "$PROFILE/memory.sock" http://localhost/api/v1/memory/items
  curl --fail-with-body --unix-socket "$PROFILE/memory.sock" -H "@$PROFILE/memory.auth" \
    http://localhost/api/v1/memory/items
  ```

  Expect `401` followed by a list containing the CLI item. Fetch detail, use the ETag to edit (see the [API reference](../../docs/memory-service-api.md)); repeat with the old ETag and expect `412`. Confirm the CLI sees the change. Forget using the current revision; item and revision reads must stop returning its body. Verify archive instead preserves history on a separate item.

## Fault-injection and quality gates

| Scenario | Repro fixture and expected result |
| --- | --- |
| Real evidence and admission (SC-001/002/003) | Real temporary session JSONL: ten sub-threshold runs; sync and async ACP through trusted and unknown transports against the same session; on → off → on with pending work; publish `msg` without `head`; compress twice, rewind and drop dirty hint before restart. Use a fake provider with call counts and captured payloads. No per-run calls, untrusted/disabled-period evidence, summaries, clones, or orphans; eligible pending work resumes, one final acknowledgement per original. |
| Consolidation (SC-004) | Fixed fixtures for duplicate, explicit typed correction, task close and ambiguous conflict. Assert both outbound payloads exclude synthetic secrets in trusted text, unsupported fields and retrieved free-form memory. Fake output with stale revision, conflicting identities, unknown candidate/evidence aliases and oversized or invalid response; verify bounded jobs, deterministic dispositions, safe audit and unchanged protected rows. |
| Forget and lifecycle (SC-005/006) | Race an in-flight merge against PATCH + DELETE and restart. Cover alternate key, a compacted alias of the same original and an inseparable candidate whose output omits one input ref. Assert no managed body/revision/candidate resurrection and disjoint work can replan. Separately pause an admitted HTTP mutation during App shutdown: new requests are rejected and that handler commits fully or cancels before both stores close, including after the HTTP grace timeout. |
| Migration (SC-001/006) | Seed real-format Fact and open/closed Task fixtures in isolated legacy config. Compare IDs/status/metadata before and after; fail import and marker write in turn, verify pre/post restart routing and read/write pairing. After opt-in, attempt to enable legacy and verify safe refusal; stop automation and exercise manual operations. |

Do not mark a phase implemented from these steps alone: record actual CI/race/coverage/protocol results and check every applicable goal in [spec.md](spec.md).
