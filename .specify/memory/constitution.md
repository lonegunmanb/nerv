# nerv Constitution

## Core Principles

### I. Nervous System Boundary (Non-Negotiable)
`nerv` MUST remain strictly the autonomous nervous system and continuous perception control plane of The Machine, built exclusively around the `4 + 3` primitive model (`signal`, `judge`, `task`, `reflex` + `neuron`, `gate`, `timeout`).
- `nerv` MUST NOT take over cross-project capital/budget allocation or strategic priority arbitration (owned by `Cortex` and `Forecast`).
- `nerv` MUST NOT conflate text-interpretation probability (`judge` / System One semantic classification) with real-world outcome probability forecasting (owned by `Forecast`).
- `nerv` MUST NOT evolve into a multi-step looping revision or complex DAG workflow engine (owned by `sofa` and `r42`); `task` primitives MUST remain single-hop, read-only, and hard-bounded to `<= 120s`.
- **Strict Execution Offload to `nib` (Non-Negotiable)**: `nerv` MUST strictly restrict its own in-process execution to deterministic Speed 0 state transitions (`< 5ms`) and lightweight pure network HTTP/gRPC API I/O (including continuous lightweight HTTP/gRPC polling or streaming collectors and bounded single-request API reflexes). Any workload requiring complex execution capabilities or heavy/long-running computation (sandboxing, shell/subprocess/container execution, heavy third-party SDKs/headless browsers, local ML inference, repository/workspace inspection, `<= 120s` sandboxed `task` execution, or long-running jobs) MUST be offloaded to `nib` (or to `sofa`/`r42` via API). `nerv` MUST NEVER grow a local shell runner, local container/sandbox manager, or heavy/long-running job executor.

### II. Three-Speed Isolation & Deterministic Speed 0 Core (Non-Negotiable)
Execution MUST be partitioned by operational nature across Speed 0 (deterministic state kernel), Speed 1 (side-effect-free async semantic judgment), and Speed 2 (isolated tasks and external write reflexes).
- Speed 0 state reducers (`GateActor`, `TimeoutActor`, `ReflexActor`, `NeuronActor`) MUST be pure deterministic in-memory transitions: external network I/O, business write side effects, random number generation, and `time.Now()` calls are strictly prohibited.
- Speed 0 MUST rely solely on event envelope timestamps and scheduler-injected logical ticks `(SeqNo, LogicalNow)` without assuming cross-collector `ObservedAt` monotonicity, guaranteeing deterministic replay via `ReplayHarness`.
- Deterministic rules (e.g., Maintainer commands, CI/review convergence, SLA timeouts, revocation) MUST execute 100% offline with zero dependency on external LLM or model services.

### III. Zero-`nib` Core Coupling via Three SPIs
The core `nerv` module (`go.mod`, `internal/spi/`, `internal/runtime/local/`, `internal/lang/`, `internal/actor/`, `internal/replay/`) MUST have zero compile-time import dependency on `nib`.
- All runtime collection, action execution, and large-payload (`> 4 KiB`) Claim-Check offloading MUST depend exclusively on the three minimal standard-library SPIs: `CollectorHost`, `ActionRunner`, and `BlobStore`.
- `nerv server --dev` MUST preserve single-binary, zero-external-dependency local startup using `LocalCollectorHost` (continuous lightweight HTTP/gRPC polling and streaming only), `LocalActionRunner` (lightweight pure network API reflexes with bounded per-request timeouts, strictly forbidding host shell, subprocess, or container execution), SQLite state/cursor/Outbox persistence, and `LocalCASBlobStore`.
- **Fail-Closed Without `nib`**: When running in local zero-`nib` mode (Steps 1–6), any `.nerv.hcl` configuration requiring sandboxed `task` execution, `nib_run_task`, heavy/sandboxed collectors, or complex/compute-bound execution (such as local GPU/ONNX `judge`) MUST fail closed at `nerv validate`/`plan`/runtime with an explicit diagnostic requiring the `nib` adapter—never silently degraded into local host execution.
- Any `nib` distributed execution integration MUST be isolated in a separate adapter module (`adapters/nib/`) mounted last in Step 7.

### IV. Lattice Convergence & Static Compiler Gates (`[NERV001]`–`[NERV007]`)
State convergence under arbitrary network reordering and duplicate delivery MUST be guaranteed mathematically by construction and enforced at compile time (`nerv validate` / `nerv plan`).
- `gate.merge` MUST only allow join-semilattice operators (`max_time`, `min_time`, `max`, `min`, `set_union`) and per-object `latest_by_revision(rev, val)`; identical `rev` with differing payload digests MUST deterministically transition to a blocking `conflict` state.
- Every `.nerv.hcl` configuration MUST pass all seven static gates:
  - `[NERV001]`: No floating model aliases (e.g., `*-latest`) in `provider` or `judge`.
  - `[NERV002]`: Strict `Event<T>` / `State<T>` / `Result<T>` isolation; no cross-`signal` direct expressions; `State<T>` MUST pass through `rising()`, `falling()`, or `changed()` before binding to `on`.
  - `[NERV003]`: `Answer` capsules MUST be explicitly unpacked via `prob_above`, `band_noul`, or `match_answer` with explicit `"uncertain"` handling.
  - `[NERV004]`: Speed 0 purity—no `time.Now()`, randomness, or network functions in `gate` or `locals`.
  - `[NERV005]`: `task` MUST be read-only and hard-capped at `<= 120s`.
  - `[NERV006]`: Zero plaintext secrets/tokens—all credentials MUST use `SecretRef`.
  - `[NERV007]`: `gate.merge` slots MUST use approved semilattice functions or `latest_by_revision`.

### V. Idempotent Side Effects, Causal Re-Verification & Safe Lifecycle
External actions MUST be safe under crash recovery, concurrent state changes, and rule revocation.
- All cross-speed async requests MUST propagate the 6-tuple causal envelope `{ ResourceKey, EventID, OperationID, PlanRevision, SnapshotRevision, AuthzEpoch }`.
- Event identity and time semantics MUST stay strictly separated: `EventID` (message idempotency), `RootEventIDs` (audit lineage), `EvidenceKey` (evidence folding); `OccurredAt` (authoritative business time), `ObservedAt` (collector observation time), `IngestedAt` (audit-only, forbidden in Speed 0 logic).
- State transitions and outbound action Outbox records MUST be persisted atomically within the same Actor turn (with durable reminder pre-registration) without distributed cross-Actor transactions.
- Before committing any `reflex`, the runtime MUST execute 3-level `require` re-verification: (1) active authorization (`AuthzEpoch`), (2) live `condition` evaluation, and (3) `unchanged` dependency digest matching. Upon revocation, zero new external actions may be initiated, while 100% of in-flight receipts MUST still be absorbed and reconciled.
- High-risk `reconcilable` writes MUST perform remote atomic conditional writes (e.g., `expected_head_sha`, `If-Match`) and safely abort on `409 Conflict` / `412 Precondition Failed`; `non_replayable` actions MUST halt in `Unknown` on loss rather than blindly replaying.
- Self-origin echo filtering MUST verify both trusted sender identity and registered `OperationID` (never relying solely on spoofable body comments).

### VI. Test-First & Formal Verification Discipline (Non-Negotiable)
All feature work MUST follow Spec-Driven Development (`specify` → `plan` → `tasks` → `implement`) decomposed into single-purpose micro-slices (`SWU <= 12` per `slice-sizing`) combined with strict Red-First TDD and the 5-probe mechanical adversarial testing matrix (`adversarial-testing`).
- Behavioral tests MUST be written first, verified to fail for the intended reason, and preserved without weakening assertions during implementation.
- Core Actor state machines (`GateActor`, `TimeoutActor`, `ReflexActor`, `NeuronActor`) MUST be dual-generated (`specgen`) into Go + TLA+ specifications and verified with TLC model checking against their safety and liveness invariants (e.g., convergence under reordering, zero ghost timeout firing, revocation safety, `Unknown` non-replay).
- Formal TLC verification MUST use LF-normalized SHA-256 fingerprint caching (`verification/tla/generated/proofs.lock.json`) so verified, unchanged models skip TLC in 0s; `--force` MUST NEVER be passed by default, and `tools/formallock` MUST statically verify that every positive `//go:build formal` test checks `proofs.lock.json` before invoking TLC.
- Out-of-order convergence features MUST include exhaustive permutation tests (e.g., 24 permutations for 4-event flows) executed via `ReplayHarness`.

### VII. Engineering Hygiene, Pure-Go Discipline & Fast Gatekeeper (`<= 60s`)
Codebase maintainability, zero-CGo portability, and fast deterministic verification MUST be preserved as first-class invariants.
- Pure domain state machines (`internal/actor/**/domain`) and compiler/type-checker logic MUST remain decoupled from transport, storage, and process I/O (enforced statically via `tools/hookspurity`).
- All production and test Go code MUST remain pure Go with zero CGo (`import "C"` denied via `.golangci.yml` `depguard`) and MUST NOT re-implement capabilities already provided by `github.com/lonegunmanb/golden`.
- Go code MUST comply with `.golangci.yml` quality thresholds (`funlen <= 80`, `gocognit <= 30`, `tmgocheck`, `no_nib_in_core`) and pass the single cross-platform Go gatekeeper (`go run ./scripts/check-go-quality.go`).
- The Go gatekeeper MUST maintain a warm incremental wall-clock budget of **`<= 60s`** via shared `CGO_ENABLED=0` build cache, changed-package + reverse-dependency scoping (`scripts/qualityscope`), concurrent analyzer/test overlap, single-test duration enforcement (`tools/slowtest`, `15s` default budget), and `proofs.lock.json` TLA+ caching.
- Unit and contract tests SHOULD default to lightweight in-process doubles (`FakeActionRunner`, `ReplayHarness`, `MemHarness`, `httptest.ResponseRecorder`, local SQLite, `versitygw` S3 when S3 semantics are tested) and spin up heavy infrastructure only on demand for true end-to-end seam tests.

## Technical Stack & Module Boundaries

- **Language & Compiler**: Go (`github.com/lonegunmanb/nerv`) using `golden` for HCL `4 + 3` block registration, type checking, and `OverrideFunctions` (`rising`/`falling`/`changed`).
- **Local Runtime (Steps 1–6)**: Single-binary `nerv --dev` backed by SQLite (state, cursors, Outbox) and `LocalCASBlobStore` (`.nerv/blobs/sha256/`).
- **Canonical Module Layout**:
  - `cmd/nerv/` — Sole user-facing CLI and daemon binary (`validate`, `plan`, `replay`, `watch add/list`, `server --dev`). No other binaries are permitted under `cmd/`.
  - `tools/` — Internal developer tooling (`tools/specgen`, `tools/hookspurity`, `tools/slowtest`, `tools/formallock`, `tools/tla/tla2tools.jar`), never shipped under `cmd/`.
  - `scripts/` — Cross-platform Go gatekeeper (`scripts/check-go-quality.go`, `scripts/qualityscope/`, `scripts/verify-tla.go`, `scripts/slow-test-allowlist.txt`).
  - `internal/spi/` — `CollectorHost`, `ActionRunner`, `BlobStore` (pure Go stdlib types, zero `nib` imports).
  - `internal/runtime/local/` — Step 1–3 local runtime implementation.
  - `internal/lang/` — `golden`-based parser, `Event/State/Result` type checker, and `[NERV001]`–`[NERV007]` static diagnostics.
  - `internal/actor/{gate,timeout,reflex,neuron}/` — `specgen` dual-generated deterministic state reducers.
  - `internal/replay/` — `ReplayHarness` deterministic `(SeqNo, LogicalNow)` JSONL replay engine.
  - `pkg/plugin/` — Third-party `nerv-provider-*` plugin SDK and `nerv-plugin-conformance` suite.
  - `internal/server/` & `web/` → `internal/webui/` (Step 4) — Observability REST/WebSocket control plane and `go:embed` Vue 3 cockpit showing active/retired nerves and in-flight `gate`/`timeout`/`reflex` state.
  - `providers/{github,sofa}/` (Steps 2–3), `providers/{typesafe,r42,erya}/` (Steps 5–6), and `providers/nib/` (Step 7).
  - `adapters/nib/` (Step 7) — Isolated `nib/client` adapter implementing `NibCollectorHost` and `NibActionRunner`.
- **Seven-Step Delivery Alignment**: Steps 1–3 deliver the zero-`nib`, zero-LLM unattended software factory (`ReplayHarness` kernel → `GitHub → nerv → sofa` → `sofa PR → CI & Review → CAS Merge`); Step 4 adds the embedded WebUI cockpit & REST/WS observability control plane; Steps 5–6 layer Speed 1 HTTP/gRPC API `judge` and `neuron`/`erya`/`r42` while remaining 100% zero-`nib`; Step 7 mounts `adapters/nib/` last to unlock sandboxed `task`, `nib_run_task`, and local ML/GPU execution without breaking core contracts.

## Development Workflow & Quality Gates

1. **Spec-Driven Lifecycle**: Every feature or milestone step MUST start with `/speckit-specify` (referencing [docs/architecture/nerv-v2.3.md](../../docs/architecture/nerv-v2.3.md)), proceed through `/speckit-plan` (including a Constitution Check) and `/speckit-tasks`, and only then execute `/speckit-implement`.
2. **Pre-Merge Verification Gates (`go run ./scripts/check-go-quality.go`, `<= 60s` warm incremental budget)**:
   - LF-normalized `gofmt`, `go vet`, `.golangci.yml` (`funlen <= 80`, `gocognit <= 30`, `no_cgo`, `no_nib_in_core`, `tmgocheck`), `tools/hookspurity`, `deadcode`, and `tools/formallock`.
   - Unit, contract, and `ReplayHarness` permutation tests pass with `tools/slowtest` single-test duration enforcement (`15s` default budget; full `-race` in CI / `--full` mode).
   - Core Actor state machine changes pass `specgen` drift check and on-demand TLC verification (`scripts/verify-tla.go`), skipping unchanged models in 0s via `verification/tla/generated/proofs.lock.json`.
3. **Google Stitch UI Design Gate**: Zero `web/` frontend implementation (Step 4+) may start until the UI screens and design system are designed and approved by the user with Google Stitch, and the REST/WS API surface is frozen first.
4. **Architecture Reference**: All specifications and implementation plans MUST stay aligned with [docs/architecture/nerv-v2.3.md](../../docs/architecture/nerv-v2.3.md); any intentional deviation MUST be documented and ratified via a Constitution or Architecture update first.

## Governance

- This Constitution supersedes ad-hoc engineering practices and informal shortcuts across the `nerv` repository.
- Every `/speckit-plan` and Pull Request review MUST explicitly verify compliance with Core Principles I–VII; any temporary exception MUST be justified in writing with a concrete removal milestone.
- **Amendment Procedure**: Changes to this Constitution MUST be proposed via `/speckit-constitution`, documented with a Sync Impact Report, and reviewed for consistency across active specs, plans, and templates.
- **Versioning Policy**: Semantic versioning (`MAJOR.MINOR.PATCH`) applies to this document: `MAJOR` for backward-incompatible principle removals or redefinitions, `MINOR` for new principles or materially expanded mandatory guidance, and `PATCH` for clarifications and non-semantic refinements.

**Version**: 1.3.0 | **Ratified**: 2026-12-28 | **Last Amended**: 2026-12-29
