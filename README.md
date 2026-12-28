# nerv

> English | [中文版](./README.zh-CN.md)

**nerv** is **The Machine**'s autonomous nervous system and continuous perception control plane.

While [sofa](https://github.com/lonegunmanb/sofa) (autonomous software factory), [r42](https://github.com/lonegunmanb/r42) (evidence-driven research lab), and `nib` (distributed execution substrate) are **finite execution systems** that run a bounded job to completion and exit, **nerv** runs 24×7 over unbounded event streams with zero always-on heavy LLM overhead. Even if strategic planner `Cortex` sleeps for a month, `nerv` continuously observes external signals, converges out-of-order distributed facts via join-semilattices, guards state duration commitments, integrates weak clues over time, and triggers deterministic authorized reflexes—or wakes `Cortex`, `sofa`, `r42`, and [erya](https://github.com/lonegunmanb/erya) on demand.

> **Status**: Repository initialized with GitHub Spec Kit (SDD), Constitution `v1.2.1` ratified, and **Stage 1** (`001a`, `001b`, `002`–`009`, L0 `< 60s` Go Quality Gatekeeper, SPI/Protocol Contracts, Controlled Actor Runtime, Local SQLite/CAS Persistence, and Dual Go/TLA+ Formal Toolchain) blueprints are frozen and adversarially reviewed, ready for slice-by-slice implementation.

---

## Core Architecture

1. **`4 + 3` Terraform-Style Declarative Primitives (Built on `golden`)**
   - **4 External Provider Blocks** (`<block> "<provider>_<type>" "<name>"`):
     - `signal` (`Event<T>`) — continuous perception sources with echo filtering (`self_origin`) and automatic `> 4 KiB` Claim-Check offloading.
     - `judge` (`Result<T>`) — Speed 1 side-effect-free semantic judgment (pinned model snapshots, parallel independent `Noul`/`Choice`/`Score`, mandatory explicit `Answer` unpacking).
     - `task` (`Result<T>`) — Speed 2 single-hop, read-only context-gathering tasks (`<= 120s`), strictly offloaded to `nib`.
     - `reflex` (`Event<T>` receipt) — Speed 2 atomic external side effects with provider-typed schemas, declared idempotency classes (`idempotent` / `reconcilable` / `non_replayable`), and 3-level `require` pre-commit re-verification.
   - **3 Kernel State & Time Primitives** (`<block> "<name>"`):
     - `gate` (`State<T>`) — sharded join-semilattice materialized view (`on` → `merge` → `derived` → `gc`) mathematically immune to arbitrary network reordering and duplicate delivery.
     - `timeout` (`State<T>` + `.expired`) — persistent state-duration guard (`while` + `after` + optional `repeat_every`) that cancels immediately when `while` drops back to `false`.
     - `neuron` (`State<T>`) — dual-channel leaky integrator with `EvidenceKey` minimum-time-anchor exponential decay and action-only cooldowns (never muting perception writes to `erya`).

2. **Three-Speed Isolation & 100% Offline Deterministic Speed 0 Core**
   - **Speed 0 (`< 5ms`)**: Pure in-memory deterministic Actor reducers (`GateActor`, `TimeoutActor`, `ReflexActor`, `NeuronActor`) with zero network I/O, zero business write side effects, and zero `time.Now()` calls (enforced statically via `tools/hookspurity` `HP001`–`HP005`). Supports thousand-times-faster deterministic local replay via `ReplayHarness`.
   - **Speed 1 (`70ms–500ms`)**: Async, side-effect-free semantic classification and embeddings outside Actor locks.
   - **Speed 2 (`1s–minutes`)**: Isolated external writes and sandboxed tasks protected by the 6-tuple causal envelope `{ ResourceKey, EventID, OperationID, PlanRevision, SnapshotRevision, AuthzEpoch }`, same-turn atomic Outbox persistence, and remote atomic conditional writes (`expected_head_sha`, `If-Match`).

3. **Zero-`nib` Core Coupling & Strict Execution Offload to `nib`**
   - Core `nerv` (`cmd/nerv`, `internal/`, `pkg/`, `providers/`) has **zero compile-time dependency on `nib`** (enforced via `.golangci.yml` `depguard`) and decouples runtime integration through three pure-stdlib SPIs: `CollectorHost`, `ActionRunner`, and `BlobStore`.
   - **Strict Local Boundary**: `nerv` itself only runs deterministic Speed 0 transitions and lightweight pure network HTTP/gRPC I/O (including continuous HTTP/gRPC polling and bounded API calls). Any complex, sandboxed, or heavy/long-running execution (shell/subprocess/container, heavy SDKs/browsers, local ML, `<= 120s` sandboxed `task`) **must** be offloaded to `nib` via `adapters/nib/` (and fails closed when no `nib` adapter is mounted).

4. **Seven Compile-Time Static Gates (`[NERV001]`–`[NERV007]`)**
   - `[NERV001]` Pinned model snapshot versions (no `*-latest`).
   - `[NERV002]` Strict `Event<T>` / `State<T>` / `Result<T>` isolation with explicit `rising()` / `falling()` / `changed()`.
   - `[NERV003]` Mandatory `Answer` capsule unpacking (`prob_above`, `band_noul`, `match_answer`) with explicit `"uncertain"` handling.
   - `[NERV004]` Speed 0 purity (no `time.Now()`, randomness, or network I/O in `gate` or `locals`).
   - `[NERV005]` Single-hop read-only `task` (`<= 120s`).
   - `[NERV006]` Zero plaintext secrets (`SecretRef` only).
   - `[NERV007]` Join-semilattice-only `gate.merge` (`max_time`, `min_time`, `max`, `min`, `set_union`, `latest_by_revision` with deterministic `conflict` detection).

5. **Model-First Formal Verification & `< 60s` Go Quality Gatekeeper**
   - Core Actor protocols (`contracts/actors/*_spec.go`) are dual-compiled by `tools/specgen` into reflection-free Go (`*_actor.gen.go`) and TLA+ (`verification/tla/generated/*.tla`), verified by `tlc2.TLC` with LF-normalized SHA-256 `proofs.lock.json` caching (0s skip for verified models, enforced statically by `tools/formallock`).
   - Cross-platform Go gatekeeper (`go run ./scripts/check-go-quality.go`) enforces LF `gofmt`, `go vet`, `.golangci.yml` (`funlen <= 80`, `gocognit <= 30`, `tmgocheck`, pure-Go `no_cgo`, `no_nib_in_core`), `hookspurity`, `deadcode`, `formallock`, and `tools/slowtest` (`15s` per-test budget) within a `<= 60s` warm incremental budget.

---

## Seven-Step Delivery Roadmap

| Step | Scope | Key Milestone |
| :--- | :--- | :--- |
| **Step 1** | Offline deterministic kernel, `golden` compiler (`[NERV001]`–`[NERV007]`), `GateActor`/`TimeoutActor`/`ReflexActor`, `specgen` + TLA+, `ReplayHarness` | Feed 24 out-of-order JSONL permutations into `nerv replay` and assert exact convergence in milliseconds (zero network, zero `nib`) |
| **Step 2** | `LocalCollectorHost`, `LocalActionRunner`, `.nerv/watches/` auto-archiving, `nerv-provider-github` & `nerv-provider-sofa` | End-to-end `GitHub Issue → nerv --dev → sofa Run` with 2h SLA watchdog and crash-safe idempotency |
| **Step 3** | `nerv-provider-github` PR/Checks/Review rollup + CAS `github_merge_pr` (`expected_head_sha`) | Full unattended software factory 1.0 (`Issue → sofa PR → CI + Review + Label → Squash Merge`) |
| **Step 4** | Observability REST/WebSocket control plane + embedded Vue 3 WebUI (`internal/webui` `go:embed`, Stitch-designed, zero `nib`) | Live cockpit showing active/retired nerves, in-progress `gate`/`timeout`/`reflex` instances, conflicts, manual reviews & live events |
| **Step 5** | Speed 1 HTTP/gRPC API `judge` pool, `nerv-provider-typesafe`, `Constitution` egress gates, shadow evaluation (zero `nib`) | Automated wild-issue semantic triage, low-confidence safety braking & direct API routing |
| **Step 6** | `NeuronActor` weak-signal integration, `Active`/`Dormant`/`Resolved` lifecycle, blind-spot reservoir sampling, `erya`/`r42` integration (zero `nib`) | 24×7 news/signal monitoring driving `erya` belief updates and cooldown-throttled `r42` research |
| **Step 7** | Isolated `adapters/nib/` (`NibCollectorHost`, `NibActionRunner`, `nerv-provider-nib`, `dedicated:nerv` taints, `<= 120s` sandboxed `task`, local ML `judge`) | Zero-core-change cutover to distributed `nib` worker pools, unlocking sandboxed `task` & `nib_run_task` |

---

## Project Documentation & SDD Workflow

- **Architecture Blueprint**: [docs/architecture/nerv-v2.3.md](./docs/architecture/nerv-v2.3.md)
- **Project Constitution**: [.specify/memory/constitution.md](./.specify/memory/constitution.md) (`v1.2.1`)
- **Workspace Engineering Rules**: [AGENTS.md](./AGENTS.md)
- **Stage 1 Slice Blueprints (`001a`–`009`)**: [docs/stage1/README.md](./docs/stage1/README.md)

Development strictly follows Spec-Driven Development (**GitHub Spec Kit**: `/speckit-specify` → `/speckit-plan` → `/speckit-tasks` → `/speckit-implement`), micro-slicing (`SWU <= 12`), and Red-First adversarial TDD.

## License

MIT — see [LICENSE](./LICENSE).
