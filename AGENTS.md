# AGENTS.md — `nerv` Workspace Rules

This repository implements **`nerv`** (`github.com/lonegunmanb/nerv`) — The Machine's autonomous nervous system and continuous perception control plane. All human and AI contributors MUST follow `.specify/memory/constitution.md` and the operational rules below.

## 1. Sources of Truth

1. **Engineering Governance**: `.specify/memory/constitution.md` (binding principles and quality gates).
2. **System Architecture & Seven-Step Roadmap**: `docs/architecture/nerv-v2.3.md` (`4 + 3` primitives, Three-Speed isolation, zero-`nib` three-SPI core, `[NERV001]`–`[NERV007]` static compiler gates, and the seven-step delivery roadmap with Step 4 embedded WebUI cockpit and Step 7 `nib` adapter).
3. **Active Feature Contracts**: `specs/<###-feature>/` (`spec.md`, `plan.md`, `research.md`, `data-model.md`, `contracts/`, `tasks.md`).

## 2. Pre-Task Investigation & Anti-Monolith Sizing (NON-NEGOTIABLE)

- **Investigate Before Deciding**: Inspect upstream libraries (`github.com/lonegunmanb/golden`, `hashicorp/hcl/v2`, `modernc.org/sqlite`, `spf13/cobra`, `dapr/go-sdk`) via `go doc` or `golang-gopls` before scoping a spec or writing code so existing capabilities are leveraged directly rather than re-invented.
- **NEVER Re-Implement `golden` Capabilities**: Use `golden`'s native block registration, `gohcl` decoding, `variable`/`locals`, `for_each`/`depends_on`/`precondition`/`dynamic` (via `golden.MetaAttributeNames` / `golden.MetaNestedBlockNames`), and DAG traversal directly.
- **Reject Oversized Slices (`slice-sizing` `SWU <= 12`)**: Refuse monolithic specs, plans, or tasks that bundle two Actors, mix TLA+ model changes with broad CLI/Server wiring, or exceed `SWU = 12`. Split any `SWU > 12` scope before running `/speckit-specify`.

## 3. Directory & Packaging Rules (NON-NEGOTIABLE)

- **`cmd/` Contains ONLY `cmd/nerv`**: `cmd/nerv` is the sole user-facing shippable binary (`validate`, `plan`, `replay`, `watch`, `server --dev`).
- **Internal Tooling Lives Under `tools/`**: Developer-only tools (`tools/specgen`, `tools/hookspurity`, `tools/slowtest`, `tools/formallock`, `tools/tla/tla2tools.jar`) MUST live under `tools/` and never ship under `cmd/`.
- **Zero `nib` Coupling in Core & Strict Execution Offload to `nib`**: `cmd/`, `internal/`, `pkg/`, and `providers/` MUST NEVER import `nib` (enforced statically via `.golangci.yml` `depguard`); `nib` adapters live exclusively under `adapters/nib/` (Step 7, mounted last). Conversely, `nerv` itself MUST strictly restrict local execution to deterministic Speed 0 transitions and lightweight pure network HTTP/gRPC I/O (including continuous HTTP/gRPC polling and bounded API calls)—any complex, sandboxed, or heavy/long-running execution (shell/subprocess/container/heavy SDK/browser/local ML/`<= 120s` sandboxed `task`) MUST be offloaded to `nib` (and fail closed when no `nib` adapter is mounted, never executed locally inside `nerv`).

## 4. Spec-Driven Development (GitHub Spec Kit)

- **No Spec, No Code**: Never write or modify production Go code without an active feature specification and plan under `specs/<###-feature>/`.
- **Workspace Skills** (`.agents/skills/`):
  - `speckit-constitution`, `speckit-specify`, `speckit-clarify`, `speckit-plan`, `speckit-tasks`, `speckit-analyze`, `speckit-implement`, `speckit-converge`
  - `slice-sizing` — SWU quantitative effort estimation (`SWU <= 12`)
  - `adversarial-testing` — Red-First TDD & 5-probe mechanical bug-escape matrix
  - `golang-gopls`, `golang-refactoring`, `golang-safety`, `golang-cli`, `golang-spf13-cobra`

## 5. Fast Go Quality Gatekeeper (`<= 60s` Target) & TLA+ Proof Cache

- **Single Cross-Platform Go Gatekeeper (`go run ./scripts/check-go-quality.go`)**:
  - Must complete within **`<= 60s`** in warm incremental runs (default mode) by combining:
    1. **Shared `CGO_ENABLED=0` Go build cache** (`qualityscope.PureGoEnv`) across `gofmt`, `go vet`, `golangci-lint`, `hookspurity`, `deadcode`, `formallock`, and `go test`.
    2. **Incremental changed-package + reverse-dependency scoping** (`scripts/qualityscope`) for fast local/PR feedback (`--full` forces full-repo run).
    3. **Concurrent overlap**: run whole-program analyzers (`deadcode`, `hookspurity`, `formallock`) in parallel with `go test` instead of serially.
    4. **Single-test duration budget (`tools/slowtest` + `scripts/slow-test-allowlist.txt`)**: parse `go test -json`, report top-5 slowest tests, and fail closed if any non-allowlisted test exceeds the per-test budget (`15s` default).
    5. **On-demand TLA+ cache (`scripts/verify-tla.go` + `verification/tla/generated/proofs.lock.json`)**:
       - Compute LF-normalized SHA-256 over generated `.tla` + `.cfg` + TLC toolchain fingerprint.
       - **Skip TLC in 0s** whenever a model's fingerprint matches `proofs.lock.json`.
       - **NEVER pass `--force` or `NERV_FORCE_TLA=1` by default**; only invoke TLC when formal specs/codegen/tlcrunner changed or `proofs.lock.json` is absent.
       - Statically enforce via `tools/formallock` that every positive `//go:build formal` test consults `proofs.lock.json` before invoking TLC.
- **Test-Pyramid Discipline**:
  - Keep unit, lattice-permutation (`ReplayHarness`), and contract tests in-process (`FakeActionRunner`, `MemHarness`, `httptest.ResponseRecorder`, `t.Parallel()`).
  - Reserve heavy I/O / real-SQLite / integration tests for `//go:build integration` or a small number of crisp E2E wiring smoke tests, and put throughput/scale benchmarks in `Benchmark*`.

## 6. WebUI Container Development & Build Checks

- **Reuse a Shared Host npm Cache**: When running repeated WebUI development tasks (`npm install`, `npm run typecheck`, `npm run test`, `npm run build`, `npm run build:check`) inside containers, mount a shared host npm cache and point `NPM_CONFIG_CACHE` at it (for example `-v "$HOME/.npm:/root/.npm" -e NPM_CONFIG_CACHE=/root/.npm`) so dependency downloads are reused between container runs.
- **Zero-Mutation Build Validation**: Use `npm run build:check` in `web/` to run a full Vite production build into a temporary directory without touching Git-tracked `internal/webui/dist/`. Use `npm run build` only when intentionally updating the committed WebUI bundle.
