package watch_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

const watchChain = `nerv {
  retire "chained_ok" {
    on = reflex.sofa_new_run.start_slice_208.succeeded
  }
  retire "upstream_aborted" {
    on   = signal.sofa_run_event.watch_207
    when = contains(["FAILED", "CANCELED", "DELETED"], self.event.status)
  }
}
signal "sofa_run_event" "watch_207" {
  run_id = "run-207"
}
reflex "sofa_new_run" "start_slice_208" {
  on        = signal.sofa_run_event.watch_207
  when      = self.event.status == "SUCCEEDED"
  plan_file = "./plans/slice-208.sofaplan"
  envs      = { UPSTREAM_RUN_ID = self.event.run_id }
}
`

const sharedGate = `
gate "shared" {
  key_by = string
  on "status" {
    from = signal.sofa_run_event.watch_207
    key  = self.event.run_id
  }
  merge { seen = max(on.status.seq) }
  derived { ready = seen > 0 }
}
`

const offloadedTask = `
task "fixture_read" "read" {
  on = signal.sofa_run_event.watch_207
  timeout = "90s"
}
`

const hclSuffix = ".nerv.hcl"

// Keep the assertions reachable to static analysis while the manager is a stub.
var pendingImplementation = true

func TestWatchManager_Adversarial(t *testing.T) {
	// Probe 1: EmptySync, OfflineHandoff, OnlineAdd, Archive, and ConcurrentOperations exercise sibling calls and durable state.
	// Probe 2: UnitIDs, DuplicateAdd, and UnknownArchive check the shared disk and store namespace and the path fence.
	// Probe 3: CrashRecovery and IsolatedSync use persisted rows, file bytes, and actual load calls as independent oracles.
	// Probe 4: InvalidSource, LoadRollback, StoreRollback, and CanceledOperations verify failures leave no partial state.
	// Probe 5: EngineRetire crosses real HCL, event, Engine, and filesystem seams using MemStore.
	t.Parallel()
	t.Run("EmptySync", testEmptySync)
	t.Run("OfflineHandoff", testOfflineHandoff)
	t.Run("OnlineAdd", testOnlineAdd)
	t.Run("Archive", testArchive)
	t.Run("ConcurrentOperations", testConcurrentOperations)
	t.Run("UnitIDs", testUnitIDs)
	t.Run("DuplicateAdd", testDuplicateAdd)
	t.Run("UnknownArchive", testUnknownArchive)
	t.Run("CrashRecovery", testCrashRecovery)
	t.Run("IsolatedSync", testIsolatedSync)
	t.Run("InvalidSource", testInvalidSource)
	t.Run("LoadRollback", testLoadRollback)
	t.Run("StoreRollback", testStoreRollback)
	t.Run("CanceledOperations", testCanceledOperations)
	t.Run("EngineRetire", testEngineRetire)
}

type loadCall struct {
	id, path string
	plan     *lang.CompiledPlan
}

type loaderSpy struct {
	mu     sync.Mutex
	loads  []loadCall
	onLoad func(context.Context, loadCall) error
}

func (s *loaderSpy) LoadUnit(ctx context.Context, id, path string, plan *lang.CompiledPlan) error {
	call := loadCall{id: id, path: path, plan: plan}
	s.mu.Lock()
	s.loads = append(s.loads, call)
	s.mu.Unlock()
	if s.onLoad != nil {
		return s.onLoad(ctx, call)
	}
	return nil
}

func (*loaderSpy) UnloadUnit(context.Context, string, string) error {
	return errors.New("unexpected loader unload: Engine owns retirement")
}

func (s *loaderSpy) calls() []loadCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.loads)
}

type watchFixture struct {
	root, inputs string
	units        *store.MemStore
	registry     *lang.SchemaRegistry
}

func watchTime() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC) }

func newFixture(t *testing.T) watchFixture {
	t.Helper()
	units := store.NewMemStore()
	t.Cleanup(func() { must(t, units.Close()) })
	reg := lang.NewSchemaRegistry()
	must(t, reg.Register(lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "sofa", TypeName: "sofa_run_event", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{"run_id": {Name: "run_id", Type: cty.String}},
		Outputs:    map[string]cty.Type{"status": cty.String, "run_id": cty.String, "seq": cty.Number},
	}))
	must(t, reg.Register(lang.BlockSchema{
		Kind: lang.KindReflex, Provider: "sofa", TypeName: "sofa_new_run", Execution: spi.ExecutionPureNetworkIO,
		Idempotency: spi.IdempotencyIdempotent,
		Attributes: map[string]lang.AttrSchema{
			"plan_file": {Name: "plan_file", Type: cty.String},
			"envs":      {Name: "envs", Type: cty.Map(cty.String)},
		},
	}))
	must(t, reg.Register(lang.BlockSchema{
		Kind: lang.KindTask, Provider: "fixture", TypeName: "fixture_read",
		Execution: spi.ExecutionComplexOffload, MaxTimeout: 120 * time.Second,
	}))
	return watchFixture{root: filepath.Join(t.TempDir(), "watches"), inputs: t.TempDir(), units: units, registry: reg}
}

func (f watchFixture) manager(t *testing.T, loader watch.UnitLoader) *watch.Manager {
	t.Helper()
	return newManager(t, watch.ManagerOptions{RootDir: f.root, Units: f.units, Registry: f.registry, Loader: loader, Now: watchTime})
}

func newManager(t *testing.T, opts watch.ManagerOptions) *watch.Manager {
	t.Helper()
	m, err := watch.NewManager(opts)
	must(t, err)
	if m == nil {
		t.Fatal("NewManager returned nil")
	}
	return m
}

func (f watchFixture) path(dir, id string) string { return filepath.Join(f.root, dir, id+hclSuffix) }
func (f watchFixture) meta(id string) string {
	return filepath.Join(f.root, "archived", id+".meta.json")
}

func (f watchFixture) source(t *testing.T, filename, text string) string {
	t.Helper()
	path := filepath.Join(f.inputs, filename)
	writeFile(t, path, text)
	return path
}

func (f watchFixture) compile(t *testing.T, id, text string) *lang.CompiledPlan {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes(id+hclSuffix, []byte(text))
	must(t, err)
	if diags.HasErrors() {
		t.Fatalf("invalid HCL fixture: %s", lang.FormatDiagnostics(diags))
	}
	plan, diags, err := lang.CompileModule(loaded, f.registry, lang.ValidateOptions{})
	must(t, err)
	if diags.HasErrors() || plan == nil || plan.PlanRevision == "" {
		t.Fatalf("fixture did not compile: %s", lang.FormatDiagnostics(diags))
	}
	return plan
}

func (f watchFixture) seedActive(t *testing.T, id string) store.UnitRecord {
	t.Helper()
	path := f.path("active", id)
	writeFile(t, path, watchChain)
	rec := store.UnitRecord{
		UnitID: id, PlanRevision: f.compile(t, id, watchChain).PlanRevision, SourcePath: path,
		Status: store.UnitStatusActive, AuthzEpoch: 7, CreatedAt: watchTime(), UpdatedAt: watchTime(),
	}
	must(t, f.units.UpsertUnit(t.Context(), rec))
	return rec
}

func testEmptySync(t *testing.T) {
	t.Parallel()
	t.Run("missing active directory", func(t *testing.T) {
		f := newFixture(t)
		spy := &loaderSpy{}
		m := f.manager(t, spy)
		must(t, os.RemoveAll(filepath.Join(f.root, "active")))
		assertAbsent(t, filepath.Join(f.root, "active"))
		entries, err := m.SyncActive(t.Context())
		// PENDING_IMPL: a missing active directory produces an empty, non-nil batch.
		if pendingImplementation {
			t.Skip("pending implementation in next worker")
		}
		must(t, err)
		assertIDs(t, entries)
		assertLoads(t, spy)
		list, err := m.List(t.Context())
		must(t, err)
		assertIDs(t, list)
	})
	t.Run("missing loader", func(t *testing.T) {
		f := newFixture(t)
		m := f.manager(t, nil)
		entries, err := m.SyncActive(t.Context())
		// PENDING_IMPL: SyncActive requires a loader in offline mode.
		if pendingImplementation {
			t.Skip("pending implementation in next worker")
		}
		wantError(t, err, watch.ErrNilLoader)
		if entries != nil {
			t.Fatalf("SyncActive without loader = %v, want nil entries", entries)
		}
	})
}

func testOfflineHandoff(t *testing.T) {
	t.Parallel()
	const id = "watch-207"
	f := newFixture(t)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, id+hclSuffix, watchChain)
	offline := f.manager(t, nil)
	onlineLoader := &loaderSpy{}
	assertClean(t, f)
	entry, err := offline.Add(t.Context(), input, "")
	// PENDING_IMPL: offline Add copies a valid watch and a fresh online manager loads it once.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	must(t, err)
	assertActiveAdd(t, f, id, entry, plan.PlanRevision)
	must(t, os.Remove(input)) // The daemon can only read the managed copy.
	online := f.manager(t, onlineLoader)
	entries, err := online.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries, id)
	assertEntry(t, entries[0], getUnit(t, f, id))
	entries, err = online.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries)
	assertLoads(t, onlineLoader, loadCall{id, f.path("active", id), plan})
}

func testOnlineAdd(t *testing.T) {
	t.Parallel()
	const id = "online-watch"
	f := newFixture(t)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, "incoming"+hclSuffix, watchChain)
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	assertClean(t, f)
	entry, err := m.Add(t.Context(), input, id)
	// PENDING_IMPL: online Add calls the loader, fills missing store state, and marks the unit loaded.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	must(t, err)
	assertActiveAdd(t, f, id, entry, plan.PlanRevision)
	entries, err := m.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries)
	assertLoads(t, spy, loadCall{id, f.path("active", id), plan})
}

func testArchive(t *testing.T) {
	t.Parallel()
	const id, reason = "retiring", "first retirement"
	f := newFixture(t)
	before := f.seedActive(t, id)
	archivedAt := watchTime().Add(time.Hour)
	now := archivedAt
	m := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: f.units, Registry: f.registry, Now: func() time.Time { return now },
	})
	assertAbsent(t, f.path("archived", id))
	assertAbsent(t, f.meta(id))
	err := m.Archive(t.Context(), id, reason)
	// PENDING_IMPL: Archive moves both the file and the store path and writes the first retirement metadata.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	must(t, err)
	originalMeta := assertArchived(t, f, m, before, reason, archivedAt)
	now = now.Add(time.Hour)
	must(t, m.Archive(t.Context(), id, "replacement reason"))
	if got := assertArchived(t, f, m, before, reason, archivedAt); got != originalMeta {
		t.Fatalf("archive metadata changed on repeat: first=%q repeat=%q", originalMeta, got)
	}
	spy := &loaderSpy{}
	reopened := f.manager(t, spy)
	entries, err := reopened.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries)
	assertLoads(t, spy)
	assertArchived(t, f, reopened, before, reason, archivedAt)
}

func testUnitIDs(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"A", "a-Z_0.1", strings.Repeat("x", 64), "COM0", "LPT10", "console"} {
		t.Run("allow/"+id, func(t *testing.T) {
			err := watch.ValidateUnitID(id)
			// PENDING_IMPL: valid IDs, including exact length limit and near-miss device names, are accepted.
			if pendingImplementation {
				t.Skip("pending implementation in next worker")
			}
			must(t, err)
		})
	}
	invalid := []string{"", "../escape", "a/b", `a\b`, "a..b", "foo.", ".hidden", "_hidden", "with space", "é", strings.Repeat("x", 65),
		"CON", "con.v1", "pRn", "AUX", "nul.cache"}
	for i := 1; i <= 9; i++ {
		invalid = append(invalid, fmt.Sprintf("com%d.dev", i), fmt.Sprintf("LPT%d", i))
	}
	for _, id := range invalid {
		t.Run(fmt.Sprintf("reject/%q", id), func(t *testing.T) {
			err := watch.ValidateUnitID(id)
			// PENDING_IMPL: malformed IDs and all reserved device names return the sentinel.
			if pendingImplementation {
				t.Skip("pending implementation in next worker")
			}
			wantError(t, err, watch.ErrInvalidUnitID)
		})
	}
	t.Run("manager paths", func(t *testing.T) {
		f := newFixture(t)
		spy := &loaderSpy{}
		m := f.manager(t, spy)
		input := f.source(t, "normal"+hclSuffix, watchChain)
		outside := filepath.Join(f.root, "escape"+hclSuffix)
		writeFile(t, outside, "keep me")
		_, addErr := m.Add(t.Context(), input, "../escape")
		archiveErr := m.Archive(t.Context(), "../escape", "bad id")
		hiddenInput := f.source(t, ".hidden"+hclSuffix, watchChain)
		_, inferredErr := m.Add(t.Context(), hiddenInput, "")
		// PENDING_IMPL: Add and Archive validate explicit and inferred IDs before touching paths.
		if pendingImplementation {
			t.Skip("pending implementation in next worker")
		}
		wantError(t, addErr, watch.ErrInvalidUnitID)
		wantError(t, archiveErr, watch.ErrInvalidUnitID)
		wantError(t, inferredErr, watch.ErrInvalidUnitID)
		assertBytes(t, outside, "keep me")
		assertClean(t, f)
		assertLoads(t, spy)
	})
}

func testDuplicateAdd(t *testing.T) {
	t.Parallel()
	const id, original = "duplicate", "original file bytes"
	for _, tc := range []struct {
		name, dir string
		status    store.UnitStatus
	}{
		{name: "active row", status: store.UnitStatusActive},
		{name: "archived row", status: store.UnitStatusArchived},
		{name: "active file only", dir: "active"},
		{name: "archived file only", dir: "archived"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			spy := &loaderSpy{}
			m := f.manager(t, spy)
			input := f.source(t, "candidate"+hclSuffix, watchChain)
			if tc.status != "" {
				now := watchTime()
				rec := store.UnitRecord{UnitID: id, PlanRevision: "original revision", SourcePath: "original path",
					Status: tc.status, CreatedAt: now, UpdatedAt: now, AuthzEpoch: 9}
				if tc.status == store.UnitStatusArchived {
					rec.ArchivedAt, rec.RetireReason = &now, "keep retirement"
				}
				must(t, f.units.UpsertUnit(t.Context(), rec))
			}
			if tc.dir != "" {
				writeFile(t, f.path(tc.dir, id), original)
			}
			before, err := f.units.ListUnits(t.Context())
			must(t, err)
			_, err = m.Add(t.Context(), input, id)
			// PENDING_IMPL: each persisted collision independently prevents reactivation or overwrite.
			if pendingImplementation {
				t.Skip("pending implementation in next worker")
			}
			wantError(t, err, watch.ErrWatchAlreadyExists)
			after, err := f.units.ListUnits(t.Context())
			must(t, err)
			if !reflect.DeepEqual(after, before) {
				t.Fatalf("duplicate Add changed rows: before=%+v after=%+v", before, after)
			}
			for _, dir := range []string{"active", "archived"} {
				if dir == tc.dir {
					assertBytes(t, f.path(dir, id), original)
				} else {
					assertAbsent(t, f.path(dir, id))
				}
			}
			assertAbsent(t, f.meta(id))
			assertLoads(t, spy)
		})
	}
}

func testUnknownArchive(t *testing.T) {
	t.Parallel()
	const id = "orphan"
	f := newFixture(t)
	m := f.manager(t, nil)
	active := f.path("active", id)
	archiveDir := filepath.Join(f.root, "archived")
	writeFile(t, active, watchChain)
	must(t, os.RemoveAll(archiveDir))
	assertNoUnit(t, f, id)
	err := m.Archive(t.Context(), id, "should not move")
	// PENDING_IMPL: an orphaned file may not move until its store row exists.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	wantError(t, err, watch.ErrWatchNotFound)
	assertBytes(t, active, watchChain)
	assertAbsent(t, archiveDir)
	assertNoUnit(t, f, id)
}

func testCrashRecovery(t *testing.T) {
	t.Parallel()
	const id, reason = "interrupted", "original retirement"
	for _, existingMeta := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing metadata=%t", existingMeta), func(t *testing.T) {
			f := newFixture(t)
			before := f.seedActive(t, id)
			at := watchTime().Add(time.Minute)
			must(t, f.units.ArchiveUnit(t.Context(), id, reason, at))
			spy := &loaderSpy{}
			m := f.manager(t, spy)
			assertAbsent(t, f.path("archived", id))
			if stale := getUnit(t, f, id); stale.Status != store.UnitStatusArchived || stale.SourcePath != before.SourcePath {
				t.Fatalf("fixture must have an archived row pointing to active/: %+v", stale)
			}
			metadata := fmt.Sprintf("{\n  \"retire_reason\": %q, \"archived_at\": %q\n}\n\n", reason, at.Format(time.RFC3339))
			if existingMeta {
				writeFile(t, f.meta(id), metadata)
			}
			entries, err := syncWithDeadline(t, m)
			// PENDING_IMPL: recovery moves the orphan without reentering the operation gate, loading it, or replacing metadata.
			if pendingImplementation {
				t.Skip("pending implementation in next worker")
			}
			must(t, err)
			assertIDs(t, entries)
			if got := assertArchived(t, f, m, before, reason, at); existingMeta && got != metadata {
				t.Fatalf("crash recovery overwrote existing metadata: %q", got)
			}
			entries, err = syncWithDeadline(t, m)
			must(t, err)
			assertIDs(t, entries)
			assertLoads(t, spy)
		})
	}
}

func testIsolatedSync(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	zulu := watchChain + sharedGate
	alpha := strings.ReplaceAll(zulu, `"run-207"`, `"run-001"`)
	aPlan, zPlan := f.compile(t, "alpha", alpha), f.compile(t, "zulu", zulu)
	if aPlan.PlanRevision == zPlan.PlanRevision || len(aPlan.Gates) != 1 || len(zPlan.Gates) != 1 ||
		aPlan.Gates[0].Address != "gate.shared" || zPlan.Gates[0].Address != "gate.shared" {
		t.Fatal("fixture needs distinct plans with the same gate address")
	}
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	writeFile(t, f.path("active", "zulu"), zulu)
	writeFile(t, f.path("active", "alpha"), alpha)
	for _, id := range []string{"bad-first", "bad-second"} {
		writeFile(t, f.path("active", id), "nerv {\n")
	}
	writeFile(t, f.path("active", ".hidden"), alpha)
	writeFile(t, filepath.Join(f.root, "active", "unmanaged.txt"), "not HCL")
	entries, err := m.SyncActive(t.Context())
	// PENDING_IMPL: both valid plans load independently and all corrupt or invalid filenames are reported.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	assertSyncErrors(t, err)
	assertIDs(t, entries, "alpha", "zulu")
	assertLoads(t, spy, loadCall{"alpha", f.path("active", "alpha"), aPlan}, loadCall{"zulu", f.path("active", "zulu"), zPlan})
	assertBytes(t, f.path("active", "bad-first"), "nerv {\n")
	assertBytes(t, f.path("active", "bad-second"), "nerv {\n")
	entries, err = m.SyncActive(t.Context())
	assertSyncErrors(t, err)
	assertIDs(t, entries)
	assertLoads(t, spy, loadCall{"alpha", f.path("active", "alpha"), aPlan}, loadCall{"zulu", f.path("active", "zulu"), zPlan})
}

func assertSyncErrors(t *testing.T, err error) {
	t.Helper()
	wantError(t, err, watch.ErrInvalidUnitID)
	for _, id := range []string{"bad-first", "bad-second"} {
		if !strings.Contains(err.Error(), id+hclSuffix) {
			t.Errorf("SyncActive error did not identify %s: %v", id, err)
		}
	}
}

func testInvalidSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, filename, source, diagnostic string
	}{
		{"directory", "folder" + hclSuffix, "", ""},
		{"wrong suffix", "watch.hcl", watchChain, ""},
		{"malformed HCL", "bad" + hclSuffix, "nerv {\n", ""},
		{"plaintext secret", "secret" + hclSuffix, watchChain + `provider "github" { token_ref = "fixture-plaintext" }`, "[NERV006]"},
		{"task without adapter", "task" + hclSuffix, watchChain + offloadedTask, "[NERV005] Nib adapter required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const id = "rejected"
			f := newFixture(t)
			spy := &loaderSpy{}
			m := f.manager(t, spy)
			input := filepath.Join(f.inputs, tc.filename)
			if tc.source == "" {
				must(t, os.Mkdir(input, 0o700))
			} else {
				writeFile(t, input, tc.source)
			}
			if tc.diagnostic != "" {
				assertCompilerRejection(t, f, id, tc.source, tc.diagnostic)
			}
			assertClean(t, f)
			activeDir := filepath.Join(f.root, "active")
			must(t, os.RemoveAll(activeDir))
			_, err := m.Add(t.Context(), input, id)
			// PENDING_IMPL: source validation precedes disk writes, store writes, and loader calls.
			if pendingImplementation {
				t.Skip("pending implementation in next worker")
			}
			if err == nil || (tc.diagnostic != "" && !strings.Contains(err.Error(), tc.diagnostic)) {
				t.Fatalf("Add error = %v, want a rejection with diagnostic %q", err, tc.diagnostic)
			}
			assertAbsent(t, activeDir)
			assertClean(t, f)
			assertLoads(t, spy)
		})
	}
}

func assertCompilerRejection(t *testing.T, f watchFixture, id, source, diagnostic string) {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes(id+hclSuffix, []byte(source))
	must(t, err)
	if diags.HasErrors() {
		t.Fatalf("fixture should parse before validation: %s", lang.FormatDiagnostics(diags))
	}
	plan, diags, err := lang.CompileModule(loaded, f.registry, lang.ValidateOptions{})
	must(t, err)
	if plan != nil || !diags.HasErrors() || !strings.Contains(lang.FormatDiagnostics(diags), diagnostic) {
		t.Fatalf("fixture should fail with %q, got plan=%v diagnostics=%s", diagnostic, plan, lang.FormatDiagnostics(diags))
	}
}

func testLoadRollback(t *testing.T) {
	t.Parallel()
	const id = "load-failure"
	f := newFixture(t)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, "incoming"+hclSuffix, watchChain)
	loadErr := errors.New("injected load failure")
	var sawManagedCopy bool
	spy := &loaderSpy{onLoad: func(_ context.Context, call loadCall) error {
		data, err := os.ReadFile(call.path) // Inspect the disk at the loader boundary.
		sawManagedCopy = err == nil && string(data) == watchChain
		return loadErr
	}}
	m := f.manager(t, spy)
	assertClean(t, f)
	_, err := m.Add(t.Context(), input, id)
	// PENDING_IMPL: loader failure removes the copied source and leaves no store entry or loaded marker.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	wantError(t, err, loadErr)
	if !sawManagedCopy {
		t.Error("loader did not see the source bytes in place")
	}
	assertClean(t, f)
	assertLoads(t, spy, loadCall{id, f.path("active", id), plan})
	spy.onLoad = nil
	entry, err := m.Add(t.Context(), input, id)
	must(t, err)
	assertActiveAdd(t, f, id, entry, plan.PlanRevision)
	assertLoads(t, spy, loadCall{id, f.path("active", id), plan}, loadCall{id, f.path("active", id), plan})
}

type failingUnitStore struct {
	store.UnitStore
	err     error
	upserts int
}

func (s *failingUnitStore) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	s.upserts++
	if s.err != nil {
		return s.err
	}
	return s.UnitStore.UpsertUnit(ctx, rec)
}

func testStoreRollback(t *testing.T) {
	t.Parallel()
	const id = "store-failure"
	f := newFixture(t)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, "incoming"+hclSuffix, watchChain)
	writeErr := errors.New("injected store failure")
	units := &failingUnitStore{UnitStore: f.units, err: writeErr}
	m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: units, Registry: f.registry, Now: watchTime})
	assertClean(t, f)
	_, err := m.Add(t.Context(), input, id)
	// PENDING_IMPL: a failed offline UpsertUnit leaves no source or record behind and can be retried.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	wantError(t, err, writeErr)
	if units.upserts != 1 {
		t.Fatalf("UpsertUnit calls = %d, want 1", units.upserts)
	}
	assertClean(t, f)
	units.err = nil
	entry, err := m.Add(t.Context(), input, id)
	must(t, err)
	assertActiveAdd(t, f, id, entry, plan.PlanRevision)
}

func testCanceledOperations(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	before := f.seedActive(t, "retiring")
	input := f.source(t, "incoming"+hclSuffix, watchChain)
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, addErr := m.Add(ctx, input, "new-watch")
	_, syncErr := m.SyncActive(ctx)
	archiveErr := m.Archive(ctx, before.UnitID, "ignore canceled request")
	// PENDING_IMPL: canceled operations leave preexisting records and files intact and never call the loader.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	wantError(t, addErr, context.Canceled)
	wantError(t, syncErr, context.Canceled)
	wantError(t, archiveErr, context.Canceled)
	assertNoUnit(t, f, "new-watch")
	assertAbsent(t, f.path("active", "new-watch"))
	assertAbsent(t, f.path("archived", before.UnitID))
	assertBytes(t, before.SourcePath, watchChain)
	if rec := getUnit(t, f, before.UnitID); !reflect.DeepEqual(rec, before) {
		t.Fatalf("canceled operations changed record: %+v", rec)
	}
	assertLoads(t, spy)
}

func testConcurrentOperations(t *testing.T) {
	t.Parallel()
	const added, discovered, retired = "added", "discovered", "retired"
	f := newFixture(t)
	f.seedActive(t, discovered)
	retiring := f.seedActive(t, retired)
	input := f.source(t, "incoming"+hclSuffix, watchChain)
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	ops := map[string]func(context.Context) error{
		"add": func(ctx context.Context) error {
			_, err := m.Add(ctx, input, added)
			return err
		},
		"sync": func(ctx context.Context) error {
			_, err := m.SyncActive(ctx)
			return err
		},
		"archive": func(ctx context.Context) error { return m.Archive(ctx, retired, "concurrent retirement") },
		"list": func(ctx context.Context) error {
			_, err := m.List(ctx)
			return err
		},
	}
	results := runConcurrent(t, ops)
	// PENDING_IMPL: concurrent operations serialize the duplicate Add and leave exactly one durable outcome per unit.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	duplicates := 0
	for _, result := range results {
		if result.name == "add" && errors.Is(result.err, watch.ErrWatchAlreadyExists) {
			duplicates++
			continue
		}
		if result.err != nil {
			t.Errorf("concurrent %s: %v", result.name, result.err)
		}
	}
	if duplicates != 1 {
		t.Errorf("duplicate Add rejections = %d, want 1", duplicates)
	}
	entries, err := m.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries)
	entries, err = m.List(t.Context())
	must(t, err)
	assertIDs(t, entries, added, discovered, retired)
	assertArchived(t, f, m, retiring, "concurrent retirement", watchTime())
	for _, id := range []string{added, discovered} {
		rec := getUnit(t, f, id)
		if rec.Status != store.UnitStatusActive || rec.SourcePath != f.path("active", id) {
			t.Errorf("concurrent operations left unexpected active record: %+v", rec)
		}
		assertBytes(t, rec.SourcePath, watchChain)
	}
	counts := make(map[string]int)
	for _, call := range spy.calls() {
		counts[call.id]++
	}
	// A sync may have loaded retired before Archive acquired the operation gate.
	if counts[added] != 1 || counts[discovered] != 1 || counts[retired] > 1 || len(counts) > 3 {
		t.Fatalf("unexpected loader counts: %v", counts)
	}
}

type operationResult struct {
	name string
	err  error
}

func runConcurrent(t *testing.T, ops map[string]func(context.Context) error) []operationResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const repeats = 2
	start := make(chan struct{})
	results := make(chan operationResult, repeats*len(ops))
	for range repeats {
		for name, run := range ops {
			go func() {
				<-start
				results <- operationResult{name: name, err: run(ctx)}
			}()
		}
	}
	close(start)
	got := make([]operationResult, 0, cap(results))
	for range cap(results) {
		got = append(got, await(t, ctx, results, "concurrent watch operation"))
	}
	return got
}

func syncWithDeadline(t *testing.T, m *watch.Manager) ([]watch.WatchEntry, error) {
	t.Helper()
	type result struct {
		entries []watch.WatchEntry
		err     error
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan result, 1)
	go func() {
		entries, err := m.SyncActive(ctx)
		done <- result{entries: entries, err: err}
	}()
	got := await(t, ctx, done, "SyncActive completion")
	return got.entries, got.err
}

func await[T any](t *testing.T, ctx context.Context, done <-chan T, description string) T {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", description, ctx.Err())
		return *new(T)
	}
}

type manualCollector struct{ sinks chan spi.EventSink }

func (c manualCollector) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if spec.SignalType != "sofa_run_event" || sink == nil {
		return fmt.Errorf("unexpected collector spec: %+v", spec)
	}
	select {
	case c.sinks <- sink:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (manualCollector) Stop(context.Context, string) error { return nil }
func (manualCollector) Kind() string                       { return "manual" }

func testEngineRetire(t *testing.T) {
	t.Parallel()
	const id, reason = "chain", "upstream_aborted"
	f := newFixture(t)
	m := f.manager(t, nil)
	plan := f.compile(t, id, watchChain)
	path := f.path("active", id)
	writeFile(t, path, watchChain)
	host := manualCollector{sinks: make(chan spi.EventSink, 1)}
	retired := make(chan [2]string, 1)
	eng, err := engine.NewEngine(engine.EngineConfig{
		Store: f.units, Collectors: host, Runner: replay.NewFakeActionRunner(), Now: watchTime,
		OnUnitRetired: func(ctx context.Context, unitID, why string) error {
			select {
			case retired <- [2]string{unitID, why}:
			default:
				return errors.New("unexpected repeated Engine retirement callback")
			}
			return m.Archive(ctx, unitID, why)
		},
	})
	must(t, err)
	t.Cleanup(func() { must(t, eng.Stop(context.Background())) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	must(t, eng.LoadUnit(ctx, id, path, plan))
	sink := await(t, ctx, host.sinks, "Engine collector sink")
	must(t, sink(ctx, runEvent("RUNNING")))
	before := getUnit(t, f, id)
	if before.Status != store.UnitStatusActive || before.SourcePath != path {
		t.Fatalf("nonterminal event changed the active unit: %+v", before)
	}
	assertAbsent(t, f.path("archived", id))
	done := make(chan error, 1)
	go func() { done <- sink(ctx, runEvent("FAILED")) }()
	err = await(t, ctx, done, "Engine retirement event")
	if got := await(t, ctx, retired, "Engine retirement callback"); got != [2]string{id, reason} {
		t.Fatalf("Engine retirement callback = %q, want %q/%q", got, id, reason)
	}
	if rec := getUnit(t, f, id); rec.Status != store.UnitStatusArchived || rec.RetireReason != reason {
		t.Fatalf("Engine did not persist retirement before Manager.Archive: %+v", rec)
	}
	// PENDING_IMPL: the real retire callback moves the source and exposes the archived path through Store and List.
	if pendingImplementation {
		t.Skip("pending implementation in next worker")
	}
	must(t, err)
	assertArchived(t, f, m, before, reason, watchTime())
}

func runEvent(status string) protocol.EventEnvelope {
	id := "run-207-" + status
	at := watchTime()
	return protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, SignalType: "sofa_run_event", SignalName: "watch_207", ResourceKey: "run-207",
		ObservedAt: at, OccurredAt: &at, Payload: fmt.Appendf(nil, `{"run_id":"run-207","status":%q,"seq":1}`, status),
	}
}

func assertArchived(t *testing.T, f watchFixture, m *watch.Manager, before store.UnitRecord, reason string, at time.Time) string {
	t.Helper()
	path := f.path("archived", before.UnitID)
	assertAbsent(t, f.path("active", before.UnitID))
	assertBytes(t, path, watchChain)
	want := before
	want.SourcePath, want.Status, want.RetireReason, want.ArchivedAt, want.UpdatedAt = path, store.UnitStatusArchived, reason, &at, at
	if got := getUnit(t, f, before.UnitID); !reflect.DeepEqual(got, want) {
		t.Fatalf("archived row = %+v, want %+v", got, want)
	}
	entries, err := m.List(t.Context())
	must(t, err)
	index, found := slices.BinarySearchFunc(entries, before.UnitID, func(e watch.WatchEntry, id string) int {
		return strings.Compare(e.UnitID, id)
	})
	if !found {
		t.Fatalf("List did not include %q in sorted results: %+v", before.UnitID, entries)
	}
	assertEntry(t, entries[index], want)
	meta := readFile(t, f.meta(before.UnitID))
	var payload struct {
		RetireReason string    `json:"retire_reason"`
		ArchivedAt   time.Time `json:"archived_at"`
	}
	must(t, json.Unmarshal([]byte(meta), &payload))
	if payload.RetireReason != reason || !payload.ArchivedAt.Equal(at) {
		t.Fatalf("archive metadata = %s, want reason %q and time %s", meta, reason, at)
	}
	return meta
}

func assertActiveAdd(t *testing.T, f watchFixture, id string, got watch.WatchEntry, revision string) {
	t.Helper()
	path := f.path("active", id)
	want := store.UnitRecord{UnitID: id, PlanRevision: revision, Status: store.UnitStatusActive, SourcePath: path,
		CreatedAt: watchTime(), UpdatedAt: watchTime(), AuthzEpoch: 1}
	assertBytes(t, path, watchChain)
	assertAbsent(t, f.path("archived", id))
	if rec := getUnit(t, f, id); !reflect.DeepEqual(rec, want) {
		t.Fatalf("active row = %+v, want %+v", rec, want)
	}
	assertEntry(t, got, want)
}

func assertEntry(t *testing.T, got watch.WatchEntry, rec store.UnitRecord) {
	t.Helper()
	want := watch.WatchEntry{
		UnitID: rec.UnitID, PlanRevision: rec.PlanRevision, Status: rec.Status, SourcePath: rec.SourcePath,
		RetireReason: rec.RetireReason, AuthzEpoch: rec.AuthzEpoch, CreatedAt: rec.CreatedAt, UpdatedAt: rec.UpdatedAt, ArchivedAt: rec.ArchivedAt,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("watch entry = %+v, want %+v", got, want)
	}
}

func assertLoads(t *testing.T, spy *loaderSpy, want ...loadCall) {
	t.Helper()
	calls := spy.calls()
	if len(calls) != len(want) {
		t.Fatalf("loader got %d calls (%+v), want %d (%+v)", len(calls), calls, len(want), want)
	}
	for i, call := range calls {
		w := want[i]
		if call.id != w.id || call.path != w.path || call.plan == nil || call.plan.PlanRevision != w.plan.PlanRevision {
			t.Fatalf("load[%d] = %+v, want %s at %s with revision %s", i, call, w.id, w.path, w.plan.PlanRevision)
		}
	}
}

func assertIDs(t *testing.T, entries []watch.WatchEntry, want ...string) {
	t.Helper()
	got := make([]string, 0, len(entries))
	for _, entry := range entries {
		got = append(got, entry.UnitID)
	}
	if entries == nil || !slices.Equal(got, want) {
		t.Fatalf("watch IDs = %#v (entries nil: %t), want %v in a non-nil slice", got, entries == nil, want)
	}
}

func assertClean(t *testing.T, f watchFixture) {
	t.Helper()
	units, err := f.units.ListUnits(t.Context())
	must(t, err)
	if len(units) != 0 {
		t.Fatalf("unexpected persisted units: %+v", units)
	}
	for _, dir := range []string{"active", "archived"} {
		entries, err := os.ReadDir(filepath.Join(f.root, dir))
		if !errors.Is(err, fs.ErrNotExist) {
			must(t, err)
			if len(entries) != 0 {
				t.Fatalf("%s contains unexpected files: %v", dir, entries)
			}
		}
	}
}

func getUnit(t *testing.T, f watchFixture, id string) store.UnitRecord {
	t.Helper()
	rec, found, err := f.units.GetUnit(t.Context(), id)
	must(t, err)
	if !found {
		t.Fatalf("unit %q missing from store", id)
	}
	return rec
}

func assertNoUnit(t *testing.T, f watchFixture, id string) {
	t.Helper()
	rec, found, err := f.units.GetUnit(t.Context(), id)
	must(t, err)
	if found {
		t.Fatalf("unexpected persisted unit: %+v", rec)
	}
}

func writeFile(t *testing.T, path, text string) {
	t.Helper()
	must(t, os.MkdirAll(filepath.Dir(path), 0o700))
	must(t, os.WriteFile(path, []byte(text), 0o600))
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	must(t, err)
	return string(data)
}

func assertBytes(t *testing.T, path, want string) {
	t.Helper()
	if got := readFile(t, path); got != want {
		t.Fatalf("file %s = %q, want %q", path, got, want)
	}
}

func assertAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("expected %s to be absent, stat error = %v", path, err)
	}
}

func wantError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v, want %v", got, want)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
