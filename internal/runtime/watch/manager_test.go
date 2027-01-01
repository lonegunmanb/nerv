package watch_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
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
const adapterDiagnostic = "[NERV005] Nib adapter required"
const plaintextSource = watchChain + `provider "github" { token_ref = "fixture-plaintext" }`

func TestWatchManager_Adversarial(t *testing.T) {
	// Probe 1: OfflineHandoff, OnlineAdd, LoaderOwnedRow, Archive, and ConcurrentOperations exercise sibling calls and durable state.
	// Probe 2: UnitIDs, DuplicateAdd, and UnknownArchive check the shared disk and store namespace and the path fence.
	// Probe 3: CrashRecovery, IsolatedSync, and CompilerPolicy check persisted rows, actual load calls, and per-file compile behavior.
	// Probe 4: InvalidSource, InvalidSourcePrewrite, LoadRollback, SyncLoadRetry, StoreRollback, LookupFailure, CanceledOperations, and QueuedCancellation check failure isolation.
	// Probe 5: EngineRetire crosses HCL, event, Engine, and disk seams; DefaultClock uses the offline production defaults.
	t.Parallel()
	t.Run("EmptySync", testEmptySync)
	t.Run("OfflineHandoff", testOfflineHandoff)
	t.Run("DefaultClock", testDefaultClock)
	t.Run("OnlineAdd", testOnlineAdd)
	t.Run("LoaderOwnedRow", testLoaderOwnedRow)
	t.Run("Archive", testArchive)
	t.Run("ConcurrentOperations", testConcurrentOperations)
	t.Run("UnitIDs", testUnitIDs)
	t.Run("DuplicateAdd", testDuplicateAdd)
	t.Run("UnknownArchive", testUnknownArchive)
	t.Run("CrashRecovery", testCrashRecovery)
	t.Run("IsolatedSync", testIsolatedSync)
	t.Run("CompilerPolicy", testCompilerPolicy)
	t.Run("InvalidSource", testInvalidSource)
	t.Run("InvalidSourcePrewrite", testInvalidSourcePrewrite)
	t.Run("LoadRollback", testLoadRollback)
	t.Run("SyncLoadRetry", testSyncLoadRetry)
	t.Run("StoreRollback", testStoreRollback)
	t.Run("LookupFailure", testLookupFailure)
	t.Run("CanceledOperations", testCanceledOperations)
	t.Run("QueuedCancellation", testQueuedCancellation)
	t.Run("EngineRetire", testEngineRetire)
	t.Run("ArchivedResumeAfterMove", testArchivedResumeAfterMove)
	t.Run("InterruptedArchiveResume", testInterruptedArchiveResume)
	t.Run("ArchiveRetryMetadata", testArchiveRetryMetadata)
	t.Run("SyncRefreshedRecord", testSyncRefreshedRecord)
	t.Run("AddPostCommitEnrichment", testAddPostCommitEnrichment)
	t.Run("OfflinePublishAfterCommit", testOfflinePublishAfterCommit)
	t.Run("ConcurrentAddClaim", testConcurrentAddClaim)
	t.Run("StaleClaimRecovery", testStaleClaimRecovery)
	t.Run("StaleClaimDirectAdd", testStaleClaimDirectAdd)
	t.Run("LiveClaimProtected", testLiveClaimProtected)
	t.Run("AtomicClaimPublication", testAtomicClaimPublication)
	t.Run("ArchivedDiskCollision", testArchivedDiskCollision)
	t.Run("SpecialFileSync", testSpecialFileSync)
	t.Run("RootContainment", testRootContainment)
	t.Run("WindowsRenamePreservesDestination", testWindowsRenamePreservesDestination)
	t.Run("AddFallbackCompensation", testAddFallbackCompensation)
	t.Run("ArchiveRejectsNonFile", testArchiveRejectsNonFile)
	t.Run("ConstructorTypedNil", testConstructorTypedNil)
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
	return f.compileWith(t, id, text, lang.ValidateOptions{})
}

func (f watchFixture) compileWith(t *testing.T, id, text string, opts lang.ValidateOptions) *lang.CompiledPlan {
	t.Helper()
	loaded, diags, err := lang.LoadSourceBytes(id+hclSuffix, []byte(text))
	must(t, err)
	if diags.HasErrors() {
		t.Fatalf("invalid HCL fixture: %s", lang.FormatDiagnostics(diags))
	}
	plan, diags, err := lang.CompileModule(loaded, f.registry, opts)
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
		Status: store.UnitStatusActive, AuthzEpoch: 7, CreatedAt: watchTime(), UpdatedAt: watchTime(), DirPath: "/",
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
		must(t, err)
		assertIDs(t, entries)
		assertAbsent(t, f.root)
		assertLoads(t, spy)
		list, err := m.List(t.Context())
		must(t, err)
		assertIDs(t, list)
	})
	t.Run("missing loader", func(t *testing.T) {
		f := newFixture(t)
		m := f.manager(t, nil)
		entries, err := m.SyncActive(t.Context())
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
	must(t, err)
	assertActiveAdd(t, f, id, entry, plan.PlanRevision)
	entries, err := m.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries)
	assertLoads(t, spy, loadCall{id, f.path("active", id), plan})
}

func testDefaultClock(t *testing.T) {
	t.Parallel()
	const id = "default-clock"
	f := newFixture(t)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, id+hclSuffix, watchChain)
	m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: f.units, Registry: f.registry})
	assertClean(t, f)
	entry, err := m.Add(t.Context(), input, id)
	must(t, err)
	rec := getUnit(t, f, id)
	path := f.path("active", id)
	if rec.CreatedAt.IsZero() || rec.UpdatedAt.IsZero() || !rec.CreatedAt.Equal(rec.UpdatedAt) {
		t.Fatalf("new watch has invalid timestamps: %+v", rec)
	}
	if rec.Status != store.UnitStatusActive || rec.PlanRevision != plan.PlanRevision || rec.SourcePath != path || rec.AuthzEpoch != 1 {
		t.Fatalf("unexpected offline record: %+v", rec)
	}
	assertBytes(t, path, watchChain)
	assertEntry(t, entry, rec)
}

func testLoaderOwnedRow(t *testing.T) {
	t.Parallel()
	const id = "loader-owned"
	f := newFixture(t)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, id+hclSuffix, watchChain)
	units := &unitStoreSpy{UnitStore: f.units}
	loaderTime := watchTime().Add(time.Hour)
	spy := &loaderSpy{onLoad: func(ctx context.Context, call loadCall) error {
		if call.plan == nil {
			return errors.New("loader received nil plan")
		}
		return units.UpsertUnit(ctx, store.UnitRecord{
			UnitID: call.id, SourcePath: call.path, PlanRevision: call.plan.PlanRevision,
			Status: store.UnitStatusActive, AuthzEpoch: 1, CreatedAt: loaderTime, UpdatedAt: loaderTime,
		})
	}}
	m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: units, Registry: f.registry, Loader: spy, Now: watchTime})
	assertClean(t, f)
	entry, err := m.Add(t.Context(), input, id)
	must(t, err)
	path := f.path("active", id)
	want := store.UnitRecord{UnitID: id, SourcePath: path, PlanRevision: plan.PlanRevision,
		Status: store.UnitStatusActive, AuthzEpoch: 1, CreatedAt: loaderTime, UpdatedAt: loaderTime, DirPath: "/"}
	assertBytes(t, path, watchChain)
	assertUnitRecord(t, f, want)
	assertEntry(t, entry, want)
	if got := units.upserts.Load(); got != 1 {
		t.Fatalf("Add made %d upserts, want only the loader's upsert", got)
	}
	entries, err := m.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries)
	assertLoads(t, spy, loadCall{id, path, plan})
	if got := units.upserts.Load(); got != 1 {
		t.Fatalf("total upserts after SyncActive = %d, want 1", got)
	}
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
	t.Run("existing root", func(t *testing.T) {
		f := newFixture(t)
		m := f.manager(t, nil)
		active := f.path("active", id)
		archiveDir := filepath.Join(f.root, "archived")
		writeFile(t, active, watchChain)
		must(t, os.RemoveAll(archiveDir))
		assertNoUnit(t, f, id)
		err := m.Archive(t.Context(), id, "should not move")
		wantError(t, err, watch.ErrWatchNotFound)
		assertBytes(t, active, watchChain)
		assertAbsent(t, archiveDir)
		assertNoUnit(t, f, id)
	})
	t.Run("missing root", func(t *testing.T) {
		f := newFixture(t)
		m := f.manager(t, nil)
		assertAbsent(t, f.root)
		err := m.Archive(t.Context(), id, "should not create root")
		wantError(t, err, watch.ErrWatchNotFound)
		assertAbsent(t, f.root)
	})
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
	t.Run("already loaded by this manager", testWarmCrashRecovery)
}

func testWarmCrashRecovery(t *testing.T) {
	const id, reason = "warm-watch", "retirement persisted before callback failed"
	f := newFixture(t)
	before := f.seedActive(t, id)
	plan := f.compile(t, id, watchChain)
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	entries, err := syncWithDeadline(t, m)
	must(t, err)
	assertIDs(t, entries, id)
	assertLoads(t, spy, loadCall{id, before.SourcePath, plan})
	at := watchTime().Add(time.Minute)
	must(t, f.units.ArchiveUnit(t.Context(), id, reason, at))
	assertBytes(t, before.SourcePath, watchChain)
	assertAbsent(t, f.path("archived", id))
	assertAbsent(t, f.meta(id))
	entries, err = syncWithDeadline(t, m)
	must(t, err)
	assertIDs(t, entries)
	assertLoads(t, spy, loadCall{id, before.SourcePath, plan})
	assertArchived(t, f, m, before, reason, at)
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

func testCompilerPolicy(t *testing.T) {
	t.Parallel()
	const taskID, normalID = "task-watch", "usual-watch"
	const source = watchChain + offloadedTask
	for _, nibEnabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("SyncActive adapter=%t", nibEnabled), func(t *testing.T) {
			f := newFixture(t)
			taskPlan := f.compileWith(t, taskID, source, lang.ValidateOptions{NibEnabled: true})
			normalPlan := f.compile(t, normalID, watchChain)
			assertCompilerRejection(t, f, taskID, source, adapterDiagnostic)
			taskPath, normalPath := f.path("active", taskID), f.path("active", normalID)
			writeFile(t, taskPath, source)
			writeFile(t, normalPath, watchChain)
			spy := &loaderSpy{}
			m := newManager(t, watch.ManagerOptions{
				RootDir: f.root, Units: f.units, Registry: f.registry, Loader: spy, Now: watchTime, NibEnabled: nibEnabled,
			})
			entries, err := m.SyncActive(t.Context())
			normalLoad := loadCall{normalID, normalPath, normalPlan}
			if nibEnabled {
				must(t, err)
				assertIDs(t, entries, taskID, normalID)
				assertLoads(t, spy, loadCall{taskID, taskPath, taskPlan}, normalLoad)
			} else {
				assertDiagnostic(t, err, adapterDiagnostic)
				assertIDs(t, entries, normalID)
				assertLoads(t, spy, normalLoad)
				assertNoUnit(t, f, taskID)
			}
			assertBytes(t, taskPath, source)
		})
	}
	t.Run("Add with adapter", func(t *testing.T) {
		f := newFixture(t)
		plan := f.compileWith(t, taskID, source, lang.ValidateOptions{NibEnabled: true})
		input := f.source(t, taskID+hclSuffix, source)
		spy := &loaderSpy{}
		m := newManager(t, watch.ManagerOptions{
			RootDir: f.root, Units: f.units, Registry: f.registry, Loader: spy, Now: watchTime, NibEnabled: true,
		})
		assertClean(t, f)
		entry, err := m.Add(t.Context(), input, taskID)
		must(t, err)
		path := f.path("active", taskID)
		assertBytes(t, path, source)
		assertLoads(t, spy, loadCall{taskID, path, plan})
		assertEntry(t, entry, getUnit(t, f, taskID))
	})
}

func testInvalidSource(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, filename, source, diagnostic string
	}{
		{"directory", "folder" + hclSuffix, "", ""},
		{"wrong suffix", "watch.hcl", watchChain, ""},
		{"malformed HCL", "bad" + hclSuffix, "nerv {\n", ""},
		{"plaintext secret", "secret" + hclSuffix, plaintextSource, "[NERV006]"},
		{"task without adapter online", "task" + hclSuffix, watchChain + offloadedTask, adapterDiagnostic},
		{"task without adapter offline", "task" + hclSuffix, watchChain + offloadedTask, adapterDiagnostic},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const id = "rejected"
			f := newFixture(t)
			spy := &loaderSpy{}
			var loader watch.UnitLoader = spy
			if tc.name == "task without adapter offline" {
				loader = nil
			}
			m := f.manager(t, loader)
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
			assertDiagnostic(t, err, tc.diagnostic)
			assertAbsent(t, activeDir)
			assertClean(t, f)
			assertLoads(t, spy)
		})
	}
}

func testInvalidSourcePrewrite(t *testing.T) {
	t.Parallel()
	const id = "rejected-secret"
	f := newFixture(t)
	sibling := f.seedActive(t, "sibling")
	input := f.source(t, id+hclSuffix, plaintextSource)
	assertCompilerRejection(t, f, id, plaintextSource, "[NERV006]")
	units := &unitStoreSpy{UnitStore: f.units}
	spy := &loaderSpy{}
	m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: units, Registry: f.registry, Loader: spy, Now: watchTime})
	assertUnchanged := observeDirectory(t, filepath.Dir(sibling.SourcePath))
	_, err := m.Add(t.Context(), input, id)
	assertDiagnostic(t, err, "[NERV006]")
	assertUnchanged()
	units.assertNoWrites(t)
	assertLoads(t, spy)
	assertAbsent(t, f.path("active", id))
	assertNoUnit(t, f, id)
	assertBytes(t, sibling.SourcePath, watchChain)
	assertUnitRecord(t, f, sibling)
}

func assertDiagnostic(t *testing.T, err error, diagnostic string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), diagnostic) {
		t.Fatalf("error = %v, want a rejection with diagnostic %q", err, diagnostic)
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
	wantError(t, err, loadErr)
	if !sawManagedCopy {
		t.Error("loader did not see the source bytes in place")
	}
	assertClean(t, f)
	path := f.path("active", id)
	assertLoads(t, spy, loadCall{id, path, plan})
	spy.onLoad = nil
	writeFile(t, path, watchChain)
	entries, err := m.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries, id)
	assertBytes(t, path, watchChain)
	assertLoads(t, spy, loadCall{id, path, plan}, loadCall{id, path, plan})
}

func testSyncLoadRetry(t *testing.T) {
	t.Parallel()
	const id = "retry-watch"
	f := newFixture(t)
	before := f.seedActive(t, id)
	plan := f.compile(t, id, watchChain)
	loadErr := errors.New("injected startup load failure")
	spy := &loaderSpy{onLoad: func(context.Context, loadCall) error { return loadErr }}
	m := f.manager(t, spy)
	entries, err := m.SyncActive(t.Context())
	wantError(t, err, loadErr)
	assertIDs(t, entries)
	assertBytes(t, before.SourcePath, watchChain)
	assertUnitRecord(t, f, before)
	call := loadCall{id, before.SourcePath, plan}
	assertLoads(t, spy, call)
	spy.onLoad = nil
	entries, err = m.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries, id)
	assertLoads(t, spy, call, call)
	entries, err = m.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries)
	assertLoads(t, spy, call, call)
}

type unitStoreSpy struct {
	store.UnitStore
	upsertErr       error
	upsertFailOnce  atomic.Bool
	getFailID       string
	getErr          error
	getFailAt       int
	getCalls        atomic.Int32
	archiveErr      error
	archiveFailOnce atomic.Bool
	upserts         atomic.Int32
	archives        atomic.Int32
}

func (s *unitStoreSpy) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	s.upserts.Add(1)
	if s.upsertErr != nil && s.upsertFailOnce.CompareAndSwap(false, true) {
		return s.upsertErr
	}
	return s.UnitStore.UpsertUnit(ctx, rec)
}

func (s *unitStoreSpy) GetUnit(ctx context.Context, id string) (store.UnitRecord, bool, error) {
	if s.getErr != nil && id == s.getFailID {
		call := int(s.getCalls.Add(1))
		want := s.getFailAt
		if want == 0 {
			want = 1
		}
		if call == want {
			return store.UnitRecord{}, false, s.getErr
		}
	}
	return s.UnitStore.GetUnit(ctx, id)
}

func (s *unitStoreSpy) ArchiveUnit(ctx context.Context, id, reason string, at time.Time) error {
	s.archives.Add(1)
	if s.archiveErr != nil && s.archiveFailOnce.CompareAndSwap(false, true) {
		return s.archiveErr
	}
	return s.UnitStore.ArchiveUnit(ctx, id, reason, at)
}

func (s *unitStoreSpy) assertNoWrites(t *testing.T) {
	t.Helper()
	if upserts, archives := s.upserts.Load(), s.archives.Load(); upserts != 0 || archives != 0 {
		t.Fatalf("unexpected store writes: %d upserts and %d archives", upserts, archives)
	}
}

func testStoreRollback(t *testing.T) {
	t.Parallel()
	const id = "store-failure"
	f := newFixture(t)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, "incoming"+hclSuffix, watchChain)
	writeErr := errors.New("injected store failure")
	units := &unitStoreSpy{UnitStore: f.units, upsertErr: writeErr}
	m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: units, Registry: f.registry, Now: watchTime})
	assertClean(t, f)
	_, err := m.Add(t.Context(), input, id)
	wantError(t, err, writeErr)
	if got := units.upserts.Load(); got != 1 {
		t.Fatalf("UpsertUnit calls = %d, want 1", got)
	}
	assertClean(t, f)
	units.upsertErr = nil
	entry, err := m.Add(t.Context(), input, id)
	must(t, err)
	assertActiveAdd(t, f, id, entry, plan.PlanRevision)
}

func testLookupFailure(t *testing.T) {
	t.Parallel()
	t.Run("SyncActive with stale archived row", func(t *testing.T) {
		const id, sibling, reason = "retired-watch", "sibling", "original retirement"
		f := newFixture(t)
		before := f.seedActive(t, id)
		normal := f.seedActive(t, sibling)
		normalPlan := f.compile(t, sibling, watchChain)
		at := watchTime().Add(time.Minute)
		must(t, f.units.ArchiveUnit(t.Context(), id, reason, at))
		stale := getUnit(t, f, id)
		if stale.Status != store.UnitStatusArchived || stale.SourcePath != before.SourcePath {
			t.Fatalf("fixture requires an archived row pointing at active/: %+v", stale)
		}
		readErr := errors.New("injected lookup failure for retired watch")
		units := &unitStoreSpy{UnitStore: f.units, getFailID: id, getErr: readErr}
		spy := &loaderSpy{}
		m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: units, Registry: f.registry, Loader: spy, Now: watchTime})
		entries, err := syncWithDeadline(t, m)
		wantError(t, err, readErr)
		assertIDs(t, entries, sibling)
		siblingLoad := loadCall{sibling, normal.SourcePath, normalPlan}
		assertLoads(t, spy, siblingLoad)
		assertBytes(t, before.SourcePath, watchChain)
		assertAbsent(t, f.path("archived", id))
		assertAbsent(t, f.meta(id))
		assertUnitRecord(t, f, stale)
		units.assertNoWrites(t)
		entries, err = syncWithDeadline(t, m) // The injected lookup failure is now spent.
		must(t, err)
		assertIDs(t, entries)
		assertLoads(t, spy, siblingLoad)
		assertArchived(t, f, m, before, reason, at)
	})
	t.Run("Add for an unused ID", func(t *testing.T) {
		const id = "new-watch"
		f := newFixture(t)
		input := f.source(t, id+hclSuffix, watchChain)
		readErr := errors.New("injected initial lookup failure")
		units := &unitStoreSpy{UnitStore: f.units, getFailID: id, getErr: readErr}
		spy := &loaderSpy{}
		m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: units, Registry: f.registry, Loader: spy, Now: watchTime})
		assertClean(t, f)
		_, err := m.Add(t.Context(), input, id)
		wantError(t, err, readErr)
		assertClean(t, f)
		assertLoads(t, spy)
		units.assertNoWrites(t)
	})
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

func testQueuedCancellation(t *testing.T) {
	t.Parallel()
	ops := []struct {
		name string
		run  func(context.Context, *watch.Manager, string) error
	}{
		{"Add", func(ctx context.Context, m *watch.Manager, input string) error {
			_, err := m.Add(ctx, input, "other")
			return err
		}},
		{"SyncActive", func(ctx context.Context, m *watch.Manager, _ string) error {
			_, err := m.SyncActive(ctx)
			return err
		}},
		{"Archive", func(ctx context.Context, m *watch.Manager, _ string) error {
			return m.Archive(ctx, "existing", "should not retire")
		}},
	}
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { assertQueuedCancellation(t, op.run) })
		})
	}
}

func assertQueuedCancellation(t *testing.T, contend func(context.Context, *watch.Manager, string) error) {
	t.Helper()
	f := newFixture(t)
	existing := f.seedActive(t, "existing")
	input := f.source(t, "incoming"+hclSuffix, watchChain)
	holderPlan := f.compile(t, "holder", watchChain)
	otherPlan := f.compile(t, "other", watchChain)
	units := &unitStoreSpy{UnitStore: f.units}
	entered := make(chan struct{})
	signalEntered := sync.OnceFunc(func() { close(entered) })
	release := make(chan struct{})
	releaseHolder := sync.OnceFunc(func() { close(release) })
	defer releaseHolder()
	spy := &loaderSpy{onLoad: func(ctx context.Context, call loadCall) error {
		if call.id == "holder" {
			signalEntered()
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: units, Registry: f.registry, Loader: spy, Now: watchTime})
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	holderDone := make(chan error, 1)
	go func() {
		_, err := m.Add(ctx, input, "holder")
		holderDone <- err
	}()
	synctest.Wait()
	holderEntered := false
	select {
	case <-entered:
		holderEntered = true
	default:
	}
	assertUnchanged := observeDirectory(t, filepath.Dir(existing.SourcePath))
	contenderCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	contenderDone := make(chan error, 1)
	go func() { contenderDone <- contend(contenderCtx, m, input) }()
	// Wait until the contender settles with a live context. Since the loader is
	// held, an early cancellation check cannot account for the later result.
	synctest.Wait()
	if !holderEntered {
		t.Fatal("holder Add did not reach the loader")
	}
	must(t, contenderCtx.Err())
	select {
	case err := <-contenderDone:
		t.Fatalf("contender returned before cancellation while holder was blocked: %v", err)
	default:
	}
	cancel()
	synctest.Wait()
	select {
	case err := <-contenderDone:
		wantError(t, err, context.Canceled)
	default:
		t.Fatal("canceled contender remained blocked while holder still owned admission")
	}
	select {
	case err := <-holderDone:
		t.Fatalf("holder finished before release: %v", err)
	default:
	}
	assertUnchanged()
	assertCanceledContenderState(t, f, units, existing)
	holderLoad := loadCall{"holder", f.path("active", "holder"), holderPlan}
	assertLoads(t, spy, holderLoad)
	releaseHolder()
	must(t, await(t, ctx, holderDone, "holder Add completion"))
	freshCtx, stopFresh := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopFresh()
	other, err := m.Add(freshCtx, input, "other")
	must(t, err)
	assertActiveAdd(t, f, "other", other, otherPlan.PlanRevision)
	assertLoads(t, spy, holderLoad, loadCall{"other", f.path("active", "other"), otherPlan})
}

func assertCanceledContenderState(t *testing.T, f watchFixture, units *unitStoreSpy, existing store.UnitRecord) {
	t.Helper()
	units.assertNoWrites(t)
	assertAbsent(t, f.path("active", "other"))
	assertNoUnit(t, f, "other")
	assertAbsent(t, f.path("archived", existing.UnitID))
	assertAbsent(t, f.meta(existing.UnitID))
	assertBytes(t, existing.SourcePath, watchChain)
	assertUnitRecord(t, f, existing)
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
		CreatedAt: watchTime(), UpdatedAt: watchTime(), AuthzEpoch: 1, DirPath: "/"}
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
	// Legacy cases check the original entry fields; mirrored cases assert directory metadata separately.
	got.DirPath, got.Visibility = "", ""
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

func assertUnitRecord(t *testing.T, f watchFixture, want store.UnitRecord) {
	t.Helper()
	if got := getUnit(t, f, want.UnitID); !reflect.DeepEqual(got, want) {
		t.Fatalf("stored unit = %+v, want %+v", got, want)
	}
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

// Creating and removing a staging file changes the directory mtime even if no file remains.
func observeDirectory(t *testing.T, path string) func() {
	t.Helper()
	must(t, os.Chtimes(path, watchTime(), watchTime()))
	before, err := os.Stat(path)
	must(t, err)
	return func() {
		t.Helper()
		after, err := os.Stat(path)
		must(t, err)
		if !before.ModTime().Equal(after.ModTime()) {
			t.Fatalf("directory %s was mutated: mtime changed from %s to %s", path, before.ModTime(), after.ModTime())
		}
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

type cutoverCall struct {
	id, path string
	plan     *lang.CompiledPlan
}

type cutoverLoaderSpy struct {
	*loaderSpy
	cutoverMu sync.Mutex
	cutovers  []cutoverCall
	onCutover func(context.Context, cutoverCall) error
}

func (s *cutoverLoaderSpy) CutoverUnit(ctx context.Context, id, path string, plan *lang.CompiledPlan) error {
	call := cutoverCall{id: id, path: path, plan: plan}
	s.cutoverMu.Lock()
	s.cutovers = append(s.cutovers, call)
	handler := s.onCutover
	s.cutoverMu.Unlock()
	if handler != nil {
		return handler(ctx, call)
	}
	return nil
}

func (s *cutoverLoaderSpy) cutoverCalls() []cutoverCall {
	s.cutoverMu.Lock()
	defer s.cutoverMu.Unlock()
	return slices.Clone(s.cutovers)
}

func TestWatchManager_UpdateUnitAndSyncCutover(t *testing.T) {
	t.Parallel()
	const id = "hot-unit"
	v2 := strings.Replace(watchChain, "run-207", "run-208", 1)
	f := newFixture(t)
	before := f.seedActive(t, id)
	planV1 := f.compile(t, id, watchChain)
	planV2 := f.compile(t, id, v2)
	if planV1.PlanRevision == planV2.PlanRevision {
		t.Fatal("fixture plan revisions must differ")
	}
	activePath := f.path("active", id)
	applyCutover := func(ctx context.Context, call cutoverCall) error {
		rec, found, err := f.units.GetUnit(ctx, call.id)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("missing unit %q", call.id)
		}
		rec.PlanRevision = call.plan.PlanRevision
		rec.AuthzEpoch++
		rec.SourcePath = call.path
		rec.UpdatedAt = watchTime()
		return f.units.UpsertUnit(ctx, rec)
	}

	t.Run("invalid_hcl_zero_disk_change", func(t *testing.T) {
		spy := &cutoverLoaderSpy{loaderSpy: &loaderSpy{}}
		m := f.manager(t, spy)
		_, err := m.UpdateUnit(t.Context(), id, []byte(plaintextSource))
		assertDiagnostic(t, err, "[NERV006]")
		assertBytes(t, activePath, watchChain)
		assertUnitRecord(t, f, before)
		if calls := spy.cutoverCalls(); len(calls) != 0 {
			t.Fatalf("invalid update called cutover: %+v", calls)
		}
	})

	t.Run("cutover_failure_restores_disk", func(t *testing.T) {
		cutoverErr := errors.New("injected cutover failure")
		fail := true
		spy := &cutoverLoaderSpy{loaderSpy: &loaderSpy{}, onCutover: func(ctx context.Context, call cutoverCall) error {
			if fail {
				return cutoverErr
			}
			return applyCutover(ctx, call)
		}}
		m := f.manager(t, spy)
		_, err := m.UpdateUnit(t.Context(), id, []byte(v2))
		wantError(t, err, cutoverErr)
		assertBytes(t, activePath, watchChain)
		assertUnitRecord(t, f, before)
		fail = false
		entry, err := m.UpdateUnit(t.Context(), id, []byte(v2))
		must(t, err)
		if entry.PlanRevision != planV2.PlanRevision || entry.AuthzEpoch != before.AuthzEpoch+1 {
			t.Fatalf("successful update entry = %+v, want revision %s epoch %d", entry, planV2.PlanRevision, before.AuthzEpoch+1)
		}
		assertBytes(t, activePath, v2)
		if calls := spy.cutoverCalls(); len(calls) != 2 {
			t.Fatalf("cutover calls = %+v, want 2", calls)
		}
	})

	t.Run("archived_and_missing_rejected", func(t *testing.T) {
		archivedID := "archived-hot"
		f.seedActive(t, archivedID)
		must(t, f.units.ArchiveUnit(t.Context(), archivedID, "retired", watchTime()))
		m := f.manager(t, &cutoverLoaderSpy{loaderSpy: &loaderSpy{}})
		if _, err := m.UpdateUnit(t.Context(), archivedID, []byte(watchChain)); !errors.Is(err, watch.ErrWatchArchived) {
			t.Fatalf("archived UpdateUnit err = %v, want ErrWatchArchived", err)
		}
		if _, err := m.UpdateUnit(t.Context(), "missing-hot", []byte(watchChain)); !errors.Is(err, watch.ErrWatchNotFound) {
			t.Fatalf("missing UpdateUnit err = %v, want ErrWatchNotFound", err)
		}
	})

	t.Run("offline_update_then_sync_cutover", func(t *testing.T) {
		writeFile(t, activePath, watchChain)
		must(t, f.units.UpsertUnit(t.Context(), before))
		online := &cutoverLoaderSpy{loaderSpy: &loaderSpy{}, onCutover: applyCutover}
		m := f.manager(t, online)
		entries, err := syncWithDeadline(t, m)
		must(t, err)
		assertIDs(t, entries, id)
		if len(online.calls()) != 1 || len(online.cutoverCalls()) != 0 {
			t.Fatalf("startup sync loads=%+v cutovers=%+v", online.calls(), online.cutoverCalls())
		}

		offline := f.manager(t, nil)
		entry, err := offline.UpdateUnit(t.Context(), id, []byte(v2))
		must(t, err)
		if entry.PlanRevision != planV2.PlanRevision {
			t.Fatalf("offline update revision = %q, want %q", entry.PlanRevision, planV2.PlanRevision)
		}
		assertBytes(t, activePath, v2)

		if _, err = syncWithDeadline(t, m); err != nil {
			t.Fatal(err)
		}
		calls := online.cutoverCalls()
		if len(calls) != 1 || calls[0].id != id || calls[0].path != activePath || calls[0].plan.PlanRevision != planV2.PlanRevision {
			t.Fatalf("sync did not cut over revision change: calls=%+v", calls)
		}
		if len(online.calls()) != 1 {
			t.Fatalf("sync reloaded instead of cutting over: loads=%+v", online.calls())
		}
		updated, found, err := f.units.GetUnit(t.Context(), id)
		if err != nil || !found || updated.PlanRevision != planV2.PlanRevision || updated.AuthzEpoch != before.AuthzEpoch+1 {
			t.Fatalf("sync cutover record = %+v found=%v err=%v", updated, found, err)
		}
		_, err = syncWithDeadline(t, m)
		must(t, err)
		if len(online.cutoverCalls()) != 1 {
			t.Fatalf("unchanged revision triggered another cutover: %+v", online.cutoverCalls())
		}
	})
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func testArchivedResumeAfterMove(t *testing.T) {
	t.Parallel()
	const id, reason = "moved-watch", "retired before restart"
	at := watchTime().Add(time.Minute)
	for _, existingMeta := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing metadata=%t", existingMeta), func(t *testing.T) {
			f := newFixture(t)
			before := f.seedActive(t, id)
			archivedPath := f.path("archived", id)
			must(t, os.MkdirAll(filepath.Dir(archivedPath), 0o700))
			must(t, os.Rename(before.SourcePath, archivedPath))
			must(t, f.units.ArchiveUnit(t.Context(), id, reason, at))
			assertAbsent(t, before.SourcePath)
			var originalMeta string
			if existingMeta {
				originalMeta = writeArchiveMeta(t, f.meta(id), reason, at)
			}
			spy := &loaderSpy{}
			m := f.manager(t, spy)
			for range 2 {
				entries, err := syncWithDeadline(t, m)
				must(t, err)
				assertIDs(t, entries)
				if got := assertArchived(t, f, m, before, reason, at); existingMeta && got != originalMeta {
					t.Fatalf("resume changed existing metadata: got %q want %q", got, originalMeta)
				}
				assertLoads(t, spy)
			}
		})
	}
}

func testInterruptedArchiveResume(t *testing.T) {
	t.Parallel()
	const id, reason = "interrupted-active", "first retirement"
	at := watchTime().Add(time.Minute)
	for _, existingMeta := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing metadata=%t", existingMeta), func(t *testing.T) {
			f := newFixture(t)
			before := f.seedActive(t, id)
			archivedPath := f.path("archived", id)
			must(t, os.MkdirAll(filepath.Dir(archivedPath), 0o700))
			must(t, os.Rename(before.SourcePath, archivedPath))
			var originalMeta string
			if existingMeta {
				originalMeta = writeArchiveMeta(t, f.meta(id), reason, at)
			}
			spy := &loaderSpy{}
			m := newManager(t, watch.ManagerOptions{
				RootDir: f.root, Units: f.units, Registry: f.registry, Loader: spy, Now: func() time.Time { return at },
			})
			for range 2 {
				entries, err := syncWithDeadline(t, m)
				must(t, err)
				assertIDs(t, entries)
				wantReason := before.RetireReason
				if existingMeta {
					wantReason = reason
				}
				if got := assertArchived(t, f, m, before, wantReason, at); existingMeta && got != originalMeta {
					t.Fatalf("resume changed existing metadata: got %q want %q", got, originalMeta)
				}
				assertLoads(t, spy)
			}
		})
	}
}

func testArchiveRetryMetadata(t *testing.T) {
	t.Parallel()
	const id, firstReason, retryReason = "retry-archive", "first retirement", "different reason"
	f := newFixture(t)
	before := f.seedActive(t, id)
	now := watchTime()
	archiveErr := errors.New("injected archive store failure")
	units := &unitStoreSpy{UnitStore: f.units, archiveErr: archiveErr}
	m := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: units, Registry: f.registry, Now: func() time.Time { return now },
	})
	err := m.Archive(t.Context(), id, firstReason)
	wantError(t, err, archiveErr)
	sidecar := readFile(t, f.meta(id))
	assertBytes(t, f.path("archived", id), watchChain)
	if rec := getUnit(t, f, id); rec.Status != store.UnitStatusActive || rec.SourcePath != before.SourcePath {
		t.Fatalf("failed archive changed the active row: %+v", rec)
	}
	now = now.Add(time.Hour)
	must(t, m.Archive(t.Context(), id, retryReason))
	if got := readFile(t, f.meta(id)); got != sidecar {
		t.Fatalf("retry changed archive metadata: got %q want %q", got, sidecar)
	}
	assertArchived(t, f, m, before, firstReason, watchTime())
}

func testSyncRefreshedRecord(t *testing.T) {
	t.Parallel()
	t.Run("EngineRefresh", func(t *testing.T) {
		const id = "refresh-watch"
		f := newFixture(t)
		input := f.source(t, id+hclSuffix, watchChain)
		offline := newManager(t, watch.ManagerOptions{
			RootDir: f.root, Units: f.units, Registry: f.registry, Now: watchTime,
		})
		_, err := offline.Add(t.Context(), input, id)
		must(t, err)
		revised := strings.ReplaceAll(watchChain, `"run-207"`, `"run-999"`)
		plan := f.compile(t, id, revised)
		path := f.path("active", id)
		writeFile(t, path, revised)
		loadTime := watchTime().Add(time.Hour)
		host := manualCollector{sinks: make(chan spi.EventSink, 1)}
		eng, err := engine.NewEngine(engine.EngineConfig{
			Store: f.units, Collectors: host, Runner: replay.NewFakeActionRunner(), Now: func() time.Time { return loadTime },
		})
		must(t, err)
		t.Cleanup(func() { must(t, eng.Stop(context.Background())) })
		m := newManager(t, watch.ManagerOptions{
			RootDir: f.root, Units: f.units, Registry: f.registry, Loader: eng, Now: func() time.Time { return loadTime },
		})
		entries, err := m.SyncActive(t.Context())
		must(t, err)
		assertIDs(t, entries, id)
		rec := getUnit(t, f, id)
		if rec.PlanRevision != plan.PlanRevision || rec.SourcePath != path || !rec.UpdatedAt.Equal(loadTime) {
			t.Fatalf("Engine did not refresh row: %+v", rec)
		}
		assertEntry(t, entries[0], rec)
	})
	t.Run("PostLoadReadFailure", func(t *testing.T) {
		const id = "disk-only-watch"
		f := newFixture(t)
		plan := f.compile(t, id, watchChain)
		path := f.path("active", id)
		writeFile(t, path, watchChain)
		readErr := errors.New("injected post-load read failure")
		units := &unitStoreSpy{UnitStore: f.units, getFailID: id, getErr: readErr, getFailAt: 2}
		spy := &loaderSpy{onLoad: func(ctx context.Context, call loadCall) error {
			return units.UpsertUnit(ctx, store.UnitRecord{
				UnitID: call.id, SourcePath: call.path, PlanRevision: call.plan.PlanRevision,
				Status: store.UnitStatusActive, AuthzEpoch: 1, CreatedAt: watchTime(), UpdatedAt: watchTime(),
			})
		}}
		m := newManager(t, watch.ManagerOptions{
			RootDir: f.root, Units: units, Registry: f.registry, Loader: spy, Now: watchTime,
		})
		entries, err := syncWithDeadline(t, m)
		wantError(t, err, readErr)
		assertIDs(t, entries, id)
		assertLoads(t, spy, loadCall{id, path, plan})
		entries, err = syncWithDeadline(t, m)
		must(t, err)
		assertIDs(t, entries)
		assertLoads(t, spy, loadCall{id, path, plan})
		if rec := getUnit(t, f, id); rec.Status != store.UnitStatusActive || rec.SourcePath != path {
			t.Fatalf("loader-persisted row missing or changed: %+v", rec)
		}
	})
}

func testAddPostCommitEnrichment(t *testing.T) {
	t.Parallel()
	const id = "canceled-add"
	f := newFixture(t)
	input := f.source(t, id+hclSuffix, watchChain)
	host := manualCollector{sinks: make(chan spi.EventSink, 1)}
	eng, err := engine.NewEngine(engine.EngineConfig{
		Store: f.units, Collectors: host, Runner: replay.NewFakeActionRunner(), Now: watchTime,
	})
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	loader := &cancelAfterLoadLoader{inner: eng, cancel: cancel}
	m := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: f.units, Registry: f.registry, Loader: loader, Now: watchTime,
	})
	entry, err := m.Add(ctx, input, id)
	must(t, err)
	path := f.path("active", id)
	assertBytes(t, path, watchChain)
	rec := getUnit(t, f, id)
	if rec.Status != store.UnitStatusActive || rec.SourcePath != path {
		t.Fatalf("post-commit enrichment lost active row: %+v", rec)
	}
	assertEntry(t, entry, rec)
	must(t, eng.Stop(context.Background()))
	host2 := manualCollector{sinks: make(chan spi.EventSink, 1)}
	eng2, err := engine.NewEngine(engine.EngineConfig{
		Store: f.units, Collectors: host2, Runner: replay.NewFakeActionRunner(), Now: watchTime,
	})
	must(t, err)
	t.Cleanup(func() { must(t, eng2.Stop(context.Background())) })
	m2 := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: f.units, Registry: f.registry, Loader: eng2, Now: watchTime,
	})
	entries, err := m2.SyncActive(t.Context())
	must(t, err)
	assertIDs(t, entries, id)
	assertBytes(t, path, watchChain)
}

func testOfflinePublishAfterCommit(t *testing.T) {
	t.Parallel()
	const id = "staged-watch"
	f := newFixture(t)
	input := f.source(t, id+hclSuffix, watchChain)
	entered := make(chan struct{})
	release := make(chan struct{})
	gate := &gatedUnitStore{UnitStore: f.units, gateID: id, entered: entered, release: release}
	offline := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: gate, Registry: f.registry, Now: watchTime,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	addDone := make(chan error, 1)
	go func() {
		_, err := offline.Add(ctx, input, id)
		addDone <- err
	}()
	await(t, ctx, entered, "offline Add store gate")
	loader := &countingLoader{}
	online := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: f.units, Registry: f.registry, Loader: loader, Now: watchTime,
	})
	host := manualCollector{sinks: make(chan spi.EventSink, 1)}
	eng, err := engine.NewEngine(engine.EngineConfig{
		Store: f.units, Collectors: host, Runner: replay.NewFakeActionRunner(), Now: watchTime,
		OnUnitRetired: func(ctx context.Context, unitID, why string) error {
			return online.Archive(ctx, unitID, why)
		},
	})
	must(t, err)
	t.Cleanup(func() { must(t, eng.Stop(context.Background())) })
	loader.inner = eng
	entries, err := syncWithDeadline(t, online)
	must(t, err)
	assertIDs(t, entries)
	if loader.loads.Load() != 0 {
		t.Fatalf("daemon loaded an uncommitted offline Add: %d loads", loader.loads.Load())
	}
	assertNoUnit(t, f, id)
	assertAbsent(t, f.path("active", id))
	close(release)
	must(t, await(t, ctx, addDone, "offline Add completion"))
	entries, err = syncWithDeadline(t, online)
	must(t, err)
	assertIDs(t, entries, id)
	if loader.loads.Load() != 1 {
		t.Fatalf("daemon loads after commit = %d, want 1", loader.loads.Load())
	}
	sink := await(t, ctx, host.sinks, "Engine collector sink")
	done := make(chan error, 1)
	go func() { done <- sink(ctx, runEvent("FAILED")) }()
	err = await(t, ctx, done, "Engine retirement event")
	must(t, err)
	rec := getUnit(t, f, id)
	archivedPath := f.path("archived", id)
	if rec.Status != store.UnitStatusArchived || rec.SourcePath != archivedPath {
		t.Fatalf("retired staged watch row = %+v, want archived at %s", rec, archivedPath)
	}
	assertBytes(t, archivedPath, watchChain)
	assertAbsent(t, f.path("active", id))
	if loader.loads.Load() != 1 {
		t.Fatalf("total loads = %d, want 1", loader.loads.Load())
	}
}

func testConcurrentAddClaim(t *testing.T) {
	t.Parallel()
	const id = "claimed-watch"
	f := newFixture(t)
	firstHCL := strings.ReplaceAll(watchChain, `"run-207"`, `"run-111"`)
	secondHCL := strings.ReplaceAll(watchChain, `"run-207"`, `"run-222"`)
	firstPlan := f.compile(t, id, firstHCL)
	firstInput := f.source(t, "first"+hclSuffix, firstHCL)
	secondInput := f.source(t, "second"+hclSuffix, secondHCL)
	entered := make(chan struct{})
	release := make(chan struct{})
	gate := &gatedUnitStore{UnitStore: f.units, gateID: id, entered: entered, release: release}
	first := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: gate, Registry: f.registry, Now: watchTime,
	})
	second := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: f.units, Registry: f.registry, Now: watchTime,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	firstDone := make(chan error, 1)
	go func() {
		_, err := first.Add(ctx, firstInput, id)
		firstDone <- err
	}()
	await(t, ctx, entered, "first Add store gate")
	_, err := second.Add(ctx, secondInput, id)
	wantError(t, err, watch.ErrWatchAlreadyExists)
	close(release)
	must(t, await(t, ctx, firstDone, "first Add completion"))
	path := f.path("active", id)
	assertBytes(t, path, firstHCL)
	rec := getUnit(t, f, id)
	if rec.PlanRevision != firstPlan.PlanRevision || rec.SourcePath != path || rec.Status != store.UnitStatusActive {
		t.Fatalf("winner row = %+v, want revision %s at %s", rec, firstPlan.PlanRevision, path)
	}
}

func testStaleClaimRecovery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "empty", raw: ""},
		{name: "malformed", raw: "{not-json"},
		{name: "incomplete", raw: `{"pid": 123}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const id = "stale-claim"
			f := newFixture(t)
			claimPath := filepath.Join(f.root, ".claims", id+".claim")
			writeFile(t, claimPath, tc.raw)
			spy := &loaderSpy{}
			m := f.manager(t, spy)
			entries, err := m.SyncActive(t.Context())
			must(t, err)
			assertIDs(t, entries)
			assertAbsent(t, claimPath)
			plan := f.compile(t, id, watchChain)
			input := f.source(t, id+hclSuffix, watchChain)
			entry, err := m.Add(t.Context(), input, id)
			must(t, err)
			assertActiveAdd(t, f, id, entry, plan.PlanRevision)
			assertAbsent(t, claimPath)
			assertLoads(t, spy, loadCall{id, f.path("active", id), plan})
		})
	}
}

func testStaleClaimDirectAdd(t *testing.T) {
	t.Parallel()
	const id = "direct-stale"
	f := newFixture(t)
	claimPath := filepath.Join(f.root, ".claims", id+".claim")
	writeFile(t, claimPath, "")
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	plan := f.compile(t, id, watchChain)
	input := f.source(t, id+hclSuffix, watchChain)
	entry, err := m.Add(t.Context(), input, id)
	must(t, err)
	assertActiveAdd(t, f, id, entry, plan.PlanRevision)
	assertAbsent(t, claimPath)
	assertLoads(t, spy, loadCall{id, f.path("active", id), plan})
}

func testLiveClaimProtected(t *testing.T) {
	t.Parallel()
	const id = "live-claim"
	for _, tc := range []struct {
		name          string
		pid           int
		createdAt     time.Time
		wantReclaimed bool
	}{
		{name: "foreign live pid", pid: os.Getppid(), createdAt: time.Now().UTC()},
		{name: "same pid fresh", pid: os.Getpid(), createdAt: time.Now().UTC()},
		{name: "same pid stale", pid: os.Getpid(), createdAt: time.Now().Add(-time.Hour).UTC(), wantReclaimed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			claimPath := filepath.Join(f.root, ".claims", id+".claim")
			raw, err := json.Marshal(map[string]any{
				"pid": tc.pid, "token": uint64(7), "created_at": tc.createdAt,
			})
			must(t, err)
			writeFile(t, claimPath, string(raw))
			spy := &loaderSpy{}
			m := f.manager(t, spy)
			entries, err := m.SyncActive(t.Context())
			must(t, err)
			assertIDs(t, entries)
			input := f.source(t, id+hclSuffix, watchChain)
			if tc.wantReclaimed {
				assertAbsent(t, claimPath)
				plan := f.compile(t, id, watchChain)
				entry, addErr := m.Add(t.Context(), input, id)
				must(t, addErr)
				assertActiveAdd(t, f, id, entry, plan.PlanRevision)
				assertLoads(t, spy, loadCall{id, f.path("active", id), plan})
				return
			}
			assertBytes(t, claimPath, string(raw))
			_, err = m.Add(t.Context(), input, id)
			wantError(t, err, watch.ErrWatchAlreadyExists)
			assertBytes(t, claimPath, string(raw))
			assertNoUnit(t, f, id)
			assertAbsent(t, f.path("active", id))
			assertLoads(t, spy)
		})
	}
}

func testAtomicClaimPublication(t *testing.T) {
	t.Parallel()
	const id = "atomic-claim"
	f := newFixture(t)
	input := f.source(t, id+hclSuffix, watchChain)
	entered := make(chan struct{})
	release := make(chan struct{})
	gate := &gatedUnitStore{UnitStore: f.units, gateID: id, entered: entered, release: release}
	m := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: gate, Registry: f.registry, Now: watchTime,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	type addResult struct {
		entry watch.WatchEntry
		err   error
	}
	done := make(chan addResult, 1)
	go func() {
		entry, err := m.Add(ctx, input, id)
		done <- addResult{entry: entry, err: err}
	}()
	await(t, ctx, entered, "claim publication store gate")
	claimsDir := filepath.Join(f.root, ".claims")
	claimPath := filepath.Join(claimsDir, id+".claim")
	raw := readFile(t, claimPath)
	var info struct {
		PID       int       `json:"pid"`
		Token     uint64    `json:"token"`
		CreatedAt time.Time `json:"created_at"`
	}
	must(t, json.Unmarshal([]byte(raw), &info))
	if info.PID != os.Getpid() || info.Token == 0 || info.CreatedAt.IsZero() {
		t.Fatalf("in-flight claim = %s, want complete owner metadata", raw)
	}
	entries, err := os.ReadDir(claimsDir)
	must(t, err)
	if len(entries) != 1 || entries[0].Name() != id+".claim" {
		t.Fatalf("claims directory during Add = %v, want only %s.claim", entries, id)
	}
	close(release)
	got := await(t, ctx, done, "gated Add completion")
	must(t, got.err)
	assertAbsent(t, claimPath)
	plan := f.compile(t, id, watchChain)
	assertActiveAdd(t, f, id, got.entry, plan.PlanRevision)
}

func testArchivedDiskCollision(t *testing.T) {
	t.Parallel()
	const id, sibling = "collision", "healthy"
	f := newFixture(t)
	originalArchive := watchChain
	candidate := strings.ReplaceAll(watchChain, `"run-207"`, `"run-999"`)
	archivedPath := f.path("archived", id)
	activePath := f.path("active", id)
	siblingPath := f.path("active", sibling)
	writeFile(t, archivedPath, originalArchive)
	writeFile(t, activePath, candidate)
	writeFile(t, siblingPath, watchChain)
	siblingPlan := f.compile(t, sibling, watchChain)
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	entries, err := syncWithDeadline(t, m)
	wantError(t, err, watch.ErrWatchAlreadyExists)
	assertIDs(t, entries, sibling)
	assertLoads(t, spy, loadCall{sibling, siblingPath, siblingPlan})
	assertBytes(t, archivedPath, originalArchive)
	assertBytes(t, activePath, candidate)
	assertNoUnit(t, f, id)
	assertNoUnit(t, f, sibling)
}

func testSpecialFileSync(t *testing.T) {
	t.Parallel()
	const special, sibling = "a", "z"
	f := newFixture(t)
	specialPath := f.path("active", special)
	if runtime.GOOS == "windows" {
		must(t, os.MkdirAll(specialPath, 0o700))
	} else {
		must(t, os.MkdirAll(filepath.Dir(specialPath), 0o700))
		cmd := exec.Command("mkfifo", specialPath)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("mkfifo %s: %v: %s", specialPath, err, out)
		}
	}
	siblingPath := f.path("active", sibling)
	writeFile(t, siblingPath, watchChain)
	siblingPlan := f.compile(t, sibling, watchChain)
	spy := &loaderSpy{}
	m := f.manager(t, spy)
	entries, err := syncWithDeadline(t, m)
	if err == nil || !strings.Contains(err.Error(), special+hclSuffix) {
		t.Fatalf("SyncActive error = %v, want per-file error naming %s", err, special+hclSuffix)
	}
	assertIDs(t, entries, sibling)
	assertLoads(t, spy, loadCall{sibling, siblingPath, siblingPlan})
	entries, err = syncWithDeadline(t, m)
	if err == nil || !strings.Contains(err.Error(), special+hclSuffix) {
		t.Fatalf("second SyncActive error = %v, want per-file error naming %s", err, special+hclSuffix)
	}
	assertIDs(t, entries)
	assertLoads(t, spy, loadCall{sibling, siblingPath, siblingPlan})
}

func testRootContainment(t *testing.T) {
	t.Parallel()
	t.Run("Archive redirected archived", func(t *testing.T) {
		const id = "contained-archive"
		f := newFixture(t)
		before := f.seedActive(t, id)
		outside := t.TempDir()
		keep := filepath.Join(outside, "keep.txt")
		writeFile(t, keep, "outside bytes")
		if !makeSymlink(t, outside, filepath.Join(f.root, "archived")) {
			return
		}
		m := f.manager(t, nil)
		err := m.Archive(t.Context(), id, "should be contained")
		if err == nil {
			t.Fatal("Archive through redirected archived/ succeeded")
		}
		assertBytes(t, keep, "outside bytes")
		assertAbsent(t, filepath.Join(outside, id+hclSuffix))
		assertBytes(t, before.SourcePath, watchChain)
		assertUnitRecord(t, f, before)
	})
	t.Run("Add redirected active", func(t *testing.T) {
		const id = "contained-add"
		for _, online := range []bool{false, true} {
			t.Run(fmt.Sprintf("online=%t", online), func(t *testing.T) {
				f := newFixture(t)
				outside := t.TempDir()
				keep := filepath.Join(outside, "keep.txt")
				writeFile(t, keep, "outside bytes")
				if !makeSymlink(t, outside, filepath.Join(f.root, "active")) {
					return
				}
				input := f.source(t, id+hclSuffix, watchChain)
				spy := &loaderSpy{}
				var loader watch.UnitLoader = spy
				if !online {
					loader = nil
				}
				m := f.manager(t, loader)
				_, err := m.Add(t.Context(), input, id)
				if err == nil {
					t.Fatal("Add through redirected active/ succeeded")
				}
				assertBytes(t, keep, "outside bytes")
				assertAbsent(t, filepath.Join(outside, id+hclSuffix))
				assertNoUnit(t, f, id)
				assertLoads(t, spy)
			})
		}
	})
}

func testWindowsRenamePreservesDestination(t *testing.T) {
	t.Parallel()
	const id = "rename-guard"
	f := newFixture(t)
	before := f.seedActive(t, id)
	archivedPath := f.path("archived", id)
	writeFile(t, archivedPath, "prior archived bytes")
	m := f.manager(t, nil)
	if runtime.GOOS == "windows" {
		held, err := os.Open(before.SourcePath)
		must(t, err)
		defer func() { _ = held.Close() }()
		if err := m.Archive(t.Context(), id, "should fail while source is held"); err == nil {
			t.Fatal("Archive succeeded while active source was held open")
		}
	} else {
		must(t, os.Remove(archivedPath))
		must(t, os.MkdirAll(archivedPath, 0o700))
		writeFile(t, filepath.Join(archivedPath, "sentinel.txt"), "keep destination")
		if err := m.Archive(t.Context(), id, "should fail over non-empty destination"); err == nil {
			t.Fatal("Archive replaced a non-empty archived directory")
		}
		assertBytes(t, filepath.Join(archivedPath, "sentinel.txt"), "keep destination")
		assertBytes(t, before.SourcePath, watchChain)
		assertUnitRecord(t, f, before)
		return
	}
	assertBytes(t, before.SourcePath, watchChain)
	assertBytes(t, archivedPath, "prior archived bytes")
	assertUnitRecord(t, f, before)
}

func testAddFallbackCompensation(t *testing.T) {
	t.Parallel()
	const id = "compensated-add"
	f := newFixture(t)
	input := f.source(t, id+hclSuffix, watchChain)
	upsertErr := errors.New("injected fallback upsert failure")
	units := &unitStoreSpy{UnitStore: f.units, upsertErr: upsertErr}
	loader := newLiveLoader()
	m := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: units, Registry: f.registry, Loader: loader, Now: watchTime,
	})
	var reentrantErr error
	loader.onUnload = func(ctx context.Context, unitID string) {
		reentrantErr = m.Archive(ctx, unitID, "reentrant rollback")
	}
	_, err := m.Add(t.Context(), input, id)
	wantError(t, err, upsertErr)
	if loader.isLive(id) {
		t.Fatal("failed fallback upsert left a live loader registration")
	}
	if reentrantErr == nil || !errors.Is(reentrantErr, watch.ErrWatchNotFound) {
		t.Fatalf("reentrant retirement callback = %v, want ErrWatchNotFound without deadlock", reentrantErr)
	}
	assertNoUnit(t, f, id)
	assertAbsent(t, f.path("active", id))
	assertAbsent(t, f.path("archived", id))
	assertAbsent(t, f.meta(id))
	entry, err := m.Add(t.Context(), input, id)
	must(t, err)
	if !loader.isLive(id) {
		t.Fatal("retry did not register the live unit")
	}
	assertActiveAdd(t, f, id, entry, f.compile(t, id, watchChain).PlanRevision)
}

func testArchiveRejectsNonFile(t *testing.T) {
	t.Parallel()
	const id = "directory-source"
	f := newFixture(t)
	before := f.seedActive(t, id)
	must(t, os.Remove(before.SourcePath))
	must(t, os.MkdirAll(before.SourcePath, 0o700))
	sentinel := filepath.Join(before.SourcePath, "sentinel.txt")
	writeFile(t, sentinel, "keep directory")
	m := f.manager(t, nil)
	err := m.Archive(t.Context(), id, "should reject directory")
	if err == nil {
		t.Fatal("Archive moved a directory as a watch source")
	}
	assertBytes(t, sentinel, "keep directory")
	info, statErr := os.Lstat(before.SourcePath)
	must(t, statErr)
	if !info.IsDir() {
		t.Fatalf("active source %s is no longer a directory", before.SourcePath)
	}
	assertAbsent(t, f.path("archived", id))
	assertAbsent(t, f.meta(id))
	assertUnitRecord(t, f, before)
}

func testConstructorTypedNil(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var nilUnits *store.MemStore
	if _, err := watch.NewManager(watch.ManagerOptions{RootDir: f.root, Units: nilUnits, Registry: f.registry}); err == nil {
		t.Fatal("NewManager accepted typed nil UnitStore")
	}
	var nilEngine *engine.Engine
	m, err := watch.NewManager(watch.ManagerOptions{
		RootDir: f.root, Units: f.units, Registry: f.registry, Loader: nilEngine,
	})
	must(t, err)
	entries, err := m.SyncActive(t.Context())
	wantError(t, err, watch.ErrNilLoader)
	if entries != nil {
		t.Fatalf("typed nil loader SyncActive = %v, want nil entries", entries)
	}
}

type gatedUnitStore struct {
	store.UnitStore
	gateID  string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *gatedUnitStore) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	if rec.UnitID == s.gateID {
		s.once.Do(func() { close(s.entered) })
		select {
		case <-s.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.UnitStore.UpsertUnit(ctx, rec)
}

type liveLoader struct {
	mu       sync.Mutex
	live     map[string]bool
	onUnload func(context.Context, string)
}

func newLiveLoader() *liveLoader {
	return &liveLoader{live: make(map[string]bool)}
}

func (l *liveLoader) LoadUnit(_ context.Context, id, _ string, plan *lang.CompiledPlan) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if plan == nil {
		return errors.New("loader received nil plan")
	}
	if l.live[id] {
		return fmt.Errorf("duplicate live registration for %q", id)
	}
	l.live[id] = true
	return nil
}

func (l *liveLoader) UnloadUnit(ctx context.Context, id, _ string) error {
	if l.onUnload != nil {
		l.onUnload(ctx, id)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.live, id)
	return nil
}

func (l *liveLoader) isLive(id string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.live[id]
}

type cancelAfterLoadLoader struct {
	inner  watch.UnitLoader
	cancel context.CancelFunc
}

func (l *cancelAfterLoadLoader) LoadUnit(ctx context.Context, id, path string, plan *lang.CompiledPlan) error {
	if err := l.inner.LoadUnit(ctx, id, path, plan); err != nil {
		return err
	}
	l.cancel()
	return nil
}

func (l *cancelAfterLoadLoader) UnloadUnit(ctx context.Context, id, reason string) error {
	return l.inner.UnloadUnit(ctx, id, reason)
}

type countingLoader struct {
	inner watch.UnitLoader
	loads atomic.Int32
}

func (l *countingLoader) LoadUnit(ctx context.Context, id, path string, plan *lang.CompiledPlan) error {
	if err := l.inner.LoadUnit(ctx, id, path, plan); err != nil {
		return err
	}
	l.loads.Add(1)
	return nil
}

func (l *countingLoader) UnloadUnit(ctx context.Context, id, reason string) error {
	return l.inner.UnloadUnit(ctx, id, reason)
}

func makeSymlink(t *testing.T, target, link string) bool {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(link), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Logf("symlink not supported: %v", err)
		return false
	}
	return true
}

func writeArchiveMeta(t *testing.T, path, reason string, at time.Time) string {
	t.Helper()
	raw, err := json.MarshalIndent(struct {
		RetireReason string    `json:"retire_reason"`
		ArchivedAt   time.Time `json:"archived_at"`
	}{RetireReason: reason, ArchivedAt: at}, "", "  ")
	must(t, err)
	raw = append(raw, '\n')
	writeFile(t, path, string(raw))
	return string(raw)
}

func TestWatchManager_MirroredDirectoryAdversarial(t *testing.T) {
	// Probe 1: move a loaded watch, sync again, then archive it without reloading it during the move.
	// Probe 2: reject duplicate IDs across paths in both a fresh and an already loaded manager.
	// Probe 3: inspect files and store rows independently of the manager's returned entries.
	// Probe 4: replay archive after a simulated crash and check rejection leaves moved state intact.
	// Probe 5: feed real HCL files to the offline and online manager constructors.
	t.Parallel()
	t.Run("offline_add", func(t *testing.T) { testMirroredAdd(t, false) })
	t.Run("online_add_preserves_loader_row", func(t *testing.T) { testMirroredAdd(t, true) })
	t.Run("fresh_conflict", func(t *testing.T) { testMirroredConflict(t, false) })
	t.Run("already_loaded_conflict", func(t *testing.T) { testMirroredConflict(t, true) })
	t.Run("archive", func(t *testing.T) { testMirroredArchive(t, false) })
	t.Run("crash_archive", func(t *testing.T) { testMirroredArchive(t, true) })
	t.Run("move", testMirroredMove)
}

func testMirroredAdd(t *testing.T, online bool) {
	t.Helper()
	f := newFixture(t)
	const id = "mirrored"
	const dir = "/ops/ci"
	wantPath := f.path(filepath.Join("active", "ops", "ci"), id)
	source := f.source(t, id+hclSuffix, watchChain)
	plan := f.compile(t, id, watchChain)
	var loader watch.UnitLoader
	want := store.UnitRecord{UnitID: id, PlanRevision: plan.PlanRevision, SourcePath: wantPath, Status: store.UnitStatusActive,
		DirPath: dir, Visibility: store.VisibilityInternal, AuthzEpoch: 1, CreatedAt: watchTime(), UpdatedAt: watchTime()}
	if online {
		want.CreatedAt = watchTime().Add(-time.Hour)
		want.AuthzEpoch = 17
		loader = &loaderSpy{onLoad: func(ctx context.Context, call loadCall) error {
			row := want
			row.DirPath, row.Visibility = "/", store.VisibilityPrivate
			row.UnitID, row.SourcePath, row.PlanRevision = call.id, call.path, call.plan.PlanRevision
			return f.units.UpsertUnit(ctx, row)
		}}
	}
	m := newManager(t, watch.ManagerOptions{RootDir: f.root, Units: f.units, Dirs: f.units, Registry: f.registry, Loader: loader, Now: watchTime})
	assertAbsent(t, wantPath)
	assertNoUnit(t, f, id)
	entry, err := m.AddWithOptions(t.Context(), watch.AddOptions{SourcePath: source, UnitID: id, DirPath: dir + "/", Visibility: want.Visibility})
	must(t, err)
	assertBytes(t, wantPath, watchChain)
	assertAbsent(t, f.path("active", id))
	assertUnitRecord(t, f, want)
	assertMirroredEntry(t, entry, want)
	entries, err := f.manager(t, nil).List(t.Context())
	must(t, err)
	assertIDs(t, entries, id)
	assertMirroredEntry(t, entries[0], want)
}

func testMirroredConflict(t *testing.T, alreadyLoaded bool) {
	t.Helper()
	f := newFixture(t)
	loader := mirroredLoader(f)
	m := f.manager(t, loader)
	const id = "dupe"
	first := f.path(filepath.Join("active", "a"), id)
	duplicate := f.path(filepath.Join("active", "b"), id)
	valid := f.path(filepath.Join("active", "c"), "valid")
	writeFile(t, first, watchChain)
	if alreadyLoaded {
		_, err := m.SyncActive(t.Context())
		must(t, err)
	}
	writeFile(t, duplicate, watchChain+"\n# different source\n")
	writeFile(t, valid, watchChain)
	_, err := m.SyncActive(t.Context())
	if !errors.Is(err, watch.ErrWatchAlreadyExists) {
		t.Fatalf("cross-directory duplicate: got %v, want %v", err, watch.ErrWatchAlreadyExists)
	}
	for id, path := range map[string]string{id: first, "valid": valid} {
		rec := getUnit(t, f, id)
		wantDir := "/" + filepath.Base(filepath.Dir(path))
		if rec.SourcePath != path || rec.DirPath != wantDir || rec.Visibility != store.VisibilityPrivate || rec.AuthzEpoch != 17 || !rec.CreatedAt.Equal(watchTime().Add(-time.Hour)) {
			t.Fatalf("existing/valid unit %q metadata not preserved: %+v", id, rec)
		}
	}
	assertLoadPaths(t, loader, first, valid)
	assertBytes(t, first, watchChain)
	assertBytes(t, duplicate, watchChain+"\n# different source\n")
}

func mirroredLoader(f watchFixture) *loaderSpy {
	return &loaderSpy{onLoad: func(ctx context.Context, call loadCall) error {
		return f.units.UpsertUnit(ctx, store.UnitRecord{UnitID: call.id, PlanRevision: call.plan.PlanRevision,
			SourcePath: call.path, Status: store.UnitStatusActive, AuthzEpoch: 17, Visibility: store.VisibilityPrivate,
			CreatedAt: watchTime().Add(-time.Hour), UpdatedAt: watchTime()})
	}}
}

func seedMirroredWatch(t *testing.T, f watchFixture, id string) store.UnitRecord {
	t.Helper()
	path := f.path(filepath.Join("active", "ops", "ci"), id)
	writeFile(t, path, watchChain)
	row := store.UnitRecord{UnitID: id, DirPath: "/ops/ci", SourcePath: path, PlanRevision: f.compile(t, id, watchChain).PlanRevision,
		Status: store.UnitStatusActive, AuthzEpoch: 17, Visibility: store.VisibilityPrivate,
		CreatedAt: watchTime().Add(-time.Hour), UpdatedAt: watchTime().Add(-time.Minute)}
	must(t, f.units.UpsertUnit(t.Context(), row))
	return row
}

func testMirroredArchive(t *testing.T, crash bool) {
	t.Helper()
	f := newFixture(t)
	before := seedMirroredWatch(t, f, "finish")
	loader := &loaderSpy{}
	m := f.manager(t, loader)
	const reason = "completed"
	if crash {
		must(t, f.units.ArchiveUnit(t.Context(), before.UnitID, reason, watchTime()))
		_, err := m.SyncActive(t.Context())
		must(t, err)
	} else {
		must(t, m.Archive(t.Context(), before.UnitID, reason))
	}
	assertLoads(t, loader)
	assertAbsent(t, filepath.Join(f.root, "active", "ops"))
	info, err := os.Stat(filepath.Join(f.root, "active"))
	must(t, err)
	if !info.IsDir() {
		t.Fatalf("active root was not preserved: %v", info)
	}
	assertArchived(t, f, m, before, reason, watchTime())
	_, err = f.manager(t, loader).SyncActive(t.Context())
	must(t, err)
	assertLoads(t, loader)
	assertArchived(t, f, m, before, reason, watchTime())
}

func testMirroredMove(t *testing.T) {
	t.Helper()
	f := newFixture(t)
	loader := mirroredLoader(f)
	m := f.manager(t, loader)
	before := seedMirroredWatch(t, f, "move")
	// Keep the seeded metadata intact when the loader loads this watch from disk.
	loader.onLoad = func(context.Context, loadCall) error { return nil }
	_, err := m.SyncActive(t.Context())
	must(t, err)
	assertUnitRecord(t, f, before)
	entry, err := m.MoveUnit(t.Context(), before.UnitID, "/ops/sofa")
	must(t, err)
	want := before
	want.DirPath, want.SourcePath, want.UpdatedAt = "/ops/sofa", f.path(filepath.Join("active", "ops", "sofa"), before.UnitID), watchTime()
	assertMirroredEntry(t, entry, want)
	assertUnitRecord(t, f, want)
	assertBytes(t, want.SourcePath, watchChain)
	assertAbsent(t, filepath.Dir(before.SourcePath))
	_, err = m.SyncActive(t.Context())
	must(t, err)
	assertLoadPaths(t, loader, before.SourcePath)
	_, err = m.MoveUnit(t.Context(), before.UnitID, "../bad")
	if err == nil {
		t.Fatal("accepted a directory outside active root")
	}
	assertUnitRecord(t, f, want)
	assertBytes(t, want.SourcePath, watchChain)
	must(t, m.Archive(t.Context(), before.UnitID, "finished"))
	archived := getUnit(t, f, before.UnitID)
	_, err = m.MoveUnit(t.Context(), before.UnitID, "/new")
	if err == nil {
		t.Fatal("moved an archived watch")
	}
	assertUnitRecord(t, f, archived)
	assertBytes(t, f.path("archived", before.UnitID), watchChain)
	assertAbsent(t, filepath.Join(f.root, "active", "new"))
}

func assertMirroredEntry(t *testing.T, entry watch.WatchEntry, row store.UnitRecord) {
	t.Helper()
	if entry.DirPath != row.DirPath || entry.Visibility != row.Visibility {
		t.Fatalf("entry directory/visibility = %q/%q; want %q/%q", entry.DirPath, entry.Visibility, row.DirPath, row.Visibility)
	}
	assertEntry(t, entry, row)
}

func assertLoadPaths(t *testing.T, loader *loaderSpy, want ...string) {
	t.Helper()
	calls := loader.calls()
	got := make([]string, 0, len(calls))
	for _, call := range calls {
		got = append(got, call.path)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("load paths = %q, want %q", got, want)
	}
}

// moduleResolverSpy supplies an offline snapshot and records compilation attempts independently of the loader.
type moduleResolverSpy struct {
	base    string
	calls   []string
	failure error
}

func (s *moduleResolverSpy) Resolve(ctx context.Context, _ string, raw string) (lang.ResolvedModule, error) {
	s.calls = append(s.calls, raw)
	if s.failure != nil {
		return lang.ResolvedModule{}, s.failure
	}
	return (lang.LocalModuleResolver{AllowedRoot: s.base}).Resolve(ctx, s.base, "./installed")
}

func TestWatchModuleResolver(t *testing.T) {
	const raw = "git::https://modules.example.invalid/team/watch.git?ref=stable"
	const child = `output "marker" { value = "watch-offline" }` + "\n"
	f := newFixture(t)
	path := f.source(t, "watch.nerv.hcl", `module "remote" { source = "`+raw+`" }`+"\n")
	writeFile(t, filepath.Join(f.inputs, "installed", "child.nerv.hcl"), child)
	resolver := &moduleResolverSpy{base: f.inputs}
	opts := watch.ManagerOptions{RootDir: f.root, Units: f.units, Registry: f.registry, ModuleResolver: resolver}
	entry, err := newManager(t, opts).Add(t.Context(), path, "remote")
	t.Logf("watch add: %+v, %v", entry, err)
	must(t, err)
	if !slices.Equal(resolver.calls, []string{raw}) || entry.PlanRevision == "" {
		t.Fatalf("add: %+v; calls: %v", entry, resolver.calls)
	}
	loader := &loaderSpy{}
	opts.Loader = loader
	resolver.failure = errors.New("fixture cache digest changed")
	mgr := newManager(t, opts)
	if _, err := mgr.SyncActive(t.Context()); err == nil || !strings.Contains(err.Error(), resolver.failure.Error()) || len(loader.calls()) != 0 {
		t.Fatalf("sync on corrupt cache: %v, loads=%v", err, loader.calls())
	}
	resolver.failure = nil
	_, err = mgr.SyncActive(t.Context())
	must(t, err)
	calls := loader.calls()
	if !slices.Equal(resolver.calls, []string{raw, raw, raw}) || len(calls) != 1 || calls[0].plan == nil || calls[0].plan.PlanRevision != entry.PlanRevision || !slices.ContainsFunc(calls[0].plan.ExpandedSourceFiles, func(f lang.PlanSourceFile) bool { return f.Content == child }) {
		t.Fatalf("retry did not load the original expanded plan: resolver=%v, loads=%v", resolver.calls, calls)
	}
}

// --- QC regression coverage for cutover blockers ---

const qcGateTimeoutV1 = watchChain + sharedGate + `
timeout "t" {
  while = gate.shared.ready
  after = "30m"
}
reflex "sofa_new_run" "timer_action" {
  on = timeout.t.expired
}
`

func qcStatusEvent(id string, observed time.Time) protocol.EventEnvelope {
	return protocol.EventEnvelope{
		EventID:      id,
		RootEventIDs: []string{id},
		SignalType:   "sofa_run_event",
		SignalName:   "watch_207",
		ResourceKey:  "run-207",
		ObservedAt:   observed,
		Payload:      []byte(`{"status":"waiting","run_id":"run-207","seq":1}`),
	}
}

type qcRunner struct {
	mu     sync.Mutex
	writes []spi.ActionRequest
}

func (r *qcRunner) Kind() string { return "local" }

func (r *qcRunner) Execute(_ context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	r.mu.Lock()
	r.writes = append(r.writes, req)
	r.mu.Unlock()
	return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusSucceeded}, nil
}

func (r *qcRunner) Reconcile(_ context.Context, op, _ string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{OperationID: op, Status: spi.ActionStatusSucceeded}, nil
}

func (r *qcRunner) writeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.writes)
}

type qcCollectorHost struct {
	mu     sync.Mutex
	active map[string]bool
}

func newQCCCollectorHost() *qcCollectorHost {
	return &qcCollectorHost{active: make(map[string]bool)}
}

func (*qcCollectorHost) Kind() string { return "qc-test" }

func (h *qcCollectorHost) Start(_ context.Context, spec spi.CollectorSpec, _ spi.EventSink) error {
	h.mu.Lock()
	h.active[spec.ID] = true
	h.mu.Unlock()
	return nil
}

func (h *qcCollectorHost) Stop(_ context.Context, collectorID string) error {
	h.mu.Lock()
	delete(h.active, collectorID)
	h.mu.Unlock()
	return nil
}

func (*qcCollectorHost) Close(context.Context) error { return nil }

func (h *qcCollectorHost) has(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.active[id]
}

func (h *qcCollectorHost) ids() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, 0, len(h.active))
	for id := range h.active {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

type engineWatchLoader struct {
	eng *engine.Engine
	mu  sync.Mutex
	cut []cutoverCall
}

func (l *engineWatchLoader) LoadUnit(ctx context.Context, id, path string, plan *lang.CompiledPlan) error {
	return l.eng.LoadUnit(ctx, id, path, plan)
}

func (l *engineWatchLoader) UnloadUnit(ctx context.Context, id, reason string) error {
	return l.eng.UnloadUnit(ctx, id, reason)
}

func (l *engineWatchLoader) CutoverUnit(ctx context.Context, id, path string, plan *lang.CompiledPlan) error {
	l.mu.Lock()
	l.cut = append(l.cut, cutoverCall{id: id, path: path, plan: plan})
	l.mu.Unlock()
	_, err := l.eng.CutoverUnit(ctx, id, path, plan)
	return err
}

func (l *engineWatchLoader) ResumeCutoverCleanup(ctx context.Context, id string) error {
	return l.eng.ResumeCutoverCleanup(ctx, id)
}

func (l *engineWatchLoader) cutoverCalls() []cutoverCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.cut)
}

type qcHookStore struct {
	store.Store
	mu             sync.Mutex
	onUpsert       func(store.UnitRecord)
	failDeleteOnce bool
	deleteFailures int
}

func (s *qcHookStore) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	if err := s.Store.UpsertUnit(ctx, rec); err != nil {
		return err
	}
	s.mu.Lock()
	hook := s.onUpsert
	s.mu.Unlock()
	if hook != nil {
		hook(rec)
	}
	return nil
}

func (s *qcHookStore) DeleteReminder(ctx context.Context, actorType, actorID, name string) error {
	s.mu.Lock()
	if s.failDeleteOnce {
		s.failDeleteOnce = false
		s.deleteFailures++
		s.mu.Unlock()
		return errors.New("injected one-shot cleanup failure")
	}
	s.mu.Unlock()
	return s.Store.DeleteReminder(ctx, actorType, actorID, name)
}

func (s *qcHookStore) setOnUpsert(fn func(store.UnitRecord)) {
	s.mu.Lock()
	s.onUpsert = fn
	s.mu.Unlock()
}

func (s *qcHookStore) armDeleteFailure() {
	s.mu.Lock()
	s.failDeleteOnce = true
	s.mu.Unlock()
}

type qcPauseGetStore struct {
	store.Store
	pauseOn int
	calls   atomic.Int32
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (s *qcPauseGetStore) GetUnit(ctx context.Context, unitID string) (store.UnitRecord, bool, error) {
	if int(s.calls.Add(1)) == s.pauseOn {
		s.once.Do(func() {
			close(s.entered)
			<-s.release
		})
	}
	return s.Store.GetUnit(ctx, unitID)
}

type qcReadFailStore struct {
	store.Store
	loaded atomic.Bool
	failed atomic.Bool
}

func (s *qcReadFailStore) GetUnit(ctx context.Context, unitID string) (store.UnitRecord, bool, error) {
	if s.loaded.Load() && s.failed.CompareAndSwap(false, true) {
		return store.UnitRecord{}, false, errors.New("injected one-shot read-back failure")
	}
	return s.Store.GetUnit(ctx, unitID)
}

func newQCEngine(t *testing.T, s store.Store, host spi.CollectorHost, runner spi.ActionRunner, now *time.Time) *engine.Engine {
	t.Helper()
	e, err := engine.NewEngine(engine.EngineConfig{
		Store:      s,
		Collectors: host,
		Runner:     runner,
		Now:        func() time.Time { return *now },
	})
	must(t, err)
	return e
}

func qcLocalRunner(t *testing.T, runner spi.ActionRunner) *local.LocalActionRunner {
	t.Helper()
	localRunner, err := local.NewLocalActionRunner(local.ActionRunnerOptions{})
	must(t, err)
	must(t, localRunner.RegisterHandler("sofa", "sofa_new_run", runner))
	return localRunner
}

func seedQCUnit(t *testing.T, f watchFixture, units store.UnitStore, id, source string, epoch uint64) (store.UnitRecord, string) {
	t.Helper()
	activePath := f.path("active", id)
	writeFile(t, activePath, source)
	rec := store.UnitRecord{
		UnitID:       id,
		PlanRevision: f.compile(t, id, source).PlanRevision,
		SourcePath:   activePath,
		Status:       store.UnitStatusActive,
		AuthzEpoch:   epoch,
		CreatedAt:    watchTime(),
		UpdatedAt:    watchTime(),
		DirPath:      "/",
	}
	must(t, units.UpsertUnit(t.Context(), rec))
	return rec, activePath
}

func TestWatchManager_QC004CommitOutcome(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"cancel_after_upsert", "one_shot_cleanup_error"} {
		t.Run(mode, func(t *testing.T) {
			const id = "qc004-unit"
			f := newFixture(t)
			base := store.NewMemStore()
			t.Cleanup(func() { must(t, base.Close()) })
			v2Source := strings.Replace(qcGateTimeoutV1, `after = "30m"`, `after = "15m"`, 1)
			before, activePath := seedQCUnit(t, f, base, id, qcGateTimeoutV1, 7)
			planV2 := f.compile(t, id, v2Source)
			start := watchTime()
			now := start
			hooked := &qcHookStore{Store: base}
			host := newQCCCollectorHost()
			runner := &qcRunner{}
			e := newQCEngine(t, hooked, host, qcLocalRunner(t, runner), &now)
			loader := &engineWatchLoader{eng: e}
			m := newManager(t, watch.ManagerOptions{
				RootDir: f.root, Units: hooked, Registry: f.registry, Loader: loader, Now: watchTime,
			})
			entries, err := syncWithDeadline(t, m)
			must(t, err)
			assertIDs(t, entries, id)
			legacyID := engine.UnitCollectorID(id, "signal.sofa_run_event.watch_207")
			if !host.has(legacyID) {
				t.Fatalf("v1 collector %q not active: %v", legacyID, host.ids())
			}
			must(t, e.IngestEvent(t.Context(), id, qcStatusEvent("v1-ready", now)))
			gateActors, err := base.ListActors(t.Context(), "gate")
			must(t, err)
			timeoutActors, err := base.ListActors(t.Context(), "timeout")
			must(t, err)
			if len(gateActors) == 0 || len(timeoutActors) == 0 {
				t.Fatalf("v1 state was not created: gates=%v timeouts=%v", gateActors, timeoutActors)
			}
			reminders, err := base.ListDueReminders(t.Context(), now.Add(48*time.Hour))
			must(t, err)
			if len(reminders) == 0 {
				t.Fatal("v1 timer reminder was not armed")
			}

			ctx := t.Context()
			cancel := func() {}
			if mode == "cancel_after_upsert" {
				ctx, cancel = context.WithCancel(t.Context())
				hooked.setOnUpsert(func(rec store.UnitRecord) {
					if rec.PlanRevision == planV2.PlanRevision && rec.Status == store.UnitStatusActive {
						cancel()
					}
				})
			} else {
				hooked.armDeleteFailure()
			}
			entry, err := m.UpdateUnit(ctx, id, []byte(v2Source))
			cancel()
			must(t, err)
			if entry.PlanRevision != planV2.PlanRevision || entry.AuthzEpoch != before.AuthzEpoch+1 {
				t.Fatalf("update entry = %+v, want revision %s epoch %d", entry, planV2.PlanRevision, before.AuthzEpoch+1)
			}
			assertBytes(t, activePath, v2Source)
			rec, found, err := base.GetUnit(t.Context(), id)
			must(t, err)
			if !found || rec.PlanRevision != planV2.PlanRevision || rec.AuthzEpoch != before.AuthzEpoch+1 {
				t.Fatalf("persisted record = %+v found=%v, want revision %s epoch %d", rec, found, planV2.PlanRevision, before.AuthzEpoch+1)
			}
			v2CollectorID := engine.CutoverCollectorID(id, "signal.sofa_run_event.watch_207", planV2.PlanRevision)
			if !host.has(v2CollectorID) || host.has(legacyID) {
				t.Fatalf("active collectors after commit = %v, want only %q", host.ids(), v2CollectorID)
			}
			gateActors, err = base.ListActors(t.Context(), "gate")
			must(t, err)
			timeoutActors, err = base.ListActors(t.Context(), "timeout")
			must(t, err)
			if len(gateActors) != 0 || len(timeoutActors) != 0 {
				t.Fatalf("v1 actors survived committed cutover: gates=%v timeouts=%v", gateActors, timeoutActors)
			}
			reminders, err = base.ListDueReminders(t.Context(), now.Add(48*time.Hour))
			must(t, err)
			if len(reminders) != 0 {
				t.Fatalf("v1 reminders survived committed cutover: %+v", reminders)
			}
			callsBefore := len(loader.cutoverCalls())
			if _, err := syncWithDeadline(t, m); err != nil {
				t.Fatal(err)
			}
			if calls := len(loader.cutoverCalls()); calls != callsBefore {
				t.Fatalf("resync repeated cutover: got %d calls, want %d", calls, callsBefore)
			}
			rec, found, err = base.GetUnit(t.Context(), id)
			must(t, err)
			if !found || rec.AuthzEpoch != before.AuthzEpoch+1 {
				t.Fatalf("resync changed epoch: %+v found=%v", rec, found)
			}
		})
	}
}

func TestWatchManager_QC009OfflineRestart(t *testing.T) {
	t.Parallel()
	const id = "qc009-unit"
	dbPath := filepath.Join(t.TempDir(), "nerv.db")
	st, err := local.OpenSQLiteStore(t.Context(), dbPath)
	must(t, err)
	t.Cleanup(func() { must(t, st.Close()) })
	f := newFixture(t)
	v2Source := strings.Replace(qcGateTimeoutV1, `after = "30m"`, `after = "15m"`, 1)
	_, activePath := seedQCUnit(t, f, st, id, qcGateTimeoutV1, 7)
	start := watchTime()
	now := start
	host1 := newQCCCollectorHost()
	runner1 := &qcRunner{}
	e1 := newQCEngine(t, st, host1, qcLocalRunner(t, runner1), &now)
	m1 := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: st, Registry: f.registry, Loader: &engineWatchLoader{eng: e1}, Now: watchTime,
	})
	if _, err := syncWithDeadline(t, m1); err != nil {
		t.Fatal(err)
	}
	must(t, e1.IngestEvent(t.Context(), id, qcStatusEvent("v1-ready", now)))
	timeoutActors, err := st.ListActors(t.Context(), "timeout")
	must(t, err)
	reminders, err := st.ListDueReminders(t.Context(), now.Add(48*time.Hour))
	must(t, err)
	if len(timeoutActors) == 0 || len(reminders) == 0 {
		t.Fatalf("v1 timer state not seeded: timeouts=%v reminders=%+v", timeoutActors, reminders)
	}

	offline := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: st, Registry: f.registry, Loader: nil, Now: watchTime,
	})
	entry, err := offline.UpdateUnit(t.Context(), id, []byte(v2Source))
	must(t, err)
	if entry.PlanRevision != f.compile(t, id, v2Source).PlanRevision {
		t.Fatalf("offline entry revision = %q", entry.PlanRevision)
	}
	assertBytes(t, activePath, v2Source)

	host2 := newQCCCollectorHost()
	runner2 := &qcRunner{}
	e2 := newQCEngine(t, st, host2, qcLocalRunner(t, runner2), &now)
	m2 := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: st, Registry: f.registry, Loader: &engineWatchLoader{eng: e2}, Now: watchTime,
	})
	if _, err := syncWithDeadline(t, m2); err != nil {
		t.Fatal(err)
	}
	rec, found, err := st.GetUnit(t.Context(), id)
	must(t, err)
	if !found || rec.AuthzEpoch != 8 || rec.PlanRevision != f.compile(t, id, v2Source).PlanRevision {
		t.Fatalf("fresh daemon record = %+v found=%v, want v2 epoch 8", rec, found)
	}
	gateActors, err := st.ListActors(t.Context(), "gate")
	must(t, err)
	timeoutActors, err = st.ListActors(t.Context(), "timeout")
	must(t, err)
	if len(gateActors) != 0 || len(timeoutActors) != 0 {
		t.Fatalf("v1 actor rows survived offline restart: gates=%v timeouts=%v", gateActors, timeoutActors)
	}
	reminders, err = st.ListDueReminders(t.Context(), now.Add(48*time.Hour))
	must(t, err)
	if len(reminders) != 0 {
		t.Fatalf("v1 reminders survived offline restart: %+v", reminders)
	}
	now = start.Add(30 * time.Minute)
	must(t, e2.TickNow(t.Context()))
	time.Sleep(50 * time.Millisecond)
	if writes := runner2.writeCount(); writes != 0 {
		t.Fatalf("old v1 due time triggered %d writes", writes)
	}
}

func TestWatchManager_QC011OfflineMetadataRace(t *testing.T) {
	t.Parallel()
	const id = "qc011-unit"
	dbPath := filepath.Join(t.TempDir(), "nerv.db")
	st, err := local.OpenSQLiteStore(t.Context(), dbPath)
	must(t, err)
	t.Cleanup(func() { must(t, st.Close()) })
	f := newFixture(t)
	_, activePath := seedQCUnit(t, f, st, id, watchChain, 7)
	now := watchTime()
	host := newQCCCollectorHost()
	e := newQCEngine(t, st, host, qcLocalRunner(t, &qcRunner{}), &now)
	online := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: st, Registry: f.registry, Loader: &engineWatchLoader{eng: e}, Now: watchTime,
	})
	if _, err := syncWithDeadline(t, online); err != nil {
		t.Fatal(err)
	}
	v2 := strings.Replace(watchChain, "run-207", "run-208", 1)
	v3 := strings.Replace(watchChain, "run-207", "run-209", 1)
	pause := &qcPauseGetStore{Store: st, pauseOn: 2, entered: make(chan struct{}), release: make(chan struct{})}
	offline := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: pause, Registry: f.registry, Loader: nil, Now: watchTime,
	})
	done := make(chan error, 1)
	go func() {
		_, err := offline.UpdateUnit(context.Background(), id, []byte(v2))
		done <- err
	}()
	awaitQC(t, pause.entered, "offline update after v2 rename")
	if _, err := syncWithDeadline(t, online); err != nil {
		t.Fatal(err)
	}
	close(pause.release)
	must(t, awaitQCError(t, done, "offline update completion"))
	assertBytes(t, activePath, v2)
	rec, found, err := st.GetUnit(t.Context(), id)
	must(t, err)
	if !found || rec.AuthzEpoch != 8 || rec.PlanRevision != f.compile(t, id, v2).PlanRevision {
		t.Fatalf("after racing publication record = %+v found=%v, want v2 epoch 8", rec, found)
	}
	if _, err := offline.UpdateUnit(t.Context(), id, []byte(v3)); err != nil {
		t.Fatal(err)
	}
	if _, err := syncWithDeadline(t, online); err != nil {
		t.Fatal(err)
	}
	rec, found, err = st.GetUnit(t.Context(), id)
	must(t, err)
	if !found || rec.AuthzEpoch != 9 || rec.PlanRevision != f.compile(t, id, v3).PlanRevision {
		t.Fatalf("subsequent update record = %+v found=%v, want v3 epoch 9", rec, found)
	}
}

func TestWatchManager_QC014ModuleOrigin(t *testing.T) {
	t.Parallel()
	const id = "qc014-unit"
	f := newFixture(t)
	sharedRoot := t.TempDir()
	moduleName := fmt.Sprintf("qc014-shared-%d", time.Now().UnixNano())
	writeFile(t, filepath.Join(sharedRoot, moduleName, "main.nerv.hcl"), `signal "sofa_run_event" "shared_sig" {
  run_id = "run-shared"
}
`)
	v2 := fmt.Sprintf(`module "shared_mod" {
  source = "./%s"
}
`, moduleName)
	_, activePath := seedQCUnit(t, f, f.units, id, watchChain, 7)
	spy := &cutoverLoaderSpy{loaderSpy: &loaderSpy{}}
	daemon := newManager(t, watch.ManagerOptions{
		RootDir: f.root, ModuleRoot: sharedRoot, Units: f.units, Registry: f.registry, Loader: spy, Now: watchTime,
	})
	if _, err := syncWithDeadline(t, daemon); err != nil {
		t.Fatal(err)
	}
	cli := newManager(t, watch.ManagerOptions{
		RootDir: f.root, ModuleRoot: sharedRoot, Units: f.units, Registry: f.registry, Loader: nil, Now: watchTime,
	})
	entry, err := cli.UpdateUnit(t.Context(), id, []byte(v2))
	must(t, err)
	assertBytes(t, activePath, v2)
	if _, err := syncWithDeadline(t, daemon); err != nil {
		t.Fatal(err)
	}
	calls := spy.cutoverCalls()
	if len(calls) != 1 {
		t.Fatalf("daemon cutover calls = %+v, want 1", calls)
	}
	if calls[0].plan == nil || calls[0].plan.PlanRevision != entry.PlanRevision {
		t.Fatalf("daemon compiled revision %v, CLI compiled %q", calls[0].plan, entry.PlanRevision)
	}
}

func TestWatchManager_QC015LoadedRevisionBaseline(t *testing.T) {
	t.Parallel()
	const id = "qc015-unit"
	f := newFixture(t)
	base := store.NewMemStore()
	t.Cleanup(func() { must(t, base.Close()) })
	wrapped := &qcReadFailStore{Store: base}
	loader := &cutoverLoaderSpy{loaderSpy: &loaderSpy{}}
	loader.onLoad = func(ctx context.Context, call loadCall) error {
		rec := store.UnitRecord{
			UnitID:       call.id,
			PlanRevision: call.plan.PlanRevision,
			SourcePath:   call.path,
			Status:       store.UnitStatusActive,
			AuthzEpoch:   1,
			CreatedAt:    watchTime(),
			UpdatedAt:    watchTime(),
			DirPath:      "/",
		}
		if err := base.UpsertUnit(ctx, rec); err != nil {
			return err
		}
		wrapped.loaded.Store(true)
		return nil
	}
	m := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: wrapped, Registry: f.registry, Loader: loader, Now: watchTime,
	})
	sourcePath := f.source(t, "qc015-v1.nerv.hcl", watchChain)
	if _, err := m.Add(t.Context(), sourcePath, id); err == nil || !strings.Contains(err.Error(), "injected one-shot read-back failure") {
		t.Fatalf("Add error = %v, want injected read-back failure", err)
	}
	if calls := loader.calls(); len(calls) != 1 || calls[0].plan.PlanRevision != f.compile(t, id, watchChain).PlanRevision {
		t.Fatalf("Add loader calls = %+v", calls)
	}
	v2 := strings.Replace(watchChain, "run-207", "run-208", 1)
	offline := newManager(t, watch.ManagerOptions{
		RootDir: f.root, Units: base, Registry: f.registry, Loader: nil, Now: watchTime,
	})
	entry, err := offline.UpdateUnit(t.Context(), id, []byte(v2))
	must(t, err)
	if _, err := syncWithDeadline(t, m); err != nil {
		t.Fatal(err)
	}
	calls := loader.cutoverCalls()
	if len(calls) != 1 {
		t.Fatalf("first SyncActive cutover calls = %+v, want 1", calls)
	}
	if calls[0].plan == nil || calls[0].plan.PlanRevision != entry.PlanRevision {
		t.Fatalf("first SyncActive cutover revision = %v, want %q", calls[0].plan, entry.PlanRevision)
	}
	if _, err := syncWithDeadline(t, m); err != nil {
		t.Fatal(err)
	}
	if again := loader.cutoverCalls(); len(again) != 1 {
		t.Fatalf("subsequent SyncActive repeated cutover: %+v", again)
	}
}

func awaitQC(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(4 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func awaitQCError(t *testing.T, ch <-chan error, desc string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(4 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
		return nil
	}
}
