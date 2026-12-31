package store_test

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/store/storetest"
)

func openMemStore(t *testing.T) (store.Store, func(*testing.T) store.Store) {
	t.Helper()
	s := store.NewMemStore()
	t.Cleanup(func() { memError(t, "close memory store", s.Close(), nil) })
	memEqual(t, "memory driver", s.Driver(), "memory")
	return s, nil
}

func TestMemStoreConformance(t *testing.T) {
	t.Parallel()
	storetest.RunStoreConformance(t, openMemStore)
}

func TestDirectoryConformanceHasNoSkips(t *testing.T) {
	t.Parallel()
	file, err := parser.ParseFile(token.NewFileSet(), filepath.Join("storetest", "conformance.go"), nil, 0)
	if err != nil {
		t.Fatalf("parse storetest/conformance.go: %v", err)
	}
	var target *ast.FuncDecl
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if ok && fn.Name.Name == "directoryAndGrantLifecycle" {
			target = fn
			break
		}
	}
	if target == nil {
		t.Fatal("directoryAndGrantLifecycle declaration not found")
	}
	ast.Inspect(target.Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		switch sel.Sel.Name {
		case "Skip", "Skipf", "SkipNow":
			t.Errorf("directoryAndGrantLifecycle must not call %s", sel.Sel.Name)
		}
		return true
	})
}

type memDirectoryProbe struct {
	*store.MemStore
	used atomic.Bool
}

func (p *memDirectoryProbe) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	p.used.Store(true)
	return p.MemStore.GetDirectory(ctx, path)
}

func (p *memDirectoryProbe) ListDirectories(ctx context.Context) ([]store.DirectoryRecord, error) {
	p.used.Store(true)
	return p.MemStore.ListDirectories(ctx)
}

func (p *memDirectoryProbe) UpsertDirectory(ctx context.Context, rec store.DirectoryRecord) error {
	p.used.Store(true)
	return p.MemStore.UpsertDirectory(ctx, rec)
}

func (p *memDirectoryProbe) UpsertGrant(ctx context.Context, grant store.DirectoryGrant) error {
	p.used.Store(true)
	return p.MemStore.UpsertGrant(ctx, grant)
}

func (p *memDirectoryProbe) DeleteGrant(ctx context.Context, dirPath string, pType store.PrincipalType, pID string) error {
	p.used.Store(true)
	return p.MemStore.DeleteGrant(ctx, dirPath, pType, pID)
}

func (p *memDirectoryProbe) ListGrants(ctx context.Context, dirPath string) ([]store.DirectoryGrant, error) {
	p.used.Store(true)
	return p.MemStore.ListGrants(ctx, dirPath)
}

func TestMemStoreDirectoryConformanceWithoutReopen(t *testing.T) {
	t.Parallel()
	var (
		mu     sync.Mutex
		probes []*memDirectoryProbe
	)
	storetest.RunStoreConformance(t, func(t *testing.T) (store.Store, func(*testing.T) store.Store) {
		s := store.NewMemStore()
		t.Cleanup(func() { memError(t, "close memory store", s.Close(), nil) })
		memEqual(t, "memory driver", s.Driver(), "memory")
		probe := &memDirectoryProbe{MemStore: s}
		mu.Lock()
		probes = append(probes, probe)
		mu.Unlock()
		return probe, nil
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		used := 0
		for _, probe := range probes {
			if probe.used.Load() {
				used++
			}
		}
		if used < 6 {
			t.Errorf("directory lifecycle stores exercised = %d, want >= 6", used)
		}
	})
}

func TestRegistry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := store.NewRegistry()
	want, _ := openMemStore(t)
	const driver, dsn = "memory", "opaque:dsn/?q=雪"
	calls := 0
	opener := func(gotCtx context.Context, gotDSN string) (store.Store, error) {
		calls++
		memEqual(t, "opener context", gotCtx == ctx, true)
		memEqual(t, "opener DSN", gotDSN, dsn)
		return want, nil
	}
	_, missingErr := r.Open(ctx, driver, dsn)
	err := r.Register(driver, opener)
	memEqual(t, "registration must not call the opener", calls, 0)
	memError(t, "unknown driver before registering", missingErr, store.ErrDriverNotFound)
	memError(t, "register memory opener", err, nil)
	memError(t, "register blank driver", r.Register(" \t", opener), store.ErrInvalidArgument)
	memError(t, "register nil opener", r.Register("nil-opener", nil), store.ErrInvalidArgument)
	_, err = r.Open(ctx, "nil-opener", dsn)
	memError(t, "invalid registration must not install driver", err, store.ErrDriverNotFound)

	other := store.NewRegistry()
	_, err = other.Open(ctx, driver, dsn)
	memError(t, "driver must not leak to another registry", err, store.ErrDriverNotFound)
	got, err := r.Open(ctx, driver, dsn)
	memError(t, "open registered driver", err, nil)
	memEqual(t, "open returns opener's handle", got == want, true)
	memEqual(t, "opener invocation count", calls, 1)

	openErr := errors.New("opener failed")
	memError(t, "register failing opener", r.Register("failure", func(context.Context, string) (store.Store, error) {
		return nil, openErr
	}), nil)
	_, err = r.Open(ctx, "failure", dsn)
	memError(t, "propagate opener failure", err, openErr)
}

func TestMemStore_Adversarial(t *testing.T) {
	// Probe 1: SiblingOperations interleaves staged state, actor listing, upsert and archive.
	// Probe 2: CompoundKeyIsolation reuses IDs and reminder names across concurrent scopes.
	// Probe 3: StateSerialization uses a fresh manager and independent expected values after a sibling mutation.
	// Probe 4: FaultAndAliasIsolation rejects invalid/canceled writes and mutates returned pointers and slices.
	// Probe 5: StateSerialization crosses the public constructor and JSON state boundary; no disk backend exists for memory.
	t.Parallel()
	t.Run("SiblingOperations", memSiblingOperations)
	t.Run("CompoundKeyIsolation", memCompoundKeys)
	t.Run("StateSerialization", memStateSerialization)
	t.Run("FaultAndAliasIsolation", memFaultAndAliasIsolation)
}

func memSiblingOperations(t *testing.T) {
	ctx := t.Context()
	s, _ := openMemStore(t)
	const id = "shared"
	m, err := s.StateManager("gate", id)
	memError(t, "open writer", err, nil)
	memError(t, "stage last key", m.Set(ctx, "only", "draft"), nil)
	memActors(t, s, "gate", []string{})

	u := memUnit(id)
	memError(t, "insert unit with overlapping ID", s.UpsertUnit(ctx, u), nil)
	memError(t, "save state", m.Save(ctx), nil)
	memActors(t, s, "gate", []string{id})
	memError(t, "stage last key deletion", m.Remove(ctx, "only"), nil)
	u.CreatedAt = u.CreatedAt.Add(time.Hour)
	u.PlanRevision, u.AuthzEpoch = "v2", 13
	memError(t, "upsert while actor has staged delete", s.UpsertUnit(ctx, u), nil)
	memActors(t, s, "gate", []string{id})
	memError(t, "commit last key deletion", m.Save(ctx), nil)
	memActors(t, s, "gate", []string{})
	memError(t, "save cursor with overlapping ID", s.SaveCursor(ctx, id, "cursor"), nil)
	at := u.UpdatedAt.Add(time.Microsecond)
	memError(t, "archive", s.ArchiveUnit(ctx, id, "first", at), nil)
	memError(t, "rearchive", s.ArchiveUnit(ctx, id, "second", at.Add(time.Hour)), nil)
	u.CreatedAt = memUnit(id).CreatedAt
	u.Status, u.RetireReason, u.UpdatedAt, u.ArchivedAt = store.UnitStatusArchived, "first", at, &at
	memEqual(t, "unit after sibling operations", memGetUnit(t, s, id), u)
	cursor, found, err := s.LoadCursor(ctx, id)
	memError(t, "read cursor after archive", err, nil)
	memEqual(t, "cursor found", found, true)
	memEqual(t, "cursor retained", cursor, "cursor")
}

func memCompoundKeys(t *testing.T) {
	s, _ := openMemStore(t)
	ctx := t.Context()
	_, err := s.StateManager("gate", "same")
	memError(t, "open actor", err, nil)
	at := memUnit("unused").UpdatedAt
	records := []store.ReminderRecord{
		{ActorType: "gate", ActorID: "other", Name: "same", DueAt: at, UpdatedAt: at, TickGen: 7},
		{ActorType: "gate", ActorID: "same", Name: "same", DueAt: at, UpdatedAt: at, TickGen: 8},
		{ActorType: "timeout", ActorID: "same", Name: "same", DueAt: at, UpdatedAt: at, TickGen: 9},
	}
	t.Run("ConcurrentWrites", func(t *testing.T) {
		for _, r := range records {
			t.Run(r.ActorType+"/"+r.ActorID, func(t *testing.T) {
				t.Parallel()
				m := memActor(t, s, r.ActorType, r.ActorID)
				memError(t, "stage same key", m.Set(t.Context(), "same", r.TickGen), nil)
				memError(t, "commit same key", m.Save(t.Context()), nil)
				memError(t, "upsert same reminder name", s.UpsertReminder(t.Context(), r), nil)
			})
		}
	})
	memError(t, "delete one compound reminder key", s.DeleteReminder(ctx, "gate", "same", "same"), nil)
	got, err := s.ListDueReminders(ctx, at)
	memError(t, "list surviving reminders", err, nil)
	memEqual(t, "surviving reminder keys and values", got, []store.ReminderRecord{records[0], records[2]})
	for _, r := range records {
		m := memActor(t, s, r.ActorType, r.ActorID)
		var got uint64
		memError(t, "get independent state value", m.Get(ctx, "same", &got), nil)
		memEqual(t, "state value for "+r.ActorType+"/"+r.ActorID, got, r.TickGen)
	}
	memActors(t, s, "gate", []string{"other", "same"})
	memActors(t, s, "timeout", []string{"same"})
}

func memStateSerialization(t *testing.T) {
	ctx := t.Context()
	s, _ := openMemStore(t)
	const typ, id, key = "timeout/雪", "../a'雪", "payload:\x00"
	writer, err := s.StateManager(typ, id)
	memError(t, "open state writer", err, nil)
	in := map[string][]string{"nested": {"quoted '雪'\n", "\x00"}}
	want := map[string][]string{"nested": {"quoted '雪'\n", "\x00"}}
	memError(t, "stage nested value", writer.Set(ctx, key, in), nil)
	in["nested"][0] = "mutated before save"
	memError(t, "commit nested value", writer.Save(ctx), nil)
	reader := memActor(t, s, typ, id)
	var out map[string][]string
	memError(t, "get nested committed value", reader.Get(ctx, key, &out), nil)
	memEqual(t, "value copied at Set", out, want)
	out["nested"][1] = "mutated after read"
	memError(t, "save sibling cursor", s.SaveCursor(ctx, id, "next"), nil)
	out = nil
	memError(t, "read state through fresh manager", memActor(t, s, typ, id).Get(ctx, key, &out), nil)
	memEqual(t, "value copied at Get", out, want)
}

func memFaultAndAliasIsolation(t *testing.T) {
	ctx := t.Context()
	s, _ := openMemStore(t)
	u := memUnit("target")
	archived := u.UpdatedAt
	u.Status, u.ArchivedAt = store.UnitStatusArchived, &archived
	err := s.UpsertUnit(ctx, u)
	memError(t, "seed archived unit", err, nil)
	want := u
	wantArchive := archived
	want.ArchivedAt = &wantArchive
	archived = archived.Add(time.Hour)
	got := memGetUnit(t, s, u.UnitID)
	*got.ArchivedAt = archived.Add(time.Hour)
	listed, err := s.ListUnits(ctx)
	memError(t, "list units for alias probe", err, nil)
	memEqual(t, "pristine unit after input and Get mutation", listed, []store.UnitRecord{want})
	*listed[0].ArchivedAt = archived.Add(2 * time.Hour)
	listed[0] = store.UnitRecord{UnitID: "injected"}

	invalid := want
	invalid.PlanRevision, invalid.AuthzEpoch = "dirty", math.MaxInt64+1
	memError(t, "reject invalid replacement", s.UpsertUnit(ctx, invalid), store.ErrInvalidArgument)
	memEqual(t, "unit after invalid replacement", memGetUnit(t, s, u.UnitID), want)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	candidate := memUnit(u.UnitID)
	candidate.PlanRevision = "canceled"
	memError(t, "reject canceled replacement", s.UpsertUnit(canceled, candidate), context.Canceled)
	listed, err = s.ListUnits(ctx)
	memError(t, "list after rejected writes", err, nil)
	memEqual(t, "only pristine unit remains", listed, []store.UnitRecord{want})
	memStateFault(t, s, canceled)
	memReminderAlias(t, s, canceled, wantArchive)
}

func memStateFault(t *testing.T, s store.Store, canceled context.Context) {
	t.Helper()
	ctx := t.Context()
	m := memActor(t, s, "gate", "only")
	memError(t, "stage baseline", m.Set(ctx, "k", "kept"), nil)
	memError(t, "save baseline", m.Save(ctx), nil)
	ids, err := s.ListActors(ctx, "gate")
	memError(t, "list actor IDs before mutation", err, nil)
	memEqual(t, "original IDs", ids, []string{"only"})
	ids[0] = "injected"
	memError(t, "reject blank Set key", m.Set(ctx, "\t", "bad"), store.ErrInvalidArgument)
	memError(t, "reject blank Remove key", m.Remove(ctx, "\t"), store.ErrInvalidArgument)
	_, err = m.Contains(ctx, "\t")
	memError(t, "reject blank Contains key", err, store.ErrInvalidArgument)
	var value string
	memError(t, "reject blank Get key", m.Get(ctx, "\t", &value), store.ErrInvalidArgument)
	memError(t, "reject nil Get destination", m.Get(ctx, "k", nil), store.ErrInvalidArgument)
	memError(t, "reject canceled remove", m.Remove(canceled, "k"), context.Canceled)
	memError(t, "reject canceled set", m.Set(canceled, "extra", "dirty"), context.Canceled)
	memError(t, "commit after rejected mutations", m.Save(ctx), nil)
	reader := memActor(t, s, "gate", "only")
	memError(t, "read original committed state", reader.Get(ctx, "k", &value), nil)
	memEqual(t, "state after canceled operations", value, "kept")
	memError(t, "read key from canceled Set", reader.Get(ctx, "extra", &value), actorrt.ErrStateNotFound)
	memActors(t, s, "gate", []string{"only"})
}

func memReminderAlias(t *testing.T, s store.Store, canceled context.Context, at time.Time) {
	t.Helper()
	ctx := t.Context()
	r := store.ReminderRecord{ActorType: "gate", ActorID: "only", Name: "name", DueAt: at, UpdatedAt: at}
	memError(t, "seed reminder", s.UpsertReminder(ctx, r), nil)
	list, err := s.ListDueReminders(ctx, at)
	memError(t, "list reminder for alias probe", err, nil)
	memEqual(t, "pristine reminder", list, []store.ReminderRecord{r})
	list[0].Name = "injected"
	bad := r
	bad.DueAt, bad.TickGen = at.Add(time.Hour), math.MaxInt64+1
	memError(t, "reject invalid reminder", s.UpsertReminder(ctx, bad), store.ErrInvalidArgument)
	memError(t, "reject canceled delete", s.DeleteReminder(canceled, r.ActorType, r.ActorID, r.Name), context.Canceled)
	list, err = s.ListDueReminders(ctx, at.Add(time.Hour))
	memError(t, "read reminders after rejected writes", err, nil)
	memEqual(t, "reminder survives failed writes and slice mutation", list, []store.ReminderRecord{r})
}

func memUnit(id string) store.UnitRecord {
	at := time.Date(2040, time.February, 2, 13, 0, 0, 123456000, time.UTC)
	return store.UnitRecord{UnitID: id, PlanRevision: "v1", SourcePath: "watch.hcl", Status: store.UnitStatusActive,
		AuthzEpoch: 12, CreatedAt: at, UpdatedAt: at.Add(time.Minute), DirPath: "/"}
}

func memGetUnit(t *testing.T, s store.Store, id string) store.UnitRecord {
	t.Helper()
	u, found, err := s.GetUnit(t.Context(), id)
	memError(t, "get unit "+id, err, nil)
	memEqual(t, "unit found "+id, found, true)
	return u
}

func memActor(t *testing.T, s store.Store, actorType, id string) actorrt.StateManager {
	t.Helper()
	m, err := s.StateManager(actorType, id)
	memError(t, "open state manager", err, nil)
	return m
}

func memActors(t *testing.T, s store.Store, actorType string, want []string) {
	t.Helper()
	got, err := s.ListActors(t.Context(), actorType)
	memError(t, "list actors of type "+actorType, err, nil)
	memEqual(t, "actors of type "+actorType, got, want)
}

func memEqual[T any](t *testing.T, operation string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %+v, want %+v", operation, got, want)
	}
}

func memError(t *testing.T, operation string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("%s: error = %v, want %v", operation, got, want)
	}
}
