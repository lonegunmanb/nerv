package local_test

import (
	"context"
	"database/sql"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/store/storetest"
)

func TestSQLiteStoreConformance(t *testing.T) {
	t.Parallel()
	storetest.RunStoreConformance(t, func(t *testing.T) (store.Store, func(*testing.T) store.Store) {
		return openSQLiteConformance(t, filepath.Join(t.TempDir(), "conformance.db"))
	})
}

func openSQLiteConformance(t *testing.T, path string) (store.Store, func(*testing.T) store.Store) {
	t.Helper()
	open := func(t *testing.T) *local.SQLiteStore {
		t.Helper()
		s, err := local.OpenSQLiteStore(t.Context(), path)
		requireOK(t, "open file-backed SQLite store", err)
		if got := s.Driver(); got != "sqlite" {
			requireOK(t, "close SQLite store with unexpected driver", s.Close())
			t.Fatalf("Driver() = %q, want sqlite", got)
		}
		return s
	}
	current := open(t)
	t.Cleanup(func() {
		if current != nil {
			if err := current.Close(); err != nil {
				t.Errorf("close final SQLite handle: %v", err)
			}
		}
	})
	return current, func(t *testing.T) store.Store {
		t.Helper()
		requireOK(t, "close SQLite before reopen", current.Close())
		current = nil
		current = open(t)
		return current
	}
}

func TestSQLiteStoreConformance_Adversarial(t *testing.T) {
	// Probe 1: SiblingOperationsAcrossReopen interleaves actor removal, cursor writes, reminders and unit archive.
	// Probe 2: CompoundKeysAndDiskRows reuses the actor ID, state key, and reminder name across scopes.
	// Probe 3: CompoundKeysAndDiskRows checks SQL integer values and row counts after a reopen and a sibling deletion.
	// Probe 4: RejectedWritesAfterReopen checks cancellation, invalid records and a statement abort against durable state.
	// Probe 5: CompoundKeysAndDiskRows crosses actual file storage with escaped Unicode keys and year 2300 timestamps.
	t.Parallel()
	t.Run("SiblingOperationsAcrossReopen", sqliteSiblingOperations)
	t.Run("CompoundKeysAndDiskRows", sqliteCompoundKeysAndDiskRows)
	t.Run("RejectedWritesAfterReopen", sqliteRejectedWritesAfterReopen)
}

func sqliteSiblingOperations(t *testing.T) {
	ctx := t.Context()
	s, reopen := openSQLiteConformance(t, filepath.Join(t.TempDir(), "siblings.db"))
	const id = "shared"
	m := sqliteActor(t, s, "gate", id)
	requireOK(t, "stage actor state", m.Set(ctx, "only", "durable"))
	requireAbsent(t, sqliteActor(t, s, "gate", id), "only")
	before, listErr := s.ListActors(ctx, "gate")
	requireOK(t, "save actor state", m.Save(ctx))
	requireOK(t, "save cursor", s.SaveCursor(ctx, id, "cursor-1"))
	u := sqliteUnitFixture(id)
	unitErr := s.UpsertUnit(ctx, u)
	r := store.ReminderRecord{ActorType: "gate", ActorID: id, Name: "retry", DueAt: u.UpdatedAt, UpdatedAt: u.UpdatedAt}
	reminderErr := s.UpsertReminder(ctx, r)
	s = reopen(t)
	m = sqliteActor(t, s, "gate", id)
	requireState(t, m, "only", "durable")
	assertSQLiteCursor(t, s, id, "cursor-1")
	sqliteSkipPending(t, listErr)
	requireOK(t, "list actors before staging is committed", listErr)
	sqliteEqual(t, "staged actor was not listed", before, []string{})
	requireOK(t, "seed unit", unitErr)
	requireOK(t, "seed reminder", reminderErr)
	assertSQLiteActors(t, s, "gate", []string{id})

	requireOK(t, "stage deletion of last actor key", m.Remove(ctx, "only"))
	archivedAt := r.DueAt.Add(time.Minute)
	requireOK(t, "archive unit with overlapping ID", s.ArchiveUnit(ctx, id, "first", archivedAt))
	requireOK(t, "try to rearchive", s.ArchiveUnit(ctx, id, "second", archivedAt.Add(time.Hour)))
	assertSQLiteActors(t, s, "gate", []string{id})
	requireOK(t, "commit deletion of last actor key", m.Save(ctx))
	assertSQLiteActors(t, s, "gate", []string{})
	requireOK(t, "advance cursor", s.SaveCursor(ctx, id, "cursor-2"))
	s = reopen(t)
	assertSQLiteActors(t, s, "gate", []string{})
	assertSQLiteCursor(t, s, id, "cursor-2")
	requireAbsent(t, sqliteActor(t, s, "gate", id), "only")
	u.Status, u.RetireReason, u.ArchivedAt, u.UpdatedAt = store.UnitStatusArchived, "first", &archivedAt, archivedAt
	assertSQLiteUnit(t, s, u)
	due, err := s.ListDueReminders(ctx, r.DueAt)
	requireOK(t, "list reminders after sibling writes", err)
	sqliteEqual(t, "reminder survives sibling writes", due, []store.ReminderRecord{r})
}

func sqliteCompoundKeysAndDiskRows(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "raw-oracle.db")
	s, reopen := openSQLiteConformance(t, path)
	const id, name = "../unit '雪'", "wake: '雪'"
	u := sqliteUnitFixture(id)
	u.CreatedAt, u.UpdatedAt = u.CreatedAt.Add(891*time.Nanosecond), u.UpdatedAt.Add(932*time.Nanosecond)
	u.AuthzEpoch = math.MaxInt64
	unitErr := s.UpsertUnit(ctx, u)
	gate := store.ReminderRecord{ActorType: "gate", ActorID: id, Name: name, DueAt: u.UpdatedAt, UpdatedAt: u.CreatedAt, TickGen: math.MaxInt64}
	timeout := gate
	timeout.ActorType, timeout.TickGen, timeout.DueAt = "timeout", 7, gate.DueAt.Add(-300*time.Nanosecond)
	other := gate
	other.ActorID, other.TickGen = id+"/other", 0
	timeoutErr := s.UpsertReminder(ctx, timeout)
	otherErr := s.UpsertReminder(ctx, other)
	gateErr := s.UpsertReminder(ctx, gate)
	for _, r := range []store.ReminderRecord{timeout, gate, other} {
		m := sqliteActor(t, s, r.ActorType, r.ActorID)
		requireOK(t, "stage state at reminder key", m.Set(ctx, name, r.ActorType+"/"+r.ActorID))
		requireOK(t, "commit isolated actor state", m.Save(ctx))
	}

	s = reopen(t)
	for _, r := range []store.ReminderRecord{timeout, gate, other} {
		requireState(t, sqliteActor(t, s, r.ActorType, r.ActorID), name, r.ActorType+"/"+r.ActorID)
	}
	sqliteSkipPending(t, unitErr)
	requireOK(t, "insert unit for raw read", unitErr)
	requireOK(t, "insert timeout reminder", timeoutErr)
	requireOK(t, "insert other actor's reminder", otherErr)
	requireOK(t, "insert gate reminder", gateErr)
	gate, timeout, other = sqliteUTCReminder(gate), sqliteUTCReminder(timeout), sqliteUTCReminder(other)
	due, err := s.ListDueReminders(ctx, gate.DueAt)
	requireOK(t, "list at exact microsecond", err)
	sqliteEqual(t, "same-microsecond reminders in stable order", due, []store.ReminderRecord{gate, other, timeout})
	assertSQLiteDiskRows(t, path, u, []store.ReminderRecord{gate, other, timeout})

	requireOK(t, "delete one reminder from overlapping keys", s.DeleteReminder(ctx, gate.ActorType, id, name))
	s = reopen(t)
	assertSQLiteDiskRows(t, path, u, []store.ReminderRecord{other, timeout})
	due, err = s.ListDueReminders(ctx, gate.DueAt)
	requireOK(t, "list after deletion and second reopen", err)
	sqliteEqual(t, "other reminders survive deletion", due, []store.ReminderRecord{other, timeout})
	requireState(t, sqliteActor(t, s, "gate", id), name, "gate/"+id)
}

func assertSQLiteDiskRows(t *testing.T, path string, u store.UnitRecord, reminders []store.ReminderRecord) {
	t.Helper()
	ctx := t.Context()
	db, err := sql.Open("sqlite", path)
	requireOK(t, "open independent database handle", err)
	defer func() { requireOK(t, "close independent database handle", db.Close()) }()
	var created, updated, epoch int64
	var archived sql.NullInt64
	requireOK(t, "read persisted unit columns", db.QueryRowContext(ctx, `
SELECT created_at, updated_at, authz_epoch, archived_at FROM managed_units WHERE unit_id = ?`, u.UnitID).
		Scan(&created, &updated, &epoch, &archived))
	sqliteEqual(t, "raw unit timestamps", [2]int64{created, updated}, [2]int64{u.CreatedAt.UnixMicro(), u.UpdatedAt.UnixMicro()})
	sqliteEqual(t, "raw unit epoch", epoch, int64(math.MaxInt64))
	sqliteEqual(t, "active unit archive field is SQL NULL", archived.Valid, false)

	var count int
	requireOK(t, "count stored reminders", db.QueryRowContext(ctx, `SELECT count(*) FROM actor_reminders`).Scan(&count))
	sqliteEqual(t, "reminder row count", count, len(reminders))
	for _, r := range reminders {
		var due, updated, tick int64
		requireOK(t, "read persisted reminder columns", db.QueryRowContext(ctx, `
SELECT due_at, updated_at, tick_gen FROM actor_reminders WHERE actor_type = ? AND actor_id = ? AND name = ?`,
			r.ActorType, r.ActorID, r.Name).Scan(&due, &updated, &tick))
		sqliteEqual(t, "raw reminder timestamps", [2]int64{due, updated}, [2]int64{r.DueAt.UnixMicro(), r.UpdatedAt.UnixMicro()})
		sqliteEqual(t, "raw reminder generation", uint64(tick), r.TickGen)
	}
}

func sqliteRejectedWritesAfterReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "rejected.db")
	s, reopen := openSQLiteConformance(t, path)
	u := sqliteUnitFixture("unit")
	r := store.ReminderRecord{ActorType: "gate", ActorID: u.UnitID, Name: "keep", DueAt: u.UpdatedAt, UpdatedAt: u.UpdatedAt}
	unitErr := s.UpsertUnit(ctx, u)
	reminderErr := s.UpsertReminder(ctx, r)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	requireOK(t, "seed cursor", s.SaveCursor(ctx, u.UnitID, "before"))
	requireError(t, "canceled cursor update", s.SaveCursor(canceled, u.UnitID, "dirty"), context.Canceled)
	s = reopen(t)
	assertSQLiteCursor(t, s, u.UnitID, "before")
	sqliteSkipPending(t, unitErr)
	requireOK(t, "seed unit", unitErr)
	requireOK(t, "seed reminder", reminderErr)

	bad := u
	bad.AuthzEpoch = math.MaxInt64 + 1
	requireError(t, "invalid unit replacement", s.UpsertUnit(ctx, bad), store.ErrInvalidArgument)
	requireError(t, "canceled archive", s.ArchiveUnit(canceled, u.UnitID, "dirty", u.UpdatedAt), context.Canceled)
	requireError(t, "canceled reminder deletion", s.DeleteReminder(canceled, r.ActorType, r.ActorID, r.Name), context.Canceled)
	installArchiveAbort(t, path)
	err := s.ArchiveUnit(ctx, u.UnitID, "must roll back", u.UpdatedAt)
	requireError(t, "archive statement abort", err, nil)
	if !strings.Contains(err.Error(), "slice025 archive abort") {
		t.Fatalf("archive did not hit SQLite abort trigger: %v", err)
	}

	s = reopen(t)
	assertSQLiteUnit(t, s, u)
	assertSQLiteCursor(t, s, u.UnitID, "before")
	due, err := s.ListDueReminders(ctx, r.DueAt)
	requireOK(t, "list reminders after rejected mutations", err)
	sqliteEqual(t, "original reminder survives failed writes", due, []store.ReminderRecord{r})
}

func installArchiveAbort(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	requireOK(t, "open SQLite handle for test trigger", err)
	defer func() { requireOK(t, "close SQLite trigger handle", db.Close()) }()
	_, err = db.ExecContext(t.Context(), `CREATE TRIGGER reject_archive BEFORE UPDATE ON managed_units
WHEN NEW.status = 'ARCHIVED' BEGIN SELECT RAISE(ABORT, 'slice025 archive abort'); END`)
	requireOK(t, "install archive abort trigger", err)
}

func TestStoreProductionImportBoundary(t *testing.T) {
	t.Parallel()
	dir := filepath.Join("..", "..", "store")
	files, err := os.ReadDir(dir)
	requireOK(t, "read store source directory", err)
	checked := 0
	for _, entry := range files {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
		requireOK(t, "parse imports of "+name, err)
		checked++
		for _, spec := range file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			requireOK(t, "unquote import path in "+name, err)
			first, _, _ := strings.Cut(path, "/")
			switch {
			case path == "testing" || strings.HasPrefix(path, "testing/"):
				t.Errorf("%s imports test package %q", name, path)
			case path == "database/sql" || strings.HasPrefix(path, "database/sql/"):
				t.Errorf("%s imports database package %q", name, path)
			case path != "github.com/lonegunmanb/nerv/internal/actorrt" && strings.Contains(first, "."):
				t.Errorf("%s imports %q; only the standard library and internal/actorrt are allowed", name, path)
			case path == "C" || path == "nib" || strings.HasPrefix(path, "nib/"):
				t.Errorf("%s imports forbidden package %q", name, path)
			}
		}
	}
	if checked == 0 {
		t.Fatal("no production store source files checked")
	}
}

func sqliteActor(t *testing.T, s store.StateStore, actorType, id string) actorrt.StateManager {
	t.Helper()
	m, err := s.StateManager(actorType, id)
	requireOK(t, "open state manager", err)
	return m
}

func sqliteUnitFixture(id string) store.UnitRecord {
	at := time.Date(2300, time.March, 4, 5, 6, 7, 654321000, time.UTC)
	return store.UnitRecord{UnitID: id, PlanRevision: "revision", SourcePath: "watch/雪's file.hcl",
		Status: store.UnitStatusActive, AuthzEpoch: 17, CreatedAt: at, UpdatedAt: at.Add(time.Minute)}
}

func sqliteUTCReminder(r store.ReminderRecord) store.ReminderRecord {
	r.DueAt = r.DueAt.UTC().Truncate(time.Microsecond)
	r.UpdatedAt = r.UpdatedAt.UTC().Truncate(time.Microsecond)
	return r
}

func assertSQLiteCursor(t *testing.T, s store.Store, id, want string) {
	t.Helper()
	got, found, err := s.LoadCursor(t.Context(), id)
	requireOK(t, "load persisted cursor", err)
	sqliteEqual(t, "cursor found", found, true)
	sqliteEqual(t, "persisted cursor", got, want)
}

func assertSQLiteActors(t *testing.T, s store.Store, typ string, want []string) {
	t.Helper()
	got, err := s.ListActors(t.Context(), typ)
	requireOK(t, "list persisted actors", err)
	sqliteEqual(t, "persisted actors", got, want)
}

func assertSQLiteUnit(t *testing.T, s store.Store, want store.UnitRecord) {
	t.Helper()
	got, found, err := s.GetUnit(t.Context(), want.UnitID)
	requireOK(t, "get persisted unit", err)
	sqliteEqual(t, "unit found", found, true)
	sqliteEqual(t, "persisted unit", got, want)
}

func sqliteEqual[T any](t *testing.T, operation string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %+v, want %+v", operation, got, want)
	}
}

// PENDING_IMPL: remove this helper and its calls once SQLite implements the extension.
func sqliteSkipPending(t *testing.T, err error) {
	t.Helper()
	if err != nil && err.Error() == "store: pending implementation" {
		t.Skip("pending implementation in next worker")
	}
}
