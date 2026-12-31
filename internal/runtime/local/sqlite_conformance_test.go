package local_test

import (
	"context"
	"database/sql"
	"go/parser"
	"go/token"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	// Probe 4: RejectedWritesAfterReopen, RejectedPolicyWrites and DirectoryAndGrantLifecycle check storage failures and alias isolation.
	// Probe 5: CompoundKeysAndDiskRows and TestSQLiteStoreConformance_Stage4Migration cross real file storage.
	t.Parallel()
	t.Run("SiblingOperationsAcrossReopen", sqliteSiblingOperations)
	t.Run("CompoundKeysAndDiskRows", sqliteCompoundKeysAndDiskRows)
	t.Run("RejectedWritesAfterReopen", sqliteRejectedWritesAfterReopen)
	t.Run("RejectedPolicyWrites", sqliteRejectedPolicyWrites)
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
	assertSQLiteLegacyUnit(t, s, u)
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
	assertSQLiteLegacyUnit(t, s, u)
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

func sqliteRejectedPolicyWrites(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "rejected-policy.db")
	s, reopen := openSQLiteConformance(t, path)
	at := sqliteUnitFixture("clock").CreatedAt
	dir := store.DirectoryRecord{Path: "/vault", Visibility: store.VisibilityPrivate, VaultFence: true,
		CreatedAt: at, UpdatedAt: at.Add(time.Minute)}
	grant := store.DirectoryGrant{DirPath: dir.Path, PrincipalType: store.PrincipalUser, PrincipalID: "reader",
		Role: store.RoleViewer, CreatedAt: at}
	public, owner := dir, grant
	public.Visibility, public.UpdatedAt = store.VisibilityPublic, dir.UpdatedAt.Add(time.Minute)
	owner.Role = store.RoleOwner
	seedDirErr, seedGrantErr := s.UpsertDirectory(ctx, dir), s.UpsertGrant(ctx, grant)
	requireOK(t, "seed private fenced directory", seedDirErr)
	requireOK(t, "seed viewer grant", seedGrantErr)
	assertSQLitePolicy(t, s, dir, grant)
	installPolicyAborts(t, path)

	requireSQLiteAbort(t, "change directory visibility to public", s.UpsertDirectory(ctx, public), "slice038 directory abort")
	assertSQLitePolicy(t, s, dir, grant)
	requireSQLiteAbort(t, "raise grant from Viewer to Owner", s.UpsertGrant(ctx, owner), "slice038 grant abort")
	assertSQLitePolicy(t, s, dir, grant)
	assertSQLitePolicy(t, reopen(t), dir, grant)
}

func assertSQLitePolicy(t *testing.T, s store.DirectoryStore, wantDir store.DirectoryRecord, wantGrant store.DirectoryGrant) {
	t.Helper()
	dir, found, err := s.GetDirectory(t.Context(), wantDir.Path)
	requireOK(t, "read committed directory", err)
	sqliteEqual(t, "committed directory found", found, true)
	sqliteEqual(t, "committed directory", dir, wantDir)
	grants, err := s.ListGrants(t.Context(), wantDir.Path)
	requireOK(t, "read committed grants", err)
	sqliteEqual(t, "committed grants", grants, []store.DirectoryGrant{wantGrant})
}

func installPolicyAborts(t *testing.T, path string) {
	t.Helper()
	db := openRawSQLite(t, path)
	defer func() { requireOK(t, "close policy trigger connection", db.Close()) }()
	// Cover both ways an upsert can write the replacement row.
	for _, stmt := range []string{
		`CREATE TRIGGER reject_directory_insert BEFORE INSERT ON nerv_directories
		WHEN NEW.path = '/vault' AND NEW.visibility = 'public'
		BEGIN SELECT RAISE(ABORT, 'slice038 directory abort'); END`,
		`CREATE TRIGGER reject_directory_update BEFORE UPDATE ON nerv_directories
		WHEN NEW.path = '/vault' AND NEW.visibility = 'public'
		BEGIN SELECT RAISE(ABORT, 'slice038 directory abort'); END`,
		`CREATE TRIGGER reject_grant_insert BEFORE INSERT ON nerv_directory_grants
		WHEN NEW.dir_path = '/vault' AND NEW.principal_type = 'user' AND NEW.principal_id = 'reader' AND NEW.role = 'owner'
		BEGIN SELECT RAISE(ABORT, 'slice038 grant abort'); END`,
		`CREATE TRIGGER reject_grant_update BEFORE UPDATE ON nerv_directory_grants
		WHEN NEW.dir_path = '/vault' AND NEW.principal_type = 'user' AND NEW.principal_id = 'reader' AND NEW.role = 'owner'
		BEGIN SELECT RAISE(ABORT, 'slice038 grant abort'); END`,
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		requireOK(t, "install policy abort trigger", err)
	}
}

func requireSQLiteAbort(t *testing.T, operation string, err error, triggerMessage string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), triggerMessage) {
		t.Fatalf("%s: expected SQLite trigger error %q, got %v", operation, triggerMessage, err)
	}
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
			case path == "C" || path == "nib" || strings.HasPrefix(path, "nib/") ||
				path == "net/http" || strings.HasPrefix(path, "net/http/"):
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

func assertSQLiteLegacyUnit(t *testing.T, s store.Store, want store.UnitRecord) {
	t.Helper()
	got := sqliteUnit(t, s, want.UnitID)
	got.DirPath, got.Visibility = "", ""
	sqliteEqual(t, "persisted unit (Stage 4 fields)", got, want)
}

func sqliteUnit(t *testing.T, s store.Store, id string) store.UnitRecord {
	t.Helper()
	got, found, err := s.GetUnit(t.Context(), id)
	requireOK(t, "get persisted unit", err)
	sqliteEqual(t, "unit found", found, true)
	return got
}

func sqliteEqual[T any](t *testing.T, operation string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %+v, want %+v", operation, got, want)
	}
}

// TestSQLiteStoreConformance_Stage4Migration is the Slice 038 Probe 5 file seam.
func TestSQLiteStoreConformance_Stage4Migration(t *testing.T) {
	t.Parallel()
	dirColumn, visColumn := migrationUnitColumns()
	for _, tc := range []struct {
		name    string
		present []sqliteUnitColumn
		dir     string
		vis     store.Visibility
	}{
		{"NeitherColumn", nil, "/", ""},
		{"DirPathOnly", []sqliteUnitColumn{dirColumn}, "/ops", ""},
		{"VisibilityOnly", []sqliteUnitColumn{visColumn}, "/", store.VisibilityPrivate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacy := sqliteUnitFixture("legacy '雪'")
			legacy.Status, legacy.RetireReason = store.UnitStatusArchived, "archived before upgrade"
			archived := legacy.UpdatedAt
			legacy.ArchivedAt = &archived
			want := legacy
			want.DirPath, want.Visibility = tc.dir, tc.vis
			sqliteStage4Migration(t, legacy, want, tc.present)
		})
	}
}

func TestSQLiteStoreConformance_MigrationEscapesURIPath(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		return
	}
	ctx := t.Context()
	dir := t.TempDir()
	targetPath := filepath.Join(dir, "restore?2026.db")
	siblingPath := filepath.Join(dir, "restore")
	targetLegacy := sqliteUnitFixture("target '雪'")
	siblingLegacy := sqliteUnitFixture("sibling '雪'")
	seedStage4Database(t, targetPath, targetLegacy, nil)
	seedStage4Database(t, siblingPath, siblingLegacy, nil)

	targetDSN := sqliteTestFileDSN(targetPath)
	s, err := local.OpenSQLiteStore(ctx, targetDSN)
	requireOK(t, "open Stage 4 database through encoded file URI", err)
	open := true
	t.Cleanup(func() {
		if open {
			requireOK(t, "close encoded URI store", s.Close())
		}
	})
	wantTarget := targetLegacy
	wantTarget.DirPath = "/"
	assertSQLiteUnitReads(t, s, wantTarget)
	assertEncodedTargetMigrated(t, targetDSN, wantTarget)
	assertStage4SQLiteFixtureUnchanged(t, siblingPath, siblingLegacy)

	requireOK(t, "close encoded URI store before reopen", s.Close())
	open = false
	reopened, err := local.OpenSQLiteStore(ctx, targetDSN)
	requireOK(t, "reopen Stage 4 database through encoded file URI", err)
	t.Cleanup(func() { requireOK(t, "close reopened encoded URI store", reopened.Close()) })
	assertSQLiteUnitReads(t, reopened, wantTarget)
	assertEncodedTargetMigrated(t, targetDSN, wantTarget)
	assertStage4SQLiteFixtureUnchanged(t, siblingPath, siblingLegacy)
}

func assertEncodedTargetMigrated(t *testing.T, targetDSN string, want store.UnitRecord) {
	t.Helper()
	db := openRawSQLite(t, targetDSN+"?mode=ro")
	defer func() { requireOK(t, "close encoded target observer", db.Close()) }()
	assertMigratedSQLite(t, db, readUnitColumns(t, db), countPolicyTables(t, db), want)
}

func assertStage4SQLiteFixtureUnchanged(t *testing.T, path string, want store.UnitRecord) {
	t.Helper()
	db := openRawSQLite(t, path)
	defer func() { requireOK(t, "close untouched Stage 4 fixture", db.Close()) }()
	sqliteEqual(t, "sibling retains neither migrated unit column", len(readUnitColumns(t, db)), 0)
	sqliteEqual(t, "sibling retains no policy tables", countPolicyTables(t, db), 0)
	sqliteEqual(t, "sibling retains original Stage 4 row", readStage4SQLiteUnit(t, db, want.UnitID), want)
}

func TestSQLiteStoreConformance_RawObservationDoesNotMigrate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "raw-observation.db")
	legacy := sqliteUnitFixture("raw '雪'")
	seedStage4Database(t, path, legacy, nil)
	want := legacy
	want.DirPath = "/"

	assertRawStage4Observation(t, path, legacy.UnitID)
	assertRawStage4Observation(t, "file:"+filepath.ToSlash(path)+"?mode=ro", legacy.UnitID)

	s, err := local.OpenSQLiteStore(ctx, path)
	requireOK(t, "open store to migrate Stage 4 database", err)
	observer := openRawSQLite(t, path)
	root := assertMigratedSQLite(t, observer, readUnitColumns(t, observer), countPolicyTables(t, observer), want)
	requireOK(t, "close post-migration observer", observer.Close())
	assertSQLiteUnitReads(t, s, want)
	gotRoot, found, err := s.GetDirectory(ctx, "/")
	requireOK(t, "read migrated root through store", err)
	sqliteEqual(t, "migrated root found", found, true)
	sqliteEqual(t, "migrated root matches physical row", gotRoot, root)

	requireOK(t, "close migrated store before reopen", s.Close())
	reopened, err := local.OpenSQLiteStore(ctx, path)
	requireOK(t, "reopen migrated store", err)
	t.Cleanup(func() { requireOK(t, "close reopened migrated store", reopened.Close()) })
	reopenedObserver := openRawSQLite(t, path)
	defer func() { requireOK(t, "close reopened migration observer", reopenedObserver.Close()) }()
	reopenedRoot := assertMigratedSQLite(t, reopenedObserver,
		readUnitColumns(t, reopenedObserver), countPolicyTables(t, reopenedObserver), want)
	sqliteEqual(t, "idempotent reopen preserves root", reopenedRoot, root)
	assertSQLiteUnitReads(t, reopened, want)
}

func assertRawStage4Observation(t *testing.T, dsn, unitID string) {
	t.Helper()
	db, err := sql.Open("sqlite", dsn)
	requireOK(t, "open raw Stage 4 observer", err)
	defer func() { requireOK(t, "close raw Stage 4 observer", db.Close()) }()
	var gotID string
	requireOK(t, "raw observer SELECT", db.QueryRowContext(t.Context(),
		`SELECT unit_id FROM managed_units WHERE unit_id = ?`, unitID).Scan(&gotID))
	sqliteEqual(t, "raw observer selected unit", gotID, unitID)
	sqliteEqual(t, "raw observer sees no migrated unit columns", len(readUnitColumns(t, db)), 0)
	sqliteEqual(t, "raw observer sees no policy tables", countPolicyTables(t, db), 0)
}

func TestSQLiteStoreConformance_Stage4MigrationUppercase(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		ddl      string
		update   string
		wantCols []sqliteUnitColumn
		wantDir  string
		wantVis  store.Visibility
	}{
		{
			name:   "UppercaseDirPath",
			ddl:    `ALTER TABLE managed_units ADD COLUMN DIR_PATH TEXT NOT NULL DEFAULT '/'`,
			update: `UPDATE managed_units SET DIR_PATH = '/ops' WHERE unit_id = ?`,
			wantCols: []sqliteUnitColumn{
				{"DIR_PATH", "TEXT", true, "'/'"},
				{"visibility", "TEXT", true, "''"},
			},
			wantDir: "/ops",
			wantVis: "",
		},
		{
			name:   "UppercaseVisibility",
			ddl:    `ALTER TABLE managed_units ADD COLUMN VISIBILITY TEXT NOT NULL DEFAULT ''`,
			update: `UPDATE managed_units SET VISIBILITY = 'private' WHERE unit_id = ?`,
			wantCols: []sqliteUnitColumn{
				{"dir_path", "TEXT", true, "'/'"},
				{"VISIBILITY", "TEXT", true, "''"},
			},
			wantDir: "/",
			wantVis: store.VisibilityPrivate,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "stage4-uppercase.db")
			legacy := sqliteUnitFixture("uppercase '雪'")
			seedStage4Database(t, path, legacy, nil)
			seedUppercaseUnitColumn(t, path, tc.ddl, tc.update, legacy.UnitID)
			want := legacy
			want.DirPath, want.Visibility = tc.wantDir, tc.wantVis

			s, err := local.OpenSQLiteStore(t.Context(), path)
			requireOK(t, "open store with uppercase partial migration", err)
			t.Cleanup(func() { requireOK(t, "close uppercase migrated store", s.Close()) })
			assertSQLiteUnitReads(t, s, want)
			gotRoot, found, err := s.GetDirectory(t.Context(), "/")
			requireOK(t, "read root after uppercase migration", err)
			sqliteEqual(t, "root found after uppercase migration", found, true)
			sqliteEqual(t, "root visibility after uppercase migration", gotRoot.Visibility, store.VisibilityInternal)

			observer := openRawSQLite(t, path)
			sqliteEqual(t, "uppercase partial migration columns", readUnitColumns(t, observer), tc.wantCols)
			sqliteEqual(t, "uppercase physical row", readRawSQLiteUnit(t, observer, want.UnitID), want)
			sqliteEqual(t, "uppercase migration policy tables", countPolicyTables(t, observer), 2)
			requireOK(t, "close uppercase observer", observer.Close())

			reopened, err := local.OpenSQLiteStore(t.Context(), path)
			requireOK(t, "reopen uppercase partial migration", err)
			t.Cleanup(func() { requireOK(t, "close reopened uppercase store", reopened.Close()) })
			assertSQLiteUnitReads(t, reopened, want)
		})
	}
}

func seedUppercaseUnitColumn(t *testing.T, path, ddl, update, unitID string) {
	t.Helper()
	db := openRawSQLite(t, path)
	defer func() { requireOK(t, "close uppercase fixture", db.Close()) }()
	_, err := db.ExecContext(t.Context(), ddl)
	requireOK(t, "seed uppercase unit column", err)
	_, err = db.ExecContext(t.Context(), update, unitID)
	requireOK(t, "seed uppercase unit value", err)
}

type conformanceDirectoryProbe struct {
	store.Store
	directoryOps atomic.Bool
	reopens      atomic.Int32
}

func (p *conformanceDirectoryProbe) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	p.directoryOps.Store(true)
	return p.Store.GetDirectory(ctx, path)
}

func (p *conformanceDirectoryProbe) ListDirectories(ctx context.Context) ([]store.DirectoryRecord, error) {
	p.directoryOps.Store(true)
	return p.Store.ListDirectories(ctx)
}

func (p *conformanceDirectoryProbe) UpsertDirectory(ctx context.Context, rec store.DirectoryRecord) error {
	p.directoryOps.Store(true)
	return p.Store.UpsertDirectory(ctx, rec)
}

func (p *conformanceDirectoryProbe) UpsertGrant(ctx context.Context, grant store.DirectoryGrant) error {
	p.directoryOps.Store(true)
	return p.Store.UpsertGrant(ctx, grant)
}

func (p *conformanceDirectoryProbe) DeleteGrant(ctx context.Context, dirPath string, pType store.PrincipalType, pID string) error {
	p.directoryOps.Store(true)
	return p.Store.DeleteGrant(ctx, dirPath, pType, pID)
}

func (p *conformanceDirectoryProbe) ListGrants(ctx context.Context, dirPath string) ([]store.DirectoryGrant, error) {
	p.directoryOps.Store(true)
	return p.Store.ListGrants(ctx, dirPath)
}

func TestSQLiteStoreConformance_DirectoryColdRestartReopens(t *testing.T) {
	t.Parallel()
	var (
		mu     sync.Mutex
		probes []*conformanceDirectoryProbe
	)
	storetest.RunStoreConformance(t, func(t *testing.T) (store.Store, func(*testing.T) store.Store) {
		s, reopen := openSQLiteConformance(t, filepath.Join(t.TempDir(), "cold-restart-reopens.db"))
		probe := &conformanceDirectoryProbe{Store: s}
		mu.Lock()
		probes = append(probes, probe)
		mu.Unlock()
		return probe, func(t *testing.T) store.Store {
			probe.reopens.Add(1)
			probe.Store = reopen(t)
			return probe
		}
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		var directoryReopens, totalReopens int32
		for _, probe := range probes {
			n := probe.reopens.Load()
			totalReopens += n
			if probe.directoryOps.Load() && n > directoryReopens {
				directoryReopens = n
			}
		}
		if directoryReopens < 2 {
			t.Errorf("directory cold restart reopens = %d, want >= 2", directoryReopens)
		}
		if totalReopens < 4 {
			t.Errorf("total cold restart reopens = %d, want >= 4", totalReopens)
		}
	})
}

func sqliteStage4Migration(t *testing.T, legacy, want store.UnitRecord, present []sqliteUnitColumn) {
	path := filepath.Join(t.TempDir(), "stage4.db")
	seedStage4Database(t, path, want, present)
	s, reopen := openSQLiteConformance(t, path)
	root := checkFirstMigrationOpen(t, path, s, legacy, want, present)
	assertSQLiteMigratedReads(t, s, want, root)

	s = reopen(t)
	db := openRawSQLite(t, path)
	defer func() { requireOK(t, "close reopened file reader", db.Close()) }()
	reopenedRoot := assertMigratedSQLite(t, db, readUnitColumns(t, db), countPolicyTables(t, db), want)
	sqliteEqual(t, "physical root is unchanged by reopen", reopenedRoot, root)
	if len(present) == 0 {
		// The reopened production handle has not read the unit yet.
		t.Run("PhysicallyEmptyPath", func(t *testing.T) { sqliteReadEmptyDirectory(t, db, s, want) })
	}
	assertSQLiteMigratedReads(t, s, want, root)
}

func checkFirstMigrationOpen(t *testing.T, path string, s store.Store, legacy, want store.UnitRecord, present []sqliteUnitColumn) store.DirectoryRecord {
	t.Helper()
	db := openRawSQLite(t, path)
	defer func() { requireOK(t, "close first file reader before cold reopen", db.Close()) }()
	// Observe the physical file before calling any store getter or reopening.
	cols := readUnitColumns(t, db)
	tables := countPolicyTables(t, db)
	if reflect.DeepEqual(cols, present) && tables == 0 {
		assertSQLiteLegacyUnit(t, s, legacy)
	}
	return assertMigratedSQLite(t, db, cols, tables, want)
}

func seedStage4Database(t *testing.T, path string, u store.UnitRecord, present []sqliteUnitColumn) {
	t.Helper()
	ctx := t.Context()
	db, err := sql.Open("sqlite", sqliteTestFileDSN(path))
	requireOK(t, "open raw legacy database", err)
	defer func() { requireOK(t, "close legacy fixture before production open", db.Close()) }()
	_, err = db.ExecContext(ctx, `CREATE TABLE managed_units (
		unit_id TEXT PRIMARY KEY,
		plan_revision TEXT NOT NULL,
		source_path TEXT NOT NULL,
		status TEXT NOT NULL,
		retire_reason TEXT NOT NULL DEFAULT '',
		authz_epoch INTEGER NOT NULL,
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL,
		archived_at INTEGER
	)`)
	requireOK(t, "create unchanged Stage 4 managed_units table", err)
	var archivedAt sql.NullInt64
	if u.ArchivedAt != nil {
		archivedAt = sql.NullInt64{Int64: u.ArchivedAt.UnixMicro(), Valid: true}
	}
	_, err = db.ExecContext(ctx, `INSERT INTO managed_units VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		u.UnitID, u.PlanRevision, u.SourcePath, u.Status, u.RetireReason, u.AuthzEpoch,
		u.CreatedAt.UnixMicro(), u.UpdatedAt.UnixMicro(), archivedAt)
	requireOK(t, "insert Stage 4 row using raw SQL", err)
	for _, c := range present {
		seedExistingUnitColumn(t, db, c.name, u)
	}
	sqliteEqual(t, "column declarations before production open", readUnitColumns(t, db), present)
	sqliteEqual(t, "policy tables before production open", countPolicyTables(t, db), 0)
}

func seedExistingUnitColumn(t *testing.T, db *sql.DB, name string, u store.UnitRecord) {
	t.Helper()
	ctx := t.Context()
	switch name {
	case "dir_path":
		_, err := db.ExecContext(ctx, `ALTER TABLE managed_units ADD COLUMN dir_path TEXT NOT NULL DEFAULT '/'`)
		requireOK(t, "seed preexisting dir_path column", err)
		_, err = db.ExecContext(ctx, `UPDATE managed_units SET dir_path = ? WHERE unit_id = ?`, u.DirPath, u.UnitID)
		requireOK(t, "seed non-default directory", err)
	case "visibility":
		_, err := db.ExecContext(ctx, `ALTER TABLE managed_units ADD COLUMN visibility TEXT NOT NULL DEFAULT ''`)
		requireOK(t, "seed preexisting visibility column", err)
		_, err = db.ExecContext(ctx, `UPDATE managed_units SET visibility = ? WHERE unit_id = ?`, u.Visibility, u.UnitID)
		requireOK(t, "seed non-default visibility", err)
	default:
		t.Fatalf("unsupported fixture column %q", name)
	}
}

type sqliteUnitColumn struct {
	name, declaredType string
	notNull            bool
	defaultSQL         string
}

func migrationUnitColumns() (dir, visibility sqliteUnitColumn) {
	return sqliteUnitColumn{"dir_path", "TEXT", true, "'/'"}, sqliteUnitColumn{"visibility", "TEXT", true, "''"}
}

func openRawSQLite(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	requireOK(t, "open independent SQLite connection", err)
	return db
}

func sqliteTestFileDSN(path string) string {
	escapedPath := (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath()
	if strings.HasPrefix(escapedPath, "//") {
		escapedPath = "%2F" + escapedPath[1:]
	}
	return "file:" + escapedPath
}

func readUnitColumns(t *testing.T, db *sql.DB) []sqliteUnitColumn {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `
		SELECT name, upper(type), "notnull", dflt_value FROM pragma_table_info('managed_units')
		WHERE lower(name) IN ('dir_path', 'visibility') ORDER BY lower(name)`)
	requireOK(t, "query physical unit column declarations", err)
	defer func() { requireOK(t, "close unit schema rows", rows.Close()) }()
	var cols []sqliteUnitColumn
	for rows.Next() {
		var c sqliteUnitColumn
		requireOK(t, "scan physical unit column declaration", rows.Scan(&c.name, &c.declaredType, &c.notNull, &c.defaultSQL))
		cols = append(cols, c)
	}
	requireOK(t, "read physical unit column declarations", rows.Err())
	return cols
}

func countPolicyTables(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	requireOK(t, "find physical policy tables", db.QueryRowContext(t.Context(), `
		SELECT count(*) FROM sqlite_schema WHERE type = 'table' AND name IN ('nerv_directories', 'nerv_directory_grants')`).Scan(&count))
	return count
}

func assertMigratedSQLite(t *testing.T, db *sql.DB, cols []sqliteUnitColumn, tables int, want store.UnitRecord) store.DirectoryRecord {
	t.Helper()
	dir, vis := migrationUnitColumns()
	sqliteEqual(t, "physical migrated column declarations", cols, []sqliteUnitColumn{dir, vis})
	sqliteEqual(t, "both physical policy tables exist", tables, 2)
	sqliteEqual(t, "physical unit fields and migrated metadata", readRawSQLiteUnit(t, db, want.UnitID), want)

	ctx := t.Context()
	var visibility store.Visibility
	var fence, created, updated int64
	var archived sql.NullInt64
	requireOK(t, "read physical root row", db.QueryRowContext(ctx, `
		SELECT visibility, vault_fence, created_at, updated_at, archived_at FROM nerv_directories WHERE path = '/'`).
		Scan(&visibility, &fence, &created, &updated, &archived))
	sqliteEqual(t, "stored root visibility", visibility, store.VisibilityInternal)
	sqliteEqual(t, "stored root fence", fence, int64(0))
	sqliteEqual(t, "stored root has SQL NULL archive time", archived.Valid, false)
	var count int
	requireOK(t, "read physical grants table", db.QueryRowContext(ctx, `SELECT count(*) FROM nerv_directory_grants`).Scan(&count))
	sqliteEqual(t, "stored grants initially empty", count, 0)
	return store.DirectoryRecord{Path: "/", Visibility: visibility,
		CreatedAt: time.UnixMicro(created).UTC(), UpdatedAt: time.UnixMicro(updated).UTC()}
}

func assertSQLiteMigratedReads(t *testing.T, s store.Store, want store.UnitRecord, root store.DirectoryRecord) {
	t.Helper()
	assertSQLiteUnitReads(t, s, want)
	got, found, err := s.GetDirectory(t.Context(), "/")
	requireOK(t, "read seeded root", err)
	sqliteEqual(t, "root found", found, true)
	sqliteEqual(t, "root matches physical row", got, root)
	dirs, err := s.ListDirectories(t.Context())
	requireOK(t, "list seeded directories", err)
	sqliteEqual(t, "one root with stable timestamps", dirs, []store.DirectoryRecord{root})
	grants, err := s.ListGrants(t.Context(), "/")
	requireOK(t, "read empty grants table", err)
	sqliteEqual(t, "root grants are initially empty and non-nil", grants, []store.DirectoryGrant{})
}

func readRawSQLiteUnit(t *testing.T, db *sql.DB, id string) store.UnitRecord {
	t.Helper()
	var u store.UnitRecord
	var created, updated int64
	var archived sql.NullInt64
	requireOK(t, "read physical unit row", db.QueryRowContext(t.Context(), `
		SELECT unit_id, plan_revision, source_path, status, retire_reason, authz_epoch, created_at, updated_at,
			archived_at, dir_path, visibility FROM managed_units WHERE unit_id = ?`, id).
		Scan(&u.UnitID, &u.PlanRevision, &u.SourcePath, &u.Status, &u.RetireReason, &u.AuthzEpoch,
			&created, &updated, &archived, &u.DirPath, &u.Visibility))
	u.CreatedAt, u.UpdatedAt = time.UnixMicro(created).UTC(), time.UnixMicro(updated).UTC()
	if archived.Valid {
		at := time.UnixMicro(archived.Int64).UTC()
		u.ArchivedAt = &at
	}
	return u
}

func readStage4SQLiteUnit(t *testing.T, db *sql.DB, id string) store.UnitRecord {
	t.Helper()
	var u store.UnitRecord
	var created, updated int64
	var archived sql.NullInt64
	requireOK(t, "read untouched Stage 4 unit row", db.QueryRowContext(t.Context(), `
		SELECT unit_id, plan_revision, source_path, status, retire_reason, authz_epoch, created_at, updated_at, archived_at
		FROM managed_units WHERE unit_id = ?`, id).
		Scan(&u.UnitID, &u.PlanRevision, &u.SourcePath, &u.Status, &u.RetireReason, &u.AuthzEpoch,
			&created, &updated, &archived))
	u.CreatedAt, u.UpdatedAt = time.UnixMicro(created).UTC(), time.UnixMicro(updated).UTC()
	if archived.Valid {
		at := time.UnixMicro(archived.Int64).UTC()
		u.ArchivedAt = &at
	}
	return u
}

func sqliteReadEmptyDirectory(t *testing.T, db *sql.DB, s store.Store, want store.UnitRecord) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), `UPDATE managed_units SET dir_path = '' WHERE unit_id = ?`, want.UnitID)
	requireOK(t, "set a physically empty directory without calling UpsertUnit", err)
	raw := want
	raw.DirPath = ""
	sqliteEqual(t, "physical empty directory and inherited visibility", readRawSQLiteUnit(t, db, want.UnitID), raw)
	assertSQLiteUnitReads(t, s, want)
}

func assertSQLiteUnitReads(t *testing.T, s store.Store, want store.UnitRecord) {
	t.Helper()
	sqliteEqual(t, "get complete migrated unit", sqliteUnit(t, s, want.UnitID), want)
	listed, err := s.ListUnits(t.Context())
	requireOK(t, "list migrated units", err)
	sqliteEqual(t, "list complete migrated unit", listed, []store.UnitRecord{want})
}
