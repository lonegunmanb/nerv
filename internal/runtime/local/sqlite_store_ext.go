package local

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/store"
	"modernc.org/sqlite"
)

var _ store.Store = (*SQLiteStore)(nil)

const (
	managedUnitsExtendedSchema = `CREATE TABLE IF NOT EXISTS managed_units (
    unit_id       TEXT PRIMARY KEY,
    plan_revision TEXT NOT NULL,
    source_path   TEXT NOT NULL,
    status        TEXT NOT NULL,
    retire_reason TEXT NOT NULL DEFAULT '',
    authz_epoch   INTEGER NOT NULL,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    archived_at   INTEGER,
    dir_path      TEXT NOT NULL DEFAULT '/',
    visibility    TEXT NOT NULL DEFAULT ''
);`
	directoriesSchema = `CREATE TABLE IF NOT EXISTS nerv_directories (
    path        TEXT PRIMARY KEY,
    visibility  TEXT NOT NULL,
    vault_fence INTEGER NOT NULL DEFAULT 0,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    archived_at INTEGER
);`
	directoryGrantsSchema = `CREATE TABLE IF NOT EXISTS nerv_directory_grants (
    dir_path       TEXT NOT NULL,
    principal_type TEXT NOT NULL,
    principal_id   TEXT NOT NULL,
    role           TEXT NOT NULL,
    created_at     INTEGER NOT NULL,
    PRIMARY KEY (dir_path, principal_type, principal_id)
);`
	seedRootDirectorySQL = `INSERT OR IGNORE INTO nerv_directories (path, visibility, vault_fence, created_at, updated_at)
VALUES ('/', 'internal', 0, CAST(unixepoch('now', 'subsec') * 1000000 AS INTEGER), CAST(unixepoch('now', 'subsec') * 1000000 AS INTEGER));`
	migrateManagedUnitsFunction = "nerv_migrate_managed_units"
	migrateManagedUnitsSQL      = `SELECT nerv_migrate_managed_units((SELECT file FROM pragma_database_list WHERE name = 'main'));`
)

func init() {
	sqlite.MustRegisterScalarFunction(migrateManagedUnitsFunction, 1, migrateManagedUnitsSQLFunc)
	sqlitePragmas = append(sqlitePragmas,
		migrateManagedUnitsSQL,
		managedUnitsExtendedSchema,
		directoriesSchema,
		directoryGrantsSchema,
		seedRootDirectorySQL,
	)
}

func migrateManagedUnitsSQLFunc(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("local: %s expects one database path argument", migrateManagedUnitsFunction)
	}
	dbPath, err := migrationPathArgument(args[0])
	if err != nil {
		return nil, err
	}
	if err := migrateLegacyManagedUnits(context.Background(), dbPath); err != nil {
		return nil, err
	}
	return int64(1), nil
}

func migrationPathArgument(value driver.Value) (string, error) {
	switch v := value.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	default:
		return "", fmt.Errorf("local: %s path argument has unsupported type %T", migrateManagedUnitsFunction, value)
	}
}

func migrateLegacyManagedUnits(ctx context.Context, dbPath string) error {
	if strings.TrimSpace(dbPath) == "" {
		return nil
	}
	db, err := sql.Open("sqlite", sqliteMigrationURI(dbPath))
	if err != nil {
		return fmt.Errorf("local: open legacy database for managed_units migration: %w", err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout=5000;"); err != nil {
		return fmt.Errorf("local: configure managed_units migration connection: %w", err)
	}
	columns, exists, err := managedUnitColumnSet(ctx, db)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if !columns["dir_path"] {
		if err := ensureManagedUnitColumn(ctx, db, "dir_path", `ALTER TABLE managed_units ADD COLUMN dir_path TEXT NOT NULL DEFAULT '/'`); err != nil {
			return err
		}
	}
	if !columns["visibility"] {
		if err := ensureManagedUnitColumn(ctx, db, "visibility", `ALTER TABLE managed_units ADD COLUMN visibility TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	return nil
}

func sqliteMigrationURI(dbPath string) string {
	escapedPath := (&url.URL{Path: filepath.ToSlash(dbPath)}).EscapedPath()
	if strings.HasPrefix(escapedPath, "//") {
		escapedPath = "%2F" + escapedPath[1:]
	}
	return "file:" + escapedPath + "?mode=rw"
}

func managedUnitColumnSet(ctx context.Context, db *sql.DB) (map[string]bool, bool, error) {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(managed_units)`)
	if err != nil {
		return nil, false, fmt.Errorf("local: inspect managed_units schema: %w", err)
	}
	defer func() { _ = rows.Close() }()
	columns := make(map[string]bool)
	exists := false
	for rows.Next() {
		var (
			cid        int64
			name       string
			colType    string
			notNull    int64
			defaultV   sql.NullString
			primaryKey int64
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &defaultV, &primaryKey); err != nil {
			return nil, false, fmt.Errorf("local: scan managed_units schema: %w", err)
		}
		exists = true
		columns[strings.ToLower(name)] = true
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("local: iterate managed_units schema: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, false, fmt.Errorf("local: close managed_units schema rows: %w", err)
	}
	return columns, exists, nil
}

func ensureManagedUnitColumn(ctx context.Context, db *sql.DB, column, ddl string) error {
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		if !strings.Contains(strings.ToLower(err.Error()), "duplicate column name") {
			return fmt.Errorf("local: add managed_units.%s: %w", column, err)
		}
		columns, _, inspectErr := managedUnitColumnSet(ctx, db)
		if inspectErr != nil {
			return inspectErr
		}
		if !columns[strings.ToLower(column)] {
			return fmt.Errorf("local: add managed_units.%s: %w", column, err)
		}
	}
	return nil
}

func (*SQLiteStore) Driver() string { return "sqlite" }

func (s *SQLiteStore) ListActors(ctx context.Context, actorType string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(actorType) == "" {
		return nil, fmt.Errorf("%w: actor type must not be blank", store.ErrInvalidArgument)
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT DISTINCT actor_id FROM actor_state
WHERE actor_type = ?
ORDER BY actor_id ASC`, actorType)
	if err != nil {
		return nil, fmt.Errorf("local: list actors of type %q: %w", actorType, err)
	}
	defer func() { _ = rows.Close() }()
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("local: scan actor of type %q: %w", actorType, err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("local: iterate actors of type %q: %w", actorType, err)
	}
	return ids, nil
}

func (s *SQLiteStore) UpsertUnit(ctx context.Context, rec store.UnitRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	dirPath, err := store.NormalizeDirPath(rec.DirPath)
	if err != nil {
		return err
	}
	createdAt := normalizeStoreTime(rec.CreatedAt).UnixMicro()
	updatedAt := normalizeStoreTime(rec.UpdatedAt).UnixMicro()
	var archivedAt sql.NullInt64
	if rec.ArchivedAt != nil {
		archivedAt = sql.NullInt64{Int64: normalizeStoreTime(*rec.ArchivedAt).UnixMicro(), Valid: true}
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO managed_units (
    unit_id, plan_revision, source_path, status, retire_reason,
    authz_epoch, created_at, updated_at, archived_at, dir_path, visibility
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(unit_id) DO UPDATE SET
    plan_revision = excluded.plan_revision,
    source_path = excluded.source_path,
    status = excluded.status,
    retire_reason = excluded.retire_reason,
    authz_epoch = excluded.authz_epoch,
    updated_at = excluded.updated_at,
    archived_at = excluded.archived_at,
    dir_path = excluded.dir_path,
    visibility = excluded.visibility`,
		rec.UnitID, rec.PlanRevision, rec.SourcePath, string(rec.Status), rec.RetireReason,
		int64(rec.AuthzEpoch), createdAt, updatedAt, archivedAt, dirPath, string(rec.Visibility)) //nolint:gosec // G115: UnitRecord.Validate bounds AuthzEpoch to math.MaxInt64.
	if err != nil {
		return fmt.Errorf("local: upsert unit %q: %w", rec.UnitID, err)
	}
	return nil
}

func (s *SQLiteStore) GetUnit(ctx context.Context, unitID string) (store.UnitRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return store.UnitRecord{}, false, err
	}
	if strings.TrimSpace(unitID) == "" {
		return store.UnitRecord{}, false, fmt.Errorf("%w: unit ID must not be blank", store.ErrInvalidArgument)
	}
	row := s.db.QueryRowContext(ctx, `
SELECT unit_id, plan_revision, source_path, status, retire_reason,
       authz_epoch, created_at, updated_at, archived_at, dir_path, visibility
FROM managed_units
WHERE unit_id = ?`, unitID)
	rec, err := scanUnitRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.UnitRecord{}, false, nil
	}
	if err != nil {
		return store.UnitRecord{}, false, fmt.Errorf("local: get unit %q: %w", unitID, err)
	}
	return rec, true, nil
}

func (s *SQLiteStore) ListUnits(ctx context.Context) ([]store.UnitRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT unit_id, plan_revision, source_path, status, retire_reason,
       authz_epoch, created_at, updated_at, archived_at, dir_path, visibility
FROM managed_units
ORDER BY unit_id ASC`)
	if err != nil {
		return nil, fmt.Errorf("local: list units: %w", err)
	}
	defer func() { _ = rows.Close() }()
	units := make([]store.UnitRecord, 0)
	for rows.Next() {
		rec, err := scanUnitRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("local: scan unit: %w", err)
		}
		units = append(units, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("local: iterate units: %w", err)
	}
	return units, nil
}

func (s *SQLiteStore) ArchiveUnit(ctx context.Context, unitID, reason string, archivedAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(unitID) == "" {
		return fmt.Errorf("%w: unit ID must not be blank", store.ErrInvalidArgument)
	}
	if archivedAt.IsZero() {
		return fmt.Errorf("%w: archive time must not be zero", store.ErrInvalidArgument)
	}
	normalizedAt := normalizeStoreTime(archivedAt).UnixMicro()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("local: begin archive unit %q: %w", unitID, err)
	}
	defer func() { _ = tx.Rollback() }()
	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM managed_units WHERE unit_id = ?`, unitID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %q", store.ErrUnitNotFound, unitID)
	}
	if err != nil {
		return fmt.Errorf("local: load unit %q for archive: %w", unitID, err)
	}
	if store.UnitStatus(status) == store.UnitStatusArchived {
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("local: commit idempotent archive of %q: %w", unitID, err)
		}
		return nil
	}
	_, err = tx.ExecContext(ctx, `
UPDATE managed_units
SET status = ?, retire_reason = ?, archived_at = ?, updated_at = ?
WHERE unit_id = ?`,
		string(store.UnitStatusArchived), reason, normalizedAt, normalizedAt, unitID)
	if err != nil {
		return fmt.Errorf("local: archive unit %q: %w", unitID, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("local: commit archive of %q: %w", unitID, err)
	}
	return nil
}

func (s *SQLiteStore) UpsertReminder(ctx context.Context, rec store.ReminderRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	dueAt := normalizeStoreTime(rec.DueAt).UnixMicro()
	updatedAt := normalizeStoreTime(rec.UpdatedAt).UnixMicro()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO actor_reminders (actor_type, actor_id, name, due_at, tick_gen, updated_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(actor_type, actor_id, name) DO UPDATE SET
    due_at = excluded.due_at,
    tick_gen = excluded.tick_gen,
    updated_at = excluded.updated_at`,
		rec.ActorType, rec.ActorID, rec.Name, dueAt, int64(rec.TickGen), updatedAt) //nolint:gosec // G115: ReminderRecord.Validate bounds TickGen to math.MaxInt64.
	if err != nil {
		return fmt.Errorf("local: upsert reminder %q/%q/%q: %w", rec.ActorType, rec.ActorID, rec.Name, err)
	}
	return nil
}

func (s *SQLiteStore) DeleteReminder(ctx context.Context, actorType, actorID, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(actorType) == "" {
		return fmt.Errorf("%w: actor type must not be blank", store.ErrInvalidArgument)
	}
	if strings.TrimSpace(actorID) == "" {
		return fmt.Errorf("%w: actor ID must not be blank", store.ErrInvalidArgument)
	}
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("%w: reminder name must not be blank", store.ErrInvalidArgument)
	}
	_, err := s.db.ExecContext(ctx, `
DELETE FROM actor_reminders
WHERE actor_type = ? AND actor_id = ? AND name = ?`,
		actorType, actorID, name)
	if err != nil {
		return fmt.Errorf("local: delete reminder %q/%q/%q: %w", actorType, actorID, name, err)
	}
	return nil
}

func (s *SQLiteStore) ListDueReminders(ctx context.Context, now time.Time) ([]store.ReminderRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if now.IsZero() {
		return nil, fmt.Errorf("%w: due cutoff must not be zero", store.ErrInvalidArgument)
	}
	cutoff := normalizeStoreTime(now).UnixMicro()
	rows, err := s.db.QueryContext(ctx, `
SELECT actor_type, actor_id, name, due_at, tick_gen, updated_at
FROM actor_reminders
WHERE due_at <= ?
ORDER BY due_at ASC, actor_type ASC, actor_id ASC, name ASC`, cutoff)
	if err != nil {
		return nil, fmt.Errorf("local: list due reminders: %w", err)
	}
	defer func() { _ = rows.Close() }()
	reminders := make([]store.ReminderRecord, 0)
	for rows.Next() {
		var (
			rec       store.ReminderRecord
			dueAt     int64
			tickGen   int64
			updatedAt int64
		)
		if err := rows.Scan(&rec.ActorType, &rec.ActorID, &rec.Name, &dueAt, &tickGen, &updatedAt); err != nil {
			return nil, fmt.Errorf("local: scan due reminder: %w", err)
		}
		rec.DueAt = time.UnixMicro(dueAt).UTC()
		rec.TickGen = uint64(tickGen) //nolint:gosec // G115: actor_reminders.tick_gen stores validated non-negative values.
		rec.UpdatedAt = time.UnixMicro(updatedAt).UTC()
		reminders = append(reminders, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("local: iterate due reminders: %w", err)
	}
	return reminders, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanUnitRecord(scanner rowScanner) (store.UnitRecord, error) {
	var (
		rec        store.UnitRecord
		status     string
		epoch      int64
		created    int64
		updated    int64
		archived   sql.NullInt64
		dirPath    string
		visibility string
	)
	if err := scanner.Scan(
		&rec.UnitID, &rec.PlanRevision, &rec.SourcePath, &status, &rec.RetireReason,
		&epoch, &created, &updated, &archived, &dirPath, &visibility,
	); err != nil {
		return store.UnitRecord{}, err
	}
	normalizedPath, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return store.UnitRecord{}, err
	}
	rec.DirPath = normalizedPath
	rec.Visibility = store.Visibility(visibility)
	rec.Status = store.UnitStatus(status)
	rec.AuthzEpoch = uint64(epoch) //nolint:gosec // G115: managed_units.authz_epoch stores validated positive values.
	rec.CreatedAt = time.UnixMicro(created).UTC()
	rec.UpdatedAt = time.UnixMicro(updated).UTC()
	if archived.Valid {
		at := time.UnixMicro(archived.Int64).UTC()
		rec.ArchivedAt = &at
	}
	return rec, nil
}

func normalizeStoreTime(t time.Time) time.Time {
	return t.UTC().Truncate(time.Microsecond)
}

func (s *SQLiteStore) UpsertDirectory(ctx context.Context, rec store.DirectoryRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := rec.Validate(); err != nil {
		return err
	}
	path, err := store.NormalizeDirPath(rec.Path)
	if err != nil {
		return err
	}
	createdAt := normalizeStoreTime(rec.CreatedAt).UnixMicro()
	updatedAt := normalizeStoreTime(rec.UpdatedAt).UnixMicro()
	var archivedAt sql.NullInt64
	if rec.ArchivedAt != nil {
		archivedAt = sql.NullInt64{Int64: normalizeStoreTime(*rec.ArchivedAt).UnixMicro(), Valid: true}
	}
	vaultFence := 0
	if rec.VaultFence {
		vaultFence = 1
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO nerv_directories (path, visibility, vault_fence, created_at, updated_at, archived_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(path) DO UPDATE SET
    visibility = excluded.visibility,
    vault_fence = excluded.vault_fence,
    updated_at = excluded.updated_at,
    archived_at = excluded.archived_at`,
		path, string(rec.Visibility), vaultFence, createdAt, updatedAt, archivedAt)
	if err != nil {
		return fmt.Errorf("local: upsert directory %q: %w", path, err)
	}
	return nil
}

func (s *SQLiteStore) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	if err := ctx.Err(); err != nil {
		return store.DirectoryRecord{}, false, err
	}
	normalized, err := store.NormalizeDirPath(path)
	if err != nil {
		return store.DirectoryRecord{}, false, err
	}
	row := s.db.QueryRowContext(ctx, `
SELECT path, visibility, vault_fence, created_at, updated_at, archived_at
FROM nerv_directories
WHERE path = ?`, normalized)
	rec, err := scanDirectoryRecord(row)
	if errors.Is(err, sql.ErrNoRows) {
		return store.DirectoryRecord{}, false, nil
	}
	if err != nil {
		return store.DirectoryRecord{}, false, fmt.Errorf("local: get directory %q: %w", normalized, err)
	}
	return rec, true, nil
}

func (s *SQLiteStore) ListDirectories(ctx context.Context) ([]store.DirectoryRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT path, visibility, vault_fence, created_at, updated_at, archived_at
FROM nerv_directories
ORDER BY path ASC`)
	if err != nil {
		return nil, fmt.Errorf("local: list directories: %w", err)
	}
	defer func() { _ = rows.Close() }()
	directories := make([]store.DirectoryRecord, 0)
	for rows.Next() {
		rec, err := scanDirectoryRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("local: scan directory: %w", err)
		}
		directories = append(directories, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("local: iterate directories: %w", err)
	}
	return directories, nil
}

func (s *SQLiteStore) UpsertGrant(ctx context.Context, grant store.DirectoryGrant) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := grant.Validate(); err != nil {
		return err
	}
	dirPath, err := store.NormalizeDirPath(grant.DirPath)
	if err != nil {
		return err
	}
	createdAt := normalizeStoreTime(grant.CreatedAt).UnixMicro()
	_, err = s.db.ExecContext(ctx, `
INSERT INTO nerv_directory_grants (dir_path, principal_type, principal_id, role, created_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(dir_path, principal_type, principal_id) DO UPDATE SET
    role = excluded.role`,
		dirPath, string(grant.PrincipalType), grant.PrincipalID, string(grant.Role), createdAt)
	if err != nil {
		return fmt.Errorf("local: upsert directory grant %q/%q/%q: %w", dirPath, grant.PrincipalType, grant.PrincipalID, err)
	}
	return nil
}

func (s *SQLiteStore) DeleteGrant(ctx context.Context, dirPath string, pType store.PrincipalType, pID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	normalized, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return err
	}
	if pType != store.PrincipalUser && pType != store.PrincipalAgent {
		return fmt.Errorf("%w: unknown principal type %q", store.ErrInvalidArgument, pType)
	}
	if strings.TrimSpace(pID) == "" {
		return fmt.Errorf("%w: principal ID must not be blank", store.ErrInvalidArgument)
	}
	_, err = s.db.ExecContext(ctx, `
DELETE FROM nerv_directory_grants
WHERE dir_path = ? AND principal_type = ? AND principal_id = ?`,
		normalized, string(pType), pID)
	if err != nil {
		return fmt.Errorf("local: delete directory grant %q/%q/%q: %w", normalized, pType, pID, err)
	}
	return nil
}

func (s *SQLiteStore) ListGrants(ctx context.Context, dirPath string) ([]store.DirectoryGrant, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalized, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT dir_path, principal_type, principal_id, role, created_at
FROM nerv_directory_grants
WHERE dir_path = ?
ORDER BY principal_type ASC, principal_id ASC`, normalized)
	if err != nil {
		return nil, fmt.Errorf("local: list directory grants for %q: %w", normalized, err)
	}
	defer func() { _ = rows.Close() }()
	grants := make([]store.DirectoryGrant, 0)
	for rows.Next() {
		var (
			grant       store.DirectoryGrant
			principalTy string
			role        string
			createdAt   int64
		)
		if err := rows.Scan(&grant.DirPath, &principalTy, &grant.PrincipalID, &role, &createdAt); err != nil {
			return nil, fmt.Errorf("local: scan directory grant: %w", err)
		}
		grant.PrincipalType = store.PrincipalType(principalTy)
		grant.Role = store.Role(role)
		grant.CreatedAt = time.UnixMicro(createdAt).UTC()
		grants = append(grants, grant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("local: iterate directory grants: %w", err)
	}
	return grants, nil
}

func scanDirectoryRecord(scanner rowScanner) (store.DirectoryRecord, error) {
	var (
		rec        store.DirectoryRecord
		visibility string
		vaultFence int64
		createdAt  int64
		updatedAt  int64
		archivedAt sql.NullInt64
	)
	if err := scanner.Scan(
		&rec.Path, &visibility, &vaultFence, &createdAt, &updatedAt, &archivedAt,
	); err != nil {
		return store.DirectoryRecord{}, err
	}
	rec.Visibility = store.Visibility(visibility)
	rec.VaultFence = vaultFence != 0
	rec.CreatedAt = time.UnixMicro(createdAt).UTC()
	rec.UpdatedAt = time.UnixMicro(updatedAt).UTC()
	if archivedAt.Valid {
		at := time.UnixMicro(archivedAt.Int64).UTC()
		rec.ArchivedAt = &at
	}
	return rec, nil
}
