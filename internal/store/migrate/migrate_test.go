package migrate_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/store/migrate"
	_ "modernc.org/sqlite"
)

func TestMigrationProbe1FreshInitIdempotentAndStatusReadOnly(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "fresh.db")
	db := openMigrationTestDB(t, path)
	ctx := t.Context()

	report, err := migrate.Status(ctx, db, migrate.DialectSQLite)
	if err != nil {
		t.Fatalf("Status on fresh database: %v", err)
	}
	if report.Initialized || report.CurrentVersion != 0 || report.TargetVersion != 2 || report.PendingCount != 2 || len(report.Applied) != 0 {
		t.Fatalf("unexpected fresh status: %+v", report)
	}
	if tables := countSQLiteTables(t, db, "SELECT count(*) FROM sqlite_master WHERE type='table'"); tables != 0 {
		t.Fatalf("Status created %d tables on a fresh database", tables)
	}

	result, err := migrate.Migrate(ctx, db, migrate.DialectSQLite)
	if err != nil {
		t.Fatalf("Migrate fresh database: %v", err)
	}
	if result.AppliedCount != 2 || result.PreviousVersion != 0 || result.CurrentVersion != 2 || result.TargetVersion != 2 {
		t.Fatalf("unexpected fresh migrate result: %+v", result)
	}
	var rootPath string
	if err := db.QueryRowContext(ctx, `SELECT path FROM nerv_directories WHERE path = '/'`).Scan(&rootPath); err != nil {
		t.Fatalf("read seeded root directory: %v", err)
	}
	if rootPath != "/" {
		t.Fatalf("seeded root path = %q, want /", rootPath)
	}

	again, err := migrate.Migrate(ctx, db, migrate.DialectSQLite)
	if err != nil {
		t.Fatalf("idempotent Migrate: %v", err)
	}
	if again.AppliedCount != 0 || again.CurrentVersion != 2 {
		t.Fatalf("idempotent migrate result = %+v", again)
	}
	after, err := migrate.Status(ctx, db, migrate.DialectSQLite)
	if err != nil {
		t.Fatalf("Status after migrate: %v", err)
	}
	if !after.Initialized || after.CurrentVersion != 2 || after.PendingCount != 0 || len(after.Applied) != 2 {
		t.Fatalf("unexpected status after migrate: %+v", after)
	}
	if err := migrate.RequireUpToDate(ctx, db, migrate.DialectSQLite); err != nil {
		t.Fatalf("RequireUpToDate after migrate: %v", err)
	}
}

func TestMigrationProbe2IncrementalUpgradePreservesData(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := openMigrationTestDB(t, filepath.Join(t.TempDir(), "incremental.db"))
	migrations, err := migrate.LoadMigrations(migrate.DialectSQLite)
	if err != nil {
		t.Fatalf("LoadMigrations: %v", err)
	}
	seedMigrationTable(t, db, migrations[0])
	now := time.Now().UTC().UnixMicro()
	if _, err := db.ExecContext(ctx, `INSERT INTO managed_units
(unit_id, plan_revision, source_path, status, retire_reason, authz_epoch, created_at, updated_at, archived_at, dir_path, visibility)
VALUES ('legacy-unit', 'rev-1', '/src/legacy.hcl', 'ACTIVE', '', 7, ?, ?, NULL, '/ops', 'private')`, now, now); err != nil {
		t.Fatalf("seed legacy unit: %v", err)
	}
	if err := migrate.RequireUpToDate(ctx, db, migrate.DialectSQLite); !errors.Is(err, migrate.ErrSchemaVersionBehind) {
		t.Fatalf("RequireUpToDate before v2 = %v, want ErrSchemaVersionBehind", err)
	}
	result, err := migrate.Migrate(ctx, db, migrate.DialectSQLite)
	if err != nil {
		t.Fatalf("incremental Migrate: %v", err)
	}
	if result.AppliedCount != 1 || result.PreviousVersion != 1 || result.CurrentVersion != 2 {
		t.Fatalf("incremental result = %+v", result)
	}
	var dirPath, visibility string
	if err := db.QueryRowContext(ctx, `SELECT dir_path, visibility FROM managed_units WHERE unit_id = 'legacy-unit'`).Scan(&dirPath, &visibility); err != nil {
		t.Fatalf("read preserved unit: %v", err)
	}
	if dirPath != "/ops" || visibility != "private" {
		t.Fatalf("preserved unit metadata = %q/%q", dirPath, visibility)
	}
	if count := countSQLiteTables(t, db, `SELECT count(*) FROM sqlite_master WHERE type='index' AND name='idx_managed_units_dir_status'`); count != 1 {
		t.Fatalf("v2 managed_units index count = %d, want 1", count)
	}
	if err := migrate.RequireUpToDate(ctx, db, migrate.DialectSQLite); err != nil {
		t.Fatalf("RequireUpToDate after v2: %v", err)
	}
}

func TestMigrationProbe2LegacyManagedUnitsBaseline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		extraDDL   string
		wantDirCol string
		wantVisCol string
	}{
		{"MissingBoth", "", "dir_path", "visibility"},
		{"UppercaseDirPath", `ALTER TABLE managed_units ADD COLUMN DIR_PATH TEXT NOT NULL DEFAULT '/'`, "DIR_PATH", "visibility"},
		{"UppercaseVisibility", `ALTER TABLE managed_units ADD COLUMN VISIBILITY TEXT NOT NULL DEFAULT ''`, "dir_path", "VISIBILITY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db := openMigrationTestDB(t, filepath.Join(t.TempDir(), "legacy.db"))
			if _, err := db.ExecContext(ctx, `CREATE TABLE managed_units (
    unit_id       TEXT PRIMARY KEY,
    plan_revision TEXT NOT NULL,
    source_path   TEXT NOT NULL,
    status        TEXT NOT NULL,
    retire_reason TEXT NOT NULL DEFAULT '',
    authz_epoch   INTEGER NOT NULL,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    archived_at   INTEGER
)`); err != nil {
				t.Fatalf("create legacy managed_units: %v", err)
			}
			if tc.extraDDL != "" {
				if _, err := db.ExecContext(ctx, tc.extraDDL); err != nil {
					t.Fatalf("apply partial legacy column: %v", err)
				}
			}
			now := time.Now().UTC().UnixMicro()
			if _, err := db.ExecContext(ctx, `INSERT INTO managed_units
(unit_id, plan_revision, source_path, status, retire_reason, authz_epoch, created_at, updated_at, archived_at)
VALUES ('legacy-row', 'rev-1', '/src/legacy.hcl', 'ACTIVE', '', 3, ?, ?, NULL)`, now, now); err != nil {
				t.Fatalf("seed legacy row: %v", err)
			}
			if _, err := migrate.Migrate(ctx, db, migrate.DialectSQLite); err != nil {
				t.Fatalf("Migrate legacy database: %v", err)
			}
			columns := sqliteManagedUnitColumns(t, db)
			if columns["dir_path"] != tc.wantDirCol || columns["visibility"] != tc.wantVisCol {
				t.Fatalf("migrated columns = %v, want dir_path=%s visibility=%s", columns, tc.wantDirCol, tc.wantVisCol)
			}
			var unitID, dirPath string
			if err := db.QueryRowContext(ctx, `SELECT unit_id, dir_path FROM managed_units WHERE unit_id = 'legacy-row'`).Scan(&unitID, &dirPath); err != nil {
				t.Fatalf("read preserved legacy row: %v", err)
			}
			if unitID != "legacy-row" || dirPath != "/" {
				t.Fatalf("legacy row after migration = %q/%q", unitID, dirPath)
			}
			if count := countSQLiteTables(t, db, `SELECT count(*) FROM nerv_directories WHERE path = '/'`); count != 1 {
				t.Fatalf("root seed rows = %d, want 1", count)
			}
		})
	}
}

func TestMigrationProbe3AheadAndChecksumDriftFailClosed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	t.Run("VersionAhead", func(t *testing.T) {
		t.Parallel()
		db := openMigrationTestDB(t, filepath.Join(t.TempDir(), "ahead.db"))
		if _, err := migrate.Migrate(ctx, db, migrate.DialectSQLite); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if _, err := db.ExecContext(ctx, `UPDATE nerv_schema_migrations SET version = 999 WHERE version = 2`); err != nil {
			t.Fatalf("inject future version: %v", err)
		}
		if _, err := migrate.Status(ctx, db, migrate.DialectSQLite); !errors.Is(err, migrate.ErrSchemaVersionAhead) {
			t.Fatalf("Status ahead = %v, want ErrSchemaVersionAhead", err)
		}
		if _, err := migrate.Migrate(ctx, db, migrate.DialectSQLite); !errors.Is(err, migrate.ErrSchemaVersionAhead) {
			t.Fatalf("Migrate ahead = %v, want ErrSchemaVersionAhead", err)
		}
		if err := migrate.RequireUpToDate(ctx, db, migrate.DialectSQLite); !errors.Is(err, migrate.ErrSchemaVersionAhead) {
			t.Fatalf("RequireUpToDate ahead = %v, want ErrSchemaVersionAhead", err)
		}
	})
	t.Run("ChecksumDrift", func(t *testing.T) {
		t.Parallel()
		db := openMigrationTestDB(t, filepath.Join(t.TempDir(), "drift.db"))
		if _, err := migrate.Migrate(ctx, db, migrate.DialectSQLite); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if _, err := db.ExecContext(ctx, `UPDATE nerv_schema_migrations SET checksum = 'tampered' WHERE version = 1`); err != nil {
			t.Fatalf("tamper checksum: %v", err)
		}
		if _, err := migrate.Status(ctx, db, migrate.DialectSQLite); !errors.Is(err, migrate.ErrMigrationChecksumMismatch) {
			t.Fatalf("Status drift = %v, want ErrMigrationChecksumMismatch", err)
		}
		if _, err := migrate.Migrate(ctx, db, migrate.DialectSQLite); !errors.Is(err, migrate.ErrMigrationChecksumMismatch) {
			t.Fatalf("Migrate drift = %v, want ErrMigrationChecksumMismatch", err)
		}
		if err := migrate.RequireUpToDate(ctx, db, migrate.DialectSQLite); !errors.Is(err, migrate.ErrMigrationChecksumMismatch) {
			t.Fatalf("RequireUpToDate drift = %v, want ErrMigrationChecksumMismatch", err)
		}
	})
}

func TestMigrationProbe4DialectAlignmentAndPostgresSQL(t *testing.T) {
	t.Parallel()
	sqliteMigrations, err := migrate.LoadMigrations(migrate.DialectSQLite)
	if err != nil {
		t.Fatalf("LoadMigrations sqlite: %v", err)
	}
	postgresMigrations, err := migrate.LoadMigrations(migrate.DialectPostgres)
	if err != nil {
		t.Fatalf("LoadMigrations postgres: %v", err)
	}
	if len(sqliteMigrations) != len(postgresMigrations) {
		t.Fatalf("migration counts differ: sqlite=%d postgres=%d", len(sqliteMigrations), len(postgresMigrations))
	}
	integerTimestamp := regexp.MustCompile(`(?i)\b(updated_at|created_at|archived_at|due_at|authz_epoch|tick_gen)\s+(INTEGER|INT|SMALLINT)\b`)
	var allPostgresSQL strings.Builder
	for i, sqliteMigration := range sqliteMigrations {
		postgresMigration := postgresMigrations[i]
		if sqliteMigration.Version != postgresMigration.Version || sqliteMigration.Name != postgresMigration.Name {
			t.Fatalf("migration mismatch at %d: sqlite=%d/%s postgres=%d/%s",
				i, sqliteMigration.Version, sqliteMigration.Name, postgresMigration.Version, postgresMigration.Name)
		}
		upper := strings.ToUpper(postgresMigration.SQL)
		for _, forbidden := range []string{"UNIXEPOCH", "INSERT OR IGNORE", "BLOB", "AUTOINCREMENT", "PRAGMA", "INTEGER"} {
			if strings.Contains(upper, forbidden) {
				t.Fatalf("postgres migration %d contains SQLite-only token %q", postgresMigration.Version, forbidden)
			}
		}
		if integerTimestamp.MatchString(postgresMigration.SQL) {
			t.Fatalf("postgres migration %d uses 32-bit INTEGER for timestamp/epoch", postgresMigration.Version)
		}
		allPostgresSQL.WriteString(postgresMigration.SQL)
		allPostgresSQL.WriteString("\n")
	}
	postgresSQL := allPostgresSQL.String()
	for _, required := range []string{"BYTEA", "BIGINT", "BOOLEAN NOT NULL DEFAULT FALSE", "ON CONFLICT (path) DO NOTHING", "CAST(EXTRACT(EPOCH FROM NOW()) * 1000000 AS BIGINT)"} {
		if !strings.Contains(postgresSQL, required) {
			t.Fatalf("postgres SQL missing required construct %q", required)
		}
	}
	if _, err := migrate.LoadMigrations(migrate.Dialect("mysql")); !errors.Is(err, migrate.ErrUnsupportedDialect) {
		t.Fatalf("LoadMigrations unsupported = %v, want ErrUnsupportedDialect", err)
	}
}

func TestMigrationProbe4PostgresAdvisoryLockProtocol(t *testing.T) {
	t.Parallel()
	stub := &pgStub{}
	db := sql.OpenDB(&pgConnector{stub: stub})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	result, err := migrate.Migrate(t.Context(), db, migrate.DialectPostgres)
	if err != nil {
		t.Fatalf("Migrate postgres stub: %v", err)
	}
	if result.AppliedCount != 2 || result.CurrentVersion != 2 || result.TargetVersion != 2 {
		t.Fatalf("postgres stub result = %+v", result)
	}
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if len(stub.execs) == 0 {
		t.Fatal("postgres stub recorded no statements")
	}
	if first := stub.execs[0].query; !strings.Contains(first, "pg_advisory_lock(7869828601)") {
		t.Fatalf("first statement = %q, want pg_advisory_lock", first)
	}
	if last := stub.execs[len(stub.execs)-1].query; !strings.Contains(last, "pg_advisory_unlock(7869828601)") {
		t.Fatalf("last statement = %q, want pg_advisory_unlock", last)
	}
	sawSchemaProbe := false
	sawSearchPathCapture := false
	var searchPathSets []string
	var captureIndex, pinIndex, restoreIndex, unlockIndex = -1, -1, -1, -1
	for i, exec := range stub.execs {
		if strings.Contains(exec.query, "public.nerv_schema_migrations") {
			t.Fatalf("postgres namespace probe hardcodes public schema: %q", exec.query)
		}
		if strings.Contains(exec.query, "pg_catalog.pg_class") && strings.Contains(exec.query, "current_schema()") {
			sawSchemaProbe = true
		}
		if strings.Contains(exec.query, "current_setting('search_path')") {
			sawSearchPathCapture = true
			captureIndex = i
		}
		if strings.Contains(exec.query, "set_config('search_path'") {
			if len(exec.args) != 1 {
				t.Fatalf("search_path set args = %#v, want one argument", exec.args)
			}
			searchPathSets = append(searchPathSets, fmt.Sprint(exec.args[0].Value))
			switch exec.args[0].Value {
			case `"public"`:
				pinIndex = i
			case `qc_r2_app, qc_r2_shared`:
				restoreIndex = i
			}
		}
		if strings.Contains(exec.query, "pg_advisory_unlock(7869828601)") {
			unlockIndex = i
		}
	}
	if !sawSchemaProbe {
		t.Fatal("postgres migration did not probe the effective schema")
	}
	if !sawSearchPathCapture {
		t.Fatal("postgres migration did not capture the prior search_path")
	}
	if len(searchPathSets) != 2 || searchPathSets[0] != `"public"` || searchPathSets[1] != `qc_r2_app, qc_r2_shared` {
		t.Fatalf("search_path set sequence = %#v, want pin then restore", searchPathSets)
	}
	if captureIndex >= pinIndex || pinIndex >= restoreIndex || restoreIndex >= unlockIndex {
		t.Fatalf("search_path protocol order capture=%d pin=%d restore=%d unlock=%d", captureIndex, pinIndex, restoreIndex, unlockIndex)
	}
	inserts := 0
	for _, exec := range stub.execs {
		if !strings.Contains(exec.query, "INSERT INTO nerv_schema_migrations") {
			continue
		}
		inserts++
		if len(exec.args) != 4 {
			t.Fatalf("migration insert arg count = %d, want 4", len(exec.args))
		}
		for _, placeholder := range []string{"$1", "$2", "$3", "$4"} {
			if !strings.Contains(exec.query, placeholder) {
				t.Fatalf("migration insert missing placeholder %s: %q", placeholder, exec.query)
			}
		}
	}
	if inserts != 2 {
		t.Fatalf("migration metadata inserts = %d, want 2", inserts)
	}
}

func TestMigrationProbe4PostgresDiscardsConnectionWhenRestoreFails(t *testing.T) {
	t.Parallel()
	stub := &pgStub{failSearchPathRestore: true}
	db := sql.OpenDB(&pgConnector{stub: stub})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	result, err := migrate.Migrate(t.Context(), db, migrate.DialectPostgres)
	if err != nil {
		t.Fatalf("Migrate postgres stub with restore failure: %v", err)
	}
	if result.AppliedCount != 2 || result.CurrentVersion != 2 || result.TargetVersion != 2 {
		t.Fatalf("postgres stub result = %+v", result)
	}
	stub.mu.Lock()
	closes := stub.closes
	stub.mu.Unlock()
	if closes == 0 {
		t.Fatal("migration returned a connection whose search_path restoration failed")
	}
}

func openMigrationTestDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open sqlite test database: %v", err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func countSQLiteTables(t *testing.T, db *sql.DB, query string) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(t.Context(), query).Scan(&count); err != nil {
		t.Fatalf("query %q: %v", query, err)
	}
	return count
}

func sqliteManagedUnitColumns(t *testing.T, db *sql.DB) map[string]string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `PRAGMA table_info(managed_units)`)
	if err != nil {
		t.Fatalf("query managed_units columns: %v", err)
	}
	defer func() { _ = rows.Close() }()
	columns := make(map[string]string)
	for rows.Next() {
		var (
			cid        int64
			name       string
			colType    string
			notNull    int64
			defaultVal sql.NullString
			primaryKey int64
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &defaultVal, &primaryKey); err != nil {
			t.Fatalf("scan managed_units column: %v", err)
		}
		columns[strings.ToLower(name)] = name
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate managed_units columns: %v", err)
	}
	return columns
}

func seedMigrationTable(t *testing.T, db *sql.DB, migration migrate.Migration) {
	t.Helper()
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `CREATE TABLE nerv_schema_migrations (
    version    INTEGER PRIMARY KEY,
    name       TEXT NOT NULL,
    checksum   TEXT NOT NULL,
    applied_at BIGINT NOT NULL
)`); err != nil {
		t.Fatalf("create migration metadata table: %v", err)
	}
	if _, err := db.ExecContext(ctx, migration.SQL); err != nil {
		t.Fatalf("apply version %d SQL: %v", migration.Version, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO nerv_schema_migrations (version, name, checksum, applied_at) VALUES (?, ?, ?, ?)`,
		migration.Version, migration.Name, migration.Checksum, time.Now().UTC().UnixMicro()); err != nil {
		t.Fatalf("record version %d: %v", migration.Version, err)
	}
}

type pgExecRecord struct {
	query string
	args  []driver.NamedValue
}

type pgStub struct {
	mu                    sync.Mutex
	execs                 []pgExecRecord
	failSearchPathRestore bool
	closes                int
}

func (s *pgStub) record(query string, args []driver.NamedValue) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execs = append(s.execs, pgExecRecord{query: query, args: append([]driver.NamedValue(nil), args...)})
}

type pgConnector struct {
	stub *pgStub
}

func (c *pgConnector) Connect(context.Context) (driver.Conn, error) {
	return &pgConn{stub: c.stub}, nil
}

func (c *pgConnector) Driver() driver.Driver { return pgDriver{} }

type pgDriver struct{}

func (pgDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("pg stub driver does not support Open")
}

type pgConn struct {
	stub *pgStub
}

func (c *pgConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("pg stub connection does not support Prepare")
}

func (c *pgConn) Close() error {
	c.stub.mu.Lock()
	c.stub.closes++
	c.stub.mu.Unlock()
	return nil
}

func (c *pgConn) Begin() (driver.Tx, error) { return pgTx{}, nil }

func (c *pgConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return pgTx{}, nil
}

func (c *pgConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.stub.record(query, args)
	c.stub.mu.Lock()
	failRestore := c.stub.failSearchPathRestore
	c.stub.mu.Unlock()
	if failRestore && strings.Contains(query, "set_config('search_path'") {
		return nil, errors.New("search_path restore failed")
	}
	return driver.RowsAffected(0), nil
}

func (c *pgConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.stub.record(query, args)
	switch {
	case strings.Contains(query, "pg_catalog.pg_class"):
		return &pgRows{columns: []string{"exists"}, rows: [][]driver.Value{{false}}}, nil
	case strings.Contains(query, "current_setting('search_path')"):
		return &pgRows{columns: []string{"current_setting"}, rows: [][]driver.Value{{`qc_r2_app, qc_r2_shared`}}}, nil
	case strings.Contains(query, "current_schema()"):
		return &pgRows{columns: []string{"current_schema"}, rows: [][]driver.Value{{"public"}}}, nil
	case strings.Contains(query, "set_config('search_path'"):
		value := any(`"public"`)
		if len(args) > 0 {
			value = args[0].Value
		}
		return &pgRows{columns: []string{"set_config"}, rows: [][]driver.Value{{value}}}, nil
	case strings.Contains(query, "FROM nerv_schema_migrations"):
		return &pgRows{columns: []string{"version", "name", "checksum", "applied_at"}}, nil
	}
	return nil, fmt.Errorf("pg stub: unexpected query %q", query)
}

type pgTx struct{}

func (pgTx) Commit() error   { return nil }
func (pgTx) Rollback() error { return nil }

type pgRows struct {
	columns []string
	rows    [][]driver.Value
	index   int
}

func (r *pgRows) Columns() []string { return r.columns }
func (r *pgRows) Close() error      { return nil }

func (r *pgRows) Next(dest []driver.Value) error {
	if r.index >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.index])
	r.index++
	return nil
}
