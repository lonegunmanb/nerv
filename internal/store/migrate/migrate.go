// Package migrate implements the dialect-aware, versioned database schema
// migration engine shared by SQLite and PostgreSQL stores.
package migrate

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Dialect identifies the SQL dialect used by a migration set.
type Dialect string

const (
	DialectSQLite   Dialect = "sqlite"
	DialectPostgres Dialect = "postgres"
)

const (
	postgresAdvisoryLockKey = 7869828601
	postgresCleanupTimeout  = 5 * time.Second
	migrationsTableName     = "nerv_schema_migrations"
)

var (
	ErrUnsupportedDialect        = errors.New("migrate: unsupported dialect")
	ErrSchemaNotInitialized      = errors.New("migrate: database schema is not initialized")
	ErrSchemaVersionBehind       = errors.New("migrate: database schema version is behind binary")
	ErrSchemaVersionAhead        = errors.New("migrate: database schema version is ahead of binary")
	ErrMigrationChecksumMismatch = errors.New("migrate: applied migration checksum mismatch")
)

// Migration is one embedded, versioned SQL migration script.
type Migration struct {
	Version  int
	Name     string
	SQL      string
	Checksum string
}

// AppliedMigration describes a row in nerv_schema_migrations.
type AppliedMigration struct {
	Version   int    `json:"version"`
	Name      string `json:"name"`
	Checksum  string `json:"checksum"`
	AppliedAt int64  `json:"applied_at"`
}

// StatusReport is the read-only snapshot returned by Status.
type StatusReport struct {
	Initialized    bool               `json:"initialized"`
	CurrentVersion int                `json:"current_version"`
	TargetVersion  int                `json:"target_version"`
	PendingCount   int                `json:"pending_count"`
	Applied        []AppliedMigration `json:"applied"`
}

// MigrateResult describes the outcome of one Migrate call.
type MigrateResult struct {
	Initialized     bool               `json:"initialized"`
	PreviousVersion int                `json:"previous_version"`
	CurrentVersion  int                `json:"current_version"`
	TargetVersion   int                `json:"target_version"`
	AppliedCount    int                `json:"applied_count"`
	Applied         []AppliedMigration `json:"applied"`
}

//go:embed sql/sqlite/*.sql sql/postgres/*.sql
var migrationFS embed.FS

type sqlQuerier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// LoadMigrations returns the embedded migrations for dialect ordered by
// strictly increasing version.
func LoadMigrations(dialect Dialect) ([]Migration, error) {
	dir, err := dialectDir(dialect)
	if err != nil {
		return nil, err
	}
	entries, err := fs.ReadDir(migrationFS, dir)
	if err != nil {
		return nil, fmt.Errorf("migrate: read migrations for %s: %w", dialect, err)
	}
	migrations := make([]Migration, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		version, name, err := parseMigrationFilename(entry.Name())
		if err != nil {
			return nil, err
		}
		body, err := migrationFS.ReadFile(dir + "/" + entry.Name())
		if err != nil {
			return nil, fmt.Errorf("migrate: read migration %s: %w", entry.Name(), err)
		}
		sum := sha256.Sum256(body)
		migrations = append(migrations, Migration{
			Version:  version,
			Name:     name,
			SQL:      string(body),
			Checksum: hex.EncodeToString(sum[:]),
		})
	}
	sort.Slice(migrations, func(i, j int) bool { return migrations[i].Version < migrations[j].Version })
	for i := 1; i < len(migrations); i++ {
		if migrations[i].Version <= migrations[i-1].Version {
			return nil, fmt.Errorf("migrate: duplicate migration version %d", migrations[i].Version)
		}
	}
	if len(migrations) == 0 {
		return nil, fmt.Errorf("migrate: no migrations embedded for %s", dialect)
	}
	return migrations, nil
}

// Status reports the database migration state without writing to the database.
func Status(ctx context.Context, db *sql.DB, dialect Dialect) (StatusReport, error) {
	if err := ctx.Err(); err != nil {
		return StatusReport{}, err
	}
	if db == nil {
		return StatusReport{}, errors.New("migrate: nil database handle")
	}
	migrations, err := LoadMigrations(dialect)
	if err != nil {
		return StatusReport{}, err
	}
	if dialect == DialectPostgres {
		conn, err := db.Conn(ctx)
		if err != nil {
			return StatusReport{}, fmt.Errorf("migrate: acquire connection: %w", err)
		}
		defer func() { _ = conn.Close() }()
		return statusWithQuerier(ctx, conn, dialect, migrations)
	}
	return statusWithQuerier(ctx, db, dialect, migrations)
}

func statusWithQuerier(ctx context.Context, q sqlQuerier, dialect Dialect, migrations []Migration) (StatusReport, error) {
	target := migrations[len(migrations)-1].Version
	exists, err := tableExists(ctx, q, dialect)
	if err != nil {
		return StatusReport{}, err
	}
	if !exists {
		return StatusReport{
			Initialized:    false,
			CurrentVersion: 0,
			TargetVersion:  target,
			PendingCount:   len(migrations),
			Applied:        []AppliedMigration{},
		}, nil
	}
	applied, err := readApplied(ctx, q)
	if err != nil {
		return StatusReport{}, err
	}
	if err := validateApplied(migrations, applied); err != nil {
		return StatusReport{}, err
	}
	current := currentVersion(applied)
	return StatusReport{
		Initialized:    true,
		CurrentVersion: current,
		TargetVersion:  target,
		PendingCount:   pendingCount(migrations, current),
		Applied:        applied,
	}, nil
}

// Migrate initializes or incrementally upgrades the database schema to the
// latest embedded migration for dialect.
func Migrate(ctx context.Context, db *sql.DB, dialect Dialect) (MigrateResult, error) {
	if err := ctx.Err(); err != nil {
		return MigrateResult{}, err
	}
	if db == nil {
		return MigrateResult{}, errors.New("migrate: nil database handle")
	}
	migrations, err := LoadMigrations(dialect)
	if err != nil {
		return MigrateResult{}, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return MigrateResult{}, fmt.Errorf("migrate: acquire connection: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if dialect == DialectPostgres {
		if err := acquireAdvisoryLock(ctx, conn); err != nil {
			return MigrateResult{}, err
		}
		var originalSearchPath *string
		defer func() {
			cleanupPostgresMigrationSession(context.WithoutCancel(ctx), conn, originalSearchPath)
		}()
		captured, err := capturePostgresSearchPath(ctx, conn)
		if err != nil {
			return MigrateResult{}, err
		}
		originalSearchPath = &captured
		if err := pinPostgresSearchPath(ctx, conn); err != nil {
			return MigrateResult{}, err
		}
	}
	return migrateOnConn(ctx, conn, dialect, migrations)
}

func migrateOnConn(ctx context.Context, conn *sql.Conn, dialect Dialect, migrations []Migration) (MigrateResult, error) {
	target := migrations[len(migrations)-1].Version
	initialized, err := tableExists(ctx, conn, dialect)
	if err != nil {
		return MigrateResult{}, err
	}
	applied := []AppliedMigration{}
	if initialized {
		applied, err = readApplied(ctx, conn)
		if err != nil {
			return MigrateResult{}, err
		}
		if err := validateApplied(migrations, applied); err != nil {
			return MigrateResult{}, err
		}
	}
	previous := currentVersion(applied)
	result := MigrateResult{
		Initialized:     initialized,
		PreviousVersion: previous,
		CurrentVersion:  previous,
		TargetVersion:   target,
		Applied:         []AppliedMigration{},
	}
	bootstrap := !initialized
	for _, migration := range migrations {
		if migration.Version <= previous {
			continue
		}
		record, err := applyMigration(ctx, conn, dialect, migration, bootstrap)
		if err != nil {
			return MigrateResult{}, err
		}
		bootstrap = false
		result.Applied = append(result.Applied, record)
		result.AppliedCount++
		result.CurrentVersion = migration.Version
		result.Initialized = true
	}
	return result, nil
}

// RequireUpToDate fails closed unless the schema is initialized and exactly
// matches the latest migration embedded in this binary.
func RequireUpToDate(ctx context.Context, db *sql.DB, dialect Dialect) error {
	report, err := Status(ctx, db, dialect)
	if err != nil {
		return err
	}
	if !report.Initialized {
		return ErrSchemaNotInitialized
	}
	if report.CurrentVersion < report.TargetVersion {
		return fmt.Errorf("%w: database version %d, binary target %d", ErrSchemaVersionBehind, report.CurrentVersion, report.TargetVersion)
	}
	if report.CurrentVersion > report.TargetVersion {
		return fmt.Errorf("%w: database version %d, binary target %d", ErrSchemaVersionAhead, report.CurrentVersion, report.TargetVersion)
	}
	return nil
}

func applyMigration(ctx context.Context, conn *sql.Conn, dialect Dialect, migration Migration, bootstrap bool) (AppliedMigration, error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return AppliedMigration{}, fmt.Errorf("migrate: begin transaction for version %d: %w", migration.Version, err)
	}
	defer func() { _ = tx.Rollback() }()
	if bootstrap {
		if err := bootstrapSchema(ctx, tx, dialect); err != nil {
			return AppliedMigration{}, err
		}
	}
	for _, statement := range splitStatements(migration.SQL) {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return AppliedMigration{}, fmt.Errorf("migrate: execute version %d (%s): %w", migration.Version, migration.Name, err)
		}
	}
	appliedAt := time.Now().UTC().UnixMicro()
	if err := insertApplied(ctx, tx, dialect, migration, appliedAt); err != nil {
		return AppliedMigration{}, err
	}
	if err := tx.Commit(); err != nil {
		return AppliedMigration{}, fmt.Errorf("migrate: commit version %d: %w", migration.Version, err)
	}
	return AppliedMigration{
		Version:   migration.Version,
		Name:      migration.Name,
		Checksum:  migration.Checksum,
		AppliedAt: appliedAt,
	}, nil
}

func bootstrapSchema(ctx context.Context, tx *sql.Tx, dialect Dialect) error {
	if dialect == DialectSQLite {
		if err := ensureLegacyManagedUnits(ctx, tx); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, createMigrationsTableSQL()); err != nil {
		return fmt.Errorf("migrate: create %s: %w", migrationsTableName, err)
	}
	return nil
}

func ensureLegacyManagedUnits(ctx context.Context, q sqlQuerier) error {
	columns, exists, err := legacyManagedUnitsColumns(ctx, q)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	if !columns["dir_path"] {
		if _, err := q.ExecContext(ctx, `ALTER TABLE managed_units ADD COLUMN dir_path TEXT NOT NULL DEFAULT '/'`); err != nil {
			return fmt.Errorf("migrate: add managed_units.dir_path: %w", err)
		}
	}
	if !columns["visibility"] {
		if _, err := q.ExecContext(ctx, `ALTER TABLE managed_units ADD COLUMN visibility TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("migrate: add managed_units.visibility: %w", err)
		}
	}
	return nil
}

func legacyManagedUnitsColumns(ctx context.Context, q sqlQuerier) (map[string]bool, bool, error) {
	rows, err := q.QueryContext(ctx, `PRAGMA table_info(managed_units)`)
	if err != nil {
		return nil, false, fmt.Errorf("migrate: inspect legacy managed_units schema: %w", err)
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
			defaultVal sql.NullString
			primaryKey int64
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &defaultVal, &primaryKey); err != nil {
			return nil, false, fmt.Errorf("migrate: scan legacy managed_units schema: %w", err)
		}
		exists = true
		columns[strings.ToLower(name)] = true
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("migrate: iterate legacy managed_units schema: %w", err)
	}
	return columns, exists, nil
}

func insertApplied(ctx context.Context, tx *sql.Tx, dialect Dialect, migration Migration, appliedAt int64) error {
	var query string
	switch dialect {
	case DialectSQLite:
		query = `INSERT INTO ` + migrationsTableName + ` (version, name, checksum, applied_at) VALUES (?, ?, ?, ?)`
	case DialectPostgres:
		query = `INSERT INTO ` + migrationsTableName + ` (version, name, checksum, applied_at) VALUES ($1, $2, $3, $4)`
	default:
		return fmt.Errorf("%w: %q", ErrUnsupportedDialect, dialect)
	}
	if _, err := tx.ExecContext(ctx, query, migration.Version, migration.Name, migration.Checksum, appliedAt); err != nil {
		return fmt.Errorf("migrate: record version %d: %w", migration.Version, err)
	}
	return nil
}

func tableExists(ctx context.Context, q sqlQuerier, dialect Dialect) (bool, error) {
	switch dialect {
	case DialectSQLite:
		var one int
		err := q.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type='table' AND name='nerv_schema_migrations'`).Scan(&one)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, fmt.Errorf("migrate: probe sqlite migration table: %w", err)
		}
		return true, nil
	case DialectPostgres:
		var exists bool
		if err := q.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = current_schema()
      AND c.relname = 'nerv_schema_migrations'
      AND c.relkind IN ('r', 'p')
)`).Scan(&exists); err != nil {
			return false, fmt.Errorf("migrate: probe postgres migration table: %w", err)
		}
		return exists, nil
	default:
		return false, fmt.Errorf("%w: %q", ErrUnsupportedDialect, dialect)
	}
}

func readApplied(ctx context.Context, q sqlQuerier) ([]AppliedMigration, error) {
	rows, err := q.QueryContext(ctx, `SELECT version, name, checksum, applied_at FROM `+migrationsTableName+` ORDER BY version ASC`)
	if err != nil {
		return nil, fmt.Errorf("migrate: read applied migrations: %w", err)
	}
	defer func() { _ = rows.Close() }()
	applied := make([]AppliedMigration, 0)
	for rows.Next() {
		var record AppliedMigration
		if err := rows.Scan(&record.Version, &record.Name, &record.Checksum, &record.AppliedAt); err != nil {
			return nil, fmt.Errorf("migrate: scan applied migration: %w", err)
		}
		applied = append(applied, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("migrate: iterate applied migrations: %w", err)
	}
	return applied, nil
}

func validateApplied(migrations []Migration, applied []AppliedMigration) error {
	target := migrations[len(migrations)-1].Version
	byVersion := make(map[int]Migration, len(migrations))
	for _, migration := range migrations {
		byVersion[migration.Version] = migration
	}
	for _, record := range applied {
		if record.Version > target {
			return fmt.Errorf("%w: database version %d, binary target %d", ErrSchemaVersionAhead, record.Version, target)
		}
	}
	for _, record := range applied {
		migration, ok := byVersion[record.Version]
		if !ok || record.Checksum != migration.Checksum {
			return fmt.Errorf("%w: version %d (%s)", ErrMigrationChecksumMismatch, record.Version, record.Name)
		}
	}
	return nil
}

func currentVersion(applied []AppliedMigration) int {
	current := 0
	for _, record := range applied {
		if record.Version > current {
			current = record.Version
		}
	}
	return current
}

func pendingCount(migrations []Migration, current int) int {
	pending := 0
	for _, migration := range migrations {
		if migration.Version > current {
			pending++
		}
	}
	return pending
}

func dialectDir(dialect Dialect) (string, error) {
	switch dialect {
	case DialectSQLite:
		return "sql/sqlite", nil
	case DialectPostgres:
		return "sql/postgres", nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedDialect, dialect)
	}
}

func parseMigrationFilename(name string) (int, string, error) {
	stem, ok := strings.CutSuffix(name, ".sql")
	if !ok {
		return 0, "", fmt.Errorf("migrate: migration file %q must end in .sql", name)
	}
	versionPart, migrationName, ok := strings.Cut(stem, "_")
	if !ok || migrationName == "" {
		return 0, "", fmt.Errorf("migrate: migration file %q must be named NNNN_name.sql", name)
	}
	version, err := strconv.Atoi(versionPart)
	if err != nil || version <= 0 || len(versionPart) != 4 {
		return 0, "", fmt.Errorf("migrate: migration file %q has invalid version prefix %q", name, versionPart)
	}
	return version, migrationName, nil
}

func createMigrationsTableSQL() string {
	return `CREATE TABLE IF NOT EXISTS ` + migrationsTableName + ` (
    version    INTEGER PRIMARY KEY,
    name       TEXT NOT NULL,
    checksum   TEXT NOT NULL,
    applied_at BIGINT NOT NULL
)`
}

func acquireAdvisoryLock(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, fmt.Sprintf(`SELECT pg_advisory_lock(%d)`, postgresAdvisoryLockKey)); err != nil {
		return fmt.Errorf("migrate: acquire postgres advisory lock: %w", err)
	}
	return nil
}

func releaseAdvisoryLock(ctx context.Context, conn *sql.Conn) error {
	unlockCtx, cancel := context.WithTimeout(ctx, postgresCleanupTimeout)
	defer cancel()
	if _, err := conn.ExecContext(unlockCtx, fmt.Sprintf(`SELECT pg_advisory_unlock(%d)`, postgresAdvisoryLockKey)); err != nil {
		return fmt.Errorf("migrate: release postgres advisory lock: %w", err)
	}
	return nil
}

func capturePostgresSearchPath(ctx context.Context, conn *sql.Conn) (string, error) {
	var searchPath sql.NullString
	if err := conn.QueryRowContext(ctx, `SELECT current_setting('search_path')`).Scan(&searchPath); err != nil {
		return "", fmt.Errorf("migrate: capture postgres search_path: %w", err)
	}
	if !searchPath.Valid {
		return "", errors.New("migrate: postgres search_path is null")
	}
	return searchPath.String, nil
}

func restorePostgresSearchPath(ctx context.Context, conn *sql.Conn, searchPath string) error {
	if _, err := conn.ExecContext(ctx, `SELECT set_config('search_path', $1, false)`, searchPath); err != nil {
		return fmt.Errorf("migrate: restore postgres search_path: %w", err)
	}
	return nil
}

func cleanupPostgresMigrationSession(ctx context.Context, conn *sql.Conn, originalSearchPath *string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postgresCleanupTimeout)
	defer cancel()
	var restoreErr error
	if originalSearchPath != nil {
		restoreErr = restorePostgresSearchPath(cleanupCtx, conn, *originalSearchPath)
	}
	unlockErr := releaseAdvisoryLock(cleanupCtx, conn)
	if restoreErr != nil || unlockErr != nil {
		discardPostgresConnection(conn)
	}
}

func discardPostgresConnection(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

func pinPostgresSearchPath(ctx context.Context, conn *sql.Conn) error {
	var schema sql.NullString
	if err := conn.QueryRowContext(ctx, `SELECT current_schema()`).Scan(&schema); err != nil {
		return fmt.Errorf("migrate: resolve postgres schema: %w", err)
	}
	if !schema.Valid || strings.TrimSpace(schema.String) == "" {
		return errors.New("migrate: postgres search_path resolves to no schema")
	}
	var pinned string
	if err := conn.QueryRowContext(ctx,
		`SELECT set_config('search_path', $1, false)`,
		quotePostgresIdentifier(schema.String),
	).Scan(&pinned); err != nil {
		return fmt.Errorf("migrate: pin postgres search_path: %w", err)
	}
	return nil
}

func quotePostgresIdentifier(identifier string) string {
	return `"` + strings.ReplaceAll(identifier, `"`, `""`) + `"`
}

func splitStatements(script string) []string {
	statements := make([]string, 0)
	var current strings.Builder
	inString := false
	inComment := false
	flush := func() {
		statement := strings.TrimSpace(current.String())
		current.Reset()
		if statement != "" {
			statements = append(statements, statement)
		}
	}
	for i := 0; i < len(script); i++ {
		c := script[i]
		if inComment {
			if c == '\n' {
				inComment = false
				current.WriteByte(c)
			}
			continue
		}
		if inString {
			current.WriteByte(c)
			if c == '\'' {
				if i+1 < len(script) && script[i+1] == '\'' {
					i++
					current.WriteByte(script[i])
				} else {
					inString = false
				}
			}
			continue
		}
		switch c {
		case '-':
			if i+1 < len(script) && script[i+1] == '-' {
				inComment = true
				i++
				continue
			}
			current.WriteByte(c)
		case '\'':
			inString = true
			current.WriteByte(c)
		case ';':
			flush()
		default:
			current.WriteByte(c)
		}
	}
	flush()
	return statements
}
