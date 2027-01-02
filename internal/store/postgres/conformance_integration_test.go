//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/store/migrate"
	pgstore "github.com/lonegunmanb/nerv/internal/store/postgres"
	"github.com/lonegunmanb/nerv/internal/store/storetest"
)

var integrationSchemaSequence atomic.Uint64

// TestPostgresStoreIntegrationConformance runs the full store contract against
// NERV_TEST_POSTGRES_DSN. The DSN may point at a dedicated database owned by a
// role without CREATEDB; every case allocates an isolated schema inside that
// database instead of creating databases.
func TestPostgresStoreIntegrationConformance(t *testing.T) {
	baseConfig := integrationBaseConfig(t)
	storetest.RunStoreConformance(t, integrationOpenStore(baseConfig))
	t.Run("BytewiseOrdering", func(t *testing.T) {
		s, _ := integrationOpenStore(baseConfig)(t)
		assertBytewiseOrderingMatchesMemStore(t, s)
	})
}

// TestPostgresStoreIntegrationSchemaNamespace verifies that CLI migration,
// status, startup readiness, and adapter SQL all resolve the same effective
// schema even when search_path contains multiple schemas.
func TestPostgresStoreIntegrationSchemaNamespace(t *testing.T) {
	baseConfig := integrationBaseConfig(t)
	baseDSN := os.Getenv("NERV_TEST_POSTGRES_DSN")
	ctx := t.Context()

	t.Run("DedicatedSearchPath", func(t *testing.T) {
		schema := createIntegrationSchema(t, baseConfig)
		dsn, err := withSearchPathDSN(baseDSN, schema)
		if err != nil {
			t.Fatalf("build search_path DSN: %v", err)
		}

		migrated := runCLIJSON[migrate.MigrateResult](t, ctx,
			"db", "migrate", "--json", "--db-driver", "postgres", "--dsn", dsn)
		if migrated.AppliedCount == 0 || migrated.CurrentVersion != migrated.TargetVersion {
			t.Fatalf("first migrate result = %+v", migrated)
		}
		status := runCLIJSON[migrate.StatusReport](t, ctx,
			"db", "status", "--json", "--db-driver", "postgres", "--dsn", dsn)
		if !status.Initialized || status.PendingCount != 0 || status.CurrentVersion != status.TargetVersion {
			t.Fatalf("status after migrate = %+v", status)
		}
		rerun := runCLIJSON[migrate.MigrateResult](t, ctx,
			"db", "migrate", "--json", "--db-driver", "postgres", "--dsn", dsn)
		if rerun.AppliedCount != 0 {
			t.Fatalf("idempotent migrate applied %d migrations", rerun.AppliedCount)
		}

		st, err := pgstore.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("pgstore.Open dedicated search_path: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		const cursor = "cursor-\x00-雪"
		if err := st.SaveCursor(ctx, "collector", cursor); err != nil {
			t.Fatalf("SaveCursor in dedicated schema: %v", err)
		}
		got, found, err := st.LoadCursor(ctx, "collector")
		if err != nil || !found || got != cursor {
			t.Fatalf("LoadCursor = %q, %v, %v", got, found, err)
		}
	})

	t.Run("LegacySchemaCannotMaskFreshSchema", func(t *testing.T) {
		fresh := createIntegrationSchema(t, baseConfig)
		legacy := createIntegrationSchema(t, baseConfig)
		legacyDSN, err := withSearchPathDSN(baseDSN, legacy)
		if err != nil {
			t.Fatalf("build legacy DSN: %v", err)
		}
		runCLIJSON[migrate.MigrateResult](t, ctx,
			"db", "migrate", "--json", "--db-driver", "postgres", "--dsn", legacyDSN)

		legacyConfig := integrationConfigForSchemas(baseConfig, legacy)
		legacyDB := openIntegrationDB(t, legacyConfig, legacy)
		legacyStore, err := pgstore.OpenDB(ctx, legacyDB, pgstore.OpenOptions{})
		if err != nil {
			t.Fatalf("open legacy store: %v", err)
		}
		if err := legacyStore.SaveCursor(ctx, "collector", "legacy"); err != nil {
			t.Fatalf("seed legacy cursor: %v", err)
		}
		if err := legacyStore.Close(); err != nil {
			t.Fatalf("close legacy store: %v", err)
		}

		maskingDSN, err := withSearchPathDSN(baseDSN, fresh, legacy)
		if err != nil {
			t.Fatalf("build masking DSN: %v", err)
		}
		status := runCLIJSON[migrate.StatusReport](t, ctx,
			"db", "status", "--json", "--db-driver", "postgres", "--dsn", maskingDSN)
		if status.Initialized || status.PendingCount == 0 {
			t.Fatalf("status masked legacy schema as fresh: %+v", status)
		}
		if _, err := pgstore.Open(ctx, maskingDSN); !errors.Is(err, migrate.ErrSchemaNotInitialized) {
			t.Fatalf("pgstore.Open with fresh first schema error = %v, want ErrSchemaNotInitialized", err)
		}

		runCLIJSON[migrate.MigrateResult](t, ctx,
			"db", "migrate", "--json", "--db-driver", "postgres", "--dsn", maskingDSN)
		status = runCLIJSON[migrate.StatusReport](t, ctx,
			"db", "status", "--json", "--db-driver", "postgres", "--dsn", maskingDSN)
		if !status.Initialized || status.PendingCount != 0 {
			t.Fatalf("status after fresh migrate = %+v", status)
		}
		st, err := pgstore.Open(ctx, maskingDSN)
		if err != nil {
			t.Fatalf("pgstore.Open after fresh migrate: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if _, found, err := st.LoadCursor(ctx, "collector"); err != nil || found {
			t.Fatalf("fresh schema saw legacy cursor: found=%v err=%v", found, err)
		}
		if err := st.SaveCursor(ctx, "collector", "fresh"); err != nil {
			t.Fatalf("SaveCursor in fresh schema: %v", err)
		}
	})
}

func TestPostgresMigrationPreservesPoolSearchPath(t *testing.T) {
	baseConfig := integrationBaseConfig(t)
	appSchema := createIntegrationSchema(t, baseConfig)
	sharedSchema := createIntegrationSchema(t, baseConfig)
	config := integrationConfigForSchemas(baseConfig, appSchema, sharedSchema)
	db := openIntegrationDB(t, config, appSchema, sharedSchema)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	ctx := t.Context()

	sharedIdentifier := pgx.Identifier{sharedSchema}.Sanitize()
	if _, err := db.ExecContext(ctx, "CREATE TABLE "+sharedIdentifier+".lookup (id integer)"); err != nil {
		t.Fatalf("create shared lookup table: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO "+sharedIdentifier+".lookup (id) VALUES (1)"); err != nil {
		t.Fatalf("seed shared lookup table: %v", err)
	}

	var initialSearchPath string
	if err := db.QueryRowContext(ctx, `SHOW search_path`).Scan(&initialSearchPath); err != nil {
		t.Fatalf("read initial search_path: %v", err)
	}
	assertPoolState := func(stage string) {
		t.Helper()
		var searchPath string
		if err := db.QueryRowContext(ctx, `SHOW search_path`).Scan(&searchPath); err != nil {
			t.Fatalf("%s: read search_path: %v", stage, err)
		}
		if searchPath != initialSearchPath {
			t.Fatalf("%s: search_path = %q, want %q", stage, searchPath, initialSearchPath)
		}
		var count int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM lookup`).Scan(&count); err != nil {
			t.Fatalf("%s: lookup through fallback schema: %v", stage, err)
		}
		if count != 1 {
			t.Fatalf("%s: lookup count = %d, want 1", stage, count)
		}
	}
	assertPoolState("before migration")

	first, err := migrate.Migrate(ctx, db, migrate.DialectPostgres)
	if err != nil {
		t.Fatalf("initial migration: %v", err)
	}
	if first.AppliedCount == 0 || first.CurrentVersion != first.TargetVersion {
		t.Fatalf("initial migration result = %+v", first)
	}
	assertPoolState("after initial migration")

	var appTable, sharedTable sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT to_regclass($1)::text, to_regclass($2)::text`,
		pgx.Identifier{appSchema, "nerv_schema_migrations"}.Sanitize(),
		pgx.Identifier{sharedSchema, "nerv_schema_migrations"}.Sanitize(),
	).Scan(&appTable, &sharedTable); err != nil {
		t.Fatalf("inspect migration table namespaces: %v", err)
	}
	if !appTable.Valid || sharedTable.Valid {
		t.Fatalf("migration table namespace app=%v shared=%v", appTable, sharedTable)
	}

	rerun, err := migrate.Migrate(ctx, db, migrate.DialectPostgres)
	if err != nil {
		t.Fatalf("idempotent migration: %v", err)
	}
	if rerun.AppliedCount != 0 {
		t.Fatalf("idempotent migration applied %d migrations", rerun.AppliedCount)
	}
	assertPoolState("after idempotent migration")

	appIdentifier := pgx.Identifier{appSchema}.Sanitize()
	if _, err := db.ExecContext(ctx, `UPDATE `+appIdentifier+`.nerv_schema_migrations SET checksum = 'tampered' WHERE version = 1`); err != nil {
		t.Fatalf("corrupt migration checksum: %v", err)
	}
	if _, err := migrate.Migrate(ctx, db, migrate.DialectPostgres); !errors.Is(err, migrate.ErrMigrationChecksumMismatch) {
		t.Fatalf("migration after checksum corruption error = %v, want ErrMigrationChecksumMismatch", err)
	}
	assertPoolState("after rejected migration")
}

func integrationBaseConfig(t *testing.T) *pgx.ConnConfig {
	t.Helper()
	dsn := os.Getenv("NERV_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("NERV_TEST_POSTGRES_DSN is not set")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse NERV_TEST_POSTGRES_DSN: %v", err)
	}
	return config
}

func integrationOpenStore(baseConfig *pgx.ConnConfig) storetest.OpenStoreFunc {
	return func(t *testing.T) (store.Store, func(*testing.T) store.Store) {
		t.Helper()
		schema := createIntegrationSchema(t, baseConfig)
		config := integrationConfigForSchemas(baseConfig, schema)
		open := func() *sql.DB {
			return openIntegrationDB(t, config, schema)
		}
		db := open()
		if _, err := migrate.Migrate(t.Context(), db, migrate.DialectPostgres); err != nil {
			t.Fatalf("migrate integration schema %s: %v", schema, err)
		}
		st, err := pgstore.OpenDB(t.Context(), db, pgstore.OpenOptions{})
		if err != nil {
			t.Fatalf("open integration store in schema %s: %v", schema, err)
		}
		current := st
		reopen := func(t *testing.T) store.Store {
			t.Helper()
			if current != nil {
				_ = current.Close()
			}
			reopenedDB := open()
			reopened, err := pgstore.OpenDB(t.Context(), reopenedDB, pgstore.OpenOptions{})
			if err != nil {
				t.Fatalf("reopen integration store in schema %s: %v", schema, err)
			}
			current = reopened
			return reopened
		}
		return st, reopen
	}
}

func integrationConfigForSchemas(baseConfig *pgx.ConnConfig, schemas ...string) *pgx.ConnConfig {
	config := baseConfig.Copy()
	if config.RuntimeParams == nil {
		config.RuntimeParams = make(map[string]string)
	}
	config.RuntimeParams["search_path"] = quoteIntegrationSearchPath(schemas...)
	return config
}

func openIntegrationDB(t *testing.T, config *pgx.ConnConfig, schemas ...string) *sql.DB {
	t.Helper()
	searchPath := quoteIntegrationSearchPath(schemas...)
	db := stdlib.OpenDB(*config, stdlib.OptionAfterConnect(func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET search_path TO "+searchPath)
		return err
	}))
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func quoteIntegrationSearchPath(schemas ...string) string {
	quoted := make([]string, len(schemas))
	for i, schema := range schemas {
		quoted[i] = pgx.Identifier{schema}.Sanitize()
	}
	return strings.Join(quoted, ",")
}

func createIntegrationSchema(t *testing.T, baseConfig *pgx.ConnConfig) string {
	t.Helper()
	ctx := t.Context()
	adminConfig := baseConfig.Copy()
	admin, err := pgx.ConnectConfig(ctx, adminConfig)
	if err != nil {
		t.Fatalf("connect integration database: %v", err)
	}
	name := fmt.Sprintf("nerv_test_%d_%d", time.Now().UnixNano(), integrationSchemaSequence.Add(1))
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		_ = admin.Close(context.Background())
		t.Fatalf("create integration schema %s: %v", name, err)
	}
	if err := admin.Close(ctx); err != nil {
		t.Fatalf("close integration admin connection: %v", err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		conn, err := pgx.ConnectConfig(cleanupCtx, baseConfig.Copy())
		if err != nil {
			t.Logf("connect integration database for cleanup: %v", err)
			return
		}
		defer func() { _ = conn.Close(cleanupCtx) }()
		if _, err := conn.Exec(cleanupCtx, "DROP SCHEMA IF EXISTS "+identifier+" CASCADE"); err != nil {
			t.Logf("drop integration schema %s: %v", name, err)
		}
	})
	return name
}

func withSearchPathDSN(baseDSN string, schemas ...string) (string, error) {
	searchPath := strings.Join(schemas, ",")
	if strings.HasPrefix(baseDSN, "postgres://") || strings.HasPrefix(baseDSN, "postgresql://") {
		parsed, err := url.Parse(baseDSN)
		if err != nil {
			return "", err
		}
		query := parsed.Query()
		query.Set("search_path", searchPath)
		parsed.RawQuery = query.Encode()
		return parsed.String(), nil
	}
	escaped := strings.ReplaceAll(strings.ReplaceAll(searchPath, `\`, `\\`), `'`, `\'`)
	return strings.TrimSpace(baseDSN) + " search_path='" + escaped + "'", nil
}

func runCLIJSON[T any](t any, ctx context.Context, args ...string) T {
	if helper, ok := t.(interface{ Helper() }); ok {
		helper.Helper()
	}
	fatal, ok := t.(interface {
		Fatalf(format string, args ...any)
	})
	if !ok {
		panic("runCLIJSON requires a Fatalf method")
	}
	var stdout, stderr strings.Builder
	run := func(runCtx context.Context, runArgs []string, runStdout, runStderr *strings.Builder) int {
		return cli.Execute(runCtx, runArgs, runStdout, runStderr, cli.Options{})
	}
	if runner, ok := t.(interface {
		RunCLI(context.Context, []string, *strings.Builder, *strings.Builder) int
	}); ok {
		run = runner.RunCLI
	}
	command := "cli"
	if len(args) > 0 {
		switch args[0] {
		case "validate", "plan", "replay", "watch", "server", "db", "init":
			command = args[0]
			if len(args) > 1 && !strings.HasPrefix(args[1], "-") {
				command += " " + args[1]
			}
		}
	}
	code := run(ctx, args, &stdout, &stderr)
	if code != 0 {
		fatal.Fatalf("cli %s exit code = %d, stderr=%s", command, code, stderr.String())
	}
	var out T
	if err := json.Unmarshal([]byte(stdout.String()), &out); err != nil {
		fatal.Fatalf("decode CLI JSON for %s: %v (stdout=%q stderr=%q)", command, err, stdout.String(), stderr.String())
	}
	return out
}

type cliJSONTestFailure struct{}

type cliJSONTestRecorder struct {
	run     func(context.Context, []string, *strings.Builder, *strings.Builder) int
	failure string
}

func (*cliJSONTestRecorder) Helper() {}

func (r *cliJSONTestRecorder) Fatalf(format string, args ...any) {
	r.failure = fmt.Sprintf(format, args...)
	panic(cliJSONTestFailure{})
}

func (r *cliJSONTestRecorder) RunCLI(ctx context.Context, args []string, stdout, stderr *strings.Builder) int {
	if r.run != nil {
		return r.run(ctx, args, stdout, stderr)
	}
	return cli.Execute(ctx, args, stdout, stderr, cli.Options{})
}

func captureCLIJSONFailure(t *testing.T, ctx context.Context, runner func(context.Context, []string, *strings.Builder, *strings.Builder) int, args ...string) (failure string) {
	t.Helper()
	recorder := &cliJSONTestRecorder{run: runner}
	defer func() {
		recovered := recover()
		if _, ok := recovered.(cliJSONTestFailure); ok {
			failure = recorder.failure
			return
		}
		if recovered != nil {
			panic(recovered)
		}
	}()
	runCLIJSON[any](recorder, ctx, args...)
	return ""
}

func TestRunCLIJSONCommandFailureRedactsDSN(t *testing.T) {
	const secret = "qc_fixture_synthetic_secret_068"
	socket := filepath.Join(t.TempDir(), "no-postgres-socket")
	dsn := "host=" + socket + " user=nerv password=" + secret + " dbname=nerv sslmode=disable connect_timeout=1"
	failure := captureCLIJSONFailure(t, t.Context(), nil,
		"db", "status", "--json", "--db-driver", "postgres", "--dsn", dsn)
	if failure == "" {
		t.Fatal("runCLIJSON did not fail for unavailable postgres socket")
	}
	if !strings.Contains(failure, "db status") || !strings.Contains(failure, "exit code =") {
		t.Fatalf("failure missing command or exit diagnostic: %q", failure)
	}
	if strings.Contains(failure, secret) {
		t.Fatalf("failure leaked postgres password: %q", failure)
	}
}

func TestRunCLIJSONDecodeFailureRedactsDSN(t *testing.T) {
	const secret = "qc_fixture_synthetic_secret_068"
	dsn := "host=localhost user=nerv password=" + secret + " dbname=nerv sslmode=disable"
	runner := func(_ context.Context, _ []string, stdout, _ *strings.Builder) int {
		_, _ = stdout.WriteString("{not-json")
		return 0
	}
	failure := captureCLIJSONFailure(t, t.Context(), runner,
		"db", "status", "--json", "--dsn", dsn)
	if failure == "" {
		t.Fatal("runCLIJSON did not fail to decode malformed JSON")
	}
	if !strings.Contains(failure, "decode CLI JSON for db status") || !strings.Contains(failure, "invalid character") {
		t.Fatalf("failure missing decode diagnostic: %q", failure)
	}
	if strings.Contains(failure, secret) {
		t.Fatalf("failure leaked postgres password: %q", failure)
	}
}

type orderingSnapshot struct {
	actors      []string
	units       []string
	reminders   []string
	directories []string
	grants      []string
}

func assertBytewiseOrderingMatchesMemStore(t *testing.T, pgStore store.Store) {
	t.Helper()
	postgresOrder := seedAndReadOrdering(t, pgStore)
	memOrder := seedAndReadOrdering(t, store.NewMemStore())
	if !reflect.DeepEqual(postgresOrder, memOrder) {
		t.Fatalf("postgres ordering = %+v, memstore ordering = %+v", postgresOrder, memOrder)
	}
	want := orderingSnapshot{
		actors:      []string{"Zoo", "apple"},
		units:       []string{"Zoo", "apple"},
		reminders:   []string{"Zoo/x/Zoo", "Zoo/x/apple", "apple/x/a"},
		directories: []string{"/", "/Zoo", "/apple"},
		grants:      []string{"user/Zoo", "user/apple"},
	}
	if !reflect.DeepEqual(postgresOrder, want) {
		t.Fatalf("postgres ordering = %+v, want %+v", postgresOrder, want)
	}
}

func seedAndReadOrdering(t *testing.T, s store.Store) orderingSnapshot {
	t.Helper()
	ctx := t.Context()
	at := time.Date(2300, time.January, 2, 3, 4, 5, 0, time.UTC)
	for _, id := range []string{"Zoo", "apple"} {
		manager, err := s.StateManager("gate", id)
		if err != nil {
			t.Fatalf("StateManager(%q): %v", id, err)
		}
		if err := manager.Set(ctx, "seen", id); err != nil {
			t.Fatalf("Set(%q): %v", id, err)
		}
		if err := manager.Save(ctx); err != nil {
			t.Fatalf("Save(%q): %v", id, err)
		}
		if err := s.UpsertUnit(ctx, store.UnitRecord{
			UnitID: id, PlanRevision: "rev-1", SourcePath: "unit.hcl",
			Status: store.UnitStatusActive, AuthzEpoch: 1,
			CreatedAt: at, UpdatedAt: at, DirPath: "/",
		}); err != nil {
			t.Fatalf("UpsertUnit(%q): %v", id, err)
		}
		if err := s.UpsertDirectory(ctx, store.DirectoryRecord{
			Path: "/" + id, Visibility: store.VisibilityInternal,
			CreatedAt: at, UpdatedAt: at,
		}); err != nil {
			t.Fatalf("UpsertDirectory(%q): %v", id, err)
		}
		if err := s.UpsertGrant(ctx, store.DirectoryGrant{
			DirPath: "/", PrincipalType: store.PrincipalUser, PrincipalID: id,
			Role: store.RoleViewer, CreatedAt: at,
		}); err != nil {
			t.Fatalf("UpsertGrant(%q): %v", id, err)
		}
	}
	due := at.Add(time.Hour)
	for _, rec := range []store.ReminderRecord{
		{ActorType: "Zoo", ActorID: "x", Name: "Zoo", DueAt: due, UpdatedAt: due},
		{ActorType: "Zoo", ActorID: "x", Name: "apple", DueAt: due, UpdatedAt: due},
		{ActorType: "apple", ActorID: "x", Name: "a", DueAt: due, UpdatedAt: due},
	} {
		if err := s.UpsertReminder(ctx, rec); err != nil {
			t.Fatalf("UpsertReminder(%+v): %v", rec, err)
		}
	}

	var snapshot orderingSnapshot
	actors, err := s.ListActors(ctx, "gate")
	if err != nil {
		t.Fatalf("ListActors: %v", err)
	}
	snapshot.actors = actors
	units, err := s.ListUnits(ctx)
	if err != nil {
		t.Fatalf("ListUnits: %v", err)
	}
	for _, unit := range units {
		snapshot.units = append(snapshot.units, unit.UnitID)
	}
	reminders, err := s.ListDueReminders(ctx, due.Add(time.Minute))
	if err != nil {
		t.Fatalf("ListDueReminders: %v", err)
	}
	for _, reminder := range reminders {
		snapshot.reminders = append(snapshot.reminders, reminder.ActorType+"/"+reminder.ActorID+"/"+reminder.Name)
	}
	directories, err := s.ListDirectories(ctx)
	if err != nil {
		t.Fatalf("ListDirectories: %v", err)
	}
	for _, directory := range directories {
		snapshot.directories = append(snapshot.directories, directory.Path)
	}
	grants, err := s.ListGrants(ctx, "/")
	if err != nil {
		t.Fatalf("ListGrants: %v", err)
	}
	for _, grant := range grants {
		snapshot.grants = append(snapshot.grants, string(grant.PrincipalType)+"/"+grant.PrincipalID)
	}
	return snapshot
}
