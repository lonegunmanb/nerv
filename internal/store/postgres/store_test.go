package postgres_test

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/store/migrate"
	pgstore "github.com/lonegunmanb/nerv/internal/store/postgres"
)

var (
	unitColumns      = []string{"unit_id", "plan_revision", "source_path", "status", "retire_reason", "authz_epoch", "created_at", "updated_at", "archived_at", "dir_path", "visibility"}
	reminderColumns  = []string{"actor_type", "actor_id", "name", "due_at", "tick_gen", "updated_at"}
	directoryColumns = []string{"path", "visibility", "vault_fence", "created_at", "updated_at", "archived_at"}
	grantColumns     = []string{"dir_path", "principal_type", "principal_id", "role", "created_at"}
)

func TestPostgresStore_Adversarial(t *testing.T) {
	t.Run("Probe1_MigrationGate", probe1MigrationGate)
	t.Run("Probe2_PlaceholdersAndSemantics", probe2PlaceholdersAndSemantics)
	t.Run("Probe3_SentinelErrorsAndCancellation", probe3SentinelErrorsAndCancellation)
	t.Run("Probe4_CLIDualDriver", probe4CLIDualDriver)
	t.Run("Probe5_ListQueriesAndCollation", probe5ListQueriesAndCollation)
	t.Run("Probe6_StateConcurrency", probe6StateConcurrency)
	t.Run("Probe7_PartialBatchRollback", probe7PartialBatchRollback)
}

type queryHandler func(query string, args []driver.NamedValue) (*stubRows, error)
type execHandler func(query string, args []driver.NamedValue) (driver.Result, error)

type queryRoute struct {
	needle string
	rows   *stubRows
	err    error
}

type stubCall struct {
	op    string
	query string
	args  []driver.NamedValue
}

type stubState struct {
	mu sync.Mutex

	calls   []stubCall
	routes  []queryRoute
	queryFn queryHandler
	execFn  execHandler

	beginHook  func(context.Context) error
	commitHook func() error
	committed  map[string][]byte

	pingErr         error
	beginErr        error
	commitErr       error
	rollbackErr     error
	execErr         error
	execDefaultRows int64

	beginCount    int
	commitCount   int
	rollbackCount int
}

func (s *stubState) record(op, query string, args []driver.NamedValue) {
	copied := make([]driver.NamedValue, len(args))
	copy(copied, args)
	for i := range copied {
		if raw, ok := copied[i].Value.([]byte); ok {
			copied[i].Value = bytes.Clone(raw)
		}
	}
	s.mu.Lock()
	s.calls = append(s.calls, stubCall{op: op, query: query, args: copied})
	s.mu.Unlock()
}

func (s *stubState) resetCalls() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = nil
	s.beginCount, s.commitCount, s.rollbackCount = 0, 0, 0
}

func (s *stubState) setRoutes(routes ...queryRoute) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.routes = append([]queryRoute(nil), routes...)
	s.queryFn = nil
}

func (s *stubState) setQueryFn(fn queryHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queryFn = fn
}

func (s *stubState) setExecFn(fn execHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execFn = fn
}

func (s *stubState) setBeginHook(fn func(context.Context) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beginHook = fn
}

func (s *stubState) setCommitHook(fn func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commitHook = fn
}

func (s *stubState) recordedCalls() []stubCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]stubCall(nil), s.calls...)
}

func (s *stubState) txCounts() (int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.beginCount, s.commitCount, s.rollbackCount
}

type stubConnector struct {
	state *stubState
}

func (c *stubConnector) Connect(context.Context) (driver.Conn, error) {
	return &stubConn{state: c.state}, nil
}

func (*stubConnector) Driver() driver.Driver { return stubDriver{} }

type stubDriver struct{}

func (stubDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("stub driver cannot open by name")
}

type stubConn struct {
	state    *stubState
	activeTx *stubTx
}

func (*stubConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("stub connection does not support Prepare")
}

func (*stubConn) Close() error { return nil }

func (c *stubConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *stubConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.mu.Lock()
	if c.state.beginErr != nil {
		err := c.state.beginErr
		c.state.mu.Unlock()
		return nil, err
	}
	c.state.beginCount++
	hook := c.state.beginHook
	c.state.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			c.state.mu.Lock()
			c.state.beginCount--
			c.state.mu.Unlock()
			return nil, err
		}
	}
	tx := &stubTx{
		state:          c.state,
		conn:           c,
		pendingWrites:  make(map[string][]byte),
		pendingDeletes: make(map[string]struct{}),
	}
	c.state.mu.Lock()
	c.activeTx = tx
	c.state.mu.Unlock()
	return tx, nil
}

func (c *stubConn) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	return c.state.pingErr
}

func (c *stubConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.record("query", query, args)
	c.state.mu.Lock()
	fn := c.state.queryFn
	routes := append([]queryRoute(nil), c.state.routes...)
	c.state.mu.Unlock()
	if fn != nil {
		return fn(query, args)
	}
	for _, route := range routes {
		if strings.Contains(query, route.needle) {
			if route.err != nil {
				return nil, route.err
			}
			return cloneStubRows(route.rows), nil
		}
	}
	return &stubRows{}, nil
}

func (c *stubConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.state.record("exec", query, args)
	c.state.mu.Lock()
	fn := c.state.execFn
	err := c.state.execErr
	rows := c.state.execDefaultRows
	c.state.mu.Unlock()
	if fn != nil {
		return fn(query, args)
	}
	if err != nil {
		return nil, err
	}
	if rows == 0 {
		rows = 1
	}
	c.state.mu.Lock()
	tx := c.activeTx
	c.state.mu.Unlock()
	if tx != nil {
		tx.recordExec(query, args)
	}
	return driver.RowsAffected(rows), nil
}

type stubTx struct {
	state          *stubState
	conn           *stubConn
	done           bool
	pendingWrites  map[string][]byte
	pendingDeletes map[string]struct{}
}

func (t *stubTx) Commit() error {
	t.state.mu.Lock()
	hook := t.state.commitHook
	t.state.mu.Unlock()
	if hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	t.state.mu.Lock()
	err := t.commitLocked()
	t.state.mu.Unlock()
	return err
}

func (t *stubTx) commitLocked() error {
	if t.done {
		return sql.ErrTxDone
	}
	t.done = true
	if t.conn != nil && t.conn.activeTx == t {
		t.conn.activeTx = nil
	}
	if t.state.commitErr != nil {
		return t.state.commitErr
	}
	if len(t.pendingWrites) > 0 || len(t.pendingDeletes) > 0 {
		if t.state.committed == nil {
			t.state.committed = make(map[string][]byte)
		}
		for key, raw := range t.pendingWrites {
			t.state.committed[key] = bytes.Clone(raw)
		}
		for key := range t.pendingDeletes {
			delete(t.state.committed, key)
		}
	}
	t.state.commitCount++
	return nil
}

func (t *stubTx) Rollback() error {
	t.state.mu.Lock()
	defer t.state.mu.Unlock()
	if t.done {
		return sql.ErrTxDone
	}
	t.done = true
	if t.conn != nil && t.conn.activeTx == t {
		t.conn.activeTx = nil
	}
	t.state.rollbackCount++
	return t.state.rollbackErr
}

func (t *stubTx) recordExec(query string, args []driver.NamedValue) {
	switch {
	case strings.Contains(query, "INSERT INTO actor_state"):
		if len(args) != 5 {
			return
		}
		actorType, ok1 := args[0].Value.(string)
		actorID, ok2 := args[1].Value.(string)
		stateKey, ok3 := args[2].Value.(string)
		raw, ok4 := args[3].Value.([]byte)
		if !ok1 || !ok2 || !ok3 || !ok4 {
			return
		}
		t.state.mu.Lock()
		t.pendingWrites[committedStateKey(actorType, actorID, stateKey)] = bytes.Clone(raw)
		t.state.mu.Unlock()
	case strings.Contains(query, "DELETE FROM actor_state"):
		if len(args) != 3 {
			return
		}
		actorType, ok1 := args[0].Value.(string)
		actorID, ok2 := args[1].Value.(string)
		stateKey, ok3 := args[2].Value.(string)
		if !ok1 || !ok2 || !ok3 {
			return
		}
		t.state.mu.Lock()
		t.pendingDeletes[committedStateKey(actorType, actorID, stateKey)] = struct{}{}
		t.state.mu.Unlock()
	}
}

type stubRows struct {
	columns []string
	rows    [][]driver.Value
	index   int
}

func (r *stubRows) Columns() []string { return append([]string(nil), r.columns...) }
func (*stubRows) Close() error        { return nil }

func (r *stubRows) Next(dest []driver.Value) error {
	if r.index >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.index])
	r.index++
	return nil
}

func cloneStubRows(rows *stubRows) *stubRows {
	if rows == nil {
		return &stubRows{}
	}
	copied := make([][]driver.Value, len(rows.rows))
	for i, row := range rows.rows {
		copied[i] = append([]driver.Value(nil), row...)
	}
	return &stubRows{columns: append([]string(nil), rows.columns...), rows: copied}
}

func newStubDB(t *testing.T, state *stubState) *sql.DB {
	t.Helper()
	return newStubDBWithConns(t, state, 1)
}

func newStubDBWithConns(t *testing.T, state *stubState, maxOpen int) *sql.DB {
	t.Helper()
	db := sql.OpenDB(&stubConnector{state: state})
	db.SetMaxOpenConns(maxOpen)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func migrationAppliedRows(t *testing.T) *stubRows {
	t.Helper()
	migrations, err := migrate.LoadMigrations(migrate.DialectPostgres)
	if err != nil {
		t.Fatalf("load postgres migrations: %v", err)
	}
	rows := make([][]driver.Value, 0, len(migrations))
	for _, migration := range migrations {
		rows = append(rows, []driver.Value{
			int64(migration.Version), migration.Name, migration.Checksum, int64(1_700_000_000_000_000),
		})
	}
	return &stubRows{columns: []string{"version", "name", "checksum", "applied_at"}, rows: rows}
}

func migrationReadyQuery(t *testing.T) queryHandler {
	t.Helper()
	return func(query string, _ []driver.NamedValue) (*stubRows, error) {
		switch {
		case strings.Contains(query, "pg_catalog.pg_class"):
			return &stubRows{columns: []string{"exists"}, rows: [][]driver.Value{{true}}}, nil
		case strings.Contains(query, "FROM nerv_schema_migrations"):
			return migrationAppliedRows(t), nil
		default:
			return &stubRows{}, nil
		}
	}
}

func newReadyStub(t *testing.T) (*pgstore.Store, *stubState) {
	t.Helper()
	state := &stubState{}
	state.setQueryFn(migrationReadyQuery(t))
	db := newStubDB(t, state)
	st, err := pgstore.OpenDB(t.Context(), db, pgstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDB ready stub: %v", err)
	}
	state.resetCalls()
	return st, state
}

func newStatefulReadyStub(t *testing.T) (*pgstore.Store, *stubState) {
	t.Helper()
	state := &stubState{}
	state.setQueryFn(func(query string, args []driver.NamedValue) (*stubRows, error) {
		switch {
		case strings.Contains(query, "pg_catalog.pg_class"):
			return &stubRows{columns: []string{"exists"}, rows: [][]driver.Value{{true}}}, nil
		case strings.Contains(query, "FROM nerv_schema_migrations"):
			return migrationAppliedRows(t), nil
		case strings.Contains(query, "SELECT value_json FROM actor_state"):
			return state.committedValueRows(args), nil
		case strings.Contains(query, "SELECT 1 FROM actor_state"):
			return state.committedExistsRows(args), nil
		default:
			return &stubRows{}, nil
		}
	})
	db := newStubDBWithConns(t, state, 2)
	st, err := pgstore.OpenDB(t.Context(), db, pgstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDB stateful ready stub: %v", err)
	}
	state.resetCalls()
	return st, state
}

func committedStateKey(actorType, actorID, stateKey string) string {
	return actorType + "\x00" + actorID + "\x00" + stateKey
}

func (s *stubState) committedValueRows(args []driver.NamedValue) *stubRows {
	key, ok := committedArgsKey(args)
	if !ok {
		return &stubRows{}
	}
	s.mu.Lock()
	raw, found := s.committed[key]
	raw = bytes.Clone(raw)
	s.mu.Unlock()
	if !found {
		return &stubRows{}
	}
	return &stubRows{columns: []string{"value_json"}, rows: [][]driver.Value{{raw}}}
}

func (s *stubState) committedExistsRows(args []driver.NamedValue) *stubRows {
	key, ok := committedArgsKey(args)
	if !ok {
		return &stubRows{}
	}
	s.mu.Lock()
	_, found := s.committed[key]
	s.mu.Unlock()
	if !found {
		return &stubRows{}
	}
	return &stubRows{columns: []string{"?column?"}, rows: [][]driver.Value{{int64(1)}}}
}

func committedArgsKey(args []driver.NamedValue) (string, bool) {
	if len(args) != 3 {
		return "", false
	}
	actorType, ok1 := args[0].Value.(string)
	actorID, ok2 := args[1].Value.(string)
	stateKey, ok3 := args[2].Value.(string)
	if !ok1 || !ok2 || !ok3 {
		return "", false
	}
	return committedStateKey(actorType, actorID, stateKey), true
}

func probe1MigrationGate(t *testing.T) {
	ctx := t.Context()
	const secret = "s3cr3t"

	uninitialized := &stubState{}
	uninitialized.setQueryFn(func(query string, _ []driver.NamedValue) (*stubRows, error) {
		if strings.Contains(query, "pg_catalog.pg_class") {
			return &stubRows{columns: []string{"exists"}, rows: [][]driver.Value{{false}}}, nil
		}
		return nil, fmt.Errorf("unexpected query in uninitialized gate: %s", query)
	})
	_, err := pgstore.OpenDB(ctx, newStubDB(t, uninitialized), pgstore.OpenOptions{AutoMigrate: false})
	if !errors.Is(err, migrate.ErrSchemaNotInitialized) {
		t.Fatalf("uninitialized OpenDB error = %v, want ErrSchemaNotInitialized", err)
	}
	assertMigrationHint(t, err, secret)
	assertReadOnlyReadiness(t, uninitialized)

	migrations, err := migrate.LoadMigrations(migrate.DialectPostgres)
	if err != nil {
		t.Fatalf("LoadMigrations: %v", err)
	}
	behind := &stubState{}
	behind.setQueryFn(func(query string, _ []driver.NamedValue) (*stubRows, error) {
		switch {
		case strings.Contains(query, "pg_catalog.pg_class"):
			return &stubRows{columns: []string{"exists"}, rows: [][]driver.Value{{true}}}, nil
		case strings.Contains(query, "FROM nerv_schema_migrations"):
			return &stubRows{
				columns: []string{"version", "name", "checksum", "applied_at"},
				rows:    [][]driver.Value{{int64(migrations[0].Version), migrations[0].Name, migrations[0].Checksum, int64(42)}},
			}, nil
		default:
			return nil, fmt.Errorf("unexpected query in behind gate: %s", query)
		}
	})
	_, err = pgstore.OpenDB(ctx, newStubDB(t, behind), pgstore.OpenOptions{AutoMigrate: false})
	if !errors.Is(err, migrate.ErrSchemaVersionBehind) {
		t.Fatalf("behind OpenDB error = %v, want ErrSchemaVersionBehind", err)
	}
	assertMigrationHint(t, err, secret)
	assertReadOnlyReadiness(t, behind)

	autoMigrate := &stubState{}
	autoMigrate.setQueryFn(func(query string, _ []driver.NamedValue) (*stubRows, error) {
		switch {
		case strings.Contains(query, "pg_catalog.pg_class"):
			return &stubRows{columns: []string{"exists"}, rows: [][]driver.Value{{false}}}, nil
		case strings.Contains(query, "current_setting('search_path')"):
			return &stubRows{columns: []string{"current_setting"}, rows: [][]driver.Value{{`"public"`}}}, nil
		case strings.Contains(query, "current_schema()"):
			return &stubRows{columns: []string{"current_schema"}, rows: [][]driver.Value{{"public"}}}, nil
		case strings.Contains(query, "set_config('search_path'"):
			return &stubRows{columns: []string{"set_config"}, rows: [][]driver.Value{{`"public"`}}}, nil
		case strings.Contains(query, "FROM nerv_schema_migrations"):
			return &stubRows{columns: []string{"version", "name", "checksum", "applied_at"}}, nil
		default:
			return &stubRows{}, nil
		}
	})
	if _, err := pgstore.OpenDB(ctx, newStubDB(t, autoMigrate), pgstore.OpenOptions{AutoMigrate: true}); err != nil {
		t.Fatalf("AutoMigrate OpenDB: %v", err)
	}
	autoCalls := autoMigrate.recordedCalls()
	findCall(t, autoCalls, "pg_advisory_lock")
	findCall(t, autoCalls, "INSERT INTO nerv_schema_migrations")
	findCall(t, autoCalls, "pg_advisory_unlock")
	assertAllSQLPostgres(t, autoCalls)
}

func assertMigrationHint(t *testing.T, err error, secret string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected migration gate error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "nerv db migrate") || !strings.Contains(msg, "--db-driver postgres") {
		t.Errorf("migration gate error lacks remediation hint: %s", msg)
	}
	if strings.Contains(msg, secret) || strings.Contains(msg, "postgres://") {
		t.Errorf("migration gate error leaked DSN material: %s", msg)
	}
}

func assertReadOnlyReadiness(t *testing.T, state *stubState) {
	t.Helper()
	begin, commit, rollback := state.txCounts()
	if begin != 0 || commit != 0 || rollback != 0 {
		t.Fatalf("readiness gate opened a transaction: begin=%d commit=%d rollback=%d", begin, commit, rollback)
	}
	for _, call := range state.recordedCalls() {
		if call.op == "exec" {
			t.Fatalf("readiness gate executed statement: %s", call.query)
		}
	}
}

func probe2PlaceholdersAndSemantics(t *testing.T) {
	ctx := t.Context()
	st, state := newReadyStub(t)
	if got := st.Driver(); got != "postgres" {
		t.Fatalf("Driver() = %q, want postgres", got)
	}
	probe2StateAndCursors(t, ctx, st, state)
	probe2UnitsAndReminders(t, ctx, st, state)
	probe2DirectoriesAndGrants(t, ctx, st, state)
}

func probe2StateAndCursors(t *testing.T, ctx context.Context, st *pgstore.Store, state *stubState) {
	t.Helper()
	sm, err := st.StateManager("gate", "actor-1")
	if err != nil {
		t.Fatalf("StateManager: %v", err)
	}
	if calls := state.recordedCalls(); len(calls) != 0 {
		t.Fatalf("StateManager executed SQL: %s", describeCalls(calls))
	}
	if err := sm.Set(ctx, "staged", map[string]string{"k": "v"}); err != nil {
		t.Fatalf("Set staged: %v", err)
	}
	var staged map[string]string
	if err := sm.Get(ctx, "staged", &staged); err != nil || staged["k"] != "v" {
		t.Fatalf("Get staged = %v, err=%v", staged, err)
	}
	if found, err := sm.Contains(ctx, "staged"); err != nil || !found {
		t.Fatalf("Contains staged = %v, err=%v", found, err)
	}
	if calls := state.recordedCalls(); len(calls) != 0 {
		t.Fatalf("staged state operations executed SQL: %s", describeCalls(calls))
	}

	state.setRoutes(
		queryRoute{needle: "SELECT value_json FROM actor_state", rows: &stubRows{columns: []string{"value_json"}, rows: [][]driver.Value{{[]byte(`"persisted"`)}}}},
		queryRoute{needle: "SELECT 1 FROM actor_state", rows: &stubRows{columns: []string{"?column?"}, rows: [][]driver.Value{{int64(1)}}}},
	)
	var committed string
	if err := sm.Get(ctx, "committed", &committed); err != nil || committed != "persisted" {
		t.Fatalf("Get committed = %q, err=%v", committed, err)
	}
	if found, err := sm.Contains(ctx, "committed"); err != nil || !found {
		t.Fatalf("Contains committed = %v, err=%v", found, err)
	}
	assertAllSQLPostgres(t, state.recordedCalls())
	state.resetCalls()

	state.setRoutes()
	if err := sm.Set(ctx, "zeta", "value"); err != nil {
		t.Fatalf("Set zeta: %v", err)
	}
	if err := sm.Remove(ctx, "staged"); err != nil {
		t.Fatalf("Remove staged: %v", err)
	}
	if err := sm.Save(ctx); err != nil {
		t.Fatalf("Save staged: %v", err)
	}
	assertTxCounts(t, state, 1, 1, 0)
	calls := state.recordedCalls()
	assertAllSQLPostgres(t, calls)
	insertCall := findCall(t, calls, "INSERT INTO actor_state")
	if !strings.Contains(insertCall.query, "ON CONFLICT (actor_type, actor_id, state_key) DO UPDATE SET") ||
		!strings.Contains(insertCall.query, "value_json = EXCLUDED.value_json") ||
		!strings.Contains(insertCall.query, "updated_at = EXCLUDED.updated_at") || len(insertCall.args) != 5 {
		t.Fatalf("unexpected state upsert: %#v", insertCall)
	}
	deleteCall := findCall(t, calls, "DELETE FROM actor_state")
	if len(deleteCall.args) != 3 || deleteCall.args[2].Value != "staged" {
		t.Fatalf("unexpected state delete: %#v", deleteCall)
	}
	state.resetCalls()

	state.setExecFn(func(string, []driver.NamedValue) (driver.Result, error) {
		return nil, errors.New("injected save failure")
	})
	if err := sm.Set(ctx, "will-retry", "ok"); err != nil {
		t.Fatalf("Set will-retry: %v", err)
	}
	if err := sm.Save(ctx); err == nil || !strings.Contains(err.Error(), "injected save failure") {
		t.Fatalf("Save failure = %v", err)
	}
	assertTxCounts(t, state, 1, 0, 1)
	if found, err := sm.Contains(ctx, "will-retry"); err != nil || !found {
		t.Fatalf("staged state lost after rollback: found=%v err=%v", found, err)
	}
	state.setExecFn(nil)
	state.resetCalls()
	if err := sm.Save(ctx); err != nil {
		t.Fatalf("retry Save: %v", err)
	}
	assertTxCounts(t, state, 1, 1, 0)
	assertAllSQLPostgres(t, state.recordedCalls())
	state.resetCalls()

	if err := sm.Set(ctx, "flushed", "x"); err != nil {
		t.Fatalf("Set flushed: %v", err)
	}
	if err := sm.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	state.setRoutes(queryRoute{needle: "SELECT 1 FROM actor_state", rows: &stubRows{}})
	if found, err := sm.Contains(ctx, "flushed"); err != nil || found {
		t.Fatalf("Flush did not discard staged state: found=%v err=%v", found, err)
	}
	state.resetCalls()

	const cursorID = "collector/雪 'a'"
	const cursorValue = "opaque:\x00雪\n'"
	if err := st.SaveCursor(ctx, cursorID, cursorValue); err != nil {
		t.Fatalf("SaveCursor: %v", err)
	}
	cursorCall := findCall(t, state.recordedCalls(), "INSERT INTO collector_cursors")
	assertAllSQLPostgres(t, []stubCall{cursorCall})
	rawArg, ok := cursorCall.args[1].Value.([]byte)
	if !ok || !bytes.Equal(rawArg, []byte(cursorValue)) {
		t.Fatalf("cursor argument = %#v, want raw []byte", cursorCall.args[1].Value)
	}
	if !strings.Contains(cursorCall.query, "ON CONFLICT (collector_id) DO UPDATE SET") {
		t.Fatalf("unexpected cursor upsert SQL: %s", cursorCall.query)
	}
	state.resetCalls()

	state.setRoutes(queryRoute{needle: "SELECT cursor_value FROM collector_cursors", rows: &stubRows{
		columns: []string{"cursor_value"},
		rows:    [][]driver.Value{{[]byte("a\x00b")}},
	}})
	gotCursor, found, err := st.LoadCursor(ctx, cursorID)
	if err != nil || !found || gotCursor != "a\x00b" {
		t.Fatalf("LoadCursor = %q, %v, %v", gotCursor, found, err)
	}
	assertAllSQLPostgres(t, state.recordedCalls())
	state.resetCalls()
}

func probe2UnitsAndReminders(t *testing.T, ctx context.Context, st *pgstore.Store, state *stubState) {
	t.Helper()
	created := fixtureTime()
	updated := created.Add(time.Hour)
	rec := store.UnitRecord{
		UnitID: "unit-1", PlanRevision: "rev-1", SourcePath: "/src/unit.hcl",
		Status: store.UnitStatusActive, RetireReason: "none", AuthzEpoch: math.MaxInt64,
		CreatedAt: created, UpdatedAt: updated, DirPath: ` \ops\ `, Visibility: store.VisibilityPrivate,
	}
	if err := st.UpsertUnit(ctx, rec); err != nil {
		t.Fatalf("UpsertUnit: %v", err)
	}
	calls := state.recordedCalls()
	assertAllSQLPostgres(t, calls)
	assertConflictPreservesCreatedAt(t, calls, "managed_units")
	unitCall := findCall(t, calls, "INSERT INTO managed_units")
	if len(unitCall.args) != 11 || unitCall.args[5].Value != int64(math.MaxInt64) ||
		unitCall.args[6].Value != utcMicro(created).UnixMicro() || unitCall.args[9].Value != "/ops" {
		t.Fatalf("unexpected UpsertUnit args: %#v", unitCall.args)
	}
	state.resetCalls()

	archived := updated.Add(2 * time.Hour)
	state.setRoutes(queryRoute{needle: "FROM managed_units WHERE unit_id", rows: &stubRows{
		columns: unitColumns,
		rows: [][]driver.Value{{
			"unit-1", "rev-1", "/src/unit.hcl", "ARCHIVED", "retired", int64(7),
			utcMicro(created).UnixMicro(), utcMicro(updated).UnixMicro(), utcMicro(archived).UnixMicro(), "/ops", "private",
		}},
	}})
	gotUnit, found, err := st.GetUnit(ctx, "unit-1")
	if err != nil || !found || gotUnit.ArchivedAt == nil || !gotUnit.ArchivedAt.Equal(utcMicro(archived)) || gotUnit.AuthzEpoch != 7 {
		t.Fatalf("GetUnit = %+v, %v, %v", gotUnit, found, err)
	}
	assertAllSQLPostgres(t, state.recordedCalls())
	state.resetCalls()

	state.setRoutes(queryRoute{needle: "FROM managed_units ORDER BY unit_id", rows: &stubRows{
		columns: unitColumns,
		rows: [][]driver.Value{
			{"alpha", "rev", "/a.hcl", "ACTIVE", "", int64(1), utcMicro(created).UnixMicro(), utcMicro(created).UnixMicro(), nil, "/", ""},
			{"zeta", "rev", "/z.hcl", "ACTIVE", "", int64(2), utcMicro(created).UnixMicro(), utcMicro(created).UnixMicro(), nil, "/", ""},
		},
	}})
	units, err := st.ListUnits(ctx)
	if err != nil || len(units) != 2 || units[0].UnitID != "alpha" || units[1].UnitID != "zeta" {
		t.Fatalf("ListUnits = %+v, err=%v", units, err)
	}
	assertAllSQLPostgres(t, state.recordedCalls())
	state.resetCalls()

	at := fixtureTime().Add(3 * time.Hour)
	if err := st.ArchiveUnit(ctx, "unit-1", "retired", at); err != nil {
		t.Fatalf("ArchiveUnit: %v", err)
	}
	archiveCall := findCall(t, state.recordedCalls(), "UPDATE managed_units")
	assertAllSQLPostgres(t, []stubCall{archiveCall})
	if len(archiveCall.args) != 5 || archiveCall.args[4].Value != "unit-1" || archiveCall.args[3].Value != utcMicro(at).UnixMicro() {
		t.Fatalf("unexpected ArchiveUnit args: %#v", archiveCall.args)
	}
	state.resetCalls()

	reminderAt := fixtureTime()
	reminder := store.ReminderRecord{
		ActorType: "gate", ActorID: "unit-1", Name: "timeout/雪",
		DueAt: reminderAt, TickGen: math.MaxInt64, UpdatedAt: reminderAt.Add(-time.Minute),
	}
	if err := st.UpsertReminder(ctx, reminder); err != nil {
		t.Fatalf("UpsertReminder: %v", err)
	}
	reminderCall := findCall(t, state.recordedCalls(), "INSERT INTO actor_reminders")
	assertAllSQLPostgres(t, []stubCall{reminderCall})
	if len(reminderCall.args) != 6 || reminderCall.args[4].Value != int64(math.MaxInt64) {
		t.Fatalf("unexpected UpsertReminder args: %#v", reminderCall.args)
	}
	state.resetCalls()

	if err := st.DeleteReminder(ctx, "gate", "unit-1", "timeout/雪"); err != nil {
		t.Fatalf("DeleteReminder: %v", err)
	}
	deleteCall := findCall(t, state.recordedCalls(), "DELETE FROM actor_reminders")
	assertAllSQLPostgres(t, []stubCall{deleteCall})
	if len(deleteCall.args) != 3 {
		t.Fatalf("unexpected DeleteReminder args: %#v", deleteCall.args)
	}
	state.resetCalls()

	state.setRoutes(queryRoute{needle: "FROM actor_reminders", rows: &stubRows{
		columns: reminderColumns,
		rows: [][]driver.Value{
			{"gate", "unit-1", "a", utcMicro(reminderAt).UnixMicro(), int64(0), utcMicro(reminderAt).UnixMicro()},
			{"gate", "unit-1", "b", utcMicro(reminderAt).UnixMicro(), int64(1), utcMicro(reminderAt).UnixMicro()},
		},
	}})
	due, err := st.ListDueReminders(ctx, reminderAt)
	if err != nil || len(due) != 2 || due[0].Name != "a" || due[1].TickGen != 1 {
		t.Fatalf("ListDueReminders = %+v, err=%v", due, err)
	}
	dueCall := findCall(t, state.recordedCalls(), "FROM actor_reminders")
	assertAllSQLPostgres(t, []stubCall{dueCall})
	if len(dueCall.args) != 1 || dueCall.args[0].Value != utcMicro(reminderAt).UnixMicro() {
		t.Fatalf("unexpected ListDueReminders args: %#v", dueCall.args)
	}
	state.resetCalls()
}

func probe2DirectoriesAndGrants(t *testing.T, ctx context.Context, st *pgstore.Store, state *stubState) {
	t.Helper()
	dirCreated := fixtureTime()
	dirUpdated := dirCreated.Add(time.Minute)
	dirArchived := dirUpdated.Add(time.Minute)
	dir := store.DirectoryRecord{
		Path: ` \ops\ `, Visibility: store.VisibilityPrivate, VaultFence: true,
		CreatedAt: dirCreated, UpdatedAt: dirUpdated, ArchivedAt: &dirArchived,
	}
	if err := st.UpsertDirectory(ctx, dir); err != nil {
		t.Fatalf("UpsertDirectory: %v", err)
	}
	calls := state.recordedCalls()
	assertAllSQLPostgres(t, calls)
	assertConflictPreservesCreatedAt(t, calls, "nerv_directories")
	dirCall := findCall(t, calls, "INSERT INTO nerv_directories")
	if len(dirCall.args) != 6 || dirCall.args[0].Value != "/ops" || dirCall.args[2].Value != true ||
		dirCall.args[5].Value != utcMicro(dirArchived).UnixMicro() {
		t.Fatalf("unexpected UpsertDirectory args: %#v", dirCall.args)
	}
	state.resetCalls()

	state.setRoutes(queryRoute{needle: "FROM nerv_directories WHERE path", rows: &stubRows{
		columns: directoryColumns,
		rows: [][]driver.Value{{
			"/ops", "private", true, utcMicro(dirCreated).UnixMicro(), utcMicro(dirUpdated).UnixMicro(), utcMicro(dirArchived).UnixMicro(),
		}},
	}})
	gotDir, found, err := st.GetDirectory(ctx, ` \ops\ `)
	if err != nil || !found || gotDir.Path != "/ops" || gotDir.ArchivedAt == nil || !gotDir.VaultFence {
		t.Fatalf("GetDirectory = %+v, %v, %v", gotDir, found, err)
	}
	getDirCall := findCall(t, state.recordedCalls(), "FROM nerv_directories WHERE path")
	assertAllSQLPostgres(t, state.recordedCalls())
	if len(getDirCall.args) != 1 || getDirCall.args[0].Value != "/ops" {
		t.Fatalf("GetDirectory args = %#v", getDirCall.args)
	}
	state.resetCalls()

	state.setRoutes(queryRoute{needle: "FROM nerv_directories ORDER BY path", rows: &stubRows{
		columns: directoryColumns,
		rows: [][]driver.Value{
			{"/", "internal", false, utcMicro(dirCreated).UnixMicro(), utcMicro(dirUpdated).UnixMicro(), nil},
			{"/ops", "private", true, utcMicro(dirCreated).UnixMicro(), utcMicro(dirUpdated).UnixMicro(), nil},
		},
	}})
	dirs, err := st.ListDirectories(ctx)
	if err != nil || len(dirs) != 2 || dirs[0].Path != "/" || dirs[1].Path != "/ops" {
		t.Fatalf("ListDirectories = %+v, err=%v", dirs, err)
	}
	assertAllSQLPostgres(t, state.recordedCalls())
	state.resetCalls()

	grantCreated := fixtureTime()
	grant := store.DirectoryGrant{
		DirPath: ` \ops\ `, PrincipalType: store.PrincipalUser, PrincipalID: "alice",
		Role: store.RoleOwner, CreatedAt: grantCreated,
	}
	if err := st.UpsertGrant(ctx, grant); err != nil {
		t.Fatalf("UpsertGrant: %v", err)
	}
	calls = state.recordedCalls()
	assertAllSQLPostgres(t, calls)
	assertConflictPreservesCreatedAt(t, calls, "nerv_directory_grants")
	grantCall := findCall(t, calls, "INSERT INTO nerv_directory_grants")
	if len(grantCall.args) != 5 || grantCall.args[0].Value != "/ops" {
		t.Fatalf("unexpected UpsertGrant args: %#v", grantCall.args)
	}
	updateIdx := strings.Index(grantCall.query, "DO UPDATE SET")
	if updateIdx < 0 || !strings.Contains(grantCall.query[updateIdx:], "role = EXCLUDED.role") {
		t.Fatalf("grant conflict update must only change role: %s", grantCall.query)
	}
	state.resetCalls()

	if err := st.DeleteGrant(ctx, ` \ops\ `, store.PrincipalUser, "alice"); err != nil {
		t.Fatalf("DeleteGrant: %v", err)
	}
	deleteGrantCall := findCall(t, state.recordedCalls(), "DELETE FROM nerv_directory_grants")
	assertAllSQLPostgres(t, state.recordedCalls())
	if len(deleteGrantCall.args) != 3 || deleteGrantCall.args[0].Value != "/ops" {
		t.Fatalf("DeleteGrant args = %#v", deleteGrantCall.args)
	}
	state.resetCalls()

	state.setRoutes(queryRoute{needle: "FROM nerv_directory_grants", rows: &stubRows{
		columns: grantColumns,
		rows: [][]driver.Value{{
			"/ops", "user", "alice", "owner", utcMicro(grantCreated).UnixMicro(),
		}},
	}})
	grants, err := st.ListGrants(ctx, ` \ops\ `)
	if err != nil || len(grants) != 1 || grants[0].PrincipalID != "alice" || grants[0].Role != store.RoleOwner {
		t.Fatalf("ListGrants = %+v, err=%v", grants, err)
	}
	listGrantCall := findCall(t, state.recordedCalls(), "FROM nerv_directory_grants")
	assertAllSQLPostgres(t, state.recordedCalls())
	if len(listGrantCall.args) != 1 || listGrantCall.args[0].Value != "/ops" {
		t.Fatalf("ListGrants args = %#v", listGrantCall.args)
	}
	state.resetCalls()
}

func probe3SentinelErrorsAndCancellation(t *testing.T) {
	ctx := t.Context()
	st, state := newReadyStub(t)
	at := fixtureTime()

	state.setExecFn(func(string, []driver.NamedValue) (driver.Result, error) {
		return driver.RowsAffected(0), nil
	})
	if err := st.ArchiveUnit(ctx, "missing", "reason", at); !errors.Is(err, store.ErrUnitNotFound) {
		t.Fatalf("ArchiveUnit 0 rows error = %v, want ErrUnitNotFound", err)
	}
	state.setExecFn(nil)
	state.resetCalls()

	if _, err := pgstore.Open(ctx, " \t"); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("Open blank DSN error = %v, want ErrInvalidArgument", err)
	}
	if _, err := pgstore.OpenWithOptions(ctx, "", pgstore.OpenOptions{AutoMigrate: true}); !errors.Is(err, store.ErrInvalidArgument) {
		t.Fatalf("OpenWithOptions blank DSN error = %v, want ErrInvalidArgument", err)
	}

	blankCalls := []struct {
		name string
		call func() error
	}{
		{"empty actor type", func() error { _, err := st.StateManager(" \t", "actor"); return err }},
		{"empty actor ID", func() error { _, err := st.StateManager("gate", " \t"); return err }},
		{"empty list actors type", func() error { _, err := st.ListActors(ctx, " \t"); return err }},
		{"empty unit ID get", func() error { _, _, err := st.GetUnit(ctx, " \t"); return err }},
		{"empty unit ID archive", func() error { return st.ArchiveUnit(ctx, " \t", "reason", at) }},
		{"zero archive time", func() error { return st.ArchiveUnit(ctx, "unit", "reason", time.Time{}) }},
		{"empty cursor ID load", func() error { _, _, err := st.LoadCursor(ctx, " \t"); return err }},
		{"empty cursor ID save", func() error { return st.SaveCursor(ctx, " \t", "x") }},
		{"empty reminder delete", func() error { return st.DeleteReminder(ctx, " \t", "id", "name") }},
		{"zero reminder cutoff", func() error { _, err := st.ListDueReminders(ctx, time.Time{}); return err }},
		{"invalid directory path get", func() error { _, _, err := st.GetDirectory(ctx, "/a//"); return err }},
		{"invalid directory path list grants", func() error { _, err := st.ListGrants(ctx, "/a//"); return err }},
		{"invalid principal type delete grant", func() error { return st.DeleteGrant(ctx, "/", "service", "id") }},
	}
	for _, tc := range blankCalls {
		state.resetCalls()
		if err := tc.call(); !errors.Is(err, store.ErrInvalidArgument) {
			t.Errorf("%s error = %v, want ErrInvalidArgument", tc.name, err)
		}
		if calls := state.recordedCalls(); len(calls) != 0 {
			t.Errorf("%s executed %d SQL calls before validation", tc.name, len(calls))
		}
	}

	state.setRoutes()
	if _, found, err := st.GetUnit(ctx, "missing"); err != nil || found {
		t.Fatalf("GetUnit missing = found:%v err:%v", found, err)
	}
	if _, found, err := st.GetDirectory(ctx, "/missing"); err != nil || found {
		t.Fatalf("GetDirectory missing = found:%v err:%v", found, err)
	}
	if _, found, err := st.LoadCursor(ctx, "missing"); err != nil || found {
		t.Fatalf("LoadCursor missing = found:%v err:%v", found, err)
	}
	smMissing, err := st.StateManager("gate", "missing")
	if err != nil {
		t.Fatalf("StateManager missing: %v", err)
	}
	var missingValue string
	if err := smMissing.Get(ctx, "k", &missingValue); !errors.Is(err, actorrt.ErrStateNotFound) {
		t.Fatalf("missing committed state error = %v, want ErrStateNotFound", err)
	}
	state.resetCalls()

	assertCanceledOperations(t, ctx, st, state, at)
}

func assertCanceledOperations(t *testing.T, ctx context.Context, st *pgstore.Store, state *stubState, at time.Time) {
	t.Helper()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	sm, err := st.StateManager("gate", "actor")
	if err != nil {
		t.Fatalf("StateManager: %v", err)
	}
	if err := sm.Set(ctx, "staged", "x"); err != nil {
		t.Fatalf("seed staged state: %v", err)
	}
	state.resetCalls()

	operations := []struct {
		name string
		call func() error
	}{
		{"ListActors", func() error { _, err := st.ListActors(canceled, "gate"); return err }},
		{"LoadCursor", func() error { _, _, err := st.LoadCursor(canceled, "c"); return err }},
		{"SaveCursor", func() error { return st.SaveCursor(canceled, "c", "v") }},
		{"UpsertUnit", func() error { return st.UpsertUnit(canceled, unitFixtureForTest()) }},
		{"GetUnit", func() error { _, _, err := st.GetUnit(canceled, "u"); return err }},
		{"ListUnits", func() error { _, err := st.ListUnits(canceled); return err }},
		{"ArchiveUnit", func() error { return st.ArchiveUnit(canceled, "u", "r", at) }},
		{"UpsertReminder", func() error { return st.UpsertReminder(canceled, reminderFixtureForTest(at)) }},
		{"DeleteReminder", func() error { return st.DeleteReminder(canceled, "gate", "id", "name") }},
		{"ListDueReminders", func() error { _, err := st.ListDueReminders(canceled, at); return err }},
		{"UpsertDirectory", func() error { return st.UpsertDirectory(canceled, directoryFixtureForTest()) }},
		{"GetDirectory", func() error { _, _, err := st.GetDirectory(canceled, "/"); return err }},
		{"ListDirectories", func() error { _, err := st.ListDirectories(canceled); return err }},
		{"UpsertGrant", func() error { return st.UpsertGrant(canceled, grantFixtureForTest()) }},
		{"DeleteGrant", func() error { return st.DeleteGrant(canceled, "/", store.PrincipalUser, "id") }},
		{"ListGrants", func() error { _, err := st.ListGrants(canceled, "/"); return err }},
		{"State Get", func() error { var out string; return sm.Get(canceled, "k", &out) }},
		{"State Set", func() error { return sm.Set(canceled, "k", "v") }},
		{"State Remove", func() error { return sm.Remove(canceled, "k") }},
		{"State Contains", func() error { _, err := sm.Contains(canceled, "k"); return err }},
		{"State Save", func() error { return sm.Save(canceled) }},
		{"State Flush", func() error { return sm.Flush(canceled) }},
	}
	for _, op := range operations {
		if err := op.call(); !errors.Is(err, context.Canceled) {
			t.Errorf("%s error = %v, want context.Canceled", op.name, err)
		}
		if calls := state.recordedCalls(); len(calls) != 0 {
			t.Errorf("%s executed %d SQL calls with canceled context", op.name, len(calls))
		}
	}
	if err := sm.Flush(ctx); err != nil {
		t.Fatalf("cleanup Flush: %v", err)
	}
}

func probe4CLIDualDriver(t *testing.T) {
	ctx := t.Context()
	reg := cli.DefaultStoreRegistry()
	if reg == nil {
		t.Fatal("DefaultStoreRegistry returned nil")
	}
	if _, err := reg.Open(ctx, "postgres", ""); !errors.Is(err, store.ErrInvalidArgument) || errors.Is(err, store.ErrDriverNotFound) {
		t.Fatalf("postgres registry blank DSN error = %v, want ErrInvalidArgument", err)
	}
	if _, err := reg.Open(ctx, "sqlite", ""); errors.Is(err, store.ErrDriverNotFound) {
		t.Fatalf("sqlite driver not registered: %v", err)
	}
	if _, err := reg.Open(ctx, "missing-driver", ""); !errors.Is(err, store.ErrDriverNotFound) {
		t.Fatalf("missing driver error = %v, want ErrDriverNotFound", err)
	}
	openers := cli.DefaultDBOpeners()
	for _, driverName := range []string{"sqlite", "postgres"} {
		if openers[driverName] == nil {
			t.Fatalf("DefaultDBOpeners missing %q", driverName)
		}
	}

	t.Setenv("NERV_DB_DRIVER", "postgres")
	t.Setenv("NERV_DB_DSN", "")
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"server", []string{"server", "--dev"}},
		{"watch_list", []string{"watch", "list"}},
		{"db_status", []string{"db", "status"}},
	} {
		var stderr strings.Builder
		code := cli.Execute(ctx, tc.args, io.Discard, &stderr, cli.Options{})
		if code != cli.ExitUsageOrValidationError {
			t.Fatalf("%s exit code = %d, want %d (stderr=%s)", tc.name, code, cli.ExitUsageOrValidationError, stderr.String())
		}
		if !strings.Contains(strings.ToLower(stderr.String()), "dsn") {
			t.Errorf("%s stderr does not mention dsn: %s", tc.name, stderr.String())
		}
	}

	const envDSN = "postgres://nerv:secret@db.example:5432/nerv"
	t.Setenv("NERV_DB_DSN", envDSN)
	gotDSN := runStatusWithOpener(t, ctx, []string{"db", "status"})
	if gotDSN != envDSN {
		t.Fatalf("env DSN passed to opener = %q, want %q", gotDSN, envDSN)
	}
	gotDSN = runStatusWithOpener(t, ctx, []string{"db", "status", "--dsn", "flag-dsn"})
	if gotDSN != "flag-dsn" {
		t.Fatalf("flag DSN passed to opener = %q, want flag-dsn", gotDSN)
	}
}

func probe5ListQueriesAndCollation(t *testing.T) {
	ctx := t.Context()
	st, state := newReadyStub(t)

	state.setRoutes(queryRoute{needle: "FROM actor_state WHERE actor_type = $1", rows: &stubRows{
		columns: []string{"actor_id"},
		rows:    [][]driver.Value{{"Zoo"}, {"apple"}},
	}})
	actors, err := st.ListActors(ctx, "gate")
	if err != nil || len(actors) != 2 || actors[0] != "Zoo" || actors[1] != "apple" {
		t.Fatalf("ListActors = %v, err=%v", actors, err)
	}
	calls := state.recordedCalls()
	assertAllSQLPostgres(t, calls)
	listActorsCall := findCall(t, calls, "FROM actor_state")
	if len(listActorsCall.args) != 1 || listActorsCall.args[0].Value != "gate" {
		t.Fatalf("ListActors args = %#v, want actor type gate", listActorsCall.args)
	}
	if !strings.Contains(listActorsCall.query, "$1") || !strings.Contains(listActorsCall.query, `actor_id COLLATE "C"`) {
		t.Fatalf("ListActors SQL = %q, want $1 and bytewise actor_id collation", listActorsCall.query)
	}
	state.resetCalls()

	if _, err := st.ListUnits(ctx); err != nil {
		t.Fatalf("ListUnits: %v", err)
	}
	assertListCollation(t, state.recordedCalls(), "FROM managed_units", []string{`unit_id COLLATE "C"`})
	state.resetCalls()

	if _, err := st.ListDueReminders(ctx, fixtureTime()); err != nil {
		t.Fatalf("ListDueReminders: %v", err)
	}
	assertListCollation(t, state.recordedCalls(), "FROM actor_reminders", []string{
		`actor_type COLLATE "C"`, `actor_id COLLATE "C"`, `name COLLATE "C"`,
	})
	state.resetCalls()

	if _, err := st.ListDirectories(ctx); err != nil {
		t.Fatalf("ListDirectories: %v", err)
	}
	assertListCollation(t, state.recordedCalls(), "FROM nerv_directories", []string{`path COLLATE "C"`})
	state.resetCalls()

	if _, err := st.ListGrants(ctx, "/"); err != nil {
		t.Fatalf("ListGrants: %v", err)
	}
	assertListCollation(t, state.recordedCalls(), "FROM nerv_directory_grants", []string{
		`principal_type COLLATE "C"`, `principal_id COLLATE "C"`,
	})
}

func assertListCollation(t *testing.T, calls []stubCall, needle string, required []string) {
	t.Helper()
	assertAllSQLPostgres(t, calls)
	call := findCall(t, calls, needle)
	for _, fragment := range required {
		if !strings.Contains(call.query, fragment) {
			t.Fatalf("list SQL %q missing bytewise collation %q", call.query, fragment)
		}
	}
}

func probe6StateConcurrency(t *testing.T) {
	t.Run("OverlappingSaveGate", testOverlappingSaveGate)
	t.Run("TombstoneGeneration", testTombstoneGeneration)
}

func testOverlappingSaveGate(t *testing.T) {
	ctx := t.Context()
	st, state := newStatefulReadyStub(t)
	manager, err := st.StateManager("gate", "actor")
	if err != nil {
		t.Fatalf("StateManager: %v", err)
	}
	if err := manager.Set(ctx, "key", "old"); err != nil {
		t.Fatalf("stage old value: %v", err)
	}

	firstBeginStarted := make(chan struct{})
	secondBeginStarted := make(chan struct{})
	releaseFirstBegin := make(chan struct{})
	var beginCalls atomic.Int32
	var secondBeginOnce sync.Once
	state.setBeginHook(func(ctx context.Context) error {
		if beginCalls.Add(1) == 1 {
			close(firstBeginStarted)
			select {
			case <-releaseFirstBegin:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		secondBeginOnce.Do(func() { close(secondBeginStarted) })
		return nil
	})

	firstDone := make(chan error, 1)
	go func() { firstDone <- manager.Save(ctx) }()
	select {
	case <-firstBeginStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first Save did not reach BeginTx")
	}

	if err := manager.Set(ctx, "key", "new"); err != nil {
		t.Fatalf("stage new value: %v", err)
	}
	waitProbe := newSaveGateWaitProbeContext(ctx)
	secondDone := make(chan error, 1)
	go func() { secondDone <- manager.Save(waitProbe) }()
	select {
	case <-waitProbe.doneSeen:
		if waitProbe.errCalls.Load() > 1 {
			t.Fatal("second Save passed the save gate while the first Save was still in flight")
		}
	case <-waitProbe.pastEntry:
		t.Fatal("second Save passed the save gate while the first Save was still in flight")
	case <-time.After(5 * time.Second):
		t.Fatal("second Save did not reach the save gate")
	}
	select {
	case <-secondBeginStarted:
		t.Fatal("second Save began a transaction while the first Save was still in flight")
	default:
	}

	close(releaseFirstBegin)
	if err := <-firstDone; err != nil {
		t.Fatalf("first Save: %v", err)
	}
	if err := <-secondDone; err != nil {
		t.Fatalf("second Save: %v", err)
	}

	fresh, err := st.StateManager("gate", "actor")
	if err != nil {
		t.Fatalf("fresh StateManager: %v", err)
	}
	var got string
	if err := fresh.Get(ctx, "key", &got); err != nil {
		t.Fatalf("fresh manager Get: %v", err)
	}
	if got != "new" {
		t.Fatalf("fresh manager read %q, want new", got)
	}
}

type saveGateWaitProbeContext struct {
	context.Context
	errCalls  atomic.Int32
	doneOnce  sync.Once
	doneSeen  chan struct{}
	pastEntry chan struct{}
}

func newSaveGateWaitProbeContext(parent context.Context) *saveGateWaitProbeContext {
	return &saveGateWaitProbeContext{
		Context:   parent,
		doneSeen:  make(chan struct{}),
		pastEntry: make(chan struct{}),
	}
}

func (c *saveGateWaitProbeContext) Err() error {
	if c.errCalls.Add(1) == 2 {
		close(c.pastEntry)
	}
	return c.Context.Err()
}

func (c *saveGateWaitProbeContext) Done() <-chan struct{} {
	c.doneOnce.Do(func() { close(c.doneSeen) })
	return c.Context.Done()
}

func testTombstoneGeneration(t *testing.T) {
	ctx := t.Context()
	st, state := newStatefulReadyStub(t)
	manager, err := st.StateManager("gate", "actor")
	if err != nil {
		t.Fatalf("StateManager: %v", err)
	}
	if err := manager.Set(ctx, "key", "v1"); err != nil {
		t.Fatalf("stage initial value: %v", err)
	}
	if err := manager.Save(ctx); err != nil {
		t.Fatalf("save initial value: %v", err)
	}
	if err := manager.Remove(ctx, "key"); err != nil {
		t.Fatalf("stage old tombstone: %v", err)
	}

	commitStarted := make(chan struct{})
	releaseCommit := make(chan struct{})
	var commitOnce sync.Once
	state.setCommitHook(func() error {
		first := false
		commitOnce.Do(func() { first = true })
		if !first {
			return nil
		}
		close(commitStarted)
		<-releaseCommit
		return nil
	})

	oldDone := make(chan error, 1)
	go func() { oldDone <- manager.Save(ctx) }()
	select {
	case <-commitStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("old deletion Save did not reach Commit")
	}

	if err := manager.Flush(ctx); err != nil {
		t.Fatalf("Flush while old deletion is in flight: %v", err)
	}
	if err := manager.Set(ctx, "key", "v2"); err != nil {
		t.Fatalf("stage newer value: %v", err)
	}
	if err := manager.Remove(ctx, "key"); err != nil {
		t.Fatalf("stage newer tombstone: %v", err)
	}

	close(releaseCommit)
	if err := <-oldDone; err != nil {
		t.Fatalf("old deletion Save: %v", err)
	}

	state.setCommitHook(nil)
	state.resetCalls()
	if err := manager.Save(ctx); err != nil {
		t.Fatalf("next Save with newer tombstone: %v", err)
	}
	calls := state.recordedCalls()
	assertAllSQLPostgres(t, calls)
	deleteCall := findCall(t, calls, "DELETE FROM actor_state")
	if len(deleteCall.args) != 3 || deleteCall.args[2].Value != "key" {
		t.Fatalf("newer tombstone delete args = %#v, want key", deleteCall.args)
	}
}

func probe7PartialBatchRollback(t *testing.T) {
	ctx := t.Context()
	st, state := newStatefulReadyStub(t)
	manager, err := st.StateManager("gate", "actor")
	if err != nil {
		t.Fatalf("StateManager: %v", err)
	}
	if err := manager.Set(ctx, "keep", "old"); err != nil {
		t.Fatalf("stage initial keep: %v", err)
	}
	if err := manager.Set(ctx, "gone", "v1"); err != nil {
		t.Fatalf("stage initial gone: %v", err)
	}
	if err := manager.Save(ctx); err != nil {
		t.Fatalf("save initial state: %v", err)
	}
	state.resetCalls()

	if err := manager.Set(ctx, "keep", "new"); err != nil {
		t.Fatalf("stage new keep: %v", err)
	}
	if err := manager.Remove(ctx, "gone"); err != nil {
		t.Fatalf("stage gone delete: %v", err)
	}
	state.setExecFn(func(query string, _ []driver.NamedValue) (driver.Result, error) {
		if strings.Contains(query, "DELETE FROM actor_state") {
			return nil, errors.New("injected delete failure")
		}
		return driver.RowsAffected(1), nil
	})
	if err := manager.Save(ctx); err == nil || !strings.Contains(err.Error(), "injected delete failure") {
		t.Fatalf("partial batch Save error = %v, want injected delete failure", err)
	}
	assertTxCounts(t, state, 1, 0, 1)
	failedCalls := state.recordedCalls()
	assertAllSQLPostgres(t, failedCalls)
	findCall(t, failedCalls, "INSERT INTO actor_state")
	findCall(t, failedCalls, "DELETE FROM actor_state")

	other, err := st.StateManager("gate", "actor")
	if err != nil {
		t.Fatalf("other StateManager: %v", err)
	}
	var keep, gone string
	if err := other.Get(ctx, "keep", &keep); err != nil || keep != "old" {
		t.Fatalf("committed keep after rollback = %q, err=%v, want old", keep, err)
	}
	if err := other.Get(ctx, "gone", &gone); err != nil || gone != "v1" {
		t.Fatalf("committed gone after rollback = %q, err=%v, want v1", gone, err)
	}

	state.setExecFn(nil)
	state.resetCalls()
	if err := manager.Save(ctx); err != nil {
		t.Fatalf("retry partial batch Save: %v", err)
	}
	assertTxCounts(t, state, 1, 1, 0)
	assertAllSQLPostgres(t, state.recordedCalls())
	if err := other.Get(ctx, "keep", &keep); err != nil || keep != "new" {
		t.Fatalf("committed keep after retry = %q, err=%v, want new", keep, err)
	}
	if err := other.Get(ctx, "gone", &gone); !errors.Is(err, actorrt.ErrStateNotFound) {
		t.Fatalf("committed gone after retry error = %v, want ErrStateNotFound", err)
	}
}

func runStatusWithOpener(t *testing.T, ctx context.Context, args []string) string {
	t.Helper()
	var gotDSN string
	boom := errors.New("opener boom")
	code := cli.Execute(ctx, args, io.Discard, io.Discard, cli.Options{
		DBOpeners: map[string]cli.SQLDBOpener{
			"postgres": func(_ context.Context, dsn string) (*sql.DB, error) {
				gotDSN = dsn
				return nil, boom
			},
		},
	})
	if code != cli.ExitRuntimeError {
		t.Fatalf("db status exit code = %d, want %d", code, cli.ExitRuntimeError)
	}
	return gotDSN
}

var placeholderRegexp = regexp.MustCompile(`\$(\d+)`)

func assertAllSQLPostgres(t *testing.T, calls []stubCall) {
	t.Helper()
	if len(calls) == 0 {
		t.Fatal("expected at least one SQL call")
	}
	for _, call := range calls {
		if strings.Contains(call.query, "?") {
			t.Errorf("SQL contains question-mark placeholder: %s", call.query)
		}
		if strings.Contains(strings.ToUpper(call.query), "INSERT OR IGNORE") {
			t.Errorf("SQL uses SQLite-only INSERT OR IGNORE: %s", call.query)
		}
		assertPlaceholderSequence(t, call)
	}
}

func assertPlaceholderSequence(t *testing.T, call stubCall) {
	t.Helper()
	matches := placeholderRegexp.FindAllStringSubmatch(call.query, -1)
	if len(call.args) == 0 {
		if len(matches) != 0 {
			t.Errorf("SQL has placeholders but no args: %s", call.query)
		}
		return
	}
	if len(matches) == 0 {
		t.Errorf("SQL has %d args but no $N placeholders: %s", len(call.args), call.query)
		return
	}
	seen := make(map[int]bool)
	maxIndex := 0
	for _, match := range matches {
		index, err := strconv.Atoi(match[1])
		if err != nil || index < 1 {
			t.Errorf("invalid placeholder %s in SQL: %s", match[0], call.query)
			continue
		}
		seen[index] = true
		if index > maxIndex {
			maxIndex = index
		}
	}
	for index := 1; index <= maxIndex; index++ {
		if !seen[index] {
			t.Errorf("missing placeholder $%d in SQL: %s", index, call.query)
		}
	}
	if maxIndex != len(call.args) {
		t.Errorf("max placeholder $%d != arg count %d in SQL: %s", maxIndex, len(call.args), call.query)
	}
}

func assertConflictPreservesCreatedAt(t *testing.T, calls []stubCall, table string) {
	t.Helper()
	found := false
	for _, call := range calls {
		if !strings.Contains(call.query, "INSERT INTO "+table) {
			continue
		}
		found = true
		index := strings.Index(call.query, "DO UPDATE SET")
		if index < 0 {
			t.Errorf("%s upsert lacks DO UPDATE SET: %s", table, call.query)
			continue
		}
		if strings.Contains(call.query[index:], "created_at") {
			t.Errorf("%s conflict update overwrites created_at: %s", table, call.query)
		}
	}
	if !found {
		t.Fatalf("no INSERT INTO %s call recorded", table)
	}
}

func assertTxCounts(t *testing.T, state *stubState, begin, commit, rollback int) {
	t.Helper()
	gotBegin, gotCommit, gotRollback := state.txCounts()
	if gotBegin != begin || gotCommit != commit || gotRollback != rollback {
		t.Fatalf("tx counts = begin:%d commit:%d rollback:%d, want begin:%d commit:%d rollback:%d",
			gotBegin, gotCommit, gotRollback, begin, commit, rollback)
	}
}

func findCall(t *testing.T, calls []stubCall, needle string) stubCall {
	t.Helper()
	for _, call := range calls {
		if strings.Contains(call.query, needle) {
			return call
		}
	}
	t.Fatalf("no SQL call contains %q\ncalls:\n%s", needle, describeCalls(calls))
	return stubCall{}
}

func describeCalls(calls []stubCall) string {
	var builder strings.Builder
	for index, call := range calls {
		fmt.Fprintf(&builder, "[%d] %s: %s\n", index, call.op, strings.TrimSpace(call.query))
	}
	return builder.String()
}

func fixtureTime() time.Time {
	return time.Date(2300, time.July, 3, 5, 7, 11, 123456789, time.FixedZone("UTC+05:45", 20700))
}

func utcMicro(at time.Time) time.Time { return at.UTC().Truncate(time.Microsecond) }

func unitFixtureForTest() store.UnitRecord {
	at := fixtureTime()
	return store.UnitRecord{
		UnitID: "unit-1", PlanRevision: "rev-1", SourcePath: "unit.hcl",
		Status: store.UnitStatusActive, AuthzEpoch: 1,
		CreatedAt: at, UpdatedAt: at.Add(time.Minute),
	}
}

func reminderFixtureForTest(at time.Time) store.ReminderRecord {
	return store.ReminderRecord{
		ActorType: "gate", ActorID: "unit-1", Name: "timeout",
		DueAt: at, UpdatedAt: at.Add(-time.Minute),
	}
}

func directoryFixtureForTest() store.DirectoryRecord {
	at := fixtureTime()
	return store.DirectoryRecord{
		Path: "/ops", Visibility: store.VisibilityPrivate,
		CreatedAt: at, UpdatedAt: at.Add(time.Minute),
	}
}

func grantFixtureForTest() store.DirectoryGrant {
	return store.DirectoryGrant{
		DirPath: "/ops", PrincipalType: store.PrincipalUser, PrincipalID: "alice",
		Role: store.RoleOwner, CreatedAt: fixtureTime(),
	}
}
