package local_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

func TestLocalRuntime_Adversarial(t *testing.T) {
	// Probe 1: SaveGeneration and CASSiblings interleave operations on shared state.
	// Probe 2: NamespaceCollision uses identical state keys and IDs across actor scopes.
	// Probe 3: DurableEnvelope reads the SQL row independently, reopens, acks, and reopens again.
	// Probe 4: TransactionRollback and CommitFailureRetention reject writes at statement and commit time; ClaimCheckFaults injects SPI failures.
	// Probe 5: CASDiskBoundary and ClaimCheckWire cross filesystem and JSON boundaries.
	t.Parallel()
	t.Run("SaveGeneration", testSaveGeneration)
	t.Run("CASSiblings", testCASSiblings)
	t.Run("NamespaceCollision", testNamespaceCollision)
	t.Run("DurableEnvelope", testDurableEnvelope)
	t.Run("TransactionRollback", testTransactionRollback)
	t.Run("CommitFailureRetention", testCommitFailureRetention)
	t.Run("ClaimCheckFaults", testClaimCheckFaults)
	t.Run("CASDiskBoundary", testCASDiskBoundary)
	t.Run("ClaimCheckWire", testClaimCheckWire)
}

func requireOK(t *testing.T, operation string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", operation, err)
	}
}

func requireError(t *testing.T, operation string, err, want error) {
	t.Helper()
	if err == nil || (want != nil && !errors.Is(err, want)) {
		t.Fatalf("%s error = %v; want %v (nil expectation means any error)", operation, err, want)
	}
}

func openStore(t *testing.T, path string) *local.SQLiteStore {
	t.Helper()
	store, err := local.OpenSQLiteStore(t.Context(), path)
	requireOK(t, "open SQLite store", err)
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("close SQLite store: %v", err)
		}
	})
	return store
}

func stateFor(t *testing.T, store *local.SQLiteStore, actorType, actorID string) actorrt.StateManager {
	t.Helper()
	state, err := store.StateManager(actorType, actorID)
	requireOK(t, "create actor state manager", err)
	return state
}

func requireState(t *testing.T, state actorrt.StateManager, key, want string) {
	t.Helper()
	present, err := state.Contains(t.Context(), key)
	requireOK(t, "contains "+key, err)
	var got string
	requireOK(t, "get "+key, state.Get(t.Context(), key, &got))
	if !present || got != want {
		t.Fatalf("state[%q] = %q, present=%t; want %q present", key, got, present, want)
	}
}

func requireAbsent(t *testing.T, state actorrt.StateManager, key string) {
	t.Helper()
	present, err := state.Contains(t.Context(), key)
	requireOK(t, "contains "+key, err)
	if present {
		t.Fatalf("state unexpectedly contains %q", key)
	}
	var got string
	requireError(t, "get absent key "+key, state.Get(t.Context(), key, &got), actorrt.ErrStateNotFound)
}

func TestSQLiteStateManager_Memory(t *testing.T) {
	t.Parallel()
	for _, path := range []string{":memory:", "file::memory:"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			store := openStore(t, path)
			state := stateFor(t, store, "gate", "1")
			requireAbsent(t, state, "slot")
			requireOK(t, "stage slot", state.Set(ctx, "slot", "first"))
			requireState(t, state, "slot", "first")
			reader := stateFor(t, store, "gate", "1")
			requireAbsent(t, reader, "slot")
			requireOK(t, "save slot", state.Save(ctx))
			requireState(t, reader, "slot", "first")
			requireOK(t, "replace slot", state.Set(ctx, "slot", "discard this"))
			requireOK(t, "stage deletion", state.Remove(ctx, "slot"))
			requireAbsent(t, state, "slot")
			requireState(t, reader, "slot", "first")
			requireOK(t, "save deletion", state.Save(ctx))
			requireAbsent(t, reader, "slot")
			requireOK(t, "stage deletion of missing slot", state.Remove(ctx, "slot"))
			requireOK(t, "replace staged deletion", state.Set(ctx, "slot", "restored"))
			requireOK(t, "save restored slot", state.Save(ctx))
			requireState(t, reader, "slot", "restored")
			requireOK(t, "save empty staging area", state.Save(ctx))
		})
	}
}

func TestSQLiteStateManager_Validation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := openStore(t, ":memory:")
	state := stateFor(t, store, "gate", "1")
	for _, op := range []struct {
		name string
		run  func() error
	}{
		{"get blank key", func() error { return state.Get(ctx, "  ", new(string)) }},
		{"get nil output", func() error { return state.Get(ctx, "slot", nil) }},
		{"contains blank key", func() error { _, err := state.Contains(ctx, "  "); return err }},
		{"set blank key", func() error { return state.Set(ctx, "  ", "bad") }},
		{"remove blank key", func() error { return state.Remove(ctx, "  ") }},
		{"set non-JSON value", func() error { return state.Set(ctx, "slot", make(chan int)) }},
	} {
		t.Run(op.name, func(t *testing.T) {
			err := op.run()
			requireError(t, op.name, err, nil)
			if errors.Is(err, actorrt.ErrStateNotFound) {
				t.Fatalf("%s reported missing state rather than invalid arguments: %v", op.name, err)
			}
		})
	}
	t.Run("blank identities", func(t *testing.T) {
		requireAbsent(t, state, "baseline")
		_, err := store.StateManager("  ", "1")
		requireError(t, "blank actor type", err, nil)
		_, err = store.StateManager("gate", "  ")
		requireError(t, "blank actor ID", err, nil)
		invalid, err := local.OpenSQLiteStore(ctx, "  ")
		if invalid != nil {
			requireOK(t, "close unexpected store", invalid.Close())
		}
		requireError(t, "blank database path", err, nil)
	})
}

func TestSQLiteStore_Cursors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "nested dir", "cursors.db")
	store := openStore(t, path)
	const id, other = "source/游标", "source/other"
	cursor, found, err := store.LoadCursor(ctx, id)
	requireOK(t, "load missing cursor", err)
	if found || cursor != "" {
		t.Fatalf("missing cursor = (%q, %t); want empty and absent", cursor, found)
	}
	requireOK(t, "save first cursor", store.SaveCursor(ctx, id, "page/1"))
	requireOK(t, "overwrite cursor", store.SaveCursor(ctx, id, "page/2 'next'"))
	requireOK(t, "save distinct empty cursor", store.SaveCursor(ctx, other, ""))
	requireOK(t, "close first store", store.Close())
	requireOK(t, "close again", store.Close())
	reopened := openStore(t, path)
	for collector, want := range map[string]string{id: "page/2 'next'", other: ""} {
		cursor, found, err = reopened.LoadCursor(ctx, collector)
		requireOK(t, "load persisted cursor", err)
		if !found || cursor != want {
			t.Fatalf("cursor[%q] = (%q, %t); want (%q, true)", collector, cursor, found, want)
		}
	}
	_, _, err = reopened.LoadCursor(ctx, "  ")
	requireError(t, "load blank collector ID", err, nil)
	requireError(t, "save blank collector ID", reopened.SaveCursor(ctx, "  ", "bad"), nil)
}

func testNamespaceCollision(t *testing.T) {
	ctx := t.Context()
	store := openStore(t, ":memory:")
	gate := stateFor(t, store, "gate", "1")
	timeout := stateFor(t, store, "timeout", "1")
	otherGate := stateFor(t, store, "gate", "2")
	const key = "slot/雪 'quoted'"
	requireOK(t, "stage gate value", gate.Set(ctx, key, "gate 1"))
	requireOK(t, "save gate value", gate.Save(ctx))
	requireAbsent(t, timeout, key)
	requireAbsent(t, otherGate, key)
	requireOK(t, "stage timeout value", timeout.Set(ctx, key, "timeout 1"))
	requireOK(t, "save timeout value", timeout.Save(ctx))
	requireOK(t, "stage other gate value", otherGate.Set(ctx, key, "gate 2"))
	requireOK(t, "save other gate value", otherGate.Save(ctx))
	requireState(t, gate, key, "gate 1")
	requireState(t, timeout, key, "timeout 1")
	requireState(t, otherGate, key, "gate 2")
	requireOK(t, "remove first gate value", gate.Remove(ctx, key))
	requireOK(t, "save first gate deletion", gate.Save(ctx))
	requireAbsent(t, gate, key)
	requireState(t, timeout, key, "timeout 1")
	requireState(t, otherGate, key, "gate 2")
}

// saveBarrier pauses at database/sql's first cancellation check in BeginTx,
// where Save has already snapshotted staging but has not written any rows.
type saveBarrier struct {
	context.Context
	once    sync.Once
	entered chan struct{}
	resume  chan struct{}
}

func (b *saveBarrier) Done() <-chan struct{} {
	b.once.Do(func() {
		close(b.entered)
		select {
		case <-b.resume:
		case <-b.Context.Done():
		}
	})
	return b.Context.Done()
}

func await[T any](t *testing.T, ctx context.Context, ch <-chan T, operation string) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-ctx.Done():
		t.Fatalf("%s did not complete: %v", operation, ctx.Err())
		var zero T
		return zero
	}
}

func testSaveGeneration(t *testing.T) {
	ctx := t.Context()
	store := openStore(t, ":memory:")
	state := stateFor(t, store, "gate", "1")
	reader := stateFor(t, store, "gate", "1")
	requireOK(t, "seed committed delete target", state.Set(ctx, "delete", "initial"))
	requireOK(t, "save delete target", state.Save(ctx))
	requireOK(t, "stage first write", state.Set(ctx, "write", "snapshot"))
	requireOK(t, "stage first delete", state.Remove(ctx, "delete"))

	// Timeout is a deadlock guard. The ordering is controlled entirely by channels.
	flight, cancel := context.WithTimeout(ctx, 5*time.Second)
	barrier := &saveBarrier{Context: flight, entered: make(chan struct{}), resume: make(chan struct{})}
	saved := make(chan error, 1)
	finished := make(chan struct{})
	defer func() { cancel(); <-finished }()
	go func() {
		defer close(finished)
		saved <- state.Save(barrier)
	}()
	select {
	case <-barrier.entered:
	case err := <-saved:
		t.Fatalf("Save returned before reaching the transaction barrier: %v", err)
	case <-flight.Done():
		t.Fatalf("Save never reached the transaction barrier: %v", flight.Err())
	}
	staged := make(chan error, 1)
	go func() {
		if err := state.Set(flight, "write", "newer"); err != nil {
			staged <- err
			return
		}
		staged <- state.Remove(flight, "delete")
	}()
	requireOK(t, "stage newer generations during Save", await(t, flight, staged, "stage newer generations"))
	close(barrier.resume)
	requireOK(t, "commit first snapshot", await(t, flight, saved, "commit first snapshot"))
	requireState(t, reader, "write", "snapshot")
	requireAbsent(t, reader, "delete")
	requireState(t, state, "write", "newer")
	// Reinsert through a sibling manager so losing the newer delete is observable.
	requireOK(t, "stage sibling reinsertion", reader.Set(ctx, "delete", "reinserted"))
	requireOK(t, "save sibling reinsertion", reader.Save(ctx))
	requireAbsent(t, state, "delete")
	requireOK(t, "commit retained generations", state.Save(ctx))
	requireState(t, reader, "write", "newer")
	requireAbsent(t, reader, "delete")
}

type holdConnContext struct {
	context.Context
	calls       atomic.Int32
	entered     chan struct{}
	resume      chan struct{}
	releaseOnce sync.Once
}

func newHoldConnContext(ctx context.Context) *holdConnContext {
	return &holdConnContext{
		Context: ctx,
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
}

func (c *holdConnContext) Done() <-chan struct{} {
	if c.calls.Add(1) == 2 {
		close(c.entered)
		select {
		case <-c.resume:
		case <-c.Context.Done():
		}
	}
	return c.Context.Done()
}

func (c *holdConnContext) release() {
	c.releaseOnce.Do(func() { close(c.resume) })
}

type signalContext struct {
	context.Context
	calls  atomic.Int32
	queued chan struct{}
}

func newSignalContext(ctx context.Context) *signalContext {
	return &signalContext{Context: ctx, queued: make(chan struct{})}
}

func (c *signalContext) Done() <-chan struct{} {
	if c.calls.Add(1) == 2 {
		close(c.queued)
	}
	return c.Context.Done()
}

func waitForSignalOrYield(ch <-chan struct{}) {
	for range 10000 {
		select {
		case <-ch:
			return
		default:
			runtime.Gosched()
		}
	}
}

func runOverlappingSaveIteration(t *testing.T, ctx context.Context, store *local.SQLiteStore, id string) {
	t.Helper()
	state := stateFor(t, store, "gate", id)
	requireOK(t, "stage older checkpoint", state.Set(ctx, "checkpoint", "old"))

	holder := newHoldConnContext(ctx)
	defer holder.release()
	loadDone := make(chan error, 1)
	go func() {
		_, _, err := store.LoadCursor(holder, "hold-"+id)
		loadDone <- err
	}()
	await(t, ctx, holder.entered, "hold SQLite connection")

	first := make(chan error, 1)
	oldCtx := newSignalContext(ctx)
	go func() { first <- state.Save(oldCtx) }()
	await(t, ctx, oldCtx.queued, "queue older save")

	requireOK(t, "stage newer checkpoint", state.Set(ctx, "checkpoint", "new"))
	second := make(chan error, 1)
	newCtx := newSignalContext(ctx)
	go func() { second <- state.Save(newCtx) }()
	waitForSignalOrYield(newCtx.queued)

	holder.release()
	requireOK(t, "finish connection holder", await(t, ctx, loadDone, "finish connection holder"))
	requireOK(t, "commit older save", await(t, ctx, first, "commit older save"))
	requireOK(t, "commit newer save", await(t, ctx, second, "commit newer save"))

	reader := stateFor(t, store, "gate", id)
	var got string
	requireOK(t, "read fresh checkpoint", reader.Get(ctx, "checkpoint", &got))
	if got != "new" {
		t.Fatalf("fresh reader got %q; want new", got)
	}
}

func TestSQLiteStateManager_OverlappingSaves(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := openStore(t, ":memory:")
	for i := range 32 {
		runOverlappingSaveIteration(t, ctx, store, fmt.Sprint(i))
	}
}

func rawSQLite(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	requireOK(t, "open independent SQL connection", err)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close independent SQL connection: %v", err)
		}
	})
	return db
}

func TestSQLiteDriver_Registered(t *testing.T) {
	t.Parallel()
	db := rawSQLite(t, ":memory:")
	var got string
	requireOK(t, "query driver directly", db.QueryRowContext(t.Context(), `SELECT ?`, "pure Go SQLite").Scan(&got))
	if got != "pure Go SQLite" {
		t.Fatalf("SQLite round trip = %q", got)
	}
}

func actorRuntime(t *testing.T, store *local.SQLiteStore) *actorrt.Runtime[string, map[string]int] {
	t.Helper()
	return actorrt.NewRuntime(actorrt.Config[string, map[string]int]{
		ActorType: "gate", ActorID: "actor/雪", State: stateFor(t, store, "gate", "actor/雪"),
		SkipUnchangedSave: true,
	})
}

func testDurableEnvelope(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "runtime.db")
	store := openStore(t, path)
	runtime := actorRuntime(t, store)
	env, found, err := runtime.Load(ctx)
	requireOK(t, "load empty actor", err)
	if found || len(env.Outbox) != 0 || env.NextOutboxSeq != 0 {
		t.Fatalf("initial actor load: found=%t envelope=%+v", found, env)
	}
	env.Control = "ready"
	env.Domain = map[string]int{"温度": 42, "zero": 0}
	msg := protocol.OutboxEnvelope{
		Boundary: protocol.BoundaryGateToReflex, SourceActorType: "gate", SourceActorID: "actor/雪",
		TargetActorType: "reflex", TargetActorID: "reflex/1", TargetMethod: "Apply", OperationID: "op/1",
		AuthzEpoch: 7, Payload: []byte{0, 0xff, 0x0a},
	}
	requireOK(t, "enqueue outbox", runtime.EnqueueOutbox(&env, msg))
	requireOK(t, "save actor and outbox", runtime.SaveAtomic(ctx, env))
	msg.Seq = 1
	want := actorrt.PersistedEnvelope[string, map[string]int]{
		Control: "ready", Domain: map[string]int{"温度": 42, "zero": 0},
		Outbox: []protocol.OutboxEnvelope{msg}, NextOutboxSeq: 1,
	}
	requireOK(t, "close original actor store", store.Close())
	db := rawSQLite(t, path)
	var raw []byte
	requireOK(t, "query persisted envelope row", db.QueryRowContext(ctx,
		`SELECT value_json FROM actor_state WHERE actor_type=? AND actor_id=? AND state_key=?`,
		"gate", "actor/雪", actorrt.KeyActorEnvelope).Scan(&raw))
	var onDisk actorrt.PersistedEnvelope[string, map[string]int]
	requireOK(t, "decode stored envelope bytes", json.Unmarshal(raw, &onDisk))
	if !reflect.DeepEqual(onDisk, want) {
		t.Fatalf("persisted SQL envelope = %+v; want %+v", onDisk, want)
	}
	reopened := openStore(t, path)
	runtime = actorRuntime(t, reopened)
	got, found, err := runtime.Load(ctx)
	requireOK(t, "cold load actor and outbox", err)
	if !found || !reflect.DeepEqual(got, want) {
		t.Fatalf("cold actor load: found=%t got=%+v want=%+v", found, got, want)
	}
	acked, err := runtime.AckOutbox(ctx, msg.Seq, protocol.AckOK)
	requireOK(t, "acknowledge persisted outbox head", err)
	if !acked {
		t.Fatal("the persisted head was not acknowledged")
	}
	requireOK(t, "close acknowledged store", reopened.Close())
	got, found, err = actorRuntime(t, openStore(t, path)).Load(ctx)
	requireOK(t, "cold load after ack", err)
	want.Outbox = []protocol.OutboxEnvelope{}
	if !found || len(got.Outbox) != 0 || got.NextOutboxSeq != want.NextOutboxSeq ||
		got.Control != want.Control || !reflect.DeepEqual(got.Domain, want.Domain) {
		t.Fatalf("cold load after ack: found=%t got=%+v want=%+v", found, got, want)
	}
}

func TestSQLiteStateManager_CanceledSave(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := openStore(t, ":memory:")
	state := stateFor(t, store, "gate", "1")
	requireOK(t, "stage committed key", state.Set(ctx, "original", "durable"))
	requireOK(t, "save committed key", state.Save(ctx))
	requireOK(t, "stage pending write", state.Set(ctx, "new", "pending"))
	requireOK(t, "stage pending delete", state.Remove(ctx, "original"))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	requireError(t, "save with canceled context", state.Save(canceled), context.Canceled)
	requireError(t, "flush with canceled context", state.Flush(canceled), context.Canceled)
	requireState(t, state, "new", "pending")
	requireAbsent(t, state, "original")
	reader := stateFor(t, store, "gate", "1")
	requireAbsent(t, reader, "new")
	requireState(t, reader, "original", "durable")
	requireOK(t, "flush pending changes", state.Flush(ctx))
	requireAbsent(t, state, "new")
	requireState(t, state, "original", "durable")
}

func TestSQLiteStateManager_CanceledStaging(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := openStore(t, ":memory:")
	state := stateFor(t, store, "gate", "1")
	requireOK(t, "seed staged value", state.Set(ctx, "original", "pending"))
	requireState(t, state, "original", "pending")
	reader := stateFor(t, store, "gate", "1")
	requireAbsent(t, reader, "original")

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	out := "untouched"
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"Get", func() error { return state.Get(canceled, "original", &out) }},
		{"Contains", func() error { _, err := state.Contains(canceled, "original"); return err }},
		{"Set", func() error { return state.Set(canceled, "new", "must not persist") }},
		{"Remove", func() error { return state.Remove(canceled, "original") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireError(t, tc.name, tc.call(), context.Canceled)
		})
	}
	if out != "untouched" {
		t.Fatalf("canceled Get modified the destination: %q", out)
	}
	requireOK(t, "save with live context", state.Save(ctx))
	requireState(t, reader, "original", "pending")
	requireAbsent(t, reader, "new")
}

func testTransactionRollback(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "rollback.db")
	store := openStore(t, path)
	state := stateFor(t, store, "gate", "1")
	requireOK(t, "seed deletion target", state.Set(ctx, "delete-me", "durable"))
	requireOK(t, "commit deletion target", state.Save(ctx))
	db := rawSQLite(t, path)
	_, err := db.ExecContext(ctx, `CREATE TRIGGER reject_last_write BEFORE INSERT ON actor_state
 WHEN NEW.state_key = 'z-reject' BEGIN SELECT RAISE(ABORT, 'slice005 forced write failure'); END`)
	requireOK(t, "install SQLite fault fixture", err)
	requireOK(t, "stage deletion", state.Remove(ctx, "delete-me"))
	requireOK(t, "stage first write", state.Set(ctx, "a-first", "pending first"))
	requireOK(t, "stage rejected write", state.Set(ctx, "z-reject", "pending last"))
	err = state.Save(ctx)
	requireError(t, "save with real SQL failure", err, nil)
	if !strings.Contains(err.Error(), "slice005 forced write failure") {
		t.Fatalf("Save failed outside the injected SQLite seam: %v", err)
	}
	reader := stateFor(t, store, "gate", "1")
	requireState(t, reader, "delete-me", "durable")
	requireAbsent(t, reader, "a-first")
	requireAbsent(t, reader, "z-reject")
	requireAbsent(t, state, "delete-me")
	requireState(t, state, "a-first", "pending first")
	requireState(t, state, "z-reject", "pending last")
	requireOK(t, "flush after real SQL failure", state.Flush(ctx))
	requireState(t, state, "delete-me", "durable")
	requireAbsent(t, state, "a-first")
	requireAbsent(t, state, "z-reject")
	_, err = db.ExecContext(ctx, `DROP TRIGGER reject_last_write`)
	requireOK(t, "remove SQLite fault", err)
	requireOK(t, "retry after rollback", state.Set(ctx, "z-reject", "recovered"))
	requireOK(t, "save after rollback", state.Save(ctx))
	requireState(t, reader, "z-reject", "recovered")
}

func testCommitFailureRetention(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "commit-failure.db")
	store := openStore(t, path)
	writer := stateFor(t, store, "gate", "1")
	requireOK(t, "stage old value", writer.Set(ctx, "old", "durable"))
	requireOK(t, "commit old value", writer.Save(ctx))

	// OpenSQLiteStore enables foreign keys on the writer connection. The
	// trigger succeeds during INSERT and leaves the constraint for COMMIT.
	db := rawSQLite(t, path)
	_, err := db.ExecContext(ctx, `
CREATE TABLE commit_parent (id INTEGER PRIMARY KEY);
CREATE TABLE commit_child (
    parent_id INTEGER REFERENCES commit_parent(id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TRIGGER reject_at_commit AFTER INSERT ON actor_state
WHEN NEW.state_key = 'new'
BEGIN
    INSERT INTO commit_child (parent_id) VALUES (1);
END;
`)
	requireOK(t, "install deferred foreign-key fixture", err)
	requireOK(t, "stage deletion of old value", writer.Remove(ctx, "old"))
	requireOK(t, "stage new value", writer.Set(ctx, "new", "pending"))
	err = writer.Save(ctx)
	requireError(t, "save with deferred foreign-key violation", err, nil)
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY {
		t.Fatalf("Save error = %v; want SQLite foreign-key violation", err)
	}

	reader := stateFor(t, store, "gate", "1")
	requireState(t, reader, "old", "durable")
	requireAbsent(t, reader, "new")
	requireState(t, writer, "new", "pending")
	requireAbsent(t, writer, "old")
	requireOK(t, "flush staged changes after rejected commit", writer.Flush(ctx))
	requireState(t, writer, "old", "durable")
	requireAbsent(t, writer, "new")
}

const octetStream = "application/octet-stream"

func digestOf(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

func newCAS(t *testing.T, root string) *local.LocalCASBlobStore {
	t.Helper()
	store, err := local.NewLocalCASBlobStore(root)
	requireOK(t, "create local CAS", err)
	return store
}

func putBlob(t *testing.T, store spi.BlobStore, data []byte, mediaType string) spi.BlobRef {
	t.Helper()
	got, err := store.Put(t.Context(), data, mediaType)
	requireOK(t, "put blob", err)
	if strings.TrimSpace(mediaType) == "" {
		mediaType = octetStream
	}
	want := spi.BlobRef{Digest: digestOf(data), SizeBytes: int64(len(data)), ContentType: mediaType}
	if got != want {
		t.Fatalf("Put returned %+v; want %+v", got, want)
	}
	return want
}

func runWorkers(t *testing.T, n int, work func(int) error) {
	t.Helper()
	start := make(chan struct{})
	results := make(chan error, n)
	for i := range n {
		go func() {
			<-start
			results <- work(i)
		}()
	}
	close(start)
	for range n {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
}

func TestLocalCASBlobStore_IdempotentPut(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newCAS(t, t.TempDir())
	putBlob(t, store, []byte("content type default fixture"), "  ")
	data := []byte("same bytes from concurrent writers")
	digest := digestOf(data)
	var refs [8]spi.BlobRef
	runWorkers(t, len(refs), func(i int) error {
		ref, err := store.Put(ctx, data, fmt.Sprintf("application/x-worker-%d", i))
		if err != nil || ref.Digest != digest || ref.SizeBytes != int64(len(data)) {
			return fmt.Errorf("writer %d: ref=%+v err=%w", i, ref, err)
		}
		refs[i] = ref
		stat, err := store.Stat(ctx, digest)
		if err != nil || stat != ref {
			return fmt.Errorf("stat %d: ref=%+v err=%w; want %+v", i, stat, err, ref)
		}
		got, err := store.Get(ctx, digest)
		if err != nil || !bytes.Equal(got, data) {
			return fmt.Errorf("get %d: got=%q err=%w; want %q", i, got, err, data)
		}
		return nil
	})
	var winnerIsWriter bool
	for i, ref := range refs {
		if ref != refs[0] {
			t.Errorf("writer %d returned %+v; all writers must return %+v", i, ref, refs[0])
		}
		winnerIsWriter = winnerIsWriter || refs[0].ContentType == fmt.Sprintf("application/x-worker-%d", i)
	}
	if !winnerIsWriter {
		t.Fatalf("winning content type was not submitted by a writer: %+v", refs[0])
	}
	got, err := store.Put(ctx, data, "text/plain")
	requireOK(t, "put after concurrent creation", err)
	if got != refs[0] {
		t.Fatalf("later writer replaced the winning metadata: got %+v; want %+v", got, refs[0])
	}
}

func TestLocalCASBlobStore_CorruptDuplicatePut(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	store := newCAS(t, root)
	original := bytes.Repeat([]byte("a"), 4097)
	ref := putBlob(t, store, original, octetStream)
	blob, _ := casFiles(root, ref.Digest)
	requireOK(t, "overwrite blob with same-length corruption", os.WriteFile(blob, bytes.Repeat([]byte("b"), len(original)), 0o600))
	_, err := store.Stat(ctx, ref.Digest)
	requireError(t, "stat corrupted duplicate", err, local.ErrBlobCorrupted)

	_, err = store.Put(ctx, original, octetStream)
	requireError(t, "duplicate put over corrupted blob", err, local.ErrBlobCorrupted)

	event := eventWith(bytes.Clone(original))
	before := eventWith(bytes.Clone(original))
	err = local.OffloadIfNeeded(ctx, store, &event)
	requireError(t, "offload corrupt duplicate", err, local.ErrBlobCorrupted)
	if !reflect.DeepEqual(event, before) {
		t.Fatalf("failed offload mutated envelope: inline=%d ref=%q", len(event.Payload), event.PayloadRef)
	}
}

func testCASSiblings(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	store := newCAS(t, root)
	data := []byte("one key shared by Put, Stat, Get and Delete")
	want := putBlob(t, store, data, octetStream)
	runWorkers(t, 12, func(i int) error {
		for range 3 {
			switch i % 4 {
			case 0:
				got, err := store.Put(ctx, data, octetStream)
				if err != nil || got != want {
					return fmt.Errorf("concurrent Put: got=%+v err=%w; want %+v", got, err, want)
				}
			case 1:
				got, err := store.Stat(ctx, want.Digest)
				if !errors.Is(err, local.ErrBlobNotFound) && (err != nil || got != want) {
					return fmt.Errorf("concurrent Stat: got=%+v err=%w", got, err)
				}
			case 2:
				got, err := store.Get(ctx, want.Digest)
				if !errors.Is(err, local.ErrBlobNotFound) && (err != nil || !bytes.Equal(got, data)) {
					return fmt.Errorf("concurrent Get: got=%q err=%w", got, err)
				}
			case 3:
				if err := store.Delete(ctx, want.Digest); err != nil {
					return fmt.Errorf("concurrent Delete: %w", err)
				}
			}
		}
		return nil
	})
	putBlob(t, store, data, octetStream)
	blob, sidecar := casFiles(root, want.Digest)
	for _, path := range []string{blob, sidecar} {
		_, err := os.Stat(path)
		requireOK(t, "stat after Put: "+path, err)
	}
	requireOK(t, "delete blob", store.Delete(ctx, want.Digest))
	for _, path := range []string{blob, sidecar} {
		_, err := os.Stat(path)
		requireError(t, "stat after Delete: "+path, err, fs.ErrNotExist)
	}
	requireOK(t, "delete already absent blob", store.Delete(ctx, want.Digest))
	_, err := store.Get(ctx, want.Digest)
	requireError(t, "get deleted blob", err, local.ErrBlobNotFound)
	_, err = store.Stat(ctx, want.Digest)
	requireError(t, "stat deleted blob", err, local.ErrBlobNotFound)
}

type diskMetadata struct {
	Digest      string `json:"digest"`
	Size        int64  `json:"size_bytes"`
	ContentType string `json:"content_type"`
}

func casFiles(root, digest string) (string, string) {
	hex := strings.TrimPrefix(digest, "sha256:")
	path := filepath.Join(root, "sha256", hex[:2], hex)
	return path, path + ".meta.json"
}

func TestLocalCASBlobStore_CanceledOperations(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	store := newCAS(t, root)
	original := []byte("existing blob")
	ref := putBlob(t, store, original, "text/plain")
	newData := []byte("do not publish")
	canceled, cancel := context.WithCancel(ctx)
	cancel()

	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"Put", func() error { _, err := store.Put(canceled, newData, octetStream); return err }},
		{"Get", func() error { _, err := store.Get(canceled, ref.Digest); return err }},
		{"Stat", func() error { _, err := store.Stat(canceled, ref.Digest); return err }},
		{"Delete", func() error { return store.Delete(canceled, ref.Digest) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requireError(t, tc.name, tc.call(), context.Canceled)
		})
	}
	got, err := store.Get(ctx, ref.Digest)
	requireOK(t, "get existing blob after cancellation", err)
	meta, err := store.Stat(ctx, ref.Digest)
	requireOK(t, "stat existing blob after cancellation", err)
	if !bytes.Equal(got, original) || meta != ref {
		t.Fatalf("canceled operation changed existing blob: data=%q ref=%+v", got, meta)
	}
	blob, sidecar := casFiles(root, digestOf(newData))
	for _, path := range []string{blob, sidecar} {
		_, err := os.Stat(path)
		requireError(t, "stat after canceled Put: "+path, err, fs.ErrNotExist)
	}
}

func testCASDiskBoundary(t *testing.T) {
	data := []byte("sample payload")
	for _, fault := range []string{"same-size data", "truncated data", "wrong sidecar size", "wrong sidecar digest", "missing sidecar"} {
		t.Run(fault, func(t *testing.T) {
			root := t.TempDir()
			store := newCAS(t, root)
			ref := putBlob(t, store, data, "text/plain")
			blob, sidecar := casFiles(root, ref.Digest)
			raw, err := os.ReadFile(blob)
			requireOK(t, "read persisted CAS data", err)
			if !bytes.Equal(raw, data) {
				t.Fatalf("on disk: got %q; want %q", raw, data)
			}
			raw, err = os.ReadFile(sidecar)
			requireOK(t, "read metadata sidecar", err)
			var meta diskMetadata
			requireOK(t, "decode metadata sidecar", json.Unmarshal(raw, &meta))
			if want := (diskMetadata{Digest: ref.Digest, Size: int64(len(data)), ContentType: "text/plain"}); meta != want {
				t.Fatalf("on disk metadata: got %+v; want %+v", meta, want)
			}
			assertCASTamper(t, fault, root, data, ref, meta)
		})
	}
}

func assertCASTamper(t *testing.T, fault, root string, data []byte, ref spi.BlobRef, meta diskMetadata) {
	t.Helper()
	blob, sidecar := casFiles(root, ref.Digest)
	store := newCAS(t, root)
	ctx := t.Context()
	switch fault {
	case "same-size data":
		changed := bytes.Clone(data)
		changed[0] ^= 1
		requireOK(t, "overwrite blob without changing size", os.WriteFile(blob, changed, 0o600))
		_, err := store.Get(ctx, ref.Digest)
		requireError(t, "get altered blob", err, local.ErrBlobCorrupted)
	case "truncated data":
		requireOK(t, "truncate a blob", os.Truncate(blob, int64(len(data)-1)))
		_, err := store.Stat(ctx, ref.Digest)
		requireError(t, "stat truncated blob", err, local.ErrBlobCorrupted)
	case "missing sidecar":
		requireOK(t, "remove sidecar", os.Remove(sidecar))
		_, err := store.Stat(ctx, ref.Digest)
		requireError(t, "stat blob missing sidecar", err, local.ErrBlobNotFound)
	case "wrong sidecar size", "wrong sidecar digest":
		if fault == "wrong sidecar size" {
			meta.Size++
		} else {
			meta.Digest = digestOf([]byte("different object"))
		}
		raw, err := json.Marshal(meta)
		requireOK(t, "encode changed metadata", err)
		requireOK(t, "overwrite metadata sidecar", os.WriteFile(sidecar, raw, 0o600))
		_, err = store.Stat(ctx, ref.Digest)
		requireError(t, "stat blob with changed metadata", err, local.ErrBlobCorrupted)
		_, err = store.Put(ctx, data, octetStream)
		requireError(t, "put over mismatched metadata", err, local.ErrBlobCorrupted)
	default:
		t.Fatalf("unknown fault fixture %q", fault)
	}
}

func TestLocalCASBlobStore_InvalidDigest(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := newCAS(t, t.TempDir())
	for _, digest := range []string{"sha256:../../secret", "sha256:short", "sha256:" + strings.Repeat("A", 64)} {
		t.Run(digest, func(t *testing.T) {
			_, getErr := store.Get(ctx, digest)
			_, statErr := store.Stat(ctx, digest)
			for name, err := range map[string]error{"Get": getErr, "Stat": statErr, "Delete": store.Delete(ctx, digest)} {
				requireError(t, name, err, nil)
				if errors.Is(err, local.ErrBlobNotFound) || errors.Is(err, local.ErrBlobCorrupted) {
					t.Errorf("%s classified an invalid digest as a stored object: %v", name, err)
				}
			}
		})
	}
}

func eventWith(payload []byte) protocol.EventEnvelope {
	return protocol.EventEnvelope{
		EventID: "event/1", RootEventIDs: []string{"root/1"},
		SignalType: "sample", SignalName: "temperature", ResourceKey: "sensor/雪",
		ObservedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Payload: payload,
	}
}

func TestClaimCheck_InlineBoundary(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	data := bytes.Repeat([]byte{0xa5}, 4096)
	evt := eventWith(bytes.Clone(data))
	requireOK(t, "validate exactly 4096 inline bytes", evt.Validate())
	requireOK(t, "offload at exact threshold with no blob store", local.OffloadIfNeeded(ctx, nil, &evt))
	if evt.PayloadRef != "" || !bytes.Equal(evt.Payload, data) {
		t.Fatalf("threshold changed envelope: inline bytes=%d ref=%q", len(evt.Payload), evt.PayloadRef)
	}
	resolved, err := local.ResolvePayload(ctx, nil, evt)
	requireOK(t, "resolve inline payload", err)
	if !bytes.Equal(resolved, data) {
		t.Fatalf("inline ResolvePayload returned %d altered bytes", len(resolved))
	}
	resolved[0] ^= 1
	if !bytes.Equal(evt.Payload, data) {
		t.Fatal("resolved inline payload aliased the event")
	}
}

func testClaimCheckWire(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	store := newCAS(t, root)
	data := append(bytes.Repeat([]byte{0, 0xff, 0x61, 0x0a}, 1024), 0x80)
	evt := eventWith(bytes.Clone(data))
	if len(data) != 4097 || evt.Validate() == nil {
		t.Fatal("the 4097-byte inline fixture must start above the protocol limit")
	}
	requireOK(t, "offload 4097 inline bytes", local.OffloadIfNeeded(ctx, store, &evt))
	wantRef := digestOf(data)
	if evt.Payload != nil || evt.PayloadRef != wantRef {
		t.Fatalf("offload left inline=%d and ref=%q; want nil inline and %q", len(evt.Payload), evt.PayloadRef, wantRef)
	}
	requireOK(t, "validate offloaded envelope", evt.Validate())
	wire, err := json.Marshal(evt)
	requireOK(t, "encode offloaded envelope", err)
	var received protocol.EventEnvelope
	requireOK(t, "decode offloaded envelope", json.Unmarshal(wire, &received))
	requireOK(t, "validate decoded envelope", received.Validate())
	want := eventWith(nil)
	want.PayloadRef = wantRef
	if !reflect.DeepEqual(received, want) {
		t.Fatalf("received envelope = %+v; want %+v", received, want)
	}
	requireOK(t, "idempotently accept a valid existing reference", local.OffloadIfNeeded(ctx, nil, &received))
	reopened := newCAS(t, root)
	ref, err := reopened.Stat(ctx, wantRef)
	requireOK(t, "stat persisted claim", err)
	if want := (spi.BlobRef{Digest: wantRef, SizeBytes: 4097, ContentType: octetStream}); ref != want {
		t.Fatalf("persisted claim = %+v; want %+v", ref, want)
	}
	got, err := local.ResolvePayload(ctx, reopened, received)
	requireOK(t, "resolve decoded claim", err)
	if !bytes.Equal(got, data) {
		t.Fatalf("resolved claim returned %d altered bytes", len(got))
	}
}

type blobSpy struct {
	putErr                       error
	got                          []byte
	puts, gets                   int
	stats, deletes               int
	written                      []byte
	contentType, requestedDigest string
}

func (s *blobSpy) Put(_ context.Context, data []byte, contentType string) (spi.BlobRef, error) {
	s.puts++
	s.written = bytes.Clone(data)
	s.contentType = contentType
	return spi.BlobRef{}, s.putErr
}

func (s *blobSpy) Get(_ context.Context, digest string) ([]byte, error) {
	s.gets++
	s.requestedDigest = digest
	return s.got, nil
}

func (s *blobSpy) Stat(context.Context, string) (spi.BlobRef, error) {
	s.stats++
	return spi.BlobRef{}, errors.New("unexpected Stat")
}

func (s *blobSpy) Delete(context.Context, string) error {
	s.deletes++
	return errors.New("unexpected Delete")
}

func TestClaimCheck_CanceledOperations(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	inline := []byte("payload")
	digest := digestOf(inline)
	resolve := func(ctx context.Context, store spi.BlobStore, event *protocol.EventEnvelope) error {
		_, err := local.ResolvePayload(ctx, store, *event)
		return err
	}
	for _, tc := range []struct {
		name    string
		payload []byte
		ref     string
		call    func(context.Context, spi.BlobStore, *protocol.EventEnvelope) error
	}{
		{name: "OffloadLarge", payload: bytes.Repeat([]byte{0x35}, 4097), call: local.OffloadIfNeeded},
		{name: "OffloadInline", payload: inline, call: local.OffloadIfNeeded},
		{name: "OffloadReferenced", ref: digest, call: local.OffloadIfNeeded},
		{name: "ResolveReferenced", ref: digest, call: resolve},
		{name: "ResolveInline", payload: inline, call: resolve},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := eventWith(bytes.Clone(tc.payload))
			before.PayloadRef = tc.ref
			event := eventWith(bytes.Clone(tc.payload))
			event.PayloadRef = tc.ref
			spy := &blobSpy{got: bytes.Clone(inline)}
			requireError(t, tc.name, tc.call(canceled, spy, &event), context.Canceled)
			if !reflect.DeepEqual(event, before) {
				t.Fatalf("canceled operation mutated the event: inline=%d ref=%q", len(event.Payload), event.PayloadRef)
			}
			if spy.puts != 0 || spy.gets != 0 || spy.stats != 0 || spy.deletes != 0 {
				t.Fatalf("canceled operation called BlobStore: puts=%d gets=%d stats=%d deletes=%d",
					spy.puts, spy.gets, spy.stats, spy.deletes)
			}
		})
	}
}

func testClaimCheckFaults(t *testing.T) {
	ctx := t.Context()
	t.Run("failed put leaves event untouched", func(t *testing.T) {
		payload := bytes.Repeat([]byte{0x35}, 4097)
		before := eventWith(bytes.Clone(payload))
		event := eventWith(bytes.Clone(payload))
		injected := errors.New("injected Put failure")
		store := &blobSpy{putErr: injected}
		requireError(t, "offload with failed Put", local.OffloadIfNeeded(ctx, store, &event), injected)
		if !reflect.DeepEqual(event, before) {
			t.Fatalf("failed Put mutated the envelope: inline=%d ref=%q", len(event.Payload), event.PayloadRef)
		}
		if store.puts != 1 || !bytes.Equal(store.written, payload) || store.contentType != octetStream {
			t.Fatalf("Put calls=%d bytes=%d content-type=%q", store.puts, len(store.written), store.contentType)
		}
	})
	t.Run("verify digest against returned bytes", func(t *testing.T) {
		event := eventWith(nil)
		event.PayloadRef = digestOf([]byte("original"))
		store := &blobSpy{got: []byte("modified")} // Deliberately the same length.
		data, err := local.ResolvePayload(ctx, store, event)
		requireError(t, "resolve altered bytes from BlobStore", err, local.ErrBlobCorrupted)
		if len(data) != 0 || store.gets != 1 || store.requestedDigest != event.PayloadRef {
			t.Fatalf("ResolvePayload returned %d bytes, made %d Gets, and requested %q", len(data), store.gets, store.requestedDigest)
		}
	})
}

func TestClaimCheck_RejectsInvalidInput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for _, tc := range []struct {
		name   string
		inline []byte
		ref    string
	}{
		{name: "dual payloads", inline: []byte("inline"), ref: digestOf([]byte("other"))},
		{name: "malformed reference", ref: "sha256:../../secret"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := eventWith(bytes.Clone(tc.inline))
			event.PayloadRef = tc.ref
			before := eventWith(bytes.Clone(tc.inline))
			before.PayloadRef = tc.ref
			spy := &blobSpy{putErr: errors.New("unexpected Put")}
			offloadErr := local.OffloadIfNeeded(ctx, spy, &event)
			_, resolveErr := local.ResolvePayload(ctx, spy, before)
			requireError(t, "offload invalid event", offloadErr, nil)
			requireError(t, "resolve invalid event", resolveErr, nil)
			if spy.puts != 0 || spy.gets != 0 || !reflect.DeepEqual(event, before) {
				t.Fatalf("invalid event mutated or touched blob store: puts=%d gets=%d", spy.puts, spy.gets)
			}
		})
	}
	t.Run("nil envelope", func(t *testing.T) {
		requireError(t, "offload nil event", local.OffloadIfNeeded(ctx, nil, nil), nil)
	})
	t.Run("missing payload", func(t *testing.T) {
		_, err := local.ResolvePayload(ctx, nil, eventWith(nil))
		requireError(t, "resolve missing payload", err, nil)
	})
	t.Run("nil store", func(t *testing.T) {
		evt := eventWith(bytes.Repeat([]byte{'x'}, 4097))
		requireError(t, "offload large payload without store", local.OffloadIfNeeded(ctx, nil, &evt), nil)
		evt.PayloadRef, evt.Payload = digestOf(evt.Payload), nil
		_, err := local.ResolvePayload(ctx, nil, evt)
		requireError(t, "resolve referenced payload without store", err, nil)
	})
}
