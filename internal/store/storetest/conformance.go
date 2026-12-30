// Package storetest checks the persistence contract against any store backend.
package storetest

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/store"
)

// OpenStoreFunc opens an empty store and registers cleanup. If supported, reopen
// closes the current handle, opens the same storage, and arranges final cleanup.
type OpenStoreFunc func(t *testing.T) (s store.Store, reopen func(t *testing.T) store.Store)

// RunStoreConformance runs the same contract checks against each backend.
func RunStoreConformance(t *testing.T, openFn OpenStoreFunc) {
	t.Helper()
	cases := []struct {
		name string
		run  func(*testing.T, store.Store)
	}{
		{"StateAndListActors", stateAndListActors},
		{"CursorRoundTrip", cursorRoundTrip},
		{"UnitLifecycle", unitLifecycle},
		{"ReminderUpsertAndDueOrder", reminderUpsertAndDueOrder},
		{"ContextCancellationAndValidation", contextCancellationAndValidation},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s, _ := openFn(t)
			tc.run(t, s)
		})
	}
	t.Run("ColdRestartPersistence", func(t *testing.T) {
		t.Parallel()
		s, reopen := openFn(t)
		if reopen == nil {
			t.Skip("backend does not support reopen")
		}
		coldRestartPersistence(t, s, reopen)
	})
}

func stateAndListActors(t *testing.T, s store.Store) {
	ctx := t.Context()
	writer, err := s.StateManager("gate", "zeta")
	skipPendingStub(t, err)
	wantError(t, "open writer", err, nil)
	reader := actor(t, s, "gate", "zeta")
	other := actor(t, s, "gate", "alpha")
	isolated := actor(t, s, "timeout", "zeta")
	wantStateAbsent(t, reader, "seen")
	wantError(t, "stage first key", writer.Set(ctx, "seen", "draft"), nil)
	wantState(t, writer, "seen", "draft")
	wantStateAbsent(t, reader, "seen")
	ids, err := s.ListActors(ctx, "gate")
	skipPendingStub(t, err)
	wantError(t, "list before first save", err, nil)
	equal(t, "list before first save", ids, []string{})

	wantError(t, "save first key", writer.Save(ctx), nil)
	wantState(t, reader, "seen", "draft")
	wantStateAbsent(t, isolated, "seen")
	wantError(t, "stage second key for same actor", reader.Set(ctx, "second", "value"), nil)
	wantError(t, "save second key for same actor", reader.Save(ctx), nil)
	wantError(t, "stage different actor", other.Set(ctx, "seen", "other"), nil)
	wantError(t, "save different actor", other.Save(ctx), nil)
	wantActors(t, s, "gate", []string{"alpha", "zeta"})
	wantActors(t, s, "timeout", []string{})

	wantError(t, "stage first deletion", writer.Remove(ctx, "seen"), nil)
	wantStateAbsent(t, writer, "seen")
	wantState(t, reader, "seen", "draft")
	wantError(t, "flush staged deletion", writer.Flush(ctx), nil)
	wantState(t, writer, "seen", "draft")
	wantError(t, "restage first deletion", writer.Remove(ctx, "seen"), nil)
	wantError(t, "commit first deletion", writer.Save(ctx), nil)
	wantStateAbsent(t, reader, "seen")
	wantActors(t, s, "gate", []string{"alpha", "zeta"})
	wantError(t, "stage last deletion", writer.Remove(ctx, "second"), nil)
	wantActors(t, s, "gate", []string{"alpha", "zeta"})
	wantError(t, "commit last deletion", writer.Save(ctx), nil)
	wantStateAbsent(t, reader, "second")
	wantActors(t, s, "gate", []string{"alpha"})
}

func cursorRoundTrip(t *testing.T, s store.Store) {
	ctx := t.Context()
	const id = "collector/雪 'a'"
	got, found, err := s.LoadCursor(ctx, id)
	skipPendingStub(t, err)
	wantError(t, "load untouched cursor", err, nil)
	equal(t, "untouched cursor", got, "")
	equal(t, "untouched cursor found", found, false)
	wantError(t, "save empty cursor", s.SaveCursor(ctx, id, ""), nil)
	wantCursor(t, s, id, "")
	wantError(t, "save sibling cursor", s.SaveCursor(ctx, "collector/b", "sibling"), nil)
	wantError(t, "replace cursor", s.SaveCursor(ctx, id, "opaque:\x00雪\n'"), nil)
	wantCursor(t, s, id, "opaque:\x00雪\n'")
	wantCursor(t, s, "collector/b", "sibling")
}

func unitLifecycle(t *testing.T, s store.Store) {
	ctx := t.Context()
	empty, err := s.ListUnits(ctx)
	skipPendingStub(t, err)
	wantError(t, "list initially empty units", err, nil)
	equal(t, "initial unit list", empty, []store.UnitRecord{})
	_, found, err := s.GetUnit(ctx, "zeta")
	wantError(t, "get missing unit", err, nil)
	equal(t, "missing unit found", found, false)
	wantError(t, "archive missing unit", s.ArchiveUnit(ctx, "zeta", "reason", fixtureTime()), store.ErrUnitNotFound)

	first := unitFixture("zeta")
	wantError(t, "insert unit", s.UpsertUnit(ctx, first), nil)
	wantUnit(t, s, normalizedUnit(first))
	second := unitFixture("alpha")
	wantError(t, "insert sibling unit", s.UpsertUnit(ctx, second), nil)
	updated := first
	updated.CreatedAt = first.CreatedAt.Add(time.Hour)
	updated.UpdatedAt = first.UpdatedAt.Add(2 * time.Hour)
	updated.PlanRevision, updated.SourcePath, updated.AuthzEpoch = "rev-2", "new path.hcl", math.MaxInt64
	updated.RetireReason = "prepared for retire"
	wantError(t, "upsert existing unit", s.UpsertUnit(ctx, updated), nil)
	updated.CreatedAt = first.CreatedAt
	updated = normalizedUnit(updated)
	wantUnit(t, s, updated)

	at := fixtureTime().Add(3 * time.Hour)
	wantError(t, "archive active unit", s.ArchiveUnit(ctx, first.UnitID, "first reason", at), nil)
	archivedAt := utcMicro(at)
	updated.Status, updated.RetireReason, updated.ArchivedAt, updated.UpdatedAt = store.UnitStatusArchived, "first reason", &archivedAt, archivedAt
	wantUnit(t, s, updated)
	wantError(t, "repeat archive", s.ArchiveUnit(ctx, first.UnitID, "replacement reason", at.Add(time.Hour)), nil)
	wantUnit(t, s, updated)
	wantUnits(t, s, []store.UnitRecord{normalizedUnit(second), updated})

	// An upsert is distinct from an idempotent archive: it can replace or clear ArchivedAt.
	replacement := updated
	replacement.ArchivedAt = ptr(at.Add(2 * time.Hour))
	wantError(t, "upsert archived unit", s.UpsertUnit(ctx, replacement), nil)
	wantUnit(t, s, normalizedUnit(replacement))
	wantError(t, "upsert active record over archived record", s.UpsertUnit(ctx, first), nil)
	wantUnit(t, s, normalizedUnit(first))
}

func reminderUpsertAndDueOrder(t *testing.T, s store.Store) {
	ctx := t.Context()
	at := fixtureTime() // The first reminders normalize to the same microsecond.
	empty, err := s.ListDueReminders(ctx, at)
	skipPendingStub(t, err)
	wantError(t, "list initially empty reminders", err, nil)
	equal(t, "initial reminder list", empty, []store.ReminderRecord{})

	a := reminderFixture("gate", "a", "a", at)
	b := reminderFixture("gate", "a", "b", at.Add(-100*time.Nanosecond))
	c := reminderFixture("gate", "b", "a", at.Add(-200*time.Nanosecond))
	d := reminderFixture("timeout", "a", "a", at.Add(-300*time.Nanosecond))
	early := reminderFixture("zzz", "z", "z", at.Add(-time.Microsecond))
	future := reminderFixture("aaa", "a", "a", at.Add(time.Microsecond))
	for _, rec := range []store.ReminderRecord{d, c, b, a, future, early} {
		wantError(t, "insert reminder", s.UpsertReminder(ctx, rec), nil)
	}
	wantDue(t, s, utcMicro(at).Add(-time.Nanosecond), early)
	wantDue(t, s, utcMicro(at), early, a, b, c, d)
	wantDue(t, s, utcMicro(future.DueAt), early, a, b, c, d, future)

	a.DueAt, a.UpdatedAt, a.TickGen = future.DueAt, at.Add(time.Hour), math.MaxInt64
	wantError(t, "replace reminder fields", s.UpsertReminder(ctx, a), nil)
	wantDue(t, s, at, early, b, c, d)
	wantDue(t, s, future.DueAt, early, b, c, d, future, a)
	wantError(t, "delete exact reminder key", s.DeleteReminder(ctx, b.ActorType, b.ActorID, b.Name), nil)
	wantDue(t, s, future.DueAt, early, c, d, future, a)
}

func coldRestartPersistence(t *testing.T, s store.Store, reopen func(*testing.T) store.Store) {
	ctx := t.Context()
	const actorType, id, key, cursor = "timeout/雪", "unit/'雪'", "payload", "opaque:雪\x00"
	m := actor(t, s, actorType, id)
	wantError(t, "stage durable state", m.Set(ctx, key, "committed"), nil)
	wantError(t, "commit durable state", m.Save(ctx), nil)
	wantError(t, "stage volatile replacement", m.Set(ctx, key, "must disappear"), nil)
	wantError(t, "stage volatile new key", m.Set(ctx, "draft", "must disappear"), nil)
	wantError(t, "save durable cursor", s.SaveCursor(ctx, id, cursor), nil)

	u := unitFixture(id)
	u.Status, u.RetireReason, u.ArchivedAt = store.UnitStatusArchived, "retired", ptr(fixtureTime().Add(time.Hour))
	unitErr := s.UpsertUnit(ctx, u)
	r := reminderFixture(actorType, id, "fire/'雪'", fixtureTime())
	future := reminderFixture(actorType, id, "later", r.DueAt.Add(time.Microsecond))
	r.TickGen = math.MaxInt64
	reminderErr := s.UpsertReminder(ctx, r)
	futureErr := s.UpsertReminder(ctx, future)

	s = reopen(t)
	m = actor(t, s, actorType, id)
	wantState(t, m, key, "committed")
	wantStateAbsent(t, m, "draft")
	wantCursor(t, s, id, cursor)
	skipPendingStub(t, unitErr)
	wantError(t, "upsert durable archived unit", unitErr, nil)
	wantError(t, "upsert durable reminder", reminderErr, nil)
	wantError(t, "upsert future reminder", futureErr, nil)
	wantActors(t, s, actorType, []string{id})
	wantUnits(t, s, []store.UnitRecord{normalizedUnit(u)})
	wantUnit(t, s, normalizedUnit(u))
	wantDue(t, s, utcMicro(r.DueAt), r)
	wantDue(t, s, utcMicro(future.DueAt), r, future)

	wantError(t, "delete persisted reminder", s.DeleteReminder(ctx, r.ActorType, r.ActorID, r.Name), nil)
	wantError(t, "try to rearchive persisted unit", s.ArchiveUnit(ctx, id, "changed", fixtureTime()), nil)
	s = reopen(t)
	wantDue(t, s, future.DueAt, future)
	wantUnit(t, s, normalizedUnit(u))
	wantCursor(t, s, id, cursor)
	wantState(t, actor(t, s, actorType, id), key, "committed")
}

func contextCancellationAndValidation(t *testing.T, s store.Store) {
	t.Run("Cancellation", func(t *testing.T) { checkCancellation(t, s) })
	t.Run("Validation", func(t *testing.T) { checkValidation(t, s) })
}

func checkCancellation(t *testing.T, s store.Store) {
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	const id = "unchanged"
	_, _, err := s.LoadCursor(canceled, id)
	skipPendingStub(t, err)
	wantError(t, "canceled load cursor", err, context.Canceled)
	m := actor(t, s, "gate", id)
	wantError(t, "seed cursor", s.SaveCursor(ctx, id, "old"), nil)
	wantError(t, "canceled save cursor", s.SaveCursor(canceled, id, "new"), context.Canceled)
	wantCursor(t, s, id, "old")
	_, err = s.ListActors(canceled, "gate")
	skipPendingStub(t, err)
	wantError(t, "canceled list actors", err, context.Canceled)

	u, r := unitFixture(id), reminderFixture("gate", id, "name", fixtureTime())
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"UpsertUnit", func() error { return s.UpsertUnit(canceled, u) }},
		{"GetUnit", func() error { _, _, err := s.GetUnit(canceled, id); return err }},
		{"ListUnits", func() error { _, err := s.ListUnits(canceled); return err }},
		{"ArchiveUnit", func() error { return s.ArchiveUnit(canceled, id, "reason", fixtureTime()) }},
		{"UpsertReminder", func() error { return s.UpsertReminder(canceled, r) }},
		{"DeleteReminder", func() error { return s.DeleteReminder(canceled, r.ActorType, r.ActorID, r.Name) }},
		{"ListDueReminders", func() error { _, err := s.ListDueReminders(canceled, r.DueAt); return err }},
		{"StateGet", func() error { var out string; return m.Get(canceled, "key", &out) }},
		{"StateContains", func() error { _, err := m.Contains(canceled, "key"); return err }},
		{"StateSet", func() error { return m.Set(canceled, "key", "must not stage") }},
		{"StateRemove", func() error { return m.Remove(canceled, "key") }},
		{"StateSave", func() error { return m.Save(canceled) }},
		{"StateFlush", func() error { return m.Flush(canceled) }},
	} {
		t.Run(tc.name, func(t *testing.T) { wantError(t, tc.name, tc.call(), context.Canceled) })
	}
	wantUnits(t, s, []store.UnitRecord{})
	wantDue(t, s, r.DueAt)
	wantError(t, "commit any leaked staged operations", m.Save(ctx), nil)
	wantStateAbsent(t, actor(t, s, "gate", id), "key")
	wantActors(t, s, "gate", []string{})
}

func checkValidation(t *testing.T, s store.Store) {
	ctx := t.Context()
	const blank = " \t\n"
	u := unitFixture("unit")
	r := reminderFixture("gate", "actor", "name", fixtureTime())
	err := s.UpsertUnit(ctx, u)
	skipPendingStub(t, err)
	wantError(t, "seed valid unit", err, nil)
	wantError(t, "seed valid reminder", s.UpsertReminder(ctx, r), nil)
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"BlankActorType", func() error { _, err := s.StateManager(blank, "actor"); return err }},
		{"BlankActorID", func() error { _, err := s.StateManager("gate", blank); return err }},
		{"BlankListActorType", func() error { _, err := s.ListActors(ctx, blank); return err }},
		{"BlankLoadCursor", func() error { _, _, err := s.LoadCursor(ctx, blank); return err }},
		{"BlankSaveCursor", func() error { return s.SaveCursor(ctx, blank, "cursor") }},
		{"BlankGetUnit", func() error { _, _, err := s.GetUnit(ctx, blank); return err }},
		{"BlankArchiveUnit", func() error { return s.ArchiveUnit(ctx, blank, "reason", fixtureTime()) }},
		{"ZeroArchiveTime", func() error { return s.ArchiveUnit(ctx, u.UnitID, "reason", time.Time{}) }},
		{"BlankDeleteReminderType", func() error { return s.DeleteReminder(ctx, blank, "actor", "name") }},
		{"BlankDeleteReminderID", func() error { return s.DeleteReminder(ctx, "gate", blank, "name") }},
		{"BlankDeleteReminderName", func() error { return s.DeleteReminder(ctx, "gate", "actor", blank) }},
		{"ZeroDueCutoff", func() error { _, err := s.ListDueReminders(ctx, time.Time{}); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) { wantError(t, tc.name, tc.call(), store.ErrInvalidArgument) })
	}
	checkRecordValidation(t, s, u, r)
	wantUnits(t, s, []store.UnitRecord{normalizedUnit(u)})
	wantDue(t, s, r.DueAt, r)
}

func checkRecordValidation(t *testing.T, s store.Store, u store.UnitRecord, r store.ReminderRecord) {
	wantError(t, "validate good unit", u.Validate(), nil)
	wantError(t, "validate good reminder", r.Validate(), nil)
	for _, tc := range []struct {
		name   string
		mutate func(*store.UnitRecord)
	}{
		{"BlankUnitID", func(u *store.UnitRecord) { u.UnitID = " " }},
		{"BlankPlanRevision", func(u *store.UnitRecord) { u.PlanRevision = "\t" }},
		{"MissingStatus", func(u *store.UnitRecord) { u.Status = "" }},
		{"UnknownStatus", func(u *store.UnitRecord) { u.Status = "retired" }},
		{"ZeroEpoch", func(u *store.UnitRecord) { u.AuthzEpoch = 0 }},
		{"EpochOverflow", func(u *store.UnitRecord) { u.AuthzEpoch = math.MaxInt64 + 1 }},
		{"ZeroCreatedAt", func(u *store.UnitRecord) { u.CreatedAt = time.Time{} }},
		{"ZeroUnitUpdatedAt", func(u *store.UnitRecord) { u.UpdatedAt = time.Time{} }},
		{"ActiveWithArchivedAt", func(u *store.UnitRecord) { u.ArchivedAt = ptr(fixtureTime()) }},
		{"ArchivedWithoutArchivedAt", func(u *store.UnitRecord) { u.Status = store.UnitStatusArchived }},
		{"ArchivedWithZeroArchivedAt", func(u *store.UnitRecord) {
			u.Status, u.ArchivedAt = store.UnitStatusArchived, ptr(time.Time{})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := u
			tc.mutate(&bad)
			wantError(t, "validate unit", bad.Validate(), store.ErrInvalidArgument)
			wantError(t, "upsert invalid unit", s.UpsertUnit(t.Context(), bad), store.ErrInvalidArgument)
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func(*store.ReminderRecord)
	}{
		{"BlankReminderActorType", func(r *store.ReminderRecord) { r.ActorType = " " }},
		{"BlankReminderActorID", func(r *store.ReminderRecord) { r.ActorID = "\t" }},
		{"BlankReminderName", func(r *store.ReminderRecord) { r.Name = "\n" }},
		{"TickGenOverflow", func(r *store.ReminderRecord) { r.TickGen = math.MaxInt64 + 1 }},
		{"ZeroDueAt", func(r *store.ReminderRecord) { r.DueAt = time.Time{} }},
		{"ZeroReminderUpdatedAt", func(r *store.ReminderRecord) { r.UpdatedAt = time.Time{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := r
			tc.mutate(&bad)
			wantError(t, "validate reminder", bad.Validate(), store.ErrInvalidArgument)
			wantError(t, "upsert invalid reminder", s.UpsertReminder(t.Context(), bad), store.ErrInvalidArgument)
		})
	}
}

func fixtureTime() time.Time {
	// Beyond 2262 to catch use of an overflowing UnixNano intermediate.
	return time.Date(2300, time.July, 3, 5, 7, 11, 123456789, time.FixedZone("UTC+05:45", 20700))
}

func unitFixture(id string) store.UnitRecord {
	at := fixtureTime()
	return store.UnitRecord{UnitID: id, PlanRevision: "rev-1", SourcePath: ".nerv/雪's watch.hcl",
		Status: store.UnitStatusActive, AuthzEpoch: 1, CreatedAt: at, UpdatedAt: at.Add(time.Minute)}
}

func reminderFixture(actorType, id, name string, due time.Time) store.ReminderRecord {
	return store.ReminderRecord{ActorType: actorType, ActorID: id, Name: name, DueAt: due, UpdatedAt: due.Add(-time.Minute)}
}

func utcMicro(at time.Time) time.Time { return at.UTC().Truncate(time.Microsecond) }

func ptr(at time.Time) *time.Time { return &at }

func normalizedUnit(u store.UnitRecord) store.UnitRecord {
	u.CreatedAt, u.UpdatedAt = utcMicro(u.CreatedAt), utcMicro(u.UpdatedAt)
	if u.ArchivedAt != nil {
		u.ArchivedAt = ptr(utcMicro(*u.ArchivedAt))
	}
	return u
}

func actor(t *testing.T, s store.Store, actorType, id string) actorrt.StateManager {
	t.Helper()
	m, err := s.StateManager(actorType, id)
	wantError(t, "open state manager", err, nil)
	return m
}

func wantState(t *testing.T, m actorrt.StateManager, key, want string) {
	t.Helper()
	var got string
	wantError(t, "get state "+key, m.Get(t.Context(), key, &got), nil)
	equal(t, "state "+key, got, want)
	found, err := m.Contains(t.Context(), key)
	wantError(t, "contains state "+key, err, nil)
	equal(t, "state found "+key, found, true)
}

func wantStateAbsent(t *testing.T, m actorrt.StateManager, key string) {
	t.Helper()
	var out string
	wantError(t, "get absent state "+key, m.Get(t.Context(), key, &out), actorrt.ErrStateNotFound)
	found, err := m.Contains(t.Context(), key)
	wantError(t, "contains absent state "+key, err, nil)
	equal(t, "absent state found "+key, found, false)
}

func wantActors(t *testing.T, s store.Store, actorType string, want []string) {
	t.Helper()
	got, err := s.ListActors(t.Context(), actorType)
	wantError(t, "list actors of type "+actorType, err, nil)
	equal(t, "actors of type "+actorType, got, want)
}

func wantCursor(t *testing.T, s store.Store, id, want string) {
	t.Helper()
	got, found, err := s.LoadCursor(t.Context(), id)
	wantError(t, "load cursor "+id, err, nil)
	equal(t, "cursor found "+id, found, true)
	equal(t, "cursor "+id, got, want)
}

func wantUnit(t *testing.T, s store.Store, want store.UnitRecord) {
	t.Helper()
	got, found, err := s.GetUnit(t.Context(), want.UnitID)
	wantError(t, "get unit "+want.UnitID, err, nil)
	equal(t, "unit found "+want.UnitID, found, true)
	equal(t, "unit "+want.UnitID, got, want)
	if want.ArchivedAt != nil {
		equal(t, "archived time "+want.UnitID, *got.ArchivedAt, *want.ArchivedAt)
	}
}

func wantUnits(t *testing.T, s store.Store, want []store.UnitRecord) {
	t.Helper()
	got, err := s.ListUnits(t.Context())
	wantError(t, "list units", err, nil)
	equal(t, "unit list", got, want)
}

func wantDue(t *testing.T, s store.Store, cutoff time.Time, records ...store.ReminderRecord) {
	t.Helper()
	want := make([]store.ReminderRecord, 0, len(records))
	for _, r := range records {
		r.DueAt, r.UpdatedAt = utcMicro(r.DueAt), utcMicro(r.UpdatedAt)
		want = append(want, r)
	}
	got, err := s.ListDueReminders(t.Context(), cutoff)
	wantError(t, "list due reminders", err, nil)
	equal(t, "due reminders at "+cutoff.String(), got, want)
}

func equal[T any](t *testing.T, operation string, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: got %+v, want %+v", operation, got, want)
	}
}

func wantError(t *testing.T, operation string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("%s: error = %v, want %v", operation, got, want)
	}
}

// PENDING_IMPL: remove this helper and its calls once both backends implement the contract.
func skipPendingStub(t *testing.T, err error) {
	t.Helper()
	if err != nil && err.Error() == "store: pending implementation" {
		t.Skip("pending implementation in next worker")
	}
}
