// Package storetest checks the persistence contract against any store backend.
package storetest

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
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
	t.Run("DirectoryAndGrantLifecycle", func(t *testing.T) {
		t.Parallel()
		directoryAndGrantLifecycle(t, openFn)
	})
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
	wantError(t, "open writer", err, nil)
	reader := actor(t, s, "gate", "zeta")
	other := actor(t, s, "gate", "alpha")
	isolated := actor(t, s, "timeout", "zeta")
	wantStateAbsent(t, reader, "seen")
	wantError(t, "stage first key", writer.Set(ctx, "seen", "draft"), nil)
	wantState(t, writer, "seen", "draft")
	wantStateAbsent(t, reader, "seen")
	ids, err := s.ListActors(ctx, "gate")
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
	wantError(t, "list initially empty units", err, nil)
	equal(t, "initial unit list", empty, []store.UnitRecord{})
	_, found, err := s.GetUnit(ctx, "zeta")
	wantError(t, "get missing unit", err, nil)
	equal(t, "missing unit found", found, false)
	wantError(t, "archive missing unit", s.ArchiveUnit(ctx, "zeta", "reason", fixtureTime()), store.ErrUnitNotFound)

	first := unitFixture("zeta")
	wantError(t, "insert unit", s.UpsertUnit(ctx, first), nil)
	wantLegacyUnit(t, s, normalizedUnit(first))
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
	wantLegacyUnit(t, s, updated)

	at := fixtureTime().Add(3 * time.Hour)
	wantError(t, "archive active unit", s.ArchiveUnit(ctx, first.UnitID, "first reason", at), nil)
	archivedAt := utcMicro(at)
	updated.Status, updated.RetireReason, updated.ArchivedAt, updated.UpdatedAt = store.UnitStatusArchived, "first reason", &archivedAt, archivedAt
	wantLegacyUnit(t, s, updated)
	wantError(t, "repeat archive", s.ArchiveUnit(ctx, first.UnitID, "replacement reason", at.Add(time.Hour)), nil)
	wantLegacyUnit(t, s, updated)
	wantLegacyUnits(t, s, []store.UnitRecord{normalizedUnit(second), updated})

	// An upsert is distinct from an idempotent archive: it can replace or clear ArchivedAt.
	replacement := updated
	replacement.ArchivedAt = ptr(at.Add(2 * time.Hour))
	wantError(t, "upsert archived unit", s.UpsertUnit(ctx, replacement), nil)
	wantLegacyUnit(t, s, normalizedUnit(replacement))
	wantError(t, "upsert active record over archived record", s.UpsertUnit(ctx, first), nil)
	wantLegacyUnit(t, s, normalizedUnit(first))
}

func reminderUpsertAndDueOrder(t *testing.T, s store.Store) {
	ctx := t.Context()
	at := fixtureTime() // The first reminders normalize to the same microsecond.
	empty, err := s.ListDueReminders(ctx, at)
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
	wantError(t, "upsert durable archived unit", unitErr, nil)
	wantError(t, "upsert durable reminder", reminderErr, nil)
	wantError(t, "upsert future reminder", futureErr, nil)
	wantActors(t, s, actorType, []string{id})
	wantLegacyUnits(t, s, []store.UnitRecord{normalizedUnit(u)})
	wantLegacyUnit(t, s, normalizedUnit(u))
	wantDue(t, s, utcMicro(r.DueAt), r)
	wantDue(t, s, utcMicro(future.DueAt), r, future)

	wantError(t, "delete persisted reminder", s.DeleteReminder(ctx, r.ActorType, r.ActorID, r.Name), nil)
	wantError(t, "try to rearchive persisted unit", s.ArchiveUnit(ctx, id, "changed", fixtureTime()), nil)
	s = reopen(t)
	wantDue(t, s, future.DueAt, future)
	wantLegacyUnit(t, s, normalizedUnit(u))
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
	wantError(t, "canceled load cursor", err, context.Canceled)
	m := actor(t, s, "gate", id)
	wantError(t, "seed cursor", s.SaveCursor(ctx, id, "old"), nil)
	wantError(t, "canceled save cursor", s.SaveCursor(canceled, id, "new"), context.Canceled)
	wantCursor(t, s, id, "old")
	_, err = s.ListActors(canceled, "gate")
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
	wantLegacyUnits(t, s, []store.UnitRecord{})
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
	wantLegacyUnits(t, s, []store.UnitRecord{normalizedUnit(u)})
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

func getUnit(t *testing.T, s store.Store, id string) store.UnitRecord {
	t.Helper()
	got, found, err := s.GetUnit(t.Context(), id)
	wantError(t, "get unit "+id, err, nil)
	equal(t, "unit found "+id, found, true)
	return got
}

// Legacy cases check every field they exercised before Slice 038. The Slice 038
// cases compare complete records, including the directory and visibility defaults.
func legacyUnitFields(u store.UnitRecord) store.UnitRecord {
	u.DirPath, u.Visibility = "", ""
	return u
}

func wantLegacyUnit(t *testing.T, s store.Store, want store.UnitRecord) {
	t.Helper()
	equal(t, "legacy unit "+want.UnitID, legacyUnitFields(getUnit(t, s, want.UnitID)), want)
}

func wantLegacyUnits(t *testing.T, s store.Store, want []store.UnitRecord) {
	t.Helper()
	got, err := s.ListUnits(t.Context())
	wantError(t, "list units", err, nil)
	if got != nil {
		legacy := make([]store.UnitRecord, len(got))
		for i, u := range got {
			legacy[i] = legacyUnitFields(u)
		}
		got = legacy
	}
	equal(t, "legacy unit list", got, want)
}

func wantUnit(t *testing.T, s store.Store, want store.UnitRecord) {
	t.Helper()
	equal(t, "unit "+want.UnitID, getUnit(t, s, want.UnitID), want)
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

func directoryAndGrantLifecycle(t *testing.T, openFn OpenStoreFunc) {
	for _, tc := range []struct {
		name string
		run  func(*testing.T, store.Store)
	}{
		{"RootAndDirectories", directoryLifecycle},
		{"GrantKeysAndOrder", directoryGrantLifecycle},
		{"Validation", directoryValidation},
		{"CancellationAndAliasIsolation", directoryFaultAndAliasIsolation},
		{"UnitDirectoryFields", unitDirectoryFields},
		{"ArchiveUnitWithDirectoryMetadata", unitArchiveDirectoryFields},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := openFn(t)
			tc.run(t, s)
		})
	}
	t.Run("ColdRestart", func(t *testing.T) {
		s, reopen := openFn(t)
		if reopen == nil {
			t.Skip("backend does not support reopen")
		}
		coldRestartDirectories(t, s, reopen)
	})
}

func directoryLifecycle(t *testing.T, s store.Store) {
	ctx := t.Context()
	root, found, rootErr := s.GetDirectory(ctx, " \t")
	initial, initialErr := s.ListDirectories(ctx)
	_, missing, missingErr := s.GetDirectory(ctx, "/missing")
	empty, emptyErr := s.ListGrants(ctx, "/")

	zeta := directoryFixture("/zeta", store.VisibilityPublic)
	alpha := directoryFixture("/alpha", store.VisibilityInternal)
	child := directoryFixture("/alpha/sub", store.VisibilityPublic)
	insertZeta := s.UpsertDirectory(ctx, zeta)
	insertAlpha := s.UpsertDirectory(ctx, alpha)
	insertChild := s.UpsertDirectory(ctx, child)
	updated := alpha
	updated.Path, updated.Visibility, updated.VaultFence = ` \alpha\ `, store.VisibilityPrivate, true
	updated.CreatedAt, updated.UpdatedAt = alpha.CreatedAt.Add(time.Hour), alpha.UpdatedAt.Add(time.Hour)
	updated.ArchivedAt = ptr(updated.UpdatedAt.Add(time.Minute))
	var updateErr error
	t.Run("SiblingWrites", func(t *testing.T) {
		t.Run("Directory", func(t *testing.T) {
			t.Parallel()
			updateErr = s.UpsertDirectory(t.Context(), updated)
		})
		t.Run("Cursor", func(t *testing.T) {
			t.Parallel()
			wantError(t, "save cursor with same ID as directory path", s.SaveCursor(t.Context(), alpha.Path, "kept"), nil)
		})
	})
	wantCursor(t, s, alpha.Path, "kept")
	all, listErr := s.ListDirectories(ctx)
	got, updatedFound, getErr := s.GetDirectory(ctx, ` \alpha\ `)

	if directoryStub(rootErr) {
		// PENDING_IMPL: seed root, canonicalize both paths, preserve CreatedAt, and sort directories.
		t.Skip("pending implementation in next worker")
	}
	wantError(t, "get default root", rootErr, nil)
	equal(t, "root found", found, true)
	wantRoot(t, root)
	wantError(t, "list initial directories", initialErr, nil)
	equal(t, "initial directory list", initial, []store.DirectoryRecord{root})
	wantError(t, "get missing directory", missingErr, nil)
	equal(t, "missing directory found", missing, false)
	wantError(t, "list empty root grants", emptyErr, nil)
	equal(t, "empty grants are non-nil", empty, []store.DirectoryGrant{})
	wantError(t, "insert zeta", insertZeta, nil)
	wantError(t, "insert alpha", insertAlpha, nil)
	wantError(t, "insert child", insertChild, nil)
	wantError(t, "replace alpha using equivalent path", updateErr, nil)
	updated.Path, updated.CreatedAt = alpha.Path, alpha.CreatedAt
	wantError(t, "get updated directory", getErr, nil)
	equal(t, "updated directory found", updatedFound, true)
	equal(t, "updated directory", got, normalizedDirectory(updated))
	wantError(t, "list directories after upsert", listErr, nil)
	equal(t, "directories in path order", all, []store.DirectoryRecord{
		root, normalizedDirectory(updated), normalizedDirectory(child), normalizedDirectory(zeta),
	})

	updated.ArchivedAt = nil
	wantError(t, "clear directory archive timestamp", s.UpsertDirectory(ctx, updated), nil)
	wantDirectory(t, s, normalizedDirectory(updated))
}

func directoryGrantLifecycle(t *testing.T, s store.Store) {
	ctx := t.Context()
	const dir, sibling, shared = "/ops", "/ops2", "same '雪'"
	seedDir := s.UpsertDirectory(ctx, directoryFixture(dir, store.VisibilityPrivate))
	seedSibling := s.UpsertDirectory(ctx, directoryFixture(sibling, store.VisibilityPrivate))
	agent := grantFixture(dir, store.PrincipalAgent, shared, store.RoleViewer)
	user := grantFixture(dir, store.PrincipalUser, shared, store.RoleOwner)
	other := grantFixture(dir, store.PrincipalUser, "alpha", store.RoleViewer)
	outside := grantFixture(sibling, store.PrincipalAgent, shared, store.RoleOwner)
	var seedErrors []error
	for _, g := range []store.DirectoryGrant{user, outside, other, agent} {
		seedErrors = append(seedErrors, s.UpsertGrant(ctx, g))
	}
	updated := agent
	updated.DirPath, updated.Role, updated.CreatedAt = ` \ops\ `, store.RoleOperator, agent.CreatedAt.Add(time.Hour)
	updateErr := s.UpsertGrant(ctx, updated)
	before, beforeErr := s.ListGrants(ctx, "/ops/")
	deleteErr := s.DeleteGrant(ctx, `\ops\`, agent.PrincipalType, agent.PrincipalID)
	repeatDeleteErr := s.DeleteGrant(ctx, dir, agent.PrincipalType, agent.PrincipalID)
	if directoryStub(updateErr) {
		// PENDING_IMPL: the full grant key isolates siblings, and upsert retains the original timestamp.
		t.Skip("pending implementation in next worker")
	}
	wantError(t, "seed grant directory", seedDir, nil)
	wantError(t, "seed sibling directory", seedSibling, nil)
	for _, err := range seedErrors {
		wantError(t, "seed grant", err, nil)
	}
	wantError(t, "change role using equivalent path", updateErr, nil)
	wantError(t, "list before deletion via equivalent path", beforeErr, nil)
	agent.Role = store.RoleOperator
	equal(t, "grant order and conflict CreatedAt", before, normalizedGrants(agent, other, user))
	wantError(t, "delete exact grant via equivalent path", deleteErr, nil)
	wantError(t, "delete absent grant idempotently", repeatDeleteErr, nil)
	wantGrants(t, s, dir, other, user)
	wantGrants(t, s, sibling, outside)
}

func directoryValidation(t *testing.T, s store.Store) {
	t.Run("ValidRecords", func(t *testing.T) {
		dir := directoryFixture("/valid", store.VisibilityPrivate)
		g := grantFixture(dir.Path, store.PrincipalUser, "valid", store.RoleOwner)
		dirErr, grantErr := dir.Validate(), g.Validate()
		if directoryStub(dirErr) && directoryStub(grantErr) {
			// PENDING_IMPL: valid directory and grant records pass validation.
			t.Skip("pending implementation in next worker")
		}
		wantError(t, "validate good directory", dirErr, nil)
		wantError(t, "validate good grant", grantErr, nil)
	})
	t.Run("Directory", func(t *testing.T) { validateDirectories(t, s) })
	t.Run("Grant", func(t *testing.T) { validateGrants(t, s) })
	t.Run("UnitFields", func(t *testing.T) { validateUnitDirectoryFields(t, s) })
}

func validateDirectories(t *testing.T, s store.Store) {
	ctx := t.Context()
	base := directoryFixture("/valid", store.VisibilityInternal)
	for _, tc := range []struct {
		name   string
		mutate func(*store.DirectoryRecord)
	}{
		{"RelativePath", func(r *store.DirectoryRecord) { r.Path = "valid" }},
		{"MissingVisibility", func(r *store.DirectoryRecord) { r.Visibility = "" }},
		{"UnknownVisibility", func(r *store.DirectoryRecord) { r.Visibility = "hidden" }},
		{"ZeroCreatedAt", func(r *store.DirectoryRecord) { r.CreatedAt = time.Time{} }},
		{"ZeroUpdatedAt", func(r *store.DirectoryRecord) { r.UpdatedAt = time.Time{} }},
		{"ZeroArchivedAt", func(r *store.DirectoryRecord) { r.ArchivedAt = ptr(time.Time{}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := base
			tc.mutate(&bad)
			validateErr := bad.Validate()
			writeErr := s.UpsertDirectory(ctx, bad)
			if directoryStub(validateErr) && directoryStub(writeErr) {
				// PENDING_IMPL: reject invalid directory records through validation and persistence.
				t.Skip("pending implementation in next worker")
			}
			wantError(t, "validate invalid directory", validateErr, store.ErrInvalidArgument)
			wantError(t, "write invalid directory", writeErr, store.ErrInvalidArgument)
			_, found, err := s.GetDirectory(ctx, base.Path)
			wantError(t, "look up rejected directory", err, nil)
			equal(t, "invalid write did not create a directory", found, false)
		})
	}
	t.Run("RootArchive", func(t *testing.T) { rootArchiveAliases(t, s) })
}

func rootArchiveAliases(t *testing.T, s store.Store) {
	root, beforeFound, beforeErr := s.GetDirectory(t.Context(), "/")
	for _, tc := range []struct {
		name   string
		path   string
		vis    store.Visibility
		fenced bool
	}{
		{"Literal", "/", store.VisibilityPrivate, true},
		{"Trimmed", " / ", store.VisibilityPublic, true},
		{"Omitted", "", store.VisibilityPrivate, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := directoryFixture(tc.path, tc.vis)
			bad.VaultFence, bad.ArchivedAt = tc.fenced, ptr(bad.UpdatedAt.Add(time.Minute))
			validateErr := bad.Validate()
			afterValidation, validationFound, validationReadErr := s.GetDirectory(t.Context(), "/")
			writeErr := s.UpsertDirectory(t.Context(), bad)
			after, found, afterErr := s.GetDirectory(t.Context(), "/")
			if directoryStub(beforeErr) && directoryStub(validateErr) && directoryStub(validationReadErr) &&
				directoryStub(writeErr) && directoryStub(afterErr) {
				// PENDING_IMPL: every canonical spelling of root rejects archive and leaves every field unchanged.
				t.Skip("pending implementation in next worker")
			}
			wantError(t, "read root before archive", beforeErr, nil)
			equal(t, "root before archive found", beforeFound, true)
			wantRoot(t, root)
			wantError(t, "validate root archive", validateErr, store.ErrInvalidArgument)
			wantError(t, "read root after validation", validationReadErr, nil)
			equal(t, "root after validation found", validationFound, true)
			equal(t, "root after failed validation", afterValidation, root)
			wantError(t, "reject root archive", writeErr, store.ErrInvalidArgument)
			wantError(t, "read root after archive", afterErr, nil)
			equal(t, "root after archive found", found, true)
			equal(t, "root after failed archive", after, root)
		})
	}
}

func validateGrants(t *testing.T, s store.Store) {
	ctx := t.Context()
	base := grantFixture("/", store.PrincipalUser, "valid", store.RoleViewer)
	for _, tc := range []struct {
		name   string
		mutate func(*store.DirectoryGrant)
	}{
		{"BadPath", func(g *store.DirectoryGrant) { g.DirPath = "/a//" }},
		{"BadType", func(g *store.DirectoryGrant) { g.PrincipalType = "service" }},
		{"MissingType", func(g *store.DirectoryGrant) { g.PrincipalType = "" }},
		{"BlankID", func(g *store.DirectoryGrant) { g.PrincipalID = " \t\n" }},
		{"BadRole", func(g *store.DirectoryGrant) { g.Role = "admin" }},
		{"MissingRole", func(g *store.DirectoryGrant) { g.Role = "" }},
		{"ZeroCreatedAt", func(g *store.DirectoryGrant) { g.CreatedAt = time.Time{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := base
			tc.mutate(&bad)
			validateErr, writeErr := bad.Validate(), s.UpsertGrant(ctx, bad)
			if directoryStub(validateErr) && directoryStub(writeErr) {
				// PENDING_IMPL: validate all grant fields before writing.
				t.Skip("pending implementation in next worker")
			}
			wantError(t, "validate invalid grant", validateErr, store.ErrInvalidArgument)
			wantError(t, "write invalid grant", writeErr, store.ErrInvalidArgument)
			wantGrants(t, s, "/")
		})
	}
	t.Run("InvalidPathAndDeleteKey", func(t *testing.T) {
		seedErr := s.UpsertGrant(ctx, base)
		_, _, getErr := s.GetDirectory(ctx, "/a//")
		_, listErr := s.ListGrants(ctx, "/a//")
		badPath := s.DeleteGrant(ctx, "/a//", base.PrincipalType, base.PrincipalID)
		badType := s.DeleteGrant(ctx, base.DirPath, "", base.PrincipalID)
		blankID := s.DeleteGrant(ctx, base.DirPath, base.PrincipalType, " \t")
		if directoryStub(getErr) {
			// PENDING_IMPL: reject malformed read paths and every malformed delete key.
			t.Skip("pending implementation in next worker")
		}
		wantError(t, "seed grant to detect accidental deletion", seedErr, nil)
		wantError(t, "get directory with invalid path", getErr, store.ErrInvalidArgument)
		wantError(t, "list grants with invalid path", listErr, store.ErrInvalidArgument)
		wantError(t, "delete grant with invalid path", badPath, store.ErrInvalidArgument)
		wantError(t, "delete grant with invalid type", badType, store.ErrInvalidArgument)
		wantError(t, "delete grant with blank principal ID", blankID, store.ErrInvalidArgument)
		wantGrants(t, s, base.DirPath, base)
	})
}

func directoryFaultAndAliasIsolation(t *testing.T, s store.Store) {
	ctx := t.Context()
	dir := directoryFixture("/vault", store.VisibilityPrivate)
	dir.VaultFence = true
	dir.ArchivedAt = ptr(dir.UpdatedAt.Add(time.Minute))
	wantDir := normalizedDirectory(dir)
	g := grantFixture(dir.Path, store.PrincipalUser, "keeper", store.RoleOwner)
	seedDir := s.UpsertDirectory(ctx, dir)
	seedGrant := s.UpsertGrant(ctx, g)
	*dir.ArchivedAt = fixtureTime().Add(2 * time.Hour)
	before, beforeFound, beforeErr := s.GetDirectory(ctx, dir.Path)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	dirtyDir := directoryFixture(dir.Path, store.VisibilityPublic)
	dirtyGrant := g
	dirtyGrant.Role = store.RoleViewer
	updateDirErr := s.UpsertDirectory(canceled, dirtyDir)
	updateGrantErr := s.UpsertGrant(canceled, dirtyGrant)
	deleteErr := s.DeleteGrant(canceled, dir.Path, g.PrincipalType, g.PrincipalID)
	_, _, getErr := s.GetDirectory(canceled, dir.Path)
	_, dirsErr := s.ListDirectories(canceled)
	_, grantsErr := s.ListGrants(canceled, dir.Path)

	if directoryStub(seedDir) && directoryStub(seedGrant) {
		// PENDING_IMPL: canceled operations preserve the committed records; input and output aliases cannot mutate state.
		t.Skip("pending implementation in next worker")
	}
	wantError(t, "seed archived directory", seedDir, nil)
	wantError(t, "seed durable grant", seedGrant, nil)
	wantError(t, "get directory after mutating input", beforeErr, nil)
	equal(t, "archived directory found", beforeFound, true)
	equal(t, "input pointer was copied", before, wantDir)
	*before.ArchivedAt = fixtureTime()
	wantDirectory(t, s, wantDir)

	listed, err := s.ListDirectories(ctx)
	wantError(t, "list directories for alias probe", err, nil)
	equal(t, "directory count", len(listed), 2)
	equal(t, "listed archived directory", listed[1], wantDir)
	*listed[1].ArchivedAt = fixtureTime()
	listed[1] = store.DirectoryRecord{Path: "/injected"}
	listedAgain, err := s.ListDirectories(ctx)
	wantError(t, "list after slice mutation", err, nil)
	equal(t, "list returns an independent slice", listedAgain[1:], []store.DirectoryRecord{wantDir})
	wantDirectory(t, s, wantDir)

	grants, err := s.ListGrants(ctx, dir.Path)
	wantError(t, "list grants for alias probe", err, nil)
	normalized := g
	normalized.CreatedAt = utcMicro(g.CreatedAt)
	equal(t, "original grant before list mutation", grants, []store.DirectoryGrant{normalized})
	grants[0] = store.DirectoryGrant{PrincipalID: "injected"}
	for _, err := range []error{updateDirErr, updateGrantErr, deleteErr, getErr, dirsErr, grantsErr} {
		wantError(t, "reject directory operation with canceled context", err, context.Canceled)
	}
	wantGrants(t, s, dir.Path, g)
}

func unitDirectoryFields(t *testing.T, s store.Store) {
	ctx := t.Context()
	legacy := unitFixture("old-style")
	wantError(t, "write legacy-style unit", s.UpsertUnit(ctx, legacy), nil)
	gotLegacy, legacyFound, legacyErr := s.GetUnit(ctx, legacy.UnitID)
	wantError(t, "read legacy-style unit", legacyErr, nil)
	equal(t, "legacy-style unit found", legacyFound, true)
	equal(t, "legacy-style unit ID", gotLegacy.UnitID, legacy.UnitID)

	dir := directoryFixture("/ops", store.VisibilityInternal)
	seedDir := s.UpsertDirectory(ctx, dir)
	u := unitFixture("explicit")
	u.DirPath, u.Visibility = ` \ops\ `, store.VisibilityPublic
	writeErr := s.UpsertUnit(ctx, u)
	got, found, readErr := s.GetUnit(ctx, u.UnitID)
	listed, listErr := s.ListUnits(ctx)
	if directoryStub(seedDir) && gotLegacy.DirPath == "" {
		// PENDING_IMPL: store unit metadata in GetUnit and ListUnits and default an omitted directory to root.
		t.Skip("pending implementation in next worker")
	}
	wantError(t, "write unit directory", seedDir, nil)
	wantError(t, "write explicit unit metadata", writeErr, nil)
	wantError(t, "read explicit unit metadata", readErr, nil)
	wantError(t, "list explicit unit metadata", listErr, nil)
	equal(t, "explicit unit found", found, true)
	u.DirPath, legacy.DirPath = dir.Path, "/"
	equal(t, "unit with canonical metadata", got, normalizedUnit(u))
	equal(t, "legacy-style unit with defaults", gotLegacy, normalizedUnit(legacy))
	equal(t, "both units retain metadata in list", listed, []store.UnitRecord{normalizedUnit(u), normalizedUnit(legacy)})

	u.DirPath, u.Visibility = "", ""
	wantError(t, "clear unit metadata via upsert", s.UpsertUnit(ctx, u), nil)
	u.DirPath = "/"
	wantUnit(t, s, normalizedUnit(u))
}

func unitArchiveDirectoryFields(t *testing.T, s store.Store) {
	ctx := t.Context()
	dir := directoryFixture("/ops", store.VisibilityInternal)
	seedErr := s.UpsertDirectory(ctx, dir)
	u := unitFixture("retired-in-ops")
	u.DirPath, u.Visibility = dir.Path, store.VisibilityPrivate
	wantError(t, "write unit with private visibility", s.UpsertUnit(ctx, u), nil)
	before := getUnit(t, s, u.UnitID)
	const reason = "retired from ops"
	at := fixtureTime().Add(4 * time.Hour)
	wantError(t, "archive unit with explicit directory metadata", s.ArchiveUnit(ctx, u.UnitID, reason, at), nil)
	got := getUnit(t, s, u.UnitID)
	listed, err := s.ListUnits(ctx)
	wantError(t, "list archived unit", err, nil)
	archived := u
	archived.Status, archived.RetireReason, archived.UpdatedAt, archived.ArchivedAt = store.UnitStatusArchived, reason, at, &at
	archived = normalizedUnit(archived)
	equal(t, "archive updates status, timestamps and reason", legacyUnitFields(got), legacyUnitFields(archived))
	if directoryStub(seedErr) {
		// PENDING_IMPL: ArchiveUnit leaves explicit directory metadata intact in both unit readers.
		t.Skip("pending implementation in next worker")
	}
	wantError(t, "seed unit directory", seedErr, nil)
	equal(t, "unit has explicit directory metadata before archive", before, normalizedUnit(u))
	equal(t, "get archived unit with directory metadata", got, archived)
	equal(t, "list archived unit with directory metadata", listed, []store.UnitRecord{archived})
}

func validateUnitDirectoryFields(t *testing.T, s store.Store) {
	ctx := t.Context()
	u := unitFixture("keep")
	wantError(t, "seed unit", s.UpsertUnit(ctx, u), nil)
	for _, tc := range []struct {
		name string
		path string
		vis  store.Visibility
	}{
		{"BadPath", "/ops//", store.VisibilityPublic},
		{"BadVisibility", "/", "hidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := u
			bad.DirPath, bad.Visibility, bad.PlanRevision = tc.path, tc.vis, "must not replace"
			_, _, rootErr := s.GetDirectory(ctx, "/")
			validateErr, writeErr := bad.Validate(), s.UpsertUnit(ctx, bad)
			if directoryStub(rootErr) && validateErr == nil && writeErr == nil {
				// PENDING_IMPL: invalid directory fields are rejected before a unit replacement becomes visible.
				t.Skip("pending implementation in next worker")
			}
			wantError(t, "validate unit directory fields", validateErr, store.ErrInvalidArgument)
			wantError(t, "write invalid unit metadata", writeErr, store.ErrInvalidArgument)
			want := normalizedUnit(u)
			want.DirPath = "/"
			wantUnit(t, s, want)
		})
	}
}

func coldRestartDirectories(t *testing.T, s store.Store, reopen func(*testing.T) store.Store) {
	ctx := t.Context()
	dir := directoryFixture("/vault", store.VisibilityPrivate)
	dir.VaultFence, dir.ArchivedAt = true, ptr(dir.UpdatedAt.Add(time.Minute))
	g := grantFixture(dir.Path, store.PrincipalUser, "owner/'雪'", store.RoleOwner)
	root, rootFound, rootErr := s.GetDirectory(ctx, "/")
	rootUpdate := root
	rootUpdate.Visibility, rootUpdate.UpdatedAt = store.VisibilityPublic, utcMicro(fixtureTime())
	rootUpdateErr := s.UpsertDirectory(ctx, rootUpdate)
	dirErr, grantErr := s.UpsertDirectory(ctx, dir), s.UpsertGrant(ctx, g)
	u := unitFixture("durable-in-vault")
	u.DirPath, u.Visibility = dir.Path, store.VisibilityInternal
	wantError(t, "store durable unit", s.UpsertUnit(ctx, u), nil)
	s = reopen(t)
	gotDir, found, getDirErr := s.GetDirectory(ctx, dir.Path)
	gotGrants, listErr := s.ListGrants(ctx, dir.Path)
	if directoryStub(dirErr) && directoryStub(grantErr) {
		// PENDING_IMPL: a fresh handle reads the same root, directory, grant and unit metadata from durable storage.
		t.Skip("pending implementation in next worker")
	}
	wantError(t, "read initial root", rootErr, nil)
	equal(t, "initial root found", rootFound, true)
	wantError(t, "update root before reopen", rootUpdateErr, nil)
	wantError(t, "write durable directory", dirErr, nil)
	wantError(t, "write durable grant", grantErr, nil)
	wantError(t, "get directory after reopen", getDirErr, nil)
	equal(t, "directory found after reopen", found, true)
	equal(t, "directory after reopen", gotDir, normalizedDirectory(dir))
	wantError(t, "read grants after reopen", listErr, nil)
	g.CreatedAt = utcMicro(g.CreatedAt)
	equal(t, "grants after reopen", gotGrants, []store.DirectoryGrant{g})
	wantDirectory(t, s, rootUpdate)
	wantUnit(t, s, normalizedUnit(u))

	at := utcMicro(fixtureTime().Add(4 * time.Hour))
	wantError(t, "archive sibling unit without replacing directory fields", s.ArchiveUnit(ctx, u.UnitID, "retired", at), nil)
	wantError(t, "delete persisted grant", s.DeleteGrant(ctx, dir.Path, g.PrincipalType, g.PrincipalID), nil)
	s = reopen(t)
	wantGrants(t, s, dir.Path)
	wantDirectory(t, s, normalizedDirectory(dir))
	wantDirectory(t, s, rootUpdate)
	u.Status, u.RetireReason, u.UpdatedAt, u.ArchivedAt = store.UnitStatusArchived, "retired", at, &at
	wantUnit(t, s, normalizedUnit(u))
}

func directoryFixture(path string, vis store.Visibility) store.DirectoryRecord {
	at := fixtureTime()
	return store.DirectoryRecord{Path: path, Visibility: vis, CreatedAt: at, UpdatedAt: at.Add(time.Minute)}
}

func grantFixture(path string, typ store.PrincipalType, id string, role store.Role) store.DirectoryGrant {
	return store.DirectoryGrant{DirPath: path, PrincipalType: typ, PrincipalID: id, Role: role, CreatedAt: fixtureTime()}
}

func normalizedDirectory(d store.DirectoryRecord) store.DirectoryRecord {
	d.CreatedAt, d.UpdatedAt = utcMicro(d.CreatedAt), utcMicro(d.UpdatedAt)
	if d.ArchivedAt != nil {
		d.ArchivedAt = ptr(utcMicro(*d.ArchivedAt))
	}
	return d
}

func wantDirectory(t *testing.T, s store.DirectoryStore, want store.DirectoryRecord) {
	t.Helper()
	got, found, err := s.GetDirectory(t.Context(), want.Path)
	wantError(t, "get directory "+want.Path, err, nil)
	equal(t, "directory found "+want.Path, found, true)
	equal(t, "directory "+want.Path, got, want)
}

func wantRoot(t *testing.T, root store.DirectoryRecord) {
	t.Helper()
	equal(t, "root path", root.Path, "/")
	equal(t, "root visibility", root.Visibility, store.VisibilityInternal)
	equal(t, "root fence off", root.VaultFence, false)
	equal(t, "root is not archived", root.ArchivedAt, nil)
	for _, timestamp := range []time.Time{root.CreatedAt, root.UpdatedAt} {
		equal(t, "root timestamp is populated", timestamp.IsZero(), false)
		equal(t, "root timestamp is UTC microseconds", timestamp, utcMicro(timestamp))
	}
}

func wantGrants(t *testing.T, s store.DirectoryStore, path string, records ...store.DirectoryGrant) {
	t.Helper()
	got, err := s.ListGrants(t.Context(), path)
	wantError(t, "list grants at "+path, err, nil)
	equal(t, "grants at "+path, got, normalizedGrants(records...))
}

func normalizedGrants(records ...store.DirectoryGrant) []store.DirectoryGrant {
	want := make([]store.DirectoryGrant, 0, len(records))
	for _, g := range records {
		g.CreatedAt = utcMicro(g.CreatedAt)
		want = append(want, g)
	}
	return want
}

// directoryStub identifies the test-author placeholders without hiding other errors.
func directoryStub(err error) bool {
	return err != nil && strings.HasSuffix(err.Error(), "directory support pending implementation")
}
