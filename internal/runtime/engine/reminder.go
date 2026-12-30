package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/gen/timeout"
	timeoutdomain "github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/store"
)

type reminderKey struct {
	actorType string
	actorID   string
	name      string
}

type reminderKeyState struct {
	seq             uint64
	latest          store.ReminderRecord
	schedulesActive int
	changed         chan struct{}
}

func newReminderKeyState() *reminderKeyState {
	return &reminderKeyState{changed: make(chan struct{})}
}

func (st *reminderKeyState) notifyLocked() {
	close(st.changed)
	st.changed = make(chan struct{})
}

// PersistentReminderScheduler stores reminders durably and dispatches due rows.
type PersistentReminderScheduler struct {
	reminders store.ReminderStore
	states    store.StateStore
	now       func() time.Time

	mu   sync.Mutex
	keys map[reminderKey]*reminderKeyState
}

var _ actorrt.ReminderScheduler = (*PersistentReminderScheduler)(nil)

func NewPersistentReminderScheduler(reminders store.ReminderStore, states store.StateStore, now func() time.Time) (*PersistentReminderScheduler, error) {
	if reminders == nil {
		return nil, errors.New("engine: reminder store must not be nil")
	}
	if states == nil {
		return nil, errors.New("engine: state store must not be nil")
	}
	if now == nil {
		now = time.Now
	}
	return &PersistentReminderScheduler{
		reminders: reminders,
		states:    states,
		now:       now,
		keys:      make(map[reminderKey]*reminderKeyState),
	}, nil
}

func (s *PersistentReminderScheduler) Schedule(ctx context.Context, actorType, actorID, name string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(actorType) == "" || strings.TrimSpace(actorID) == "" || strings.TrimSpace(name) == "" {
		return errors.New("engine: reminder actor type, actor ID, and name must not be blank")
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	dueAt := now.Add(ttl).UTC().Truncate(time.Microsecond)
	var tickGen uint64
	if name == timeout.TimeoutDueReminder {
		sm, err := s.states.StateManager(actorType, actorID)
		if err != nil {
			return err
		}
		var state timeoutdomain.TimeoutState
		err = sm.Get(ctx, timeout.KeyTimeoutDomainState, &state)
		switch {
		case err == nil:
			tickGen = state.Generation
			if state.NextFireAt != nil {
				dueAt = state.NextFireAt.UTC().Truncate(time.Microsecond)
			}
		case errors.Is(err, actorrt.ErrStateNotFound):
		default:
			return err
		}
	}

	record := store.ReminderRecord{
		ActorType: actorType,
		ActorID:   actorID,
		Name:      name,
		DueAt:     dueAt,
		TickGen:   tickGen,
		UpdatedAt: now,
	}
	key := reminderKey{actorType: actorType, actorID: actorID, name: name}
	s.mu.Lock()
	st := s.keyStateLocked(key)
	st.schedulesActive++
	s.mu.Unlock()

	err := s.reminders.UpsertReminder(ctx, record)

	s.mu.Lock()
	st.schedulesActive--
	if err == nil {
		st.seq++
		st.latest = record
	}
	st.notifyLocked()
	s.mu.Unlock()
	return err
}

func (s *PersistentReminderScheduler) Cancel(ctx context.Context, actorType, actorID, name string) error {
	return s.reminders.DeleteReminder(ctx, actorType, actorID, name)
}

func (s *PersistentReminderScheduler) PollDue(ctx context.Context, dispatch func(context.Context, store.ReminderRecord) error) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if dispatch == nil {
		return 0, errors.New("engine: reminder dispatch callback must not be nil")
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	rows, err := s.reminders.ListDueReminders(ctx, now)
	if err != nil {
		return 0, err
	}

	dispatched := 0
	var joined []error
	for _, rec := range rows {
		key := reminderKey{actorType: rec.ActorType, actorID: rec.ActorID, name: rec.Name}
		seqBefore := s.sequence(key)
		if err := s.reminders.DeleteReminder(ctx, rec.ActorType, rec.ActorID, rec.Name); err != nil {
			joined = append(joined, fmt.Errorf("engine: delete due reminder %+v: %w", rec, err))
			continue
		}
		rescheduled, err := s.persistLatestReschedule(ctx, key, seqBefore)
		if err != nil {
			joined = append(joined, fmt.Errorf("engine: reconcile reminder %+v: %w", rec, err))
			continue
		}
		if rescheduled {
			continue
		}
		dispatched++
		dispatchErr := dispatch(ctx, rec)
		if dispatchErr == nil {
			continue
		}
		joined = append(joined, dispatchErr)
		if err := s.restoreFailed(ctx, key, seqBefore, rec); err != nil {
			joined = append(joined, fmt.Errorf("engine: restore failed reminder %+v: %w", rec, err))
		}
	}
	return dispatched, errors.Join(joined...)
}

func (s *PersistentReminderScheduler) restoreFailed(ctx context.Context, key reminderKey, seqBefore uint64, rec store.ReminderRecord) error {
	s.mu.Lock()
	st := s.keyStateLocked(key)
	if st.seq != seqBefore {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	if err := s.reminders.UpsertReminder(ctx, rec); err != nil {
		return err
	}
	_, err := s.persistLatestReschedule(ctx, key, seqBefore)
	return err
}

func (s *PersistentReminderScheduler) persistLatestReschedule(ctx context.Context, key reminderKey, persistedSeq uint64) (bool, error) {
	reconciled := false
	for {
		seq, latest, ok, err := s.waitForReschedule(ctx, key, persistedSeq)
		if err != nil {
			return reconciled, err
		}
		if !ok {
			return reconciled, nil
		}
		reconciled = true
		persistedSeq = seq
		if err := s.reminders.UpsertReminder(ctx, latest); err != nil {
			return reconciled, err
		}
	}
}

func (s *PersistentReminderScheduler) waitForReschedule(ctx context.Context, key reminderKey, persistedSeq uint64) (uint64, store.ReminderRecord, bool, error) {
	for {
		s.mu.Lock()
		st := s.keyStateLocked(key)
		if st.schedulesActive == 0 {
			if st.seq == persistedSeq {
				s.mu.Unlock()
				return 0, store.ReminderRecord{}, false, nil
			}
			seq, latest := st.seq, st.latest
			s.mu.Unlock()
			return seq, latest, true, nil
		}
		changed := st.changed
		s.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return 0, store.ReminderRecord{}, false, ctx.Err()
		}
	}
}

func (s *PersistentReminderScheduler) keyStateLocked(key reminderKey) *reminderKeyState {
	st := s.keys[key]
	if st == nil {
		st = newReminderKeyState()
		s.keys[key] = st
	}
	return st
}

func (s *PersistentReminderScheduler) sequence(key reminderKey) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keyStateLocked(key).seq
}
