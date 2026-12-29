package domain_test

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
)

func TestTimeoutDomain_SingleShot(t *testing.T) {
	t.Parallel()
	start := timeoutStart()
	cfg := domain.TimeoutConfig{After: 2 * time.Hour}
	deadline := start.Add(2 * time.Hour)
	armed := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 1, After: cfg.After, ArmedAt: &start, NextFireAt: &deadline}
	expired := armed
	expired.FireCount = 1
	expired.Phase = domain.PhaseExpired
	expired.NextFireAt = nil
	idle := domain.TimeoutState{Phase: domain.PhaseIdle, Generation: 2, After: cfg.After}

	checkTimeoutSequence(t, domain.TimeoutState{}, []timeoutStep{
		{"arm in UTC", condition(true, cfg, start.In(time.FixedZone("offset", 7200))), armed, schedule(1, deadline)},
		{"early at 1h59m", tick(1, start.Add(119*time.Minute)), armed, noEffect()},
		{"at the deadline", tick(1, deadline), expired, expiry(1, 1, 2*time.Hour, nil)},
		{"duplicate at 2h05m", tick(1, deadline.Add(5*time.Minute)), expired, noEffect()},
		{"still true after expiry", condition(true, domain.TimeoutConfig{After: time.Hour, RepeatEvery: time.Minute}, deadline), expired, noEffect()},
		{"disarm consumed timer", condition(false, cfg, deadline), idle, noEffect()},
	})
}

func TestTimeoutDomain_Periodic(t *testing.T) {
	t.Parallel()
	start := timeoutStart()
	cfg := domain.TimeoutConfig{After: 24 * time.Hour, RepeatEvery: 12 * time.Hour}
	first, second, third := start.Add(24*time.Hour), start.Add(36*time.Hour), start.Add(48*time.Hour)
	armed := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 1, After: cfg.After, RepeatEvery: cfg.RepeatEvery, ArmedAt: &start, NextFireAt: &first}
	expired := armed
	expired.Phase = domain.PhaseExpired
	expired.FireCount = 1
	expired.NextFireAt = &second
	repeated := expired
	repeated.FireCount = 2
	repeated.NextFireAt = &third
	idle := domain.TimeoutState{Phase: domain.PhaseIdle, Generation: 2, After: cfg.After, RepeatEvery: cfg.RepeatEvery}

	checkTimeoutSequence(t, domain.TimeoutState{}, []timeoutStep{
		{"arm", condition(true, cfg, start), armed, schedule(1, first)},
		{"first expiry", tick(1, first), expired, expiry(1, 1, 24*time.Hour, &second)},
		{"duplicate first tick", tick(1, first), expired, noEffect()},
		{"second expiry", tick(1, second), repeated, expiry(1, 2, 36*time.Hour, &third)},
		{"cancel pending repeat", condition(false, cfg, second), idle, cancel(1)},
		{"queued repeat after cancel", tick(1, third), idle, noEffect()},
	})
}

func TestTimeoutDomain_Adversarial(t *testing.T) {
	// Probe 1: Oscillation and Revocation interleave condition, tick, and revoke.
	// Probe 2: Oscillation sends an old generation even after the new deadline.
	// Probe 3: Revocation uses fixed epoch/effect oracles; JSONReplay checks state after reload.
	// Probe 4: InvalidInputs and CorruptTicks check rollback; PointerIsolation checks aliases.
	// Probe 5: JSONReplay feeds serialized state through the public reducer.
	t.Parallel()
	t.Run("Oscillation", testTimeoutOscillation)
	t.Run("Revocation", testTimeoutRevocation)
	t.Run("TickGuards", testTimeoutTickGuards)
	t.Run("InvalidInputs", testTimeoutInvalidInputs)
	t.Run("CorruptTicks", testTimeoutCorruptTicks)
	t.Run("PointerIsolation", testTimeoutPointerIsolation)
	t.Run("JSONReplay", testTimeoutJSONReplay)
}

func testTimeoutOscillation(t *testing.T) {
	t.Parallel()
	start := timeoutStart()
	cfg := domain.TimeoutConfig{After: 2 * time.Hour}
	oldDeadline := start.Add(2 * time.Hour)
	rearm := start.Add(90 * time.Minute)
	newDeadline := start.Add(210 * time.Minute)
	armed := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 1, After: cfg.After, ArmedAt: &start, NextFireAt: &oldDeadline}
	idle := domain.TimeoutState{Phase: domain.PhaseIdle, Generation: 2, After: cfg.After}
	rearmed := armed
	rearmed.Generation = 3
	rearmed.ArmedAt = &rearm
	rearmed.NextFireAt = &newDeadline
	expired := rearmed
	expired.Phase = domain.PhaseExpired
	expired.FireCount = 1
	expired.NextFireAt = nil

	checkTimeoutSequence(t, domain.TimeoutState{}, []timeoutStep{
		{"arm", condition(true, cfg, start), armed, schedule(1, oldDeadline)},
		{"true with changed config", condition(true, domain.TimeoutConfig{After: time.Hour, RepeatEvery: time.Minute}, start.Add(time.Minute)), armed, noEffect()},
		{"disarm at 1h", condition(false, cfg, start.Add(time.Hour)), idle, cancel(1)},
		{"rearm at 1h30m", condition(true, cfg, rearm), rearmed, schedule(3, newDeadline)},
		{"old tick at 2h", tick(1, oldDeadline), rearmed, noEffect()},
		{"old tick at new deadline", tick(1, newDeadline), rearmed, noEffect()},
		{"current tick at 3h30m", tick(3, newDeadline), expired, expiry(3, 1, 2*time.Hour, nil)},
	})
}

func testTimeoutRevocation(t *testing.T) {
	t.Parallel()
	start := timeoutStart()
	cfg := domain.TimeoutConfig{After: 2 * time.Hour, RepeatEvery: time.Hour}
	deadline := start.Add(2 * time.Hour)
	initial := domain.TimeoutState{AuthzEpoch: 3}
	armed := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 1, After: cfg.After, RepeatEvery: cfg.RepeatEvery, ArmedAt: &start, NextFireAt: &deadline, AuthzEpoch: 3}
	revoked := domain.TimeoutState{Phase: domain.PhaseRevoked, Generation: 2, After: cfg.After, RepeatEvery: cfg.RepeatEvery, AuthzEpoch: 3}
	advanced := revoked
	advanced.AuthzEpoch = 5

	checkTimeoutSequence(t, initial, []timeoutStep{
		{"arm", condition(true, cfg, start), armed, schedule(1, deadline)},
		{"revoke with equal epoch", revoke(3), revoked, cancel(1)},
		{"late callback", tick(1, deadline), revoked, noEffect()},
		{"true after revoke", condition(true, cfg, deadline), revoked, noEffect()},
		{"same epoch again", revoke(3), revoked, noEffect()},
		{"advance epoch", revoke(5), advanced, noEffect()},
	})
}

func testTimeoutTickGuards(t *testing.T) {
	t.Parallel()
	now := timeoutStart()
	due := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 7, After: time.Hour, ArmedAt: instant(now.Add(-time.Hour)), NextFireAt: &now}
	idle := due
	idle.Phase = domain.PhaseIdle
	revoked := due
	revoked.Phase = domain.PhaseRevoked
	spent := due
	spent.Phase = domain.PhaseExpired
	spent.FireCount = 1
	unqueued := due
	unqueued.NextFireAt = nil
	tests := []struct {
		name  string
		input domain.TimeoutState
		run   timeoutReducer
		want  domain.TimeoutState
	}{
		{"zero tick normalizes", domain.TimeoutState{}, tick(0, now), domain.TimeoutState{Phase: domain.PhaseIdle}},
		{"zero false normalizes", domain.TimeoutState{}, condition(false, domain.TimeoutConfig{After: time.Hour}, now), domain.TimeoutState{Phase: domain.PhaseIdle}},
		{"idle even with due timestamp", idle, tick(7, now), idle},
		{"revoked even with matching generation", revoked, tick(7, now), revoked},
		{"future generation", due, tick(8, now), due},
		{"no pending tick", unqueued, tick(7, now), unqueued},
		{"single shot even with pending timestamp", spent, tick(7, now), spent},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkTimeoutSequence(t, tc.input, []timeoutStep{{tc.name, tc.run, tc.want, noEffect()}})
		})
	}
}

func testTimeoutInvalidInputs(t *testing.T) {
	t.Parallel()
	now := timeoutStart()
	cfg := domain.TimeoutConfig{After: time.Hour}
	armed := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 7, After: cfg.After, ArmedAt: instant(now.Add(-time.Hour)), NextFireAt: &now, AuthzEpoch: 4}
	bogus := armed
	bogus.Phase = domain.TimeoutPhase("BOGUS")
	revoked := domain.TimeoutState{Phase: domain.PhaseRevoked, Generation: 8, AuthzEpoch: 4}

	checkTimeoutRejections(t, []timeoutRejection{
		{"unknown condition phase", bogus, condition(true, cfg, now)},
		{"unknown tick phase", bogus, tick(7, now)},
		{"unknown revoke phase", bogus, revoke(5)},
		{"zero after", armed, condition(true, domain.TimeoutConfig{}, now)},
		{"negative after", armed, condition(true, domain.TimeoutConfig{After: -time.Hour}, now)},
		{"negative repeat", armed, condition(false, domain.TimeoutConfig{After: time.Hour, RepeatEvery: -time.Minute}, now)},
		{"zero condition clock", armed, condition(true, cfg, time.Time{})},
		{"zero tick clock", armed, tick(7, time.Time{})},
		{"zero epoch", armed, revoke(0)},
		{"armed epoch rollback", armed, revoke(3)},
		{"revoked epoch rollback", revoked, revoke(3)},
	})
}

func testTimeoutCorruptTicks(t *testing.T) {
	t.Parallel()
	now := timeoutStart()
	due := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 7, After: time.Hour, ArmedAt: instant(now.Add(-time.Hour)), NextFireAt: &now}
	noArmedAt := due
	noArmedAt.ArmedAt = nil
	negativeRepeat := due
	negativeRepeat.RepeatEvery = -time.Hour
	inverted := due
	inverted.NextFireAt = instant(now.Add(-2 * time.Hour))
	reversedClock := inverted
	reversedClock.ArmedAt = instant(now.Add(time.Hour))

	checkTimeoutRejections(t, []timeoutRejection{
		{"missing armed_at", noArmedAt, tick(7, now)},
		{"negative repeat_every", negativeRepeat, tick(7, now)},
		{"deadline before arming", inverted, tick(7, now)},
		{"logical now before arming", reversedClock, tick(7, now)},
	})
}

func TestTimeoutDomain_Clone(t *testing.T) {
	t.Parallel()
	start, deadline := timeoutStart(), timeoutStart().Add(time.Hour)
	original := domain.TimeoutState{Phase: domain.PhaseArmed, ArmedAt: &start, NextFireAt: &deadline}
	cloned := original.Clone()
	assertState(t, "cloned values", cloned, original)
	*cloned.ArmedAt = start.Add(time.Minute)
	*cloned.NextFireAt = deadline.Add(time.Minute)
	if *original.ArmedAt != timeoutStart() || *original.NextFireAt != timeoutStart().Add(time.Hour) {
		t.Fatal("mutating cloned timestamps also changed the original")
	}
	assertState(t, "clone preserves nil timestamps", (domain.TimeoutState{}).Clone(), domain.TimeoutState{})
}

func TestTimeoutDomain_RejectedStateIsolation(t *testing.T) {
	t.Parallel()
	start := timeoutStart()
	deadline := start.Add(2 * time.Hour)
	cfg := domain.TimeoutConfig{After: 2 * time.Hour}
	armed, armEffect, err := domain.OnCondition(domain.TimeoutState{AuthzEpoch: 4}, true, cfg, start)
	if err != nil {
		t.Fatalf("arm: %v", err)
	}
	assertEffect(t, "arm", armEffect, schedule(1, deadline))

	conditionInput := copyTimeoutFixture(armed)
	corruptInput := copyTimeoutFixture(armed)
	corruptInput.ArmedAt = nil
	revokeInput := copyTimeoutFixture(armed)
	tests := []struct {
		name       string
		input      domain.TimeoutState
		run        timeoutReducer
		hasArmedAt bool
	}{
		{"rejected condition config", conditionInput, condition(true, domain.TimeoutConfig{}, start.Add(time.Minute)), true},
		{"rejected corrupt due tick", corruptInput, tick(1, deadline), false},
		{"rejected stale epoch revoke", revokeInput, revoke(3), true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := copyTimeoutFixture(tc.input)
			snapshot, effect, err := tc.run(tc.input)
			if err == nil {
				t.Fatal("expected rejected transition")
			}
			assertEffect(t, "rejection effect", effect, noEffect())
			assertState(t, "rejected state", snapshot, before)
			assertState(t, "input after rejection", tc.input, before)

			if snapshot.ArmedAt != nil {
				*snapshot.ArmedAt = start.Add(time.Hour)
			}
			if snapshot.NextFireAt != nil {
				*snapshot.NextFireAt = start.Add(time.Minute)
			}

			assertState(t, "input after mutating rejected snapshot", tc.input, before)
			if tc.hasArmedAt {
				if tc.input.ArmedAt == nil || !tc.input.ArmedAt.Equal(start) {
					t.Fatalf("armed_at = %v, want %v", tc.input.ArmedAt, start)
				}
			} else if tc.input.ArmedAt != nil {
				t.Fatalf("armed_at = %v, want nil", tc.input.ArmedAt)
			}
			if tc.input.NextFireAt == nil || !tc.input.NextFireAt.Equal(deadline) {
				t.Fatalf("next_fire_at = %v, want %v", tc.input.NextFireAt, deadline)
			}
		})
	}
}

func testTimeoutPointerIsolation(t *testing.T) {
	t.Parallel()
	start := timeoutStart()
	deadline := start.Add(time.Hour)
	cfg := domain.TimeoutConfig{After: time.Hour, RepeatEvery: 2 * time.Hour}
	original := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 1, After: cfg.After, RepeatEvery: cfg.RepeatEvery, ArmedAt: &start, NextFireAt: &deadline}
	before := copyTimeoutFixture(original)
	scheduled, scheduleEffect, scheduleErr := domain.OnCondition(domain.TimeoutState{}, true, cfg, start)
	unchanged, _, noOpErr := domain.OnTick(original, 1, start)
	// A late callback must schedule from its logical time, not the missed deadline.
	late := deadline.Add(time.Minute)
	repeated, expiryEffect, tickErr := domain.OnTick(original, 1, late)
	assertState(t, "input after reducer calls", original, before)

	if scheduleErr != nil || noOpErr != nil || tickErr != nil {
		t.Fatalf("schedule, early tick, late tick errors = %v, %v, %v", scheduleErr, noOpErr, tickErr)
	}
	assertEffect(t, "schedule", scheduleEffect, schedule(1, deadline))
	newDeadline := late.Add(2 * time.Hour)
	assertEffect(t, "late repeat", expiryEffect, expiry(1, 1, 61*time.Minute, &newDeadline))
	*scheduleEffect.FireAt = time.Time{}
	*expiryEffect.FireAt = time.Time{}
	if scheduled.NextFireAt == nil || *scheduled.NextFireAt != deadline || repeated.NextFireAt == nil || *repeated.NextFireAt != newDeadline {
		t.Fatal("mutating effect timestamps changed a state deadline")
	}
	assertState(t, "early tick", unchanged, before)
	*unchanged.ArmedAt = time.Time{}
	*unchanged.NextFireAt = time.Time{}
	assertState(t, "input after mutating no-op result", original, before)
	if repeated.ArmedAt == nil || *repeated.ArmedAt != start {
		t.Fatalf("repeated armed_at = %v, want %v", repeated.ArmedAt, start)
	}
	*repeated.ArmedAt = time.Time{}
	*repeated.NextFireAt = time.Time{}
	assertState(t, "input after mutating expiry result", original, before)
}

func testTimeoutJSONReplay(t *testing.T) {
	t.Parallel()
	start := timeoutStart()
	deadline := start.Add(time.Hour)
	const saved = `{"phase":"ARMED","generation":3,"after":3600000000000,"repeat_every":0,"armed_at":"2026-01-02T00:00:00Z","next_fire_at":"2026-01-02T01:00:00Z","fire_count":0,"authz_epoch":8}`
	var restored domain.TimeoutState
	if err := json.Unmarshal([]byte(saved), &restored); err != nil {
		t.Fatal(err)
	}
	want := domain.TimeoutState{Phase: domain.PhaseArmed, Generation: 3, After: time.Hour, ArmedAt: &start, NextFireAt: &deadline, AuthzEpoch: 8}
	assertState(t, "decoded checkpoint", restored, want)
	encoded, err := json.Marshal(restored)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(jsonFields(t, encoded), jsonFields(t, []byte(saved))) {
		t.Fatalf("encoded checkpoint = %s, want %s", encoded, saved)
	}
	expired := want
	expired.Phase = domain.PhaseExpired
	expired.NextFireAt = nil
	expired.FireCount = 1
	checkTimeoutSequence(t, restored, []timeoutStep{
		{"restored stale tick", tick(1, deadline), want, noEffect()},
		{"restored current tick", tick(3, deadline), expired, expiry(3, 1, time.Hour, nil)},
	})
}

func jsonFields(t *testing.T, body []byte) map[string]json.RawMessage {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

type timeoutReducer func(domain.TimeoutState) (domain.TimeoutState, domain.TimeoutEffect, error)

type timeoutStep struct {
	name   string
	run    timeoutReducer
	state  domain.TimeoutState
	effect domain.TimeoutEffect
}

type timeoutResult struct {
	state  domain.TimeoutState
	effect domain.TimeoutEffect
	err    error
}

func checkTimeoutSequence(t *testing.T, cur domain.TimeoutState, steps []timeoutStep) {
	t.Helper()
	results := make([]timeoutResult, 0, len(steps))
	for _, step := range steps {
		before := copyTimeoutFixture(cur)
		next, effect, err := step.run(cur)
		assertState(t, step.name+" input after reducer", cur, before)
		results = append(results, timeoutResult{next, effect, err})
		cur = next
	}

	for i, step := range steps {
		got := results[i]
		if got.err != nil {
			t.Fatalf("%s: unexpected error: %v", step.name, got.err)
		}
		assertState(t, step.name, got.state, step.state)
		assertEffect(t, step.name, got.effect, step.effect)
	}
}

type timeoutRejection struct {
	name  string
	input domain.TimeoutState
	run   timeoutReducer
}

func checkTimeoutRejections(t *testing.T, tests []timeoutRejection) {
	t.Helper()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			before := copyTimeoutFixture(tc.input)
			_, _, err := tc.run(tc.input)
			assertState(t, "invalid input after reducer", tc.input, before)

			if err == nil {
				t.Fatal("expected invalid input to be rejected")
			}
		})
	}
}

func condition(value bool, cfg domain.TimeoutConfig, now time.Time) timeoutReducer {
	return func(cur domain.TimeoutState) (domain.TimeoutState, domain.TimeoutEffect, error) {
		return domain.OnCondition(cur, value, cfg, now)
	}
}

func tick(gen uint64, now time.Time) timeoutReducer {
	return func(cur domain.TimeoutState) (domain.TimeoutState, domain.TimeoutEffect, error) {
		return domain.OnTick(cur, gen, now)
	}
}

func revoke(epoch uint64) timeoutReducer {
	return func(cur domain.TimeoutState) (domain.TimeoutState, domain.TimeoutEffect, error) {
		return domain.OnRevoke(cur, epoch)
	}
}

func schedule(gen uint64, when time.Time) domain.TimeoutEffect {
	return domain.TimeoutEffect{Kind: domain.EffectSchedule, Generation: gen, FireAt: &when}
}

func cancel(gen uint64) domain.TimeoutEffect {
	return domain.TimeoutEffect{Kind: domain.EffectCancel, Generation: gen}
}

func expiry(gen, count uint64, elapsed time.Duration, next *time.Time) domain.TimeoutEffect {
	return domain.TimeoutEffect{Kind: domain.EffectExpire, Generation: gen, FireCount: count, Elapsed: elapsed, FireAt: next}
}

func noEffect() domain.TimeoutEffect { return domain.TimeoutEffect{Kind: domain.EffectNone} }

func timeoutStart() time.Time { return time.Date(2026, time.January, 2, 0, 0, 0, 0, time.UTC) }

func instant(at time.Time) *time.Time { return &at }

func copyTimeoutFixture(s domain.TimeoutState) domain.TimeoutState {
	// Do not use the production Clone method as the input mutation oracle.
	if s.ArmedAt != nil {
		s.ArmedAt = instant(*s.ArmedAt)
	}
	if s.NextFireAt != nil {
		s.NextFireAt = instant(*s.NextFireAt)
	}
	return s
}

func assertState(t *testing.T, label string, got, want domain.TimeoutState) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: state = %+v, want %+v", label, got, want)
	}
}

func assertEffect(t *testing.T, label string, got, want domain.TimeoutEffect) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: effect = %+v, want %+v", label, got, want)
	}
}
