package domain

import (
	"errors"
	"fmt"
	"time"
)

// TimeoutPhase is the lifecycle phase of a timeout guard.
type TimeoutPhase string

const (
	PhaseIdle    TimeoutPhase = "IDLE"
	PhaseArmed   TimeoutPhase = "ARMED"
	PhaseExpired TimeoutPhase = "EXPIRED"
	PhaseRevoked TimeoutPhase = "REVOKED"
)

// TimeoutConfig supplies the durations latched on arming.
type TimeoutConfig struct {
	After       time.Duration `json:"after"`
	RepeatEvery time.Duration `json:"repeat_every"`
}

// TimeoutState is the state carried from one reducer call to the next.
type TimeoutState struct {
	Phase       TimeoutPhase  `json:"phase"`
	Generation  uint64        `json:"generation"`
	After       time.Duration `json:"after"`
	RepeatEvery time.Duration `json:"repeat_every"`
	ArmedAt     *time.Time    `json:"armed_at,omitempty"`
	NextFireAt  *time.Time    `json:"next_fire_at,omitempty"`
	FireCount   uint64        `json:"fire_count"`
	AuthzEpoch  uint64        `json:"authz_epoch"`
}

// Clone copies the state without sharing its timestamp pointers.
func (s TimeoutState) Clone() TimeoutState {
	if s.ArmedAt != nil {
		armed := *s.ArmedAt
		s.ArmedAt = &armed
	}
	if s.NextFireAt != nil {
		fire := *s.NextFireAt
		s.NextFireAt = &fire
	}
	return s
}

// EffectKind describes the timer operation requested by a transition.
type EffectKind string

const (
	EffectNone     EffectKind = "NONE"
	EffectSchedule EffectKind = "SCHEDULE"
	EffectCancel   EffectKind = "CANCEL"
	EffectExpire   EffectKind = "EXPIRE"
)

// TimeoutEffect is returned to the caller for handling a timer operation.
type TimeoutEffect struct {
	Kind       EffectKind    `json:"kind"`
	Generation uint64        `json:"generation"`
	FireCount  uint64        `json:"fire_count"`
	Elapsed    time.Duration `json:"elapsed"`
	FireAt     *time.Time    `json:"fire_at,omitempty"`
}

// OnCondition handles a change or repeat observation of the guarded condition.
func OnCondition(cur TimeoutState, whileTrue bool, cfg TimeoutConfig, logicalNow time.Time) (TimeoutState, TimeoutEffect, error) {
	phase, err := normalizePhase(cur.Phase)
	if err != nil {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, err
	}
	if cfg.After <= 0 {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, errors.New("timeout: after must be positive")
	}
	if cfg.RepeatEvery < 0 {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, errors.New("timeout: repeat_every must be non-negative")
	}
	if logicalNow.IsZero() {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, errors.New("timeout: logical clock must not be zero")
	}

	next := cur.Clone()
	next.Phase = phase
	if phase == PhaseRevoked {
		return next, TimeoutEffect{Kind: EffectNone}, nil
	}

	if whileTrue {
		if phase == PhaseArmed || phase == PhaseExpired {
			return next, TimeoutEffect{Kind: EffectNone}, nil
		}
		now := logicalNow.UTC()
		fire := now.Add(cfg.After)
		next.Generation++
		next.Phase = PhaseArmed
		next.After = cfg.After
		next.RepeatEvery = cfg.RepeatEvery
		next.ArmedAt = &now
		next.NextFireAt = &fire
		next.FireCount = 0
		return next, TimeoutEffect{
			Kind:       EffectSchedule,
			Generation: next.Generation,
			FireAt:     copyTimePtr(fire),
		}, nil
	}

	if phase == PhaseIdle {
		return next, TimeoutEffect{Kind: EffectNone}, nil
	}
	hadPending := cur.NextFireAt != nil
	prevGen := cur.Generation
	next.Generation++
	next.Phase = PhaseIdle
	next.ArmedAt = nil
	next.NextFireAt = nil
	next.FireCount = 0
	if hadPending {
		return next, TimeoutEffect{Kind: EffectCancel, Generation: prevGen}, nil
	}
	return next, TimeoutEffect{Kind: EffectNone}, nil
}

// OnTick handles a timer callback carrying its original generation.
func OnTick(cur TimeoutState, tickGen uint64, logicalNow time.Time) (TimeoutState, TimeoutEffect, error) {
	phase, err := normalizePhase(cur.Phase)
	if err != nil {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, err
	}
	if logicalNow.IsZero() {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, errors.New("timeout: logical clock must not be zero")
	}

	next := cur.Clone()
	next.Phase = phase
	now := logicalNow.UTC()
	if phase == PhaseIdle || phase == PhaseRevoked || tickGen != cur.Generation ||
		cur.NextFireAt == nil || now.Before(*cur.NextFireAt) {
		return next, TimeoutEffect{Kind: EffectNone}, nil
	}
	if phase == PhaseExpired && cur.RepeatEvery == 0 {
		return next, TimeoutEffect{Kind: EffectNone}, nil
	}
	if cur.ArmedAt == nil || cur.RepeatEvery < 0 || cur.NextFireAt.Before(*cur.ArmedAt) || now.Before(*cur.ArmedAt) {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, errors.New("timeout: corrupt armed state")
	}

	next.Phase = PhaseExpired
	next.FireCount++
	elapsed := now.Sub(*cur.ArmedAt)
	if cur.RepeatEvery > 0 {
		nextFire := now.Add(cur.RepeatEvery)
		next.NextFireAt = &nextFire
		return next, TimeoutEffect{
			Kind:       EffectExpire,
			Generation: cur.Generation,
			FireCount:  next.FireCount,
			Elapsed:    elapsed,
			FireAt:     copyTimePtr(nextFire),
		}, nil
	}
	next.NextFireAt = nil
	return next, TimeoutEffect{
		Kind:       EffectExpire,
		Generation: cur.Generation,
		FireCount:  next.FireCount,
		Elapsed:    elapsed,
	}, nil
}

// OnRevoke handles revocation of the rule that owns the timeout.
func OnRevoke(cur TimeoutState, newAuthzEpoch uint64) (TimeoutState, TimeoutEffect, error) {
	phase, err := normalizePhase(cur.Phase)
	if err != nil {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, err
	}
	if newAuthzEpoch == 0 {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, errors.New("timeout: authz epoch must be positive")
	}
	if cur.AuthzEpoch > 0 && newAuthzEpoch < cur.AuthzEpoch {
		return cur.Clone(), TimeoutEffect{Kind: EffectNone}, fmt.Errorf("timeout: authz epoch rollback from %d to %d", cur.AuthzEpoch, newAuthzEpoch)
	}

	next := cur.Clone()
	next.Phase = phase
	if phase == PhaseRevoked {
		if newAuthzEpoch > cur.AuthzEpoch {
			next.AuthzEpoch = newAuthzEpoch
		}
		return next, TimeoutEffect{Kind: EffectNone}, nil
	}

	hadPending := cur.NextFireAt != nil
	prevGen := cur.Generation
	next.Phase = PhaseRevoked
	next.Generation++
	next.ArmedAt = nil
	next.NextFireAt = nil
	next.AuthzEpoch = newAuthzEpoch
	if hadPending {
		return next, TimeoutEffect{Kind: EffectCancel, Generation: prevGen}, nil
	}
	return next, TimeoutEffect{Kind: EffectNone}, nil
}

func normalizePhase(phase TimeoutPhase) (TimeoutPhase, error) {
	switch phase {
	case "", PhaseIdle:
		return PhaseIdle, nil
	case PhaseArmed, PhaseExpired, PhaseRevoked:
		return phase, nil
	default:
		return "", fmt.Errorf("timeout: unknown phase %q", phase)
	}
}

func copyTimePtr(t time.Time) *time.Time {
	return &t
}
