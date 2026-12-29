package domain

import (
	"errors"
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
func OnCondition(cur TimeoutState, _ bool, _ TimeoutConfig, _ time.Time) (TimeoutState, TimeoutEffect, error) {
	return pendingReducer(cur)
}

// OnTick handles a timer callback carrying its original generation.
func OnTick(cur TimeoutState, _ uint64, _ time.Time) (TimeoutState, TimeoutEffect, error) {
	return pendingReducer(cur)
}

// OnRevoke handles revocation of the rule that owns the timeout.
func OnRevoke(cur TimeoutState, _ uint64) (TimeoutState, TimeoutEffect, error) {
	return pendingReducer(cur)
}

func pendingReducer(cur TimeoutState) (TimeoutState, TimeoutEffect, error) {
	return cur, TimeoutEffect{Kind: EffectNone}, errors.New("timeout reducer not implemented")
}
