package actors

import (
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorspec"
)

const (
	TimeoutDueReminder       = "timeout_due"
	DefaultRepeatReminderTTL = time.Second
)

type TimeoutPhase string

const (
	TimeoutIdle    TimeoutPhase = "IDLE"
	TimeoutArmed   TimeoutPhase = "ARMED"
	TimeoutExpired TimeoutPhase = "EXPIRED"
	TimeoutRevoked TimeoutPhase = "REVOKED"
)

type TimeoutControl struct {
	//tla:default TimeoutIdle
	Phase             TimeoutPhase
	TimerArmed        bool
	PendingReschedule bool
	LastTickFired     bool
}

type TimeoutArmReq struct {
	LogicalNow  time.Time     `json:"logical_now"`
	After       time.Duration `json:"after"`
	RepeatEvery time.Duration `json:"repeat_every"`
}

type TimeoutDisarmReq struct {
	LogicalNow time.Time `json:"logical_now"`
}

type TimeoutTickReq struct {
	TickGen      uint64    `json:"tick_gen"`
	LogicalNow   time.Time `json:"logical_now"`
	DownstreamID string    `json:"downstream_id"`
	OperationID  string    `json:"operation_id"`
}

type TimeoutRevokeReq struct {
	AuthzEpoch uint64 `json:"authz_epoch"`
}

type TimeoutResp = domain.TimeoutEffect

type TimeoutArmOutcome string
type TimeoutDisarmOutcome string
type TimeoutTickOutcome string
type TimeoutRevokeOutcome string

const (
	OutcomeArmed          TimeoutArmOutcome    = "ARMED"
	OutcomeDisarmed       TimeoutDisarmOutcome = "DISARMED"
	OutcomeExpiredOneShot TimeoutTickOutcome   = "EXPIRED_ONE_SHOT"
	OutcomeExpiredRepeat  TimeoutTickOutcome   = "EXPIRED_REPEAT"
	OutcomeGhostIgnored   TimeoutTickOutcome   = "GHOST_IGNORED"
	OutcomeRevoked        TimeoutRevokeOutcome = "REVOKED"
)

// TimeoutDomain defines the evaluation seam for the pending Timeout actor spec.
type TimeoutDomain interface {
	actorspec.Domain
	EvalArm(TimeoutArmReq) (TimeoutArmOutcome, TimeoutResp, error)
	EvalDisarm(TimeoutDisarmReq) (TimeoutDisarmOutcome, TimeoutResp, error)
	EvalTick(TimeoutTickReq) (TimeoutTickOutcome, TimeoutResp, error)
	EvalRevoke(TimeoutRevokeReq) (TimeoutRevokeOutcome, TimeoutResp, error)
}
