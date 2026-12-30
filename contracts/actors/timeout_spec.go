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
	// RearmSuperseded records that a repeat tick was admitted after RearmRepeat
	// cleared this marker and before its reminder cut completed; the post-cut
	// stage only clears PendingReschedule when no newer intent superseded it.
	RearmSuperseded bool
	LastTickFired   bool
	// PendingExpiries bounds unacknowledged expiry notifications to a two-item
	// burst followed by a drain phase.
	//tla:bound 2
	PendingExpiries uint8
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

//nerv:actor Timeout
//nerv:actor_type timeout
type Timeout struct {
	actorspec.Ctx
	dom  TimeoutDomain
	ctrl TimeoutControl
}

//nerv:rpc
func (s *Timeout) Arm(req TimeoutArmReq) (TimeoutResp, error) {
	s.Require(s.ctrl.Phase == TimeoutIdle)
	switch actorspec.EvalResp(s.dom.EvalArm(req)) { //nolint:gocritic // singleCaseSwitch: EvalResp switch preserves the required outcome mapping.
	case OutcomeArmed:
		s.ctrl.Phase = TimeoutArmed
		s.ctrl.TimerArmed = true
		s.ctrl.PendingReschedule = false
		s.ctrl.RearmSuperseded = false
		s.ctrl.LastTickFired = false
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingExpiries = 0
		}
	}
	s.ScheduleReminder(TimeoutDueReminder, req.After)
	return actorspec.DomainResp[TimeoutResp](), nil
}

//nerv:rpc
func (s *Timeout) Disarm(req TimeoutDisarmReq) (TimeoutResp, error) {
	s.Require(s.ctrl.Phase == TimeoutArmed || s.ctrl.Phase == TimeoutExpired)
	switch actorspec.EvalResp(s.dom.EvalDisarm(req)) { //nolint:gocritic // singleCaseSwitch: EvalResp switch preserves the required outcome mapping.
	case OutcomeDisarmed:
		s.ctrl.Phase = TimeoutIdle
		s.ctrl.TimerArmed = false
		s.ctrl.PendingReschedule = false
		s.ctrl.RearmSuperseded = false
		s.ctrl.LastTickFired = false
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingExpiries = 0
		}
	}
	s.CancelReminder(TimeoutDueReminder)
	return actorspec.DomainResp[TimeoutResp](), nil
}

//nerv:rpc
func (s *Timeout) OnTick(req TimeoutTickReq) (TimeoutResp, error) {
	switch actorspec.EvalResp(s.dom.EvalTick(req)) {
	case OutcomeExpiredOneShot:
		s.BranchRequire((s.ctrl.Phase == TimeoutArmed || s.ctrl.Phase == TimeoutExpired) && s.ctrl.TimerArmed && (actorspec.OutboxEmpty() || s.ctrl.PendingExpiries < 2))
		s.ctrl.Phase = TimeoutExpired
		s.ctrl.TimerArmed = false
		s.ctrl.PendingReschedule = false
		s.ctrl.RearmSuperseded = false
		s.ctrl.LastTickFired = true
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingExpiries = 1
		} else {
			s.ctrl.PendingExpiries = s.ctrl.PendingExpiries + 1
		}
		s.Emit("timeout_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)
	case OutcomeExpiredRepeat:
		s.BranchRequire((s.ctrl.Phase == TimeoutArmed || s.ctrl.Phase == TimeoutExpired) && s.ctrl.TimerArmed && (actorspec.OutboxEmpty() || s.ctrl.PendingExpiries < 2))
		s.ctrl.Phase = TimeoutExpired
		s.ctrl.TimerArmed = true
		s.ctrl.PendingReschedule = true
		s.ctrl.RearmSuperseded = true
		s.ctrl.LastTickFired = true
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingExpiries = 1
		} else {
			s.ctrl.PendingExpiries = s.ctrl.PendingExpiries + 1
		}
		s.Emit("timeout_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)
	case OutcomeGhostIgnored:
		s.ctrl.LastTickFired = false
	}
	s.WakeSelf("RearmRepeat", "repeat")
	return actorspec.DomainResp[TimeoutResp](), nil
}

//nerv:trigger=wake
func (s *Timeout) RearmRepeat() error {
	s.Require(s.ctrl.Phase == TimeoutExpired && s.ctrl.PendingReschedule)
	s.ctrl.RearmSuperseded = false
	s.ctrl.TimerArmed = true
	s.ScheduleReminder(TimeoutDueReminder, DefaultRepeatReminderTTL)
	if s.ctrl.Phase == TimeoutExpired && s.ctrl.PendingReschedule && !s.ctrl.RearmSuperseded {
		s.ctrl.PendingReschedule = false
	}
	return nil
}

//nerv:rpc
func (s *Timeout) Revoke(req TimeoutRevokeReq) (TimeoutResp, error) {
	s.Require(s.ctrl.Phase != TimeoutRevoked)
	switch actorspec.EvalResp(s.dom.EvalRevoke(req)) { //nolint:gocritic // singleCaseSwitch: EvalResp switch preserves the required outcome mapping.
	case OutcomeRevoked:
		s.ctrl.Phase = TimeoutRevoked
		s.ctrl.TimerArmed = false
		s.ctrl.PendingReschedule = false
		s.ctrl.RearmSuperseded = false
		s.ctrl.LastTickFired = false
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingExpiries = 0
		}
	}
	s.CancelReminder(TimeoutDueReminder)
	return actorspec.DomainResp[TimeoutResp](), nil
}

//tla:invariant
func (s *Timeout) Inv_NoGhostExpireWhenIdleOrRevoked() bool {
	return actorspec.Implies(s.ctrl.Phase == TimeoutIdle || s.ctrl.Phase == TimeoutRevoked, !s.ctrl.LastTickFired && !s.ctrl.TimerArmed && !s.ctrl.PendingReschedule)
}

//tla:liveness
func (s *Timeout) Live_OutboxDrains() bool {
	return actorspec.OutboxEmpty()
}
