// Package timeout exposes the generated TimeoutActor and its thin domain adapter.
package timeout

import (
	"context"
	"errors"
	"strings"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/timeout/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
)

const KeyTimeoutDomainState = "nerv:timeout:domain"

// Contract aliases bridge the specgen-emitted same-package names to contracts/actors.
type (
	TimeoutPhase         = actors.TimeoutPhase
	TimeoutControl       = actors.TimeoutControl
	TimeoutArmReq        = actors.TimeoutArmReq
	TimeoutDisarmReq     = actors.TimeoutDisarmReq
	TimeoutTickReq       = actors.TimeoutTickReq
	TimeoutRevokeReq     = actors.TimeoutRevokeReq
	TimeoutResp          = actors.TimeoutResp
	TimeoutArmOutcome    = actors.TimeoutArmOutcome
	TimeoutDisarmOutcome = actors.TimeoutDisarmOutcome
	TimeoutTickOutcome   = actors.TimeoutTickOutcome
	TimeoutRevokeOutcome = actors.TimeoutRevokeOutcome
	TimeoutDomain        = actors.TimeoutDomain
)

const (
	TimeoutIdle    = actors.TimeoutIdle
	TimeoutArmed   = actors.TimeoutArmed
	TimeoutExpired = actors.TimeoutExpired
	TimeoutRevoked = actors.TimeoutRevoked

	OutcomeArmed          = actors.OutcomeArmed
	OutcomeDisarmed       = actors.OutcomeDisarmed
	OutcomeExpiredOneShot = actors.OutcomeExpiredOneShot
	OutcomeExpiredRepeat  = actors.OutcomeExpiredRepeat
	OutcomeGhostIgnored   = actors.OutcomeGhostIgnored
	OutcomeRevoked        = actors.OutcomeRevoked

	TimeoutDueReminder       = actors.TimeoutDueReminder
	DefaultRepeatReminderTTL = actors.DefaultRepeatReminderTTL
)

// TimeoutDomainAdapter shares the actor's StateManager and bridges timeout/domain.
type TimeoutDomainAdapter struct {
	State actorrt.StateManager
}

var _ actors.TimeoutDomain = TimeoutDomainAdapter{}

func (TimeoutDomainAdapter) IsActorDomain() {}

func (a TimeoutDomainAdapter) EvalArm(req TimeoutArmReq) (actors.TimeoutArmOutcome, actors.TimeoutResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	next, effect, err := domain.OnCondition(cur, true, domain.TimeoutConfig{
		After:       req.After,
		RepeatEvery: req.RepeatEvery,
	}, req.LogicalNow)
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	if err := a.store(next); err != nil {
		return "", actors.TimeoutResp{}, err
	}
	return actors.OutcomeArmed, effect, nil
}

func (a TimeoutDomainAdapter) EvalDisarm(req TimeoutDisarmReq) (actors.TimeoutDisarmOutcome, actors.TimeoutResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	next, effect, err := domain.OnCondition(cur, false, domain.TimeoutConfig{
		After:       cur.After,
		RepeatEvery: cur.RepeatEvery,
	}, req.LogicalNow)
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	if err := a.store(next); err != nil {
		return "", actors.TimeoutResp{}, err
	}
	return actors.OutcomeDisarmed, effect, nil
}

func (a TimeoutDomainAdapter) EvalTick(req TimeoutTickReq) (actors.TimeoutTickOutcome, actors.TimeoutResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	next, effect, err := domain.OnTick(cur, req.TickGen, req.LogicalNow)
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	if effect.Kind == domain.EffectExpire {
		if err := a.admitExpire(req); err != nil {
			return "", actors.TimeoutResp{}, err
		}
	}
	if err := a.store(next); err != nil {
		return "", actors.TimeoutResp{}, err
	}
	if effect.Kind != domain.EffectExpire {
		return actors.OutcomeGhostIgnored, effect, nil
	}
	if next.RepeatEvery > 0 {
		return actors.OutcomeExpiredRepeat, effect, nil
	}
	return actors.OutcomeExpiredOneShot, effect, nil
}

func (a TimeoutDomainAdapter) EvalRevoke(req TimeoutRevokeReq) (actors.TimeoutRevokeOutcome, actors.TimeoutResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	next, effect, err := domain.OnRevoke(cur, req.AuthzEpoch)
	if err != nil {
		return "", actors.TimeoutResp{}, err
	}
	if err := a.store(next); err != nil {
		return "", actors.TimeoutResp{}, err
	}
	return actors.OutcomeRevoked, effect, nil
}

func (a TimeoutDomainAdapter) admitExpire(req actors.TimeoutTickReq) error {
	if strings.TrimSpace(req.DownstreamID) == "" {
		return actorrt.ErrPreconditionFailed
	}
	var env actorrt.PersistedEnvelope[actors.TimeoutControl, struct{}]
	err := a.State.Get(context.Background(), actorrt.KeyActorEnvelope, &env)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(env.Outbox) > 0 && env.Control.PendingExpiries >= 2 {
		return actorrt.ErrPreconditionFailed
	}
	return nil
}

func (a TimeoutDomainAdapter) load() (domain.TimeoutState, error) {
	var cur domain.TimeoutState
	if err := a.State.Get(context.Background(), KeyTimeoutDomainState, &cur); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return domain.TimeoutState{}, err
	}
	return cur, nil
}

func (a TimeoutDomainAdapter) store(next domain.TimeoutState) error {
	return a.State.Set(context.Background(), KeyTimeoutDomainState, next)
}
