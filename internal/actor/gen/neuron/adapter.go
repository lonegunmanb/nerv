// Package neuron exposes the generated NeuronActor and its thin domain adapter.
package neuron

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/neuron/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
)

const KeyNeuronDomainState = "nerv:neuron:domain"

type (
	NeuronEvalOutcome   = actors.NeuronEvalOutcome
	NeuronRevokeOutcome = actors.NeuronRevokeOutcome
	NeuronControl       = actors.NeuronControl
	NeuronIngestReq     = actors.NeuronIngestReq
	NeuronIngestResp    = actors.NeuronIngestResp
	NeuronRevokeReq     = actors.NeuronRevokeReq
	NeuronRevokeResp    = actors.NeuronRevokeResp
	NeuronDomain        = actors.NeuronDomain
)

const (
	OutcomeNeuronFire               = actors.OutcomeNeuronFire
	OutcomeNeuronSuppressedCooldown = actors.OutcomeNeuronSuppressedCooldown
	OutcomeNeuronRevoked            = actors.OutcomeNeuronRevoked
	OutcomeNeuronNoFire             = actors.OutcomeNeuronNoFire

	OutcomeNeuronRevokeApplied = actors.OutcomeNeuronRevokeApplied
	OutcomeNeuronRevokeNoOp    = actors.OutcomeNeuronRevokeNoOp
)

// NeuronDomainAdapter shares the actor's StateManager and bridges neuron/domain.
type NeuronDomainAdapter struct {
	State  actorrt.StateManager
	Config domain.NeuronConfig
}

var _ NeuronDomain = NeuronDomainAdapter{}

func (NeuronDomainAdapter) IsActorDomain() {}

func (a NeuronDomainAdapter) EvalIngest(req NeuronIngestReq) (actors.NeuronEvalOutcome, actors.NeuronIngestResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.NeuronIngestResp{}, err
	}
	next, decision, err := domain.ApplyEvidence(cur, a.Config, req.Input, req.LogicalNow)
	if err != nil {
		return "", actors.NeuronIngestResp{}, err
	}
	outcome, err := ingestOutcome(decision.Kind)
	if err != nil {
		return "", actors.NeuronIngestResp{}, err
	}
	if outcome == actors.OutcomeNeuronFire {
		if err := validateFireRoute(req); err != nil {
			return "", actors.NeuronIngestResp{}, err
		}
		if err := a.admitFire(); err != nil {
			return "", actors.NeuronIngestResp{}, err
		}
	}
	if err := a.State.Set(context.Background(), KeyNeuronDomainState, next); err != nil {
		return "", actors.NeuronIngestResp{}, err
	}
	return outcome, decision, nil
}

func ingestOutcome(kind domain.NeuronDecisionKind) (actors.NeuronEvalOutcome, error) {
	switch kind {
	case domain.NeuronDecisionFire:
		return actors.OutcomeNeuronFire, nil
	case domain.NeuronDecisionSuppressedCooldown:
		return actors.OutcomeNeuronSuppressedCooldown, nil
	case domain.NeuronDecisionRevoked:
		return actors.OutcomeNeuronRevoked, nil
	case domain.NeuronDecisionNone:
		return actors.OutcomeNeuronNoFire, nil
	default:
		return "", fmt.Errorf("neuron: unknown decision kind %q", kind)
	}
}

func validateFireRoute(req NeuronIngestReq) error {
	if strings.TrimSpace(req.DownstreamID) == "" {
		return errors.New("neuron: downstream_id must not be blank")
	}
	candidate := protocol.OutboxEnvelope{
		Seq:             1,
		Boundary:        protocol.BoundaryNeuronToReflex,
		SourceActorType: "neuron",
		SourceActorID:   "neuron",
		TargetActorType: "reflex",
		TargetActorID:   req.DownstreamID,
		TargetMethod:    "EvaluateAndDispatch",
		OperationID:     req.OperationID,
		AuthzEpoch:      1,
	}
	return candidate.Validate()
}

func (a NeuronDomainAdapter) admitFire() error {
	var env actorrt.PersistedEnvelope[actors.NeuronControl, struct{}]
	err := a.State.Get(context.Background(), actorrt.KeyActorEnvelope, &env)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if env.Control.Revoked {
		return actorrt.ErrPreconditionFailed
	}
	if len(env.Outbox) == 0 || (len(env.Outbox) < 2 && env.Control.PendingBurst < 2) {
		return nil
	}
	return actorrt.ErrPreconditionFailed
}

func (a NeuronDomainAdapter) EvalRevoke(req NeuronRevokeReq) (actors.NeuronRevokeOutcome, actors.NeuronRevokeResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.NeuronRevokeResp{}, err
	}
	if cur.Revoked && req.NewAuthzEpoch == cur.AuthzEpoch {
		return actors.OutcomeNeuronRevokeNoOp, actors.NeuronRevokeResp{
			Revoked:    cur.Revoked,
			AuthzEpoch: cur.AuthzEpoch,
		}, nil
	}
	next, err := domain.OnRevoke(cur, req.NewAuthzEpoch, req.LogicalNow)
	if err != nil {
		return "", actors.NeuronRevokeResp{}, err
	}
	if err := a.State.Set(context.Background(), KeyNeuronDomainState, next); err != nil {
		return "", actors.NeuronRevokeResp{}, err
	}
	return actors.OutcomeNeuronRevokeApplied, actors.NeuronRevokeResp{
		Revoked:    next.Revoked,
		AuthzEpoch: next.AuthzEpoch,
	}, nil
}

func (a NeuronDomainAdapter) load() (domain.NeuronState, error) {
	var cur domain.NeuronState
	if err := a.State.Get(context.Background(), KeyNeuronDomainState, &cur); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return domain.NeuronState{}, err
	}
	return cur, nil
}
