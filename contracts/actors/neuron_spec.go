package actors

import (
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/neuron/domain"
	"github.com/lonegunmanb/nerv/internal/actorspec"
)

type NeuronEvalOutcome string
type NeuronRevokeOutcome string

const (
	OutcomeNeuronFire               NeuronEvalOutcome = "FIRE"
	OutcomeNeuronSuppressedCooldown NeuronEvalOutcome = "SUPPRESSED_COOLDOWN"
	OutcomeNeuronRevoked            NeuronEvalOutcome = "REVOKED"
	OutcomeNeuronNoFire             NeuronEvalOutcome = "NO_FIRE"

	OutcomeNeuronRevokeApplied NeuronRevokeOutcome = "REVOKE_APPLIED"
	OutcomeNeuronRevokeNoOp    NeuronRevokeOutcome = "REVOKE_NO_OP"
)

type NeuronControl struct {
	//tla:default false
	Revoked bool
	//tla:default false
	InCooldown bool
	//tla:default false
	LastActionFired bool
	//tla:default false
	EvidenceRecorded bool
	//tla:bound 2
	//tla:default 0
	PendingBurst uint8
}

type NeuronIngestReq struct {
	Input        domain.EvidenceInput `json:"input"`
	LogicalNow   time.Time            `json:"logical_now"`
	DownstreamID string               `json:"downstream_id"`
	OperationID  string               `json:"operation_id"`
}

type NeuronIngestResp = domain.NeuronDecision

type NeuronRevokeReq struct {
	NewAuthzEpoch uint64    `json:"new_authz_epoch"`
	LogicalNow    time.Time `json:"logical_now"`
}

type NeuronRevokeResp struct {
	Revoked    bool   `json:"revoked"`
	AuthzEpoch uint64 `json:"authz_epoch"`
}

type NeuronDomain interface {
	actorspec.Domain
	EvalIngest(NeuronIngestReq) (NeuronEvalOutcome, NeuronIngestResp, error)
	EvalRevoke(NeuronRevokeReq) (NeuronRevokeOutcome, NeuronRevokeResp, error)
}

//nerv:actor Neuron
//nerv:actor_type neuron
type Neuron struct {
	actorspec.Ctx
	dom  NeuronDomain
	ctrl NeuronControl
}

//nerv:rpc
func (s *Neuron) IngestEvidence(req NeuronIngestReq) (NeuronIngestResp, error) {
	switch actorspec.EvalResp(s.dom.EvalIngest(req)) {
	case OutcomeNeuronFire:
		s.BranchRequire(!s.ctrl.Revoked && (actorspec.OutboxEmpty() || s.ctrl.PendingBurst < 2))
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 1
		} else {
			s.ctrl.PendingBurst = s.ctrl.PendingBurst + 1
		}
		s.ctrl.InCooldown = true
		s.ctrl.LastActionFired = true
		s.ctrl.EvidenceRecorded = true
		s.Emit("neuron_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)
		return actorspec.DomainResp[NeuronIngestResp](), nil
	case OutcomeNeuronSuppressedCooldown:
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		s.ctrl.InCooldown = true
		s.ctrl.LastActionFired = false
		s.ctrl.EvidenceRecorded = true
		return actorspec.DomainResp[NeuronIngestResp](), nil
	case OutcomeNeuronRevoked:
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		s.ctrl.Revoked = true
		s.ctrl.LastActionFired = false
		s.ctrl.EvidenceRecorded = true
		return actorspec.DomainResp[NeuronIngestResp](), nil
	case OutcomeNeuronNoFire:
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		s.ctrl.InCooldown = false
		s.ctrl.LastActionFired = false
		s.ctrl.EvidenceRecorded = true
		return actorspec.DomainResp[NeuronIngestResp](), nil
	}
	return actorspec.DomainResp[NeuronIngestResp](), nil
}

//nerv:rpc
func (s *Neuron) Revoke(req NeuronRevokeReq) (NeuronRevokeResp, error) {
	switch actorspec.EvalResp(s.dom.EvalRevoke(req)) {
	case OutcomeNeuronRevokeApplied:
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		s.ctrl.Revoked = true
		s.ctrl.LastActionFired = false
		return actorspec.DomainResp[NeuronRevokeResp](), nil
	case OutcomeNeuronRevokeNoOp:
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		return actorspec.DomainResp[NeuronRevokeResp](), nil
	}
	return actorspec.DomainResp[NeuronRevokeResp](), nil
}

//tla:invariant
func (s *Neuron) Inv_RevokedNeverFiresEmit() bool {
	return actorspec.Implies(s.ctrl.Revoked, !s.ctrl.LastActionFired)
}

//tla:liveness
func (s *Neuron) Live_OutboxDrains() bool {
	return actorspec.OutboxEmpty()
}
