// Package protocol defines the envelopes exchanged across runtime boundaries.
package protocol

import (
	"errors"
	"time"
)

const ClaimCheckThresholdBytes = 4096

var errPendingValidation = errors.New("protocol: validation pending implementation")

func ValidateDigest(_ string) error { return errPendingValidation }

type EventEnvelope struct {
	EventID      string     `json:"event_id"`
	RootEventIDs []string   `json:"root_event_ids"`
	EvidenceKey  string     `json:"evidence_key,omitempty"`
	OccurredAt   *time.Time `json:"occurred_at,omitempty"`
	ObservedAt   time.Time  `json:"observed_at"`
	IngestedAt   time.Time  `json:"ingested_at,omitzero"`
	SignalType   string     `json:"signal_type"`
	SignalName   string     `json:"signal_name"`
	ResourceKey  string     `json:"resource_key"`
	Payload      []byte     `json:"payload"`
	PayloadRef   string     `json:"payload_ref,omitempty"`
}

func (EventEnvelope) Validate() error { return errPendingValidation }

func (EventEnvelope) EffectiveEvidenceKey() (string, error) { return "", errPendingValidation }

type CausalEnvelope struct {
	ResourceKey      string `json:"resource_key"`
	EventID          string `json:"event_id"`
	OperationID      string `json:"operation_id"`
	PlanRevision     string `json:"plan_revision"`
	SnapshotRevision uint64 `json:"snapshot_revision"`
	AuthzEpoch       uint64 `json:"authz_epoch"`
}

func (CausalEnvelope) Validate() error { return errPendingValidation }
