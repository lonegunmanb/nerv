package protocol

import (
	"context"
	"errors"
	"fmt"
)

var (
	ErrPoisonPill = errors.New("protocol: poison pill")
	ErrStaleEpoch = errors.New("protocol: stale epoch")
)

type HandoffBoundary string

const (
	BoundaryGateToReflex       HandoffBoundary = "gate_to_reflex"
	BoundaryTimeoutToReflex    HandoffBoundary = "timeout_to_reflex"
	BoundaryNeuronToReflex     HandoffBoundary = "neuron_to_reflex"
	BoundaryReflexToDownstream HandoffBoundary = "reflex_to_downstream"
	BoundaryActorToSelf        HandoffBoundary = "actor_to_self"
)

type OutboxEnvelope struct {
	Seq             uint64
	Boundary        HandoffBoundary
	SourceActorType string
	SourceActorID   string
	TargetActorType string
	TargetActorID   string
	TargetMethod    string
	OperationID     string
	AuthzEpoch      uint64
	Payload         []byte
}

func (o OutboxEnvelope) Validate() error {
	if o.Seq == 0 {
		return errors.New("protocol: outbox seq must be greater than zero")
	}
	if !isValidHandoffBoundary(o.Boundary) {
		return fmt.Errorf("protocol: unknown handoff boundary %q", o.Boundary)
	}
	if o.AuthzEpoch == 0 {
		return errors.New("protocol: outbox authz_epoch must be greater than zero")
	}
	for _, field := range []namedField{
		{"source_actor_type", o.SourceActorType},
		{"source_actor_id", o.SourceActorID},
		{"target_actor_type", o.TargetActorType},
		{"target_actor_id", o.TargetActorID},
		{"target_method", o.TargetMethod},
		{"operation_id", o.OperationID},
	} {
		if err := requireNonBlank(field.name, field.value); err != nil {
			return err
		}
	}
	return nil
}

func isValidHandoffBoundary(boundary HandoffBoundary) bool {
	switch boundary {
	case BoundaryGateToReflex, BoundaryTimeoutToReflex, BoundaryNeuronToReflex, BoundaryReflexToDownstream, BoundaryActorToSelf:
		return true
	default:
		return false
	}
}

type WakeEnvelope struct {
	TargetActorType string
	TargetActorID   string
	TargetMethod    string
	Reason          string
	AuthzEpoch      uint64
}

func (w WakeEnvelope) Validate() error {
	for _, field := range []namedField{
		{"target_actor_type", w.TargetActorType},
		{"target_actor_id", w.TargetActorID},
		{"target_method", w.TargetMethod},
	} {
		if err := requireNonBlank(field.name, field.value); err != nil {
			return err
		}
	}
	if w.AuthzEpoch == 0 {
		return errors.New("protocol: wake authz_epoch must be greater than zero")
	}
	return nil
}

type AckVerdict uint8

const (
	AckOK AckVerdict = iota
	AckRetryable
	AckPoisonPill
	AckStaleEpoch
)

type Publisher interface {
	PublishOutbox(ctx context.Context, env OutboxEnvelope) error
	PublishWake(ctx context.Context, env WakeEnvelope) error
}
