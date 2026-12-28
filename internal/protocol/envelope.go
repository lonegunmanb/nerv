package protocol

import (
	"context"
	"errors"
)

var (
	ErrPoisonPill = errors.New("protocol: poison pill")
	ErrStaleEpoch = errors.New("protocol: stale epoch")
)

type HandoffBoundary string

const (
	BoundaryGateToReflex    HandoffBoundary = "gate_to_reflex"
	BoundaryTimeoutToReflex HandoffBoundary = "timeout_to_reflex"
	BoundaryActorToSelf     HandoffBoundary = "actor_to_self"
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

func (OutboxEnvelope) Validate() error { return errPendingValidation }

type WakeEnvelope struct {
	TargetActorType string
	TargetActorID   string
	TargetMethod    string
	Reason          string
	AuthzEpoch      uint64
}

func (WakeEnvelope) Validate() error { return errPendingValidation }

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
