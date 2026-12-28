// Package spi defines the core runtime's collector, action, and blob contracts.
package spi

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

type DeliveryGuarantee string

const (
	DeliveryEvent         DeliveryGuarantee = "event"
	DeliveryStateSnapshot DeliveryGuarantee = "state_snapshot"
	DeliverySample        DeliveryGuarantee = "sample"
)

type EventSink func(ctx context.Context, ev protocol.EventEnvelope) error

type CollectorSpec struct {
	ID           string
	Provider     string
	SignalType   string
	Execution    ExecutionClass
	Guarantee    DeliveryGuarantee
	PollInterval time.Duration
	ConfigJSON   []byte
}

var errPendingValidation = errors.New("spi: validation pending implementation")

func (CollectorSpec) Validate() error { return errPendingValidation }

type CollectorHost interface {
	Start(ctx context.Context, spec CollectorSpec, sink EventSink) error
	Stop(ctx context.Context, collectorID string) error
	Kind() string
}
