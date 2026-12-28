// Package spi defines the core runtime's collector, action, and blob contracts.
package spi

import (
	"context"
	"fmt"
	"strings"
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

func requireNonBlank(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("spi: %s must not be blank", name)
	}
	return nil
}

func (c CollectorSpec) Validate() error {
	if err := requireNonBlank("collector ID", c.ID); err != nil {
		return err
	}
	if err := requireNonBlank("provider", c.Provider); err != nil {
		return err
	}
	if err := requireNonBlank("signal type", c.SignalType); err != nil {
		return err
	}
	if !isValidExecutionClass(c.Execution) {
		return fmt.Errorf("spi: unknown execution class %q", c.Execution)
	}
	if !isValidDeliveryGuarantee(c.Guarantee) {
		return fmt.Errorf("spi: unknown delivery guarantee %q", c.Guarantee)
	}
	if c.PollInterval < 0 {
		return fmt.Errorf("spi: poll interval %s must not be negative", c.PollInterval)
	}
	return nil
}

func isValidDeliveryGuarantee(guarantee DeliveryGuarantee) bool {
	switch guarantee {
	case DeliveryEvent, DeliveryStateSnapshot, DeliverySample:
		return true
	default:
		return false
	}
}

type CollectorHost interface {
	Start(ctx context.Context, spec CollectorSpec, sink EventSink) error
	Stop(ctx context.Context, collectorID string) error
	Kind() string
}
