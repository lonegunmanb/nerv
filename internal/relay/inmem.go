package relay

import (
	"context"
	"errors"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

var (
	ErrBusClosed = errors.New("relay: bus closed")
	ErrQueueFull = errors.New("relay: target queue full")
)

type InMemoryBus struct{}

var _ protocol.Publisher = (*InMemoryBus)(nil)

func NewInMemoryBus(_ ActorInvoker, _ BusOptions) *InMemoryBus { return &InMemoryBus{} }

func (*InMemoryBus) PublishOutbox(_ context.Context, _ protocol.OutboxEnvelope) error {
	return errPendingImplementation
}

func (*InMemoryBus) PublishWake(_ context.Context, _ protocol.WakeEnvelope) error {
	return errPendingImplementation
}

func (*InMemoryBus) Close() {}
