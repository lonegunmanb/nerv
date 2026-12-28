package relay

import (
	"context"
	"errors"
)

var (
	ErrReentrantTurnDeadlock = errors.New("relay: synchronous re-entrant actor turn deadlock detected")
	ErrNilInvoker            = errors.New("relay: nil actor invoker")
	errPendingImplementation = errors.New("relay: pending implementation in next worker")
)

type ActorInvoker interface {
	InvokeActor(ctx context.Context, actorType, actorID, method string, jsonPayload []byte) ([]byte, error)
}

type EnterTurnFunc func(ctx context.Context, actorType, actorID string) (context.Context, func())

type turnLockedInvoker struct{}

func NewTurnLockedInvoker(_ ActorInvoker) (ActorInvoker, EnterTurnFunc) {
	return turnLockedInvoker{}, func(ctx context.Context, _, _ string) (context.Context, func()) {
		return ctx, func() {}
	}
}

func (turnLockedInvoker) InvokeActor(_ context.Context, _, _, _ string, _ []byte) ([]byte, error) {
	return nil, errPendingImplementation
}
