package relay

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

var (
	ErrReentrantTurnDeadlock = errors.New("relay: synchronous re-entrant actor turn deadlock detected")
	ErrNilInvoker            = errors.New("relay: nil actor invoker")
)

type ActorInvoker interface {
	InvokeActor(ctx context.Context, actorType, actorID, method string, jsonPayload []byte) ([]byte, error)
}

type EnterTurnFunc func(ctx context.Context, actorType, actorID string) (context.Context, func())

type heldTurnsKey struct{}

func actorTurnKey(actorType, actorID string) string {
	return fmt.Sprintf("%d:%s|%s", len(actorType), actorType, actorID)
}

func heldTurns(ctx context.Context) []string {
	held, _ := ctx.Value(heldTurnsKey{}).([]string)
	return held
}

type turnLockedInvoker struct {
	base ActorInvoker
}

func NewTurnLockedInvoker(base ActorInvoker) (ActorInvoker, EnterTurnFunc) {
	invoker := turnLockedInvoker{base: base}
	enter := func(ctx context.Context, actorType, actorID string) (context.Context, func()) {
		key := actorTurnKey(actorType, actorID)
		held := heldTurns(ctx)
		if slices.Contains(held, key) {
			return ctx, func() {}
		}
		nextHeld := append(slices.Clone(held), key)
		return context.WithValue(ctx, heldTurnsKey{}, nextHeld), func() {}
	}
	return invoker, enter
}

func (i turnLockedInvoker) InvokeActor(ctx context.Context, actorType, actorID, method string, jsonPayload []byte) ([]byte, error) {
	if i.base == nil {
		return nil, ErrNilInvoker
	}
	held := heldTurns(ctx)
	targetKey := actorTurnKey(actorType, actorID)
	if slices.Contains(held, targetKey) {
		return nil, fmt.Errorf("%w: chain %v -> %s.%s", ErrReentrantTurnDeadlock, held, targetKey, method)
	}
	nextHeld := append(slices.Clone(held), targetKey)
	nextCtx := context.WithValue(ctx, heldTurnsKey{}, nextHeld)
	return i.base.InvokeActor(nextCtx, actorType, actorID, method, jsonPayload)
}
