package relay

import (
	"bytes"
	"context"
	"errors"
	"sync"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

var (
	ErrBusClosed = errors.New("relay: bus closed")
	ErrQueueFull = errors.New("relay: target queue full")
)

type InMemoryBus struct {
	invoker    ActorInvoker
	baseCtx    context.Context
	baseCancel context.CancelFunc
	relay      *RelayBus
	wake       *WakeCoalescer
	queueCap   int

	closeOnce sync.Once
	mu        sync.Mutex
	closed    bool
	queues    map[string]chan protocol.OutboxEnvelope
	wg        sync.WaitGroup
}

var _ protocol.Publisher = (*InMemoryBus)(nil)

func NewInMemoryBus(invoker ActorInvoker, opts BusOptions) *InMemoryBus {
	normalized := normalizeBusOptions(opts)
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &InMemoryBus{
		invoker:    invoker,
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
		relay:      NewRelayBus(invoker, normalized),
		wake:       NewWakeCoalescer(invoker, normalized),
		queueCap:   normalized.QueueCapacity,
		queues:     make(map[string]chan protocol.OutboxEnvelope),
	}
}

func (b *InMemoryBus) PublishOutbox(ctx context.Context, env protocol.OutboxEnvelope) error {
	if b.invoker == nil {
		return ErrNilInvoker
	}
	if err := env.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	env.Payload = bytes.Clone(env.Payload)
	key := actorTurnKey(env.TargetActorType, env.TargetActorID)

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrBusClosed
	}
	q, ok := b.queues[key]
	if !ok {
		q = make(chan protocol.OutboxEnvelope, b.queueCap)
		b.queues[key] = q
		b.wg.Add(1)
		go b.runOutboxWorker(q)
	}
	select {
	case q <- env:
		return nil
	default:
		return ErrQueueFull
	}
}

func (b *InMemoryBus) runOutboxWorker(q chan protocol.OutboxEnvelope) {
	defer b.wg.Done()
	for item := range q {
		if b.baseCtx.Err() != nil {
			return
		}
		_, _ = b.relay.HandleOutbox(b.baseCtx, item)
	}
}

func (b *InMemoryBus) PublishWake(ctx context.Context, env protocol.WakeEnvelope) error {
	return b.wake.Trigger(ctx, env)
}

func (b *InMemoryBus) Close() {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		for _, q := range b.queues {
			close(q)
		}
		b.queues = nil
		b.mu.Unlock()
		b.baseCancel()
		b.wake.Close()
		b.wg.Wait()
	})
}
