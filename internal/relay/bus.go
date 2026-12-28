package relay

import (
	"context"
	"encoding/json"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const (
	DefaultStepRPCTimeout = 30 * time.Second
	DefaultAckRPCTimeout  = 5 * time.Second
	DefaultWakeDelay      = 10 * time.Millisecond
	DefaultQueueCapacity  = 64
	AckOutboxMethod       = "AckOutbox"
)

type AckOutboxRequest struct {
	Seq     uint64              `json:"seq"`
	Verdict protocol.AckVerdict `json:"verdict"`
}

type BusOptions struct {
	StepRPCTimeout  time.Duration
	AckRPCTimeout   time.Duration
	WakeDelay       time.Duration
	DisableWakeWait bool
	QueueCapacity   int
}

type RelayBus struct {
	invoker     ActorInvoker
	stepTimeout time.Duration
	ackTimeout  time.Duration
}

func NewRelayBus(invoker ActorInvoker, opts BusOptions) *RelayBus {
	normalized := normalizeBusOptions(opts)
	return &RelayBus{
		invoker:     invoker,
		stepTimeout: normalized.StepRPCTimeout,
		ackTimeout:  normalized.AckRPCTimeout,
	}
}

func normalizeBusOptions(opts BusOptions) BusOptions {
	if opts.StepRPCTimeout <= 0 {
		opts.StepRPCTimeout = DefaultStepRPCTimeout
	}
	if opts.AckRPCTimeout <= 0 {
		opts.AckRPCTimeout = DefaultAckRPCTimeout
	}
	if opts.WakeDelay <= 0 {
		opts.WakeDelay = DefaultWakeDelay
	}
	if opts.QueueCapacity <= 0 {
		opts.QueueCapacity = DefaultQueueCapacity
	}
	return opts
}

func (b *RelayBus) HandleOutbox(ctx context.Context, env protocol.OutboxEnvelope) (protocol.AckVerdict, error) {
	if b.invoker == nil {
		return protocol.AckPoisonPill, ErrNilInvoker
	}
	if err := env.Validate(); err != nil {
		return protocol.AckPoisonPill, err
	}
	verdict := b.invokeStep(ctx, env)
	ackPayload, err := json.Marshal(AckOutboxRequest{Seq: env.Seq, Verdict: verdict})
	if err != nil {
		return verdict, err
	}
	ackCtx, ackCancel := context.WithTimeout(context.WithoutCancel(ctx), b.ackTimeout)
	defer ackCancel()
	_, ackErr := b.invoker.InvokeActor(ackCtx, env.SourceActorType, env.SourceActorID, AckOutboxMethod, ackPayload)
	return verdict, ackErr
}

func (b *RelayBus) invokeStep(ctx context.Context, env protocol.OutboxEnvelope) protocol.AckVerdict {
	stepCtx, cancel := context.WithTimeout(ctx, b.stepTimeout)
	defer cancel()
	_, invokeErr := b.invoker.InvokeActor(stepCtx, env.TargetActorType, env.TargetActorID, env.TargetMethod, env.Payload)
	return protocol.ClassifyAckVerdict(invokeErr)
}
