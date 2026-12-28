package relay

import (
	"context"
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

type RelayBus struct{}

func NewRelayBus(_ ActorInvoker, _ BusOptions) *RelayBus { return &RelayBus{} }

func (*RelayBus) HandleOutbox(_ context.Context, _ protocol.OutboxEnvelope) (protocol.AckVerdict, error) {
	return protocol.AckPoisonPill, errPendingImplementation
}
