package relay

import (
	"context"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

type WakeCoalescer struct{}

func NewWakeCoalescer(_ ActorInvoker, _ BusOptions) *WakeCoalescer { return &WakeCoalescer{} }

func (*WakeCoalescer) Trigger(_ context.Context, _ protocol.WakeEnvelope) error {
	return errPendingImplementation
}

func (*WakeCoalescer) Close() {}
