package local

import (
	"context"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

func OffloadIfNeeded(context.Context, spi.BlobStore, *protocol.EventEnvelope) error {
	return errPendingImplementation
}

func ResolvePayload(context.Context, spi.BlobStore, protocol.EventEnvelope) ([]byte, error) {
	return nil, errPendingImplementation
}
