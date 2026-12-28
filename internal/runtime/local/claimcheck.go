package local

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

func OffloadIfNeeded(ctx context.Context, store spi.BlobStore, ev *protocol.EventEnvelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ev == nil {
		return errors.New("local: event envelope must not be nil")
	}
	if strings.TrimSpace(ev.PayloadRef) != "" {
		if len(ev.Payload) > 0 {
			return errors.New("local: event envelope must not carry both inline payload and payload_ref")
		}
		if err := spi.ValidateDigest(ev.PayloadRef); err != nil {
			return fmt.Errorf("local: invalid payload_ref: %w", err)
		}
		return nil
	}
	if len(ev.Payload) <= spi.ClaimCheckThresholdBytes {
		return nil
	}
	if store == nil {
		return errors.New("local: blob store is required to offload claim-check payload")
	}
	ref, err := store.Put(ctx, ev.Payload, defaultBlobContentType)
	if err != nil {
		return fmt.Errorf("local: offload claim-check payload: %w", err)
	}
	if err := ref.Validate(); err != nil {
		return fmt.Errorf("local: offload claim-check payload returned invalid blob ref: %w", err)
	}
	ev.PayloadRef = ref.Digest
	ev.Payload = nil
	return nil
}

func ResolvePayload(ctx context.Context, store spi.BlobStore, ev protocol.EventEnvelope) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(ev.Payload) > 0 && strings.TrimSpace(ev.PayloadRef) != "" {
		return nil, errors.New("local: event envelope must not carry both inline payload and payload_ref")
	}
	if len(ev.Payload) > 0 {
		return bytes.Clone(ev.Payload), nil
	}
	if strings.TrimSpace(ev.PayloadRef) != "" {
		if err := spi.ValidateDigest(ev.PayloadRef); err != nil {
			return nil, fmt.Errorf("local: invalid payload_ref: %w", err)
		}
		if store == nil {
			return nil, errors.New("local: blob store is required to resolve payload_ref")
		}
		data, err := store.Get(ctx, ev.PayloadRef)
		if err != nil {
			return nil, fmt.Errorf("local: resolve claim-check payload: %w", err)
		}
		if digestBytes(data) != ev.PayloadRef {
			return nil, fmt.Errorf("%w: payload_ref %s", ErrBlobCorrupted, ev.PayloadRef)
		}
		return data, nil
	}
	return nil, errors.New("local: event envelope has neither inline payload nor payload_ref")
}
