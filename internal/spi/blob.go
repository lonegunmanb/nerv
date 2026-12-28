package spi

import (
	"context"
	"fmt"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const ClaimCheckThresholdBytes = protocol.ClaimCheckThresholdBytes

func ValidateDigest(digest string) error { return protocol.ValidateDigest(digest) }

type BlobRef struct {
	Digest      string
	SizeBytes   int64
	ContentType string
}

func (r BlobRef) Validate() error {
	if err := ValidateDigest(r.Digest); err != nil {
		return fmt.Errorf("spi: blob ref digest: %w", err)
	}
	if r.SizeBytes < 0 {
		return fmt.Errorf("spi: blob size %d must not be negative", r.SizeBytes)
	}
	return nil
}

type BlobStore interface {
	Put(ctx context.Context, data []byte, contentType string) (BlobRef, error)
	Get(ctx context.Context, digest string) ([]byte, error)
	Stat(ctx context.Context, digest string) (BlobRef, error)
	Delete(ctx context.Context, digest string) error
}
