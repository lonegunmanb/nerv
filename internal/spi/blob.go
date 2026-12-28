package spi

import (
	"context"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const ClaimCheckThresholdBytes = protocol.ClaimCheckThresholdBytes

func ValidateDigest(digest string) error { return protocol.ValidateDigest(digest) }

type BlobRef struct {
	Digest      string
	SizeBytes   int64
	ContentType string
}

func (BlobRef) Validate() error { return errPendingValidation }

type BlobStore interface {
	Put(ctx context.Context, data []byte, contentType string) (BlobRef, error)
	Get(ctx context.Context, digest string) ([]byte, error)
	Stat(ctx context.Context, digest string) (BlobRef, error)
	Delete(ctx context.Context, digest string) error
}
