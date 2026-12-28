package local

import (
	"context"
	"errors"

	"github.com/lonegunmanb/nerv/internal/spi"
)

var (
	ErrBlobNotFound  = errors.New("local: blob not found")
	ErrBlobCorrupted = errors.New("local: blob digest mismatch")
)

type LocalCASBlobStore struct{}

var _ spi.BlobStore = (*LocalCASBlobStore)(nil)

func NewLocalCASBlobStore(string) (*LocalCASBlobStore, error) {
	return &LocalCASBlobStore{}, nil
}

func (*LocalCASBlobStore) Put(context.Context, []byte, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, errPendingImplementation
}

func (*LocalCASBlobStore) Get(context.Context, string) ([]byte, error) {
	return nil, errPendingImplementation
}

func (*LocalCASBlobStore) Stat(context.Context, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, errPendingImplementation
}

func (*LocalCASBlobStore) Delete(context.Context, string) error {
	return errPendingImplementation
}
