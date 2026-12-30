package local

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

var (
	ErrCollectorAlreadyRunning = errors.New("local: collector already running")
	ErrCollectorNotFound       = errors.New("local: collector not found")
	ErrPollerNotRegistered     = errors.New("local: poller not registered")
	ErrAlreadyRegistered       = errors.New("local: already registered")
	ErrHostClosed              = errors.New("local: collector host closed")
)

type PollResult struct {
	Events     []protocol.EventEnvelope
	NextCursor string
	RetryAfter time.Duration
}

type PollFunc func(ctx context.Context, cursor string) (PollResult, error)
type PollFactory func(spec spi.CollectorSpec) (PollFunc, error)

type CollectorHostOptions struct {
	Cursors         store.CursorStore
	Blobs           spi.BlobStore
	DefaultInterval time.Duration
	BaseBackoff     time.Duration
	MaxBackoff      time.Duration
	Now             func() time.Time
}

type LocalCollectorHost struct{}

var _ spi.CollectorHost = (*LocalCollectorHost)(nil)

func NewLocalCollectorHost(CollectorHostOptions) (*LocalCollectorHost, error) {
	return &LocalCollectorHost{}, nil
}

func (*LocalCollectorHost) Kind() string { return "local" }

func (*LocalCollectorHost) RegisterPoller(string, string, PollFactory) error { return nil }
func (*LocalCollectorHost) Start(context.Context, spi.CollectorSpec, spi.EventSink) error {
	return errors.New("local: collector host implementation pending")
}
func (*LocalCollectorHost) Stop(context.Context, string) error {
	return errors.New("local: collector host implementation pending")
}
func (*LocalCollectorHost) Close(context.Context) error { return nil }
