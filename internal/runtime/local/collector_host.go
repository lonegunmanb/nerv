package local

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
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

const (
	defaultPollInterval = 5 * time.Second
	defaultBaseBackoff  = 200 * time.Millisecond
	defaultMaxBackoff   = 30 * time.Second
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

type pollerKey struct {
	provider   string
	signalType string
}

type collectorEntry struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type LocalCollectorHost struct {
	cursors         store.CursorStore
	blobs           spi.BlobStore
	defaultInterval time.Duration
	baseBackoff     time.Duration
	maxBackoff      time.Duration
	now             func() time.Time

	mu       sync.Mutex
	closed   bool
	pollers  map[pollerKey]PollFactory
	active   map[string]*collectorEntry
	starting map[string]struct{}
}

var _ spi.CollectorHost = (*LocalCollectorHost)(nil)

func NewLocalCollectorHost(opts CollectorHostOptions) (*LocalCollectorHost, error) {
	if isNilInterface(opts.Cursors) {
		return nil, errors.New("local: cursor store is required")
	}
	if opts.DefaultInterval < 0 {
		return nil, errors.New("local: default interval must not be negative")
	}
	if opts.BaseBackoff < 0 {
		return nil, errors.New("local: base backoff must not be negative")
	}
	if opts.MaxBackoff < 0 {
		return nil, errors.New("local: max backoff must not be negative")
	}
	maxBackoff := opts.MaxBackoff
	if maxBackoff == 0 {
		maxBackoff = defaultMaxBackoff
	}
	baseBackoff := opts.BaseBackoff
	if baseBackoff == 0 {
		baseBackoff = min(defaultBaseBackoff, maxBackoff)
	}
	if baseBackoff > maxBackoff {
		return nil, errors.New("local: base backoff must not exceed max backoff")
	}
	interval := opts.DefaultInterval
	if interval == 0 {
		interval = defaultPollInterval
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	blobs := opts.Blobs
	if isNilInterface(blobs) {
		blobs = nil
	}
	return &LocalCollectorHost{
		cursors:         opts.Cursors,
		blobs:           blobs,
		defaultInterval: interval,
		baseBackoff:     baseBackoff,
		maxBackoff:      maxBackoff,
		now:             now,
		pollers:         make(map[pollerKey]PollFactory),
		active:          make(map[string]*collectorEntry),
		starting:        make(map[string]struct{}),
	}, nil
}

func (*LocalCollectorHost) Kind() string { return "local" }

func (h *LocalCollectorHost) RegisterPoller(provider, signalType string, factory PollFactory) error {
	if strings.TrimSpace(provider) == "" {
		return errors.New("local: poller provider must not be blank")
	}
	if strings.TrimSpace(signalType) == "" {
		return errors.New("local: poller signal type must not be blank")
	}
	if isNilInterface(factory) {
		return errors.New("local: poller factory must not be nil")
	}
	key := pollerKey{provider: provider, signalType: signalType}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.pollers[key]; exists {
		return ErrAlreadyRegistered
	}
	h.pollers[key] = factory
	return nil
}

func (h *LocalCollectorHost) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	if isNilInterface(sink) {
		return errors.New("local: event sink must not be nil")
	}
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return err
	}

	factory, err := h.reserveStart(spec)
	if err != nil {
		return err
	}
	pollFn, err := factory(spec)
	if err != nil || isNilInterface(pollFn) {
		h.clearStarting(spec.ID)
		if err != nil {
			return err
		}
		return errors.New("local: poller factory returned nil PollFunc")
	}

	entry, runCtx, err := h.activate(spec.ID)
	if err != nil {
		return err
	}
	go h.runCollector(runCtx, spec, pollFn, sink, entry)
	return nil
}

func (h *LocalCollectorHost) reserveStart(spec spi.CollectorSpec) (PollFactory, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrHostClosed
	}
	factory, ok := h.pollers[pollerKey{provider: spec.Provider, signalType: spec.SignalType}]
	if !ok {
		return nil, ErrPollerNotRegistered
	}
	if _, exists := h.active[spec.ID]; exists {
		return nil, ErrCollectorAlreadyRunning
	}
	if _, exists := h.starting[spec.ID]; exists {
		return nil, ErrCollectorAlreadyRunning
	}
	h.starting[spec.ID] = struct{}{}
	return factory, nil
}

func (h *LocalCollectorHost) clearStarting(id string) {
	h.mu.Lock()
	delete(h.starting, id)
	h.mu.Unlock()
}

func (h *LocalCollectorHost) activate(id string) (*collectorEntry, context.Context, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.starting, id)
	if h.closed {
		return nil, nil, ErrHostClosed
	}
	runCtx, cancel := context.WithCancel(context.Background())
	entry := &collectorEntry{cancel: cancel, done: make(chan struct{})}
	h.active[id] = entry
	return entry, runCtx, nil
}

func (h *LocalCollectorHost) runCollector(
	runCtx context.Context,
	spec spi.CollectorSpec,
	pollFn PollFunc,
	sink spi.EventSink,
	entry *collectorEntry,
) {
	defer entry.cancel()
	defer close(entry.done)

	interval := spec.PollInterval
	if interval == 0 {
		interval = h.defaultInterval
	}
	failures := 0

	for {
		if runCtx.Err() != nil {
			return
		}
		res, err := h.pollOnce(runCtx, spec, pollFn, sink)
		wait := h.nextWait(res, err, &failures, interval)
		timer := time.NewTimer(wait)
		select {
		case <-runCtx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (h *LocalCollectorHost) nextWait(res PollResult, pollErr error, failures *int, interval time.Duration) time.Duration {
	if pollErr != nil {
		(*failures)++
		wait := backoffForFailures(*failures, h.baseBackoff, h.maxBackoff)
		if res.RetryAfter > wait {
			wait = res.RetryAfter
		}
		return wait
	}
	*failures = 0
	wait := interval
	if res.RetryAfter > wait {
		wait = res.RetryAfter
	}
	return wait
}

func (h *LocalCollectorHost) pollOnce(
	ctx context.Context,
	spec spi.CollectorSpec,
	pollFn PollFunc,
	sink spi.EventSink,
) (PollResult, error) {
	cursor, _, err := h.cursors.LoadCursor(ctx, spec.ID)
	if err != nil {
		return PollResult{}, err
	}
	res, err := pollFn(ctx, cursor)
	if err != nil {
		return res, err
	}
	for i := range res.Events {
		ev := res.Events[i]
		ev.IngestedAt = h.now().UTC()
		if err := OffloadIfNeeded(ctx, h.blobs, &ev); err != nil {
			return res, err
		}
		if err := ev.Validate(); err != nil {
			return res, err
		}
		if err := sink(ctx, ev); err != nil {
			return res, err
		}
	}
	if res.NextCursor != "" && res.NextCursor != cursor {
		if err := h.cursors.SaveCursor(ctx, spec.ID, res.NextCursor); err != nil {
			return res, err
		}
	}
	return res, nil
}

func backoffForFailures(failures int, base, max time.Duration) time.Duration {
	backoff := base
	for i := 1; i < failures && backoff < max; i++ {
		backoff = saturatingDouble(backoff, max)
	}
	if backoff > max {
		return max
	}
	return backoff
}

func saturatingDouble(current, max time.Duration) time.Duration {
	if current > max/2 {
		return max
	}
	doubled := current * 2
	if doubled > max {
		return max
	}
	return doubled
}

func isNilInterface(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func (h *LocalCollectorHost) Stop(ctx context.Context, collectorID string) error {
	h.mu.Lock()
	entry, ok := h.active[collectorID]
	if !ok {
		h.mu.Unlock()
		return ErrCollectorNotFound
	}
	delete(h.active, collectorID)
	h.mu.Unlock()

	entry.cancel()
	select {
	case <-entry.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *LocalCollectorHost) Close(ctx context.Context) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	entries := make([]*collectorEntry, 0, len(h.active))
	for id, entry := range h.active {
		entries = append(entries, entry)
		delete(h.active, id)
	}
	h.mu.Unlock()

	for _, entry := range entries {
		entry.cancel()
	}
	for _, entry := range entries {
		select {
		case <-entry.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
