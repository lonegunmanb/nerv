// Package blindspot provides bounded sampling for events unmatched by active rules.
package blindspot

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	defaultReservoirCapacity   = 256
	defaultMaxSamplesPerMinute = 60
	defaultMaxExcerptBytes     = 512
	reservoirActorType         = "blindspot_reservoir"
	reservoirStateKey          = "nerv:blindspot:reservoir"
	reservoirQuotaWindow       = time.Minute
)

// ReservoirConfig configures the blindspot sample reservoir.
type ReservoirConfig struct {
	Capacity            int
	MaxSamplesPerMinute int
	MaxExcerptBytes     int
	Seed                int64
	Now                 func() time.Time
}

// BlindspotSample is one sanitized excerpt of an event that matched no active rule.
type BlindspotSample struct {
	SignalID       string    `json:"signal_id"`
	SignalType     string    `json:"signal_type,omitempty"`
	SignalName     string    `json:"signal_name,omitempty"`
	ResourceKey    string    `json:"resource_key,omitempty"`
	ObservedAt     time.Time `json:"observed_at"`
	PayloadExcerpt string    `json:"payload_excerpt"`
}

type reservoirState struct {
	Samples           []BlindspotSample `json:"samples"`
	SeenCount         int64             `json:"seen_count"`
	DroppedQuotaCount int64             `json:"dropped_quota_count"`
}

// Reservoir persists a bounded deterministic uniform sample of unmatched events.
type Reservoir struct {
	store store.Store
	cfg   ReservoirConfig

	mu    sync.Mutex
	sems  map[string]chan struct{}
	quota map[string][]time.Time
}

// NewReservoir creates a reservoir backed by st.
func NewReservoir(st store.Store, cfg ReservoirConfig) (*Reservoir, error) {
	if st == nil {
		return nil, errors.New("blindspot: store must not be nil")
	}
	if cfg.Capacity < 0 {
		return nil, errors.New("blindspot: capacity must not be negative")
	}
	if cfg.Capacity == 0 {
		cfg.Capacity = defaultReservoirCapacity
	}
	if cfg.MaxSamplesPerMinute <= 0 {
		cfg.MaxSamplesPerMinute = defaultMaxSamplesPerMinute
	}
	if cfg.MaxExcerptBytes <= 0 {
		cfg.MaxExcerptBytes = defaultMaxExcerptBytes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Reservoir{
		store: st,
		cfg:   cfg,
		sems:  make(map[string]chan struct{}),
		quota: make(map[string][]time.Time),
	}, nil
}

// ListSamples returns persisted samples in deterministic presentation order.
func (r *Reservoir) ListSamples(ctx context.Context, scopeKey string, limit int) (samples []BlindspotSample, seenCount int64, droppedQuotaCount int64, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, 0, err
	}
	state, err := r.loadState(ctx, scopeKey)
	if err != nil {
		return nil, 0, 0, err
	}
	samples = make([]BlindspotSample, len(state.Samples))
	copy(samples, state.Samples)
	sort.SliceStable(samples, func(i, j int) bool {
		left := samples[i].ObservedAt.UTC()
		right := samples[j].ObservedAt.UTC()
		if left.Equal(right) {
			return samples[i].SignalID < samples[j].SignalID
		}
		return left.After(right)
	})
	if limit > 0 && limit < len(samples) {
		samples = samples[:limit]
	}
	return samples, state.SeenCount, state.DroppedQuotaCount, nil
}

// ObserveUnmatched applies quota, redaction, and Algorithm R selection for one event.
func (r *Reservoir) ObserveUnmatched(ctx context.Context, scopeKey string, sample BlindspotSample) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if strings.TrimSpace(scopeKey) == "" {
		return false, fmt.Errorf("%w: blindspot scope key must not be blank", store.ErrInvalidArgument)
	}
	sem := r.semaphore(scopeKey)
	select {
	case sem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-sem
			return false, err
		}
	case <-ctx.Done():
		return false, ctx.Err()
	}
	defer func() { <-sem }()

	now := r.cfg.Now().UTC()
	state, err := r.loadState(ctx, scopeKey)
	if err != nil {
		return false, err
	}
	if !r.quotaAllows(scopeKey, now) {
		state.DroppedQuotaCount++
		if err := r.saveState(ctx, scopeKey, state); err != nil {
			return false, err
		}
		return false, nil
	}

	decision, err := policy.EvaluateEgress(
		policy.EgressPolicy{MaxPayloadBytes: r.cfg.MaxExcerptBytes},
		policy.EgressRequest{
			DirPath:             "/",
			EffectiveVisibility: store.VisibilityInternal,
			EndpointTrust:       policy.EndpointLocal,
			Payload:             sample.PayloadExcerpt,
		},
	)
	if err != nil {
		return false, fmt.Errorf("blindspot: sanitize sample: %w", err)
	}
	if !decision.Allowed {
		return false, fmt.Errorf("blindspot: local sample rejected: %s", decision.Reason)
	}
	sample.PayloadExcerpt = decision.RedactedPayload

	state.SeenCount++
	retained := false
	if len(state.Samples) < r.cfg.Capacity {
		state.Samples = append(state.Samples, sample)
		retained = true
	} else {
		rng := rand.New(rand.NewPCG(uint64(r.cfg.Seed), fnv64(scopeKey)^uint64(state.SeenCount))) //nolint:gosec // Algorithm R requires deterministic non-cryptographic sampling.
		index := rng.Int64N(state.SeenCount)
		if index < int64(r.cfg.Capacity) {
			state.Samples[index] = sample
			retained = true
		}
	}
	if err := r.saveState(ctx, scopeKey, state); err != nil {
		return false, err
	}
	r.recordQuota(scopeKey, now)
	return retained, nil
}

func (r *Reservoir) semaphore(scopeKey string) chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sems == nil {
		r.sems = make(map[string]chan struct{})
	}
	sem := r.sems[scopeKey]
	if sem == nil {
		sem = make(chan struct{}, 1)
		r.sems[scopeKey] = sem
	}
	return sem
}

func (r *Reservoir) quotaAllows(scopeKey string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.quota == nil {
		r.quota = make(map[string][]time.Time)
	}
	window := r.quota[scopeKey]
	cutoff := now.Add(-reservoirQuotaWindow)
	first := 0
	for first < len(window) && !window[first].After(cutoff) {
		first++
	}
	if first > 0 {
		window = append([]time.Time(nil), window[first:]...)
	}
	r.quota[scopeKey] = window
	return len(window) < r.cfg.MaxSamplesPerMinute
}

func (r *Reservoir) recordQuota(scopeKey string, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.quota[scopeKey] = append(r.quota[scopeKey], now)
}

func (r *Reservoir) loadState(ctx context.Context, scopeKey string) (reservoirState, error) {
	sm, err := r.store.StateManager(reservoirActorType, scopeKey)
	if err != nil {
		return reservoirState{}, err
	}
	var state reservoirState
	if err := sm.Get(ctx, reservoirStateKey, &state); err != nil {
		if errors.Is(err, actorrt.ErrStateNotFound) {
			return reservoirState{Samples: []BlindspotSample{}}, nil
		}
		return reservoirState{}, fmt.Errorf("blindspot: load scope %q: %w", scopeKey, err)
	}
	if state.Samples == nil {
		state.Samples = []BlindspotSample{}
	}
	return state, nil
}

func (r *Reservoir) saveState(ctx context.Context, scopeKey string, state reservoirState) error {
	if state.Samples == nil {
		state.Samples = []BlindspotSample{}
	}
	sm, err := r.store.StateManager(reservoirActorType, scopeKey)
	if err != nil {
		return err
	}
	if err := sm.Set(ctx, reservoirStateKey, state); err != nil {
		return fmt.Errorf("blindspot: stage scope %q: %w", scopeKey, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("blindspot: save scope %q: %w", scopeKey, err)
	}
	return nil
}

func fnv64(value string) uint64 {
	const (
		offsetBasis = uint64(14695981039346656037)
		prime       = uint64(1099511628211)
	)
	hash := offsetBasis
	for idx := 0; idx < len(value); idx++ {
		hash ^= uint64(value[idx])
		hash *= prime
	}
	return hash
}
