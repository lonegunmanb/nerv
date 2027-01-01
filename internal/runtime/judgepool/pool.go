// Package judgepool implements the Speed 1 lock-free asynchronous judge evaluation pool.
package judgepool

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

// ErrPoolClosed is returned when Submit is called after Close.
var ErrPoolClosed = errors.New("judgepool: pool is closed")

const (
	defaultMaxConcurrency = 8
	defaultTimeout        = 30 * time.Second
	defaultCacheSize      = 1024
	maxCachePrealloc      = 1024
)

// PoolConfig configures the Speed 1 judge evaluation pool.
type PoolConfig struct {
	MaxConcurrency int
	DefaultTimeout time.Duration
	CacheSize      int
	Now            func() time.Time
}

// JudgeJob describes one asynchronous judge evaluation request.
type JudgeJob struct {
	UnitID         string
	JudgeAddr      string
	ResourceKey    string
	Request        spi.JudgeRequest
	Evaluator      spi.JudgeEvaluator
	EgressPolicy   policy.EgressPolicy
	EgressRequest  policy.EgressRequest
	EgressResolver func(ctx context.Context, payload string) (policy.EgressRequest, error)
	StaleCheck     func() bool
}

// Pool is a bounded, deduplicating Speed 1 evaluation pool. All evaluator calls,
// egress policy decisions, and stale checks run outside every mutex.
type Pool struct {
	cfg        PoolConfig
	now        func() time.Time
	sem        chan struct{}
	poolCtx    context.Context
	poolCancel context.CancelFunc

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup

	cacheMu    sync.Mutex
	cache      map[string]*protocol.JudgeResultEnvelope
	cacheOrder []string
}

// NewPool validates configuration and constructs a ready pool.
func NewPool(cfg PoolConfig) (*Pool, error) {
	if cfg.MaxConcurrency <= 0 {
		return nil, fmt.Errorf("judgepool: max concurrency %d must be greater than zero", cfg.MaxConcurrency)
	}
	if cfg.CacheSize < 0 {
		return nil, fmt.Errorf("judgepool: cache size %d must not be negative", cfg.CacheSize)
	}
	if cfg.DefaultTimeout <= 0 {
		cfg.DefaultTimeout = defaultTimeout
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	poolCtx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		cfg:        cfg,
		now:        now,
		sem:        make(chan struct{}, cfg.MaxConcurrency),
		poolCtx:    poolCtx,
		poolCancel: cancel,
	}
	if cfg.CacheSize > 0 {
		p.cache = make(map[string]*protocol.JudgeResultEnvelope)
		p.cacheOrder = make([]string, 0, min(cfg.CacheSize, maxCachePrealloc))
	}
	return p, nil
}

// Submit schedules one judge job. onDone is invoked synchronously after the job's
// evaluation completes and outside any pool lock.
func (p *Pool) Submit(ctx context.Context, job JudgeJob, onDone func(protocol.JudgeResultEnvelope)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrPoolClosed
	}
	p.wg.Add(1)
	p.mu.Unlock()

	go func() {
		defer p.wg.Done()
		env := p.EvaluateSync(ctx, job)
		if onDone != nil {
			onDone(env)
		}
	}()
	return nil
}

// Close cancels in-flight work and waits for all admitted jobs (and their onDone
// callbacks) to finish. Close is idempotent and never waits while holding a lock.
func (p *Pool) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	p.closed = true
	cancel := p.poolCancel
	p.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// EvaluateSync runs the full Speed 1 pipeline for a single job.
func (p *Pool) EvaluateSync(ctx context.Context, job JudgeJob) protocol.JudgeResultEnvelope {
	if ctx == nil {
		ctx = context.Background()
	}
	started := p.now()
	req := job.Request
	rawText := req.Text

	if job.Evaluator == nil {
		return p.synthetic(req, protocol.JudgeOutcomeError, "judgepool: evaluator must not be nil", started)
	}
	if err := req.Validate(); err != nil {
		return p.synthetic(req, protocol.JudgeOutcomeError, fmt.Sprintf("judgepool: invalid judge request: %v", err), started)
	}
	if isStale(job) {
		return p.synthetic(req, protocol.JudgeOutcomeStale, "", started)
	}
	if job.Evaluator.Kind() != "nib" && spi.RequireLocalSafe(req.Execution) != nil {
		return p.synthetic(req, protocol.JudgeOutcomeError, "judgepool: non-nib evaluator cannot execute complex offload", started)
	}

	redacted, egressEnv, denied := p.admitEgress(req, job, started)
	if denied {
		return egressEnv
	}
	req.Text = redacted

	if cached, ok := p.cacheGet(cacheKey(job.UnitID, job.JudgeAddr, req)); ok {
		if env, blocked := p.admissionBlocked(ctx, req, job, started); blocked {
			return env
		}
		return p.cachedEnvelope(req, cached, started)
	}

	if env, blocked := p.acquireSlot(ctx, req, started); blocked {
		return env
	}
	defer func() { <-p.sem }()

	if env, blocked := p.reauthorize(ctx, &req, job, rawText, started); blocked {
		return env
	}

	return p.evaluate(ctx, req, job, started)
}

func (p *Pool) admitEgress(req spi.JudgeRequest, job JudgeJob, started time.Time) (string, protocol.JudgeResultEnvelope, bool) {
	egReq := job.EgressRequest
	egReq.Payload = req.Text
	dec, err := policy.EvaluateEgress(job.EgressPolicy, egReq)
	if err != nil || !dec.Allowed {
		return "", p.synthetic(req, protocol.JudgeOutcomeAbstain, egressDenialReason(dec.Reason, err), started), true
	}
	return dec.RedactedPayload, protocol.JudgeResultEnvelope{}, false
}

func (p *Pool) admissionBlocked(ctx context.Context, req spi.JudgeRequest, job JudgeJob, started time.Time) (protocol.JudgeResultEnvelope, bool) {
	if isStale(job) {
		return p.synthetic(req, protocol.JudgeOutcomeStale, "", started), true
	}
	if err := ctx.Err(); err != nil {
		return p.ctxOutcome(req, err, started), true
	}
	if p.poolCtx.Err() != nil {
		return p.synthetic(req, protocol.JudgeOutcomeError, "judgepool: pool closed", started), true
	}
	return protocol.JudgeResultEnvelope{}, false
}

func (p *Pool) acquireSlot(ctx context.Context, req spi.JudgeRequest, started time.Time) (protocol.JudgeResultEnvelope, bool) {
	select {
	case <-ctx.Done():
		return p.ctxOutcome(req, ctx.Err(), started), true
	case <-p.poolCtx.Done():
		return p.synthetic(req, protocol.JudgeOutcomeError, "judgepool: pool closed", started), true
	case p.sem <- struct{}{}:
		return protocol.JudgeResultEnvelope{}, false
	}
}

func (p *Pool) reauthorize(ctx context.Context, req *spi.JudgeRequest, job JudgeJob, rawText string, started time.Time) (protocol.JudgeResultEnvelope, bool) {
	if env, blocked := p.admissionBlocked(ctx, *req, job, started); blocked {
		return env, true
	}
	if job.EgressResolver == nil {
		return protocol.JudgeResultEnvelope{}, false
	}
	resolved, resolveErr := job.EgressResolver(ctx, rawText)
	if resolveErr != nil {
		if env, blocked := p.admissionBlocked(ctx, *req, job, started); blocked {
			return env, true
		}
		return p.synthetic(*req, protocol.JudgeOutcomeAbstain, fmt.Sprintf("judgepool: egress authorization failed: %v", resolveErr), started), true
	}
	resolved.Payload = rawText
	readmitted, readmitErr := policy.EvaluateEgress(job.EgressPolicy, resolved)
	if readmitErr != nil || !readmitted.Allowed {
		return p.synthetic(*req, protocol.JudgeOutcomeAbstain, egressDenialReason(readmitted.Reason, readmitErr), started), true
	}
	req.Text = readmitted.RedactedPayload
	return p.admissionBlocked(ctx, *req, job, started)
}

func (p *Pool) evaluate(ctx context.Context, req spi.JudgeRequest, job JudgeJob, started time.Time) protocol.JudgeResultEnvelope {
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = p.cfg.DefaultTimeout
	}
	merged, mergedCancel := p.mergeContext(ctx)
	defer mergedCancel()
	evalCtx, cancel := context.WithTimeout(merged, timeout)
	defer cancel()

	env, evalErr := job.Evaluator.Evaluate(evalCtx, req)
	return p.finishEvaluation(req, job, env, evalErr, evalCtx, started)
}

func (p *Pool) finishEvaluation(req spi.JudgeRequest, job JudgeJob, env protocol.JudgeResultEnvelope, evalErr error, evalCtx context.Context, started time.Time) protocol.JudgeResultEnvelope {
	if isStale(job) {
		return p.synthetic(req, protocol.JudgeOutcomeStale, "", started)
	}
	evalCtxErr := evalCtx.Err()
	if errors.Is(evalErr, context.DeadlineExceeded) || errors.Is(evalCtxErr, context.DeadlineExceeded) {
		return p.synthetic(req, protocol.JudgeOutcomeTimeout, "judgepool: evaluation timed out", started)
	}
	if evalCtxErr != nil {
		return p.ctxOutcome(req, evalCtxErr, started)
	}
	if evalErr != nil {
		return p.synthetic(req, protocol.JudgeOutcomeError, fmt.Sprintf("judgepool: evaluation failed: %v", evalErr), started)
	}
	if validateErr := env.Validate(); validateErr != nil {
		return p.synthetic(req, protocol.JudgeOutcomeError, fmt.Sprintf("judgepool: invalid result envelope: %v", validateErr), started)
	}
	if env.Outcome == protocol.JudgeOutcomeAnswered {
		cloned := env.Clone()
		p.cachePut(cacheKey(job.UnitID, job.JudgeAddr, req), &cloned)
	}
	return env.Clone()
}

func egressDenialReason(reason string, err error) string {
	if reason == "" && err != nil {
		return err.Error()
	}
	return reason
}

func (p *Pool) cachedEnvelope(req spi.JudgeRequest, cached protocol.JudgeResultEnvelope, started time.Time) protocol.JudgeResultEnvelope {
	now := p.now().UTC()
	latency := now.Sub(started).Milliseconds()
	if latency < 0 {
		latency = 0
	}
	out := protocol.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		Outcome:     cached.Outcome,
		LatencyMS:   latency,
		ObservedAt:  now,
	}
	if cached.Answer != nil {
		cloned := cached.Answer.Clone()
		out.Answer = &cloned
	}
	return out
}

func (p *Pool) mergeContext(parent context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		select {
		case <-p.poolCtx.Done():
			cancel()
		case <-done:
		}
	}()
	return merged, func() {
		close(done)
		cancel()
	}
}

func isStale(job JudgeJob) bool {
	return job.StaleCheck != nil && job.StaleCheck()
}

func (p *Pool) ctxOutcome(req spi.JudgeRequest, err error, started time.Time) protocol.JudgeResultEnvelope {
	if errors.Is(err, context.DeadlineExceeded) {
		return p.synthetic(req, protocol.JudgeOutcomeTimeout, "judgepool: evaluation timed out", started)
	}
	return p.synthetic(req, protocol.JudgeOutcomeError, fmt.Sprintf("judgepool: evaluation canceled: %v", err), started)
}

func (p *Pool) synthetic(req spi.JudgeRequest, outcome protocol.JudgeOutcome, message string, started time.Time) protocol.JudgeResultEnvelope {
	now := p.now().UTC()
	latency := now.Sub(started).Milliseconds()
	if latency < 0 {
		latency = 0
	}
	return protocol.JudgeResultEnvelope{
		OperationID:  req.OperationID,
		Model:        req.Model,
		Outcome:      outcome,
		ErrorMessage: message,
		LatencyMS:    latency,
		ObservedAt:   now,
	}
}

func (p *Pool) cacheGet(key string) (protocol.JudgeResultEnvelope, bool) {
	if p.cfg.CacheSize <= 0 {
		return protocol.JudgeResultEnvelope{}, false
	}
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	env, ok := p.cache[key]
	if !ok {
		return protocol.JudgeResultEnvelope{}, false
	}
	return *env, true
}

func (p *Pool) cachePut(key string, env *protocol.JudgeResultEnvelope) {
	if p.cfg.CacheSize <= 0 {
		return
	}
	p.cacheMu.Lock()
	defer p.cacheMu.Unlock()
	if p.cache == nil {
		p.cache = make(map[string]*protocol.JudgeResultEnvelope)
	}
	if _, exists := p.cache[key]; !exists {
		p.cacheOrder = append(p.cacheOrder, key)
	}
	p.cache[key] = env
	for len(p.cacheOrder) > p.cfg.CacheSize {
		evict := p.cacheOrder[0]
		p.cacheOrder = p.cacheOrder[1:]
		delete(p.cache, evict)
	}
}

type cacheKeyPayload struct {
	UnitID    string            `json:"unit_id"`
	JudgeAddr string            `json:"judge_addr"`
	Provider  string            `json:"provider"`
	JudgeType string            `json:"judge_type"`
	Model     string            `json:"model"`
	Kind      string            `json:"kind"`
	Text      string            `json:"text"`
	Criteria  string            `json:"criteria"`
	Options   []string          `json:"options"`
	Questions map[string]string `json:"questions"`
}

func cacheKey(unitID, judgeAddr string, req spi.JudgeRequest) string {
	options := append([]string(nil), req.Options...)
	sort.Strings(options)
	payload := cacheKeyPayload{
		UnitID:    unitID,
		JudgeAddr: judgeAddr,
		Provider:  req.Provider,
		JudgeType: req.JudgeType,
		Model:     req.Model,
		Kind:      string(req.Kind),
		Text:      req.Text,
		Criteria:  req.Criteria,
		Options:   options,
		Questions: req.Questions,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		encoded = []byte(fmt.Sprintf("%#v", payload))
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}
