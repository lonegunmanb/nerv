package main

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/pkg/plugin"
)

// ErrONNXBuildTagRequired is returned when the onnx backend is requested from
// a build that does not include the cgo && onnx build tags.
var ErrONNXBuildTagRequired = errors.New("laya: onnx backend requires building with -tags cgo,onnx and libonnxruntime")

// ortBackendFactory is registered by backend_ort.go when the cgo && onnx build
// tags are active.
var ortBackendFactory func(Config) (InferenceBackend, error)

// InferenceRequest is the normalized input passed to a local inference backend.
type InferenceRequest struct {
	Kind     plugin.JudgeKind
	Model    string
	Text     string
	Criteria string
	Question string
	Options  []string
}

// PromptTokenRow is a fully prepared model input row. Rows are produced after
// applying every Laya token guard, so inference backends must submit IDs as-is
// without applying a second truncation pass.
type PromptTokenRow struct {
	IDs       []int64
	MaskPos   int
	TargetIDs []int64
}

// PreparedPromptBatch captures the exact inputs accepted by the prompt guards.
// PromptTokens follows the explicit batch convention used by Laya envelopes:
// it is the longest prepared row in the batch (the padded sequence width), not
// the sum of all rows.
type PreparedPromptBatch struct {
	Requests     []InferenceRequest
	Rows         []PromptTokenRow
	PromptTokens int
	Truncated    bool
	ResultMode   string
}

const (
	promptResultBinary = "binary"
	promptResultOption = "option_logits"
)

const (
	inputRoleInputIDs      = "input_ids"
	inputRoleAttentionMask = "attention_mask"
	inputRoleTokenTypes    = "token_type_ids"
	inputRolePositionIDs   = "position_ids"
	inputRoleTargetIDs     = "target_ids"
	inputRoleMaskPositions = "mask_positions"
)

func classifyORTInputRole(name string) string {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch {
	case strings.Contains(lower, "attention"):
		return inputRoleAttentionMask
	case strings.Contains(lower, "token_type") || strings.Contains(lower, "segment"):
		return inputRoleTokenTypes
	case strings.Contains(lower, "mask") && (strings.Contains(lower, "pos") || strings.Contains(lower, "index")):
		return inputRoleMaskPositions
	case (strings.Contains(lower, "target") || strings.Contains(lower, "label")) && (strings.Contains(lower, "id") || strings.Contains(lower, "token")):
		return inputRoleTargetIDs
	case strings.Contains(lower, "position"):
		return inputRolePositionIDs
	case strings.Contains(lower, "input") && strings.Contains(lower, "id"):
		return inputRoleInputIDs
	case lower == "input_ids" || lower == "ids":
		return inputRoleInputIDs
	default:
		return ""
	}
}

// PromptPlanner is implemented by backends that can enforce token guards on
// their exact tokenizer output before inference.
type PromptPlanner interface {
	PlanPrompts(reqs []InferenceRequest, cfg Config) (PreparedPromptBatch, error)
}

// PreparedInferenceBackend consumes the exact guarded rows planned for it.
type PreparedInferenceBackend interface {
	InferPrepared(ctx context.Context, reqs []InferenceRequest, batch PreparedPromptBatch) ([][]float64, error)
}

// InferenceBackend produces raw [MASK] logits for one judge invocation.
// Binary noul requests return [logitPos, logitNeg]; choice and score requests
// return one logit per option/scale label.
type InferenceBackend interface {
	Infer(ctx context.Context, req InferenceRequest) ([]float64, error)
	Close() error
}

// FixtureBackend is the deterministic pure-Go backend used by tests and
// weight-free CI runs. It hashes the normalized request into finite logits.
type FixtureBackend struct{}

var _ InferenceBackend = (*FixtureBackend)(nil)

// FakeBackend is the compatibility name for the deterministic pure-Go fixture
// backend used by tests and weight-free CI runs.
type FakeBackend = FixtureBackend

// NewFixtureBackend returns a deterministic fixture inference backend.
func NewFixtureBackend() *FixtureBackend { return &FixtureBackend{} }

// NewFakeBackend returns a deterministic fake inference backend.
func NewFakeBackend() *FakeBackend { return NewFixtureBackend() }

// BatchInferenceBackend optionally runs multiple independent noul questions in
// one forward pass. At most maxBatchQuestions may be submitted at once.
type BatchInferenceBackend interface {
	InferBatch(ctx context.Context, reqs []InferenceRequest) ([][]float64, error)
}

// Infer returns deterministic finite logits derived from the request payload.
func (*FixtureBackend) Infer(ctx context.Context, req InferenceRequest) ([]float64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	seed := fixtureSeed(req)
	switch req.Kind {
	case plugin.JudgeKindNoul:
		return []float64{fixtureLogit(seed, "positive"), fixtureLogit(seed, "negative")}, nil
	case plugin.JudgeKindChoice, plugin.JudgeKindScore:
		if len(req.Options) == 0 {
			return nil, fmt.Errorf("laya: fixture backend requires options for kind %q", req.Kind)
		}
		logits := make([]float64, len(req.Options))
		for index, option := range req.Options {
			logits[index] = fixtureLogit(seed, fmt.Sprintf("option:%d:%s", index, option))
		}
		return logits, nil
	default:
		return nil, fmt.Errorf("laya: fixture backend unsupported judge kind %q", req.Kind)
	}
}

// Close releases no resources for the fixture backend.
func (*FixtureBackend) Close() error { return nil }

// InferBatch runs deterministic noul inference for a bounded question batch.
func (b *FixtureBackend) InferBatch(ctx context.Context, reqs []InferenceRequest) ([][]float64, error) {
	if len(reqs) > maxBatchQuestions {
		return nil, fmt.Errorf("laya: %d questions exceed max batch of %d parallel noul questions", len(reqs), maxBatchQuestions)
	}
	results := make([][]float64, len(reqs))
	for index, req := range reqs {
		logits, err := b.Infer(ctx, req)
		if err != nil {
			return nil, err
		}
		results[index] = logits
	}
	return results, nil
}

func fixtureSeed(req InferenceRequest) string {
	return string(req.Kind) + "\x00" + req.Model + "\x00" + req.Text + "\x00" + req.Criteria + "\x00" + req.Question
}

func fixtureLogit(seed, tag string) float64 {
	sum := sha256.Sum256([]byte(seed + "\x00" + tag))
	value := binary.BigEndian.Uint64(sum[:8])
	unit := float64(value>>11) / float64(uint64(1)<<53)
	return unit*4.0 - 2.0
}

func newBackend(cfg Config) (InferenceBackend, error) {
	backend := cfg.Backend
	if backend == "" {
		backend = backendONNX
	}
	switch backend {
	case backendFixture:
		return NewFixtureBackend(), nil
	case backendONNX:
		if ortBackendFactory == nil {
			return nil, ErrONNXBuildTagRequired
		}
		return ortBackendFactory(cfg)
	default:
		return nil, fmt.Errorf("laya: unsupported backend %q", backend)
	}
}

const maxPooledNativeBackends = 4

// nativeBackendPool owns native inference sessions independently of the RPC
// SDK's evaluator cache. The SDK may discard an evaluator without calling
// Close, so evaluators borrow a pooled session only for the duration of a
// single evaluation. The pool bounds retained handles, reuses sessions for the
// same model artifacts, and never closes a borrowed handle.
type nativeBackendPool struct {
	mu       sync.Mutex
	max      int
	factory  func(Config) (InferenceBackend, error)
	entries  map[string]*pooledBackend
	order    *list.List
	pending  map[string]*pendingBackend
	creating int
	retiring int
	changed  chan struct{}
}

type pooledBackend struct {
	key     string
	backend InferenceBackend
	elem    *list.Element
	refs    int
	closing bool
}

type pendingBackend struct {
	ready chan struct{}
}

type nativeBackendLease struct {
	pool    *nativeBackendPool
	entry   *pooledBackend
	backend InferenceBackend
	once    sync.Once
}

func newNativeBackendPool(max int, factory func(Config) (InferenceBackend, error)) *nativeBackendPool {
	if max <= 0 {
		max = 1
	}
	return &nativeBackendPool{
		max:     max,
		factory: factory,
		entries: make(map[string]*pooledBackend),
		order:   list.New(),
		pending: make(map[string]*pendingBackend),
		changed: make(chan struct{}),
	}
}

var defaultNativeBackendPool = newNativeBackendPool(maxPooledNativeBackends, newBackend)

func nativeBackendPoolKey(cfg Config) string {
	modelPath := filepath.Clean(cfg.ModelPath)
	tokenizerPath := strings.TrimSpace(cfg.TokenizerPath)
	if tokenizerPath != "" {
		tokenizerPath = filepath.Clean(tokenizerPath)
	} else {
		tokenizerPath = discoverTokenizerFile(cfg.ModelPath)
	}
	return strings.Join([]string{
		cfg.Backend,
		cfg.Model,
		modelPath,
		artifactIdentity(modelPath),
		tokenizerPath,
		artifactIdentity(tokenizerPath),
		strconv.Itoa(cfg.MaxInputTokens),
		strconv.Itoa(cfg.MaxOptionTokens),
		strconv.Itoa(cfg.MaxOptions),
		cfg.OnOverflow,
	}, "\x00")
}

func artifactIdentity(path string) string {
	if path == "" {
		return ""
	}
	info, err := os.Stat(path)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%d:%d", info.Size(), info.ModTime().UnixNano())
}

func (p *nativeBackendPool) notifyLocked() {
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *nativeBackendPool) oldestUnleasedLocked() *pooledBackend {
	for elem := p.order.Front(); elem != nil; elem = elem.Next() {
		entry := elem.Value.(*pooledBackend)
		if entry.refs == 0 && !entry.closing {
			return entry
		}
	}
	return nil
}

func (p *nativeBackendPool) removeLocked(entry *pooledBackend) {
	delete(p.entries, entry.key)
	if entry.elem != nil {
		p.order.Remove(entry.elem)
		entry.elem = nil
	}
	entry.closing = true
}

func (p *nativeBackendPool) inUseLocked() int {
	return len(p.entries) + p.creating + p.retiring
}

func (p *nativeBackendPool) acquire(ctx context.Context, key string, cfg Config) (*nativeBackendLease, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		if entry, ok := p.entries[key]; ok {
			entry.refs++
			p.order.MoveToBack(entry.elem)
			p.mu.Unlock()
			return &nativeBackendLease{pool: p, entry: entry, backend: entry.backend}, nil
		}
		if pending, ok := p.pending[key]; ok {
			p.mu.Unlock()
			select {
			case <-pending.ready:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if p.inUseLocked() >= p.max {
			if victim := p.oldestUnleasedLocked(); victim != nil {
				p.removeLocked(victim)
				p.retiring++
				p.mu.Unlock()
				_ = victim.backend.Close()
				p.mu.Lock()
				p.retiring--
				p.notifyLocked()
				p.mu.Unlock()
				continue
			}
			changed := p.changed
			p.mu.Unlock()
			select {
			case <-changed:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		pending := &pendingBackend{ready: make(chan struct{})}
		p.pending[key] = pending
		p.creating++
		p.mu.Unlock()

		backend, err := p.factory(cfg)

		p.mu.Lock()
		p.creating--
		delete(p.pending, key)
		var entry *pooledBackend
		if err == nil {
			entry = &pooledBackend{key: key, backend: backend, refs: 1}
			entry.elem = p.order.PushBack(entry)
			p.entries[key] = entry
		}
		close(pending.ready)
		p.notifyLocked()
		p.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return &nativeBackendLease{pool: p, entry: entry, backend: backend}, nil
	}
}

func (p *nativeBackendPool) release(entry *pooledBackend) {
	p.mu.Lock()
	if entry.refs > 0 {
		entry.refs--
	}
	var toClose []*pooledBackend
	for p.inUseLocked() > p.max {
		victim := p.oldestUnleasedLocked()
		if victim == nil {
			break
		}
		p.removeLocked(victim)
		p.retiring++
		toClose = append(toClose, victim)
	}
	p.notifyLocked()
	p.mu.Unlock()
	for _, victim := range toClose {
		_ = victim.backend.Close()
		p.mu.Lock()
		p.retiring--
		p.notifyLocked()
		p.mu.Unlock()
	}
}

func (l *nativeBackendLease) release() {
	if l == nil {
		return
	}
	l.once.Do(func() { l.pool.release(l.entry) })
}

func (p *nativeBackendPool) prepare(key string, cfg Config) error {
	lease, err := p.acquire(context.Background(), key, cfg)
	if err != nil {
		return err
	}
	lease.release()
	return nil
}

func (p *nativeBackendPool) reset() {
	p.mu.Lock()
	var toClose []*pooledBackend
	for elem := p.order.Front(); elem != nil; {
		next := elem.Next()
		entry := elem.Value.(*pooledBackend)
		if entry.refs == 0 && !entry.closing {
			p.removeLocked(entry)
			p.retiring++
			toClose = append(toClose, entry)
		}
		elem = next
	}
	p.notifyLocked()
	p.mu.Unlock()
	for _, entry := range toClose {
		_ = entry.backend.Close()
		p.mu.Lock()
		p.retiring--
		p.notifyLocked()
		p.mu.Unlock()
	}
}

func resetNativeBackendPoolForTests() {
	defaultNativeBackendPool.reset()
}

// Evaluator implements the Speed 1 local probability judge SPI.
type Evaluator struct {
	cfg     Config
	backend InferenceBackend
	pool    *nativeBackendPool
	poolKey string
	now     func() time.Time
	counter TokenCounter
}

var _ plugin.JudgeEvaluator = (*Evaluator)(nil)

// NewEvaluator validates the provider configuration and builds a local judge
// evaluator. Laya always runs locally and therefore reports EndpointLocal.
func NewEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (*Evaluator, plugin.EndpointTrust, string, error) {
	cfg, err := decodeConfig(cfgJSON)
	if err != nil {
		return nil, "", "", err
	}
	evaluator := &Evaluator{
		cfg:     cfg,
		now:     defaultNow(deps),
		counter: runeTokenCounter,
	}
	if cfg.Backend == backendONNX {
		if ortBackendFactory == nil {
			return nil, "", "", ErrONNXBuildTagRequired
		}
		evaluator.pool = defaultNativeBackendPool
		evaluator.poolKey = nativeBackendPoolKey(cfg)
		if err := evaluator.pool.prepare(evaluator.poolKey, cfg); err != nil {
			return nil, "", "", err
		}
		return evaluator, plugin.EndpointLocal, endpointHost, nil
	}
	backend, err := newBackend(cfg)
	if err != nil {
		return nil, "", "", err
	}
	evaluator.backend = backend
	return evaluator, plugin.EndpointLocal, endpointHost, nil
}

// Kind returns the provider kind of this evaluator.
func (*Evaluator) Kind() string { return providerName }

// Close releases the underlying inference backend resources.
func (e *Evaluator) Close() error {
	if e == nil || e.backend == nil {
		return nil
	}
	return e.backend.Close()
}

// Evaluate runs one local judge request and always returns a valid envelope
// for runtime guard rejections, inference failures, and timeouts.
func (e *Evaluator) Evaluate(ctx context.Context, req plugin.JudgeRequest) (plugin.JudgeResultEnvelope, error) {
	start := e.nowTime()
	if req.Model == "" {
		req.Model = e.cfg.Model
	}
	if err := req.Validate(); err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	if isFloatingModelAlias(req.Model) {
		message := fmt.Sprintf("laya: model %q must pin an exact snapshot version ([NERV001])", req.Model)
		return e.errorEnvelope(req, message, 0, start), nil
	}
	if req.Model != e.cfg.Model {
		message := fmt.Sprintf(
			"laya: requested model %q does not match configured snapshot %q; refusing inference to preserve snapshot identity",
			req.Model, e.cfg.Model,
		)
		return e.errorEnvelope(req, message, 0, start), nil
	}

	evalCtx := ctx
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		evalCtx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}
	if err := evalCtx.Err(); err != nil {
		return e.contextEnvelope(req, err, 0, start), nil
	}
	if req.Kind == plugin.JudgeKindNoul && len(req.Questions) > maxBatchQuestions {
		message := fmt.Sprintf(
			"laya: %d questions exceed max batch of %d parallel noul questions",
			len(req.Questions), maxBatchQuestions,
		)
		return e.errorEnvelope(req, message, 0, start), nil
	}

	scale := e.scoreScale(req)
	options := sequenceOptions(req, scale)
	requests := buildInferenceRequests(req, options)

	backend, release, err := e.acquireBackend(evalCtx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return e.contextEnvelope(req, err, 0, start), nil
		}
		return e.errorEnvelope(req, "laya: acquire inference backend: "+err.Error(), 0, start), nil
	}
	if release != nil {
		defer release()
	}

	plan, err := planPromptsForBackend(backend, requests, e.cfg, e.counter)
	if err != nil {
		return e.errorEnvelope(req, err.Error(), 0, start), nil
	}
	if err := validatePreparedPlan(plan, e.cfg); err != nil {
		return e.errorEnvelope(req, err.Error(), 0, start), nil
	}
	if err := evalCtx.Err(); err != nil {
		return e.contextEnvelope(req, err, plan.PromptTokens, start), nil
	}

	answer, err := e.inferAnswerFromPlan(evalCtx, req, backend, plan, options)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(evalCtx.Err(), context.DeadlineExceeded) {
			return e.timeoutEnvelope(req, plan.PromptTokens, start), nil
		}
		if errors.Is(err, context.Canceled) {
			return e.errorEnvelope(req, "laya: judge request canceled", plan.PromptTokens, start), nil
		}
		return e.errorEnvelope(req, "laya: inference failed: "+err.Error(), plan.PromptTokens, start), nil
	}

	env := e.resultEnvelope(req, plugin.JudgeOutcomeAnswered, answer, "", plan.PromptTokens, start)
	return e.finalize(req, evalCtx, env, plan.PromptTokens, start), nil
}

func (e *Evaluator) acquireBackend(ctx context.Context) (InferenceBackend, func(), error) {
	if e.pool != nil {
		lease, err := e.pool.acquire(ctx, e.poolKey, e.cfg)
		if err != nil {
			return nil, nil, err
		}
		return lease.backend, lease.release, nil
	}
	if e.backend == nil {
		return nil, nil, errors.New("laya: inference backend is nil")
	}
	return e.backend, nil, nil
}

func buildInferenceRequests(req plugin.JudgeRequest, options []string) []InferenceRequest {
	switch req.Kind {
	case plugin.JudgeKindNoul:
		if len(req.Questions) == 0 {
			return []InferenceRequest{{
				Kind:     req.Kind,
				Model:    req.Model,
				Text:     req.Text,
				Criteria: req.Criteria,
			}}
		}
		keys := make([]string, 0, len(req.Questions))
		for key := range req.Questions {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		requests := make([]InferenceRequest, 0, len(keys))
		for _, key := range keys {
			requests = append(requests, InferenceRequest{
				Kind:     req.Kind,
				Model:    req.Model,
				Text:     req.Text,
				Criteria: req.Criteria,
				Question: req.Questions[key],
			})
		}
		return requests
	case plugin.JudgeKindChoice, plugin.JudgeKindScore:
		return []InferenceRequest{{
			Kind:     req.Kind,
			Model:    req.Model,
			Text:     req.Text,
			Criteria: req.Criteria,
			Options:  cloneStrings(options),
		}}
	default:
		return nil
	}
}

func planPromptsForBackend(backend InferenceBackend, requests []InferenceRequest, cfg Config, counter TokenCounter) (PreparedPromptBatch, error) {
	if planner, ok := backend.(PromptPlanner); ok {
		return planner.PlanPrompts(requests, cfg)
	}
	return planGenericPrompts(requests, cfg, counter)
}

func planGenericPrompts(requests []InferenceRequest, cfg Config, counter TokenCounter) (PreparedPromptBatch, error) {
	normalized, err := normalizeConfigForGuards(cfg)
	if err != nil {
		return PreparedPromptBatch{}, err
	}
	cfg = normalized
	if len(requests) == 0 {
		return PreparedPromptBatch{}, errors.New("laya: no inference requests to prepare")
	}
	switch requests[0].Kind {
	case plugin.JudgeKindNoul:
		rows := make([]guardRow, len(requests))
		for index, request := range requests {
			if request.Kind != plugin.JudgeKindNoul {
				return PreparedPromptBatch{}, fmt.Errorf("laya: mixed judge kind %q in noul batch", request.Kind)
			}
			rows[index] = guardRow{Body: request.Text, Criteria: request.Criteria, Suffix: request.Question}
		}
		guarded, promptTokens, truncated, err := guardRows(rows, cfg, counter)
		if err != nil {
			return PreparedPromptBatch{}, err
		}
		preparedRequests := make([]InferenceRequest, len(requests))
		copy(preparedRequests, requests)
		for index, row := range guarded {
			preparedRequests[index].Text = row.Body
		}
		return PreparedPromptBatch{
			Requests:     preparedRequests,
			PromptTokens: promptTokens,
			Truncated:    truncated,
			ResultMode:   promptResultBinary,
		}, nil
	case plugin.JudgeKindChoice, plugin.JudgeKindScore:
		if len(requests) != 1 {
			return PreparedPromptBatch{}, errors.New("laya: choice/score preparation accepts exactly one request")
		}
		request := requests[0]
		request.Options = cloneStrings(request.Options)
		if err := validateOptionGuard(request.Options, cfg, counter); err != nil {
			return PreparedPromptBatch{}, err
		}
		if len(request.Options) == 0 {
			return PreparedPromptBatch{}, errors.New("laya: choice/score request requires options")
		}
		rows := make([]guardRow, len(request.Options))
		for index, option := range request.Options {
			rows[index] = guardRow{Body: request.Text, Criteria: request.Criteria, Suffix: option}
		}
		guarded, promptTokens, truncated, err := guardRows(rows, cfg, counter)
		if err != nil {
			return PreparedPromptBatch{}, err
		}
		body := guarded[0].Body
		for _, row := range guarded[1:] {
			if len([]rune(row.Body)) < len([]rune(body)) {
				body = row.Body
			}
		}
		request.Text = body
		return PreparedPromptBatch{
			Requests:     []InferenceRequest{request},
			PromptTokens: promptTokens,
			Truncated:    truncated,
			ResultMode:   promptResultOption,
		}, nil
	default:
		return PreparedPromptBatch{}, fmt.Errorf("laya: unsupported judge kind %q", requests[0].Kind)
	}
}

func validatePreparedPlan(plan PreparedPromptBatch, cfg Config) error {
	normalized, err := normalizeConfigForGuards(cfg)
	if err != nil {
		return err
	}
	cfg = normalized
	if len(plan.Requests) == 0 {
		return errors.New("laya: prepared prompt plan is empty")
	}
	if plan.PromptTokens < 0 || plan.PromptTokens > cfg.MaxInputTokens {
		return &GuardError{Message: fmt.Sprintf(
			"laya: prepared prompt has %d tokens, exceeding max_input_tokens=%d",
			plan.PromptTokens, cfg.MaxInputTokens,
		)}
	}
	if len(plan.Rows) > 0 {
		maxTokens := 0
		for index, row := range plan.Rows {
			if len(row.IDs) > cfg.MaxInputTokens {
				return &GuardError{Message: fmt.Sprintf(
					"laya: prepared row %d has %d tokens, exceeding max_input_tokens=%d",
					index, len(row.IDs), cfg.MaxInputTokens,
				)}
			}
			if row.MaskPos < 0 || row.MaskPos >= len(row.IDs) {
				return fmt.Errorf("laya: prepared row %d has invalid mask position %d", index, row.MaskPos)
			}
			if len(row.TargetIDs) == 0 {
				return fmt.Errorf("laya: prepared row %d has no target token IDs", index)
			}
			if len(row.IDs) > maxTokens {
				maxTokens = len(row.IDs)
			}
		}
		if plan.PromptTokens != maxTokens {
			return fmt.Errorf("laya: prepared prompt_tokens=%d does not match longest prepared row %d", plan.PromptTokens, maxTokens)
		}
	}
	return nil
}

func sequenceOptions(req plugin.JudgeRequest, scale []string) []string {
	switch req.Kind {
	case plugin.JudgeKindChoice:
		return req.Options
	case plugin.JudgeKindScore:
		return scale
	default:
		return nil
	}
}

func (e *Evaluator) scoreScale(req plugin.JudgeRequest) []string {
	if req.Kind != plugin.JudgeKindScore {
		return nil
	}
	if len(req.Options) > 0 {
		return req.Options
	}
	return e.cfg.DefaultScoreScale
}

func (e *Evaluator) inferAnswerFromPlan(ctx context.Context, req plugin.JudgeRequest, backend InferenceBackend, plan PreparedPromptBatch, labels []string) (*plugin.JudgeAnswer, error) {
	temperature := effectiveTemperature(e.cfg)
	switch req.Kind {
	case plugin.JudgeKindNoul:
		logitBatches, err := inferBinaryBatches(ctx, backend, plan)
		if err != nil {
			return nil, err
		}
		if len(req.Questions) == 0 {
			if len(logitBatches) != 1 {
				return nil, fmt.Errorf("laya: noul backend returned %d results for one question", len(logitBatches))
			}
			probability, err := CalibrateBinary(logitBatches[0][0], logitBatches[0][1], temperature)
			if err != nil {
				return nil, err
			}
			return &plugin.JudgeAnswer{Prob: &plugin.ProbAnswer{Prob: &probability}}, nil
		}
		keys := make([]string, 0, len(req.Questions))
		for key := range req.Questions {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		if len(logitBatches) != len(keys) {
			return nil, fmt.Errorf("laya: noul backend returned %d results for %d questions", len(logitBatches), len(keys))
		}
		probs := make(map[string]float64, len(keys))
		for index, key := range keys {
			probability, err := CalibrateBinary(logitBatches[index][0], logitBatches[index][1], temperature)
			if err != nil {
				return nil, err
			}
			probs[key] = probability
		}
		return &plugin.JudgeAnswer{Prob: &plugin.ProbAnswer{Probs: probs}}, nil
	case plugin.JudgeKindChoice:
		logits, err := inferOptionLogits(ctx, backend, plan, len(labels))
		if err != nil {
			return nil, err
		}
		if len(logits) != len(labels) {
			return nil, fmt.Errorf("laya: choice backend returned %d logits for %d options", len(logits), len(labels))
		}
		answer, err := CalibrateChoice(labels, logits, temperature)
		if err != nil {
			return nil, err
		}
		return &plugin.JudgeAnswer{Class: &answer}, nil
	case plugin.JudgeKindScore:
		logits, err := inferOptionLogits(ctx, backend, plan, len(labels))
		if err != nil {
			return nil, err
		}
		if len(logits) != len(labels) {
			return nil, fmt.Errorf("laya: score backend returned %d logits for %d scale labels", len(logits), len(labels))
		}
		answer, err := CalibrateScore(labels, logits, temperature)
		if err != nil {
			return nil, err
		}
		return &plugin.JudgeAnswer{Score: &answer}, nil
	default:
		return nil, fmt.Errorf("laya: unsupported judge kind %q", req.Kind)
	}
}

func inferBinaryBatches(ctx context.Context, backend InferenceBackend, plan PreparedPromptBatch) ([][]float64, error) {
	if prepared, ok := backend.(PreparedInferenceBackend); ok && len(plan.Rows) > 0 {
		logitBatches, err := prepared.InferPrepared(ctx, plan.Requests, plan)
		if err != nil {
			return nil, err
		}
		if len(logitBatches) != len(plan.Requests) {
			return nil, fmt.Errorf("laya: noul batch backend returned %d results for %d questions", len(logitBatches), len(plan.Requests))
		}
		for index, logits := range logitBatches {
			if len(logits) != 2 {
				return nil, fmt.Errorf("laya: noul batch backend returned %d logits for question %d, want 2", len(logits), index)
			}
		}
		return logitBatches, nil
	}
	if len(plan.Requests) == 1 {
		logits, err := backend.Infer(ctx, plan.Requests[0])
		if err != nil {
			return nil, err
		}
		if len(logits) != 2 {
			return nil, fmt.Errorf("laya: noul backend returned %d logits, want 2", len(logits))
		}
		return [][]float64{logits}, nil
	}
	if batchBackend, ok := backend.(BatchInferenceBackend); ok {
		logitBatches, err := batchBackend.InferBatch(ctx, plan.Requests)
		if err != nil {
			return nil, err
		}
		if len(logitBatches) != len(plan.Requests) {
			return nil, fmt.Errorf("laya: noul batch backend returned %d results for %d questions", len(logitBatches), len(plan.Requests))
		}
		for index, logits := range logitBatches {
			if len(logits) != 2 {
				return nil, fmt.Errorf("laya: noul batch backend returned %d logits for question %d, want 2", len(logits), index)
			}
		}
		return logitBatches, nil
	}
	logitBatches := make([][]float64, len(plan.Requests))
	for index, request := range plan.Requests {
		logits, err := backend.Infer(ctx, request)
		if err != nil {
			return nil, err
		}
		if len(logits) != 2 {
			return nil, fmt.Errorf("laya: noul backend returned %d logits, want 2", len(logits))
		}
		logitBatches[index] = logits
	}
	return logitBatches, nil
}

func inferOptionLogits(ctx context.Context, backend InferenceBackend, plan PreparedPromptBatch, optionCount int) ([]float64, error) {
	if prepared, ok := backend.(PreparedInferenceBackend); ok && len(plan.Rows) > 0 {
		targetLogits, err := prepared.InferPrepared(ctx, plan.Requests, plan)
		if err != nil {
			return nil, err
		}
		if len(targetLogits) != optionCount {
			return nil, fmt.Errorf("laya: option backend returned %d rows for %d options", len(targetLogits), optionCount)
		}
		odds := make([]float64, len(targetLogits))
		for index, logits := range targetLogits {
			if len(logits) != 2 {
				return nil, fmt.Errorf("laya: option row %d returned %d target logits, want [yes, no]", index, len(logits))
			}
			odds[index] = logits[0] - logits[1]
		}
		return odds, nil
	}
	if len(plan.Requests) != 1 {
		return nil, errors.New("laya: option inference requires exactly one request")
	}
	return backend.Infer(ctx, plan.Requests[0])
}

func (e *Evaluator) nowTime() time.Time {
	if e.now != nil {
		if observed := e.now(); !observed.IsZero() {
			return observed
		}
	}
	return time.Now()
}

func (e *Evaluator) finalize(req plugin.JudgeRequest, evalCtx context.Context, env plugin.JudgeResultEnvelope, promptTokens int, start time.Time) plugin.JudgeResultEnvelope {
	if errors.Is(evalCtx.Err(), context.DeadlineExceeded) {
		return e.timeoutEnvelope(req, env.PromptTokens, start)
	}
	if err := env.Validate(); err != nil {
		return e.errorEnvelope(req, "laya: invalid result envelope: "+err.Error(), promptTokens, start)
	}
	return env
}

func (e *Evaluator) contextEnvelope(req plugin.JudgeRequest, err error, promptTokens int, start time.Time) plugin.JudgeResultEnvelope {
	if errors.Is(err, context.DeadlineExceeded) {
		return e.timeoutEnvelope(req, promptTokens, start)
	}
	return e.errorEnvelope(req, "laya: judge request canceled", promptTokens, start)
}

func (e *Evaluator) timeoutEnvelope(req plugin.JudgeRequest, promptTokens int, start time.Time) plugin.JudgeResultEnvelope {
	return e.resultEnvelope(req, plugin.JudgeOutcomeTimeout, nil, "laya: judge request timed out", promptTokens, start)
}

func (e *Evaluator) errorEnvelope(req plugin.JudgeRequest, message string, promptTokens int, start time.Time) plugin.JudgeResultEnvelope {
	return e.resultEnvelope(req, plugin.JudgeOutcomeError, nil, message, promptTokens, start)
}

func (e *Evaluator) resultEnvelope(req plugin.JudgeRequest, outcome plugin.JudgeOutcome, answer *plugin.JudgeAnswer, message string, promptTokens int, start time.Time) plugin.JudgeResultEnvelope {
	observed := e.nowTime()
	latency := observed.Sub(start).Milliseconds()
	if latency < 0 {
		latency = 0
	}
	if promptTokens < 0 {
		promptTokens = 0
	}
	return plugin.JudgeResultEnvelope{
		OperationID:  req.OperationID,
		Model:        e.cfg.Model,
		Outcome:      outcome,
		Answer:       answer,
		ErrorMessage: message,
		LatencyMS:    latency,
		PromptTokens: promptTokens,
		ObservedAt:   observed,
	}
}

// optionClozeSuffix embeds the complete candidate description before the mask
// and asks a shared yes/no question. This avoids conditioning each row on a
// visible answer token and makes the binary evidence comparable across rows.
func optionClozeSuffix(candidate string) string {
	return "\nCandidate answer: " + candidate + "\nDoes this candidate answer the request? Answer yes or no."
}

type promptBodyPlan struct {
	Body      string
	BodyIDs   []int64
	Truncated bool
}

func fitPromptBody(tok promptTokenizer, text string, maxBodyTokens int) (promptBodyPlan, error) {
	if maxBodyTokens < 0 {
		return promptBodyPlan{}, &GuardError{Message: fmt.Sprintf(
			"laya: fixed prompt content leaves no token budget for the body (max_input_tokens is too small)",
		)}
	}
	runes := []rune(text)
	countFor := func(prefix []rune) (int, []int64, error) {
		ids, err := tok.Encode(string(prefix))
		if err != nil {
			return 0, nil, err
		}
		return len(ids), ids, nil
	}
	bodyTokens, bodyIDs, err := countFor(runes)
	if err != nil {
		return promptBodyPlan{}, err
	}
	if bodyTokens <= maxBodyTokens {
		return promptBodyPlan{Body: text, BodyIDs: bodyIDs}, nil
	}
	low, high := 0, len(runes)
	for low < high {
		mid := (low + high + 1) / 2
		tokens, _, midErr := countFor(runes[:mid])
		if midErr != nil {
			return promptBodyPlan{}, midErr
		}
		if tokens <= maxBodyTokens {
			low = mid
		} else {
			high = mid - 1
		}
	}
	for low < len(runes) {
		tokens, _, probeErr := countFor(runes[:low+1])
		if probeErr != nil {
			return promptBodyPlan{}, probeErr
		}
		if tokens > maxBodyTokens {
			break
		}
		low++
	}
	body := string(runes[:low])
	tokens, ids, err := countFor([]rune(body))
	if err != nil {
		return promptBodyPlan{}, err
	}
	if tokens > maxBodyTokens {
		return promptBodyPlan{}, &GuardError{Message: "laya: unable to truncate prompt body within max_input_tokens"}
	}
	return promptBodyPlan{Body: body, BodyIDs: ids, Truncated: true}, nil
}

func buildPromptRow(clsID, sepID, maskID int64, bodyIDs, fixedIDs, targetIDs []int64) PromptTokenRow {
	ids := make([]int64, 0, len(bodyIDs)+len(fixedIDs)+framingTokenOverhead)
	ids = append(ids, clsID)
	ids = append(ids, bodyIDs...)
	ids = append(ids, sepID)
	ids = append(ids, fixedIDs...)
	ids = append(ids, maskID)
	maskPos := len(ids) - 1
	ids = append(ids, sepID)
	return PromptTokenRow{
		IDs:       ids,
		MaskPos:   maskPos,
		TargetIDs: append([]int64(nil), targetIDs...),
	}
}

func appendTokenIDs(parts ...[]int64) []int64 {
	total := 0
	for _, part := range parts {
		total += len(part)
	}
	out := make([]int64, 0, total)
	for _, part := range parts {
		out = append(out, part...)
	}
	return out
}

func equalInt64Slices(left, right []int64) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

// planTokenPrompts applies the exact token budget, option bound, and cardinality
// checks to the tokenizer rows that will be submitted to the model. Nothing in
// this plan is clamped again by an inference backend.
func planTokenPrompts(tok promptTokenizer, requests []InferenceRequest, cfg Config) (PreparedPromptBatch, error) {
	if tok == nil {
		return PreparedPromptBatch{}, errors.New("laya: token-aware prompt planning requires a tokenizer")
	}
	normalized, err := normalizeConfigForGuards(cfg)
	if err != nil {
		return PreparedPromptBatch{}, err
	}
	cfg = normalized
	if len(requests) == 0 {
		return PreparedPromptBatch{}, errors.New("laya: no inference requests to prepare")
	}
	clsID, sepID, maskID, err := tok.SpecialTokenIDs()
	if err != nil {
		return PreparedPromptBatch{}, err
	}
	yesID, noID, err := tok.VerbalizerIDs()
	if err != nil {
		return PreparedPromptBatch{}, err
	}
	targetIDs := []int64{yesID, noID}

	switch requests[0].Kind {
	case plugin.JudgeKindNoul:
		rows := make([]PromptTokenRow, len(requests))
		preparedRequests := make([]InferenceRequest, len(requests))
		copy(preparedRequests, requests)
		maxTokens := 0
		anyTruncated := false
		for index, request := range requests {
			if request.Kind != plugin.JudgeKindNoul {
				return PreparedPromptBatch{}, fmt.Errorf("laya: mixed judge kind %q in noul batch", request.Kind)
			}
			criteriaIDs, err := tok.Encode(request.Criteria)
			if err != nil {
				return PreparedPromptBatch{}, fmt.Errorf("laya: encode criteria for row %d: %w", index, err)
			}
			questionIDs, err := tok.Encode(request.Question)
			if err != nil {
				return PreparedPromptBatch{}, fmt.Errorf("laya: encode question for row %d: %w", index, err)
			}
			fixedIDs := appendTokenIDs(criteriaIDs, questionIDs)
			fixedTokens := framingTokenOverhead + len(fixedIDs)
			if fixedTokens > cfg.MaxInputTokens {
				return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
					"laya: fixed prompt content for row %d requires %d tokens, exceeding max_input_tokens=%d",
					index, fixedTokens, cfg.MaxInputTokens,
				)}
			}
			bodyTokens, _, err := encodeAndCount(tok, request.Text)
			if err != nil {
				return PreparedPromptBatch{}, err
			}
			total := fixedTokens + bodyTokens
			if total > cfg.MaxInputTokens && cfg.OnOverflow == overflowReject {
				return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
					"laya: prompt row %d has %d tokens, exceeding max_input_tokens=%d",
					index, total, cfg.MaxInputTokens,
				)}
			}
			bodyPlan := promptBodyPlan{Body: request.Text}
			if total > cfg.MaxInputTokens {
				bodyPlan, err = fitPromptBody(tok, request.Text, cfg.MaxInputTokens-fixedTokens)
				if err != nil {
					return PreparedPromptBatch{}, err
				}
				anyTruncated = true
			} else {
				bodyPlan.BodyIDs, err = tok.Encode(request.Text)
				if err != nil {
					return PreparedPromptBatch{}, err
				}
			}
			row := buildPromptRow(clsID, sepID, maskID, bodyPlan.BodyIDs, fixedIDs, targetIDs)
			if len(row.IDs) > cfg.MaxInputTokens {
				return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
					"laya: prepared row %d has %d tokens, exceeding max_input_tokens=%d",
					index, len(row.IDs), cfg.MaxInputTokens,
				)}
			}
			rows[index] = row
			preparedRequests[index].Text = bodyPlan.Body
			if len(row.IDs) > maxTokens {
				maxTokens = len(row.IDs)
			}
		}
		return PreparedPromptBatch{
			Requests:     preparedRequests,
			Rows:         rows,
			PromptTokens: maxTokens,
			Truncated:    anyTruncated,
			ResultMode:   promptResultBinary,
		}, nil
	case plugin.JudgeKindChoice, plugin.JudgeKindScore:
		if len(requests) != 1 {
			return PreparedPromptBatch{}, errors.New("laya: choice/score preparation accepts exactly one request")
		}
		request := requests[0]
		request.Options = cloneStrings(request.Options)
		if len(request.Options) == 0 {
			return PreparedPromptBatch{}, errors.New("laya: choice/score request requires options")
		}
		if len(request.Options) > cfg.MaxOptions {
			return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
				"laya: %d options exceed max_options=%d; split into coarse-then-fine two-level judge",
				len(request.Options), cfg.MaxOptions,
			)}
		}
		criteriaIDs, err := tok.Encode(request.Criteria)
		if err != nil {
			return PreparedPromptBatch{}, fmt.Errorf("laya: encode criteria: %w", err)
		}
		fixedPerOption := make([][]int64, len(request.Options))
		maxFixedTokens := 0
		for index, option := range request.Options {
			if strings.TrimSpace(option) == "" {
				return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf("laya: option %d must not be blank", index)}
			}
			optionIDs, err := tok.Encode(option)
			if err != nil {
				return PreparedPromptBatch{}, fmt.Errorf("laya: encode option %d: %w", index, err)
			}
			if len(optionIDs) > cfg.MaxOptionTokens {
				return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
					"laya: option %d has %d tokens, exceeding max_option_tokens=%d",
					index, len(optionIDs), cfg.MaxOptionTokens,
				)}
			}
			suffixIDs, err := tok.Encode(optionClozeSuffix(option))
			if err != nil {
				return PreparedPromptBatch{}, fmt.Errorf("laya: encode option %d prompt: %w", index, err)
			}
			fixed := appendTokenIDs(criteriaIDs, suffixIDs)
			fixedPerOption[index] = fixed
			if framingTokenOverhead+len(fixed) > cfg.MaxInputTokens {
				return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
					"laya: fixed prompt content for option %d requires %d tokens, exceeding max_input_tokens=%d",
					index, framingTokenOverhead+len(fixed), cfg.MaxInputTokens,
				)}
			}
			if len(fixed) > maxFixedTokens {
				maxFixedTokens = len(fixed)
			}
		}
		bodyTokens, _, err := encodeAndCount(tok, request.Text)
		if err != nil {
			return PreparedPromptBatch{}, err
		}
		hasOverflow := framingTokenOverhead+maxFixedTokens+bodyTokens > cfg.MaxInputTokens
		if hasOverflow && cfg.OnOverflow == overflowReject {
			return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
				"laya: prompt row requires %d tokens, exceeding max_input_tokens=%d",
				framingTokenOverhead+maxFixedTokens+bodyTokens, cfg.MaxInputTokens,
			)}
		}
		bodyPlan := promptBodyPlan{Body: request.Text}
		anyTruncated := false
		if hasOverflow {
			bodyPlan, err = fitPromptBody(tok, request.Text, cfg.MaxInputTokens-framingTokenOverhead-maxFixedTokens)
			if err != nil {
				return PreparedPromptBatch{}, err
			}
			anyTruncated = true
		} else {
			bodyPlan.BodyIDs, err = tok.Encode(request.Text)
			if err != nil {
				return PreparedPromptBatch{}, err
			}
		}
		rows := make([]PromptTokenRow, len(request.Options))
		maxTokens := 0
		for index, fixed := range fixedPerOption {
			row := buildPromptRow(clsID, sepID, maskID, bodyPlan.BodyIDs, fixed, targetIDs)
			if len(row.IDs) > cfg.MaxInputTokens {
				return PreparedPromptBatch{}, &GuardError{Message: fmt.Sprintf(
					"laya: prepared option row %d has %d tokens, exceeding max_input_tokens=%d",
					index, len(row.IDs), cfg.MaxInputTokens,
				)}
			}
			rows[index] = row
			if len(row.IDs) > maxTokens {
				maxTokens = len(row.IDs)
			}
		}
		request.Text = bodyPlan.Body
		return PreparedPromptBatch{
			Requests:     []InferenceRequest{request},
			Rows:         rows,
			PromptTokens: maxTokens,
			Truncated:    anyTruncated,
			ResultMode:   promptResultOption,
		}, nil
	default:
		return PreparedPromptBatch{}, fmt.Errorf("laya: unsupported judge kind %q", requests[0].Kind)
	}
}

func encodeAndCount(tok promptTokenizer, text string) (int, []int64, error) {
	ids, err := tok.Encode(text)
	if err != nil {
		return 0, nil, err
	}
	return len(ids), ids, nil
}

type tensorDType string

const (
	tensorDTypeFloat32  tensorDType = "float32"
	tensorDTypeFloat64  tensorDType = "float64"
	tensorDTypeFloat16  tensorDType = "float16"
	tensorDTypeBFloat16 tensorDType = "bfloat16"

	maxFullLogitsElements = int64(64 << 20)
)

type tensorMetadata struct {
	Name  string
	Dims  []int64
	DType tensorDType
}

type logitOutputLayout struct {
	Compact     bool
	Shape       []int64
	Elements    int64
	TargetCount int
	DType       tensorDType
}

func (l logitOutputLayout) elementBytes() int64 {
	switch l.DType {
	case tensorDTypeFloat16, tensorDTypeBFloat16:
		return 2
	case tensorDTypeFloat32:
		return 4
	case tensorDTypeFloat64:
		return 8
	default:
		return 0
	}
}

func isCompactOutputName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	hasMasked := strings.Contains(lower, "mask") || strings.Contains(lower, "select") || strings.Contains(lower, "target")
	return hasMasked && (strings.Contains(lower, "logit") || strings.Contains(lower, "score"))
}

func tensorDTypeSupported(dtype tensorDType) bool {
	switch dtype {
	case tensorDTypeFloat16, tensorDTypeBFloat16, tensorDTypeFloat32, tensorDTypeFloat64:
		return true
	default:
		return false
	}
}

func dimMatches(dim int64, expected int64) bool {
	return dim <= 0 || dim == expected
}

// validateORTModelProfile fails preparation early when the model output
// contract cannot serve the maximum advertised batch within the bounded output
// allocation limit for the configured input window.
func validateORTModelProfile(info tensorMetadata, cfg Config, vocabSize int64) error {
	maxTokens := cfg.MaxInputTokens
	if maxTokens == 0 {
		maxTokens = defaultMaxInputTokens
	}
	if _, err := planLogitOutputLayout(info, maxBatchQuestions, maxTokens, 2, vocabSize); err != nil {
		return fmt.Errorf(
			"laya: model output profile cannot serve the advertised batch capacity (batch=%d, max_input_tokens=%d): %w",
			maxBatchQuestions, maxTokens, err,
		)
	}
	return nil
}

// planLogitOutputLayout validates the model's output dtype/shape and keeps the
// allocated output bounded. Compact exports return only masked target logits;
// full vocabulary exports are allowed only below an explicit element cap so a
// supported batch can never trigger multi-GiB allocations.
func planLogitOutputLayout(info tensorMetadata, batchSize, seqLen, targetCount int, vocabSize int64) (logitOutputLayout, error) {
	if !tensorDTypeSupported(info.DType) {
		return logitOutputLayout{}, fmt.Errorf("laya: unsupported onnx logits dtype %q", info.DType)
	}
	if batchSize <= 0 || seqLen <= 0 || targetCount <= 0 {
		return logitOutputLayout{}, fmt.Errorf("laya: invalid output plan batch=%d seq=%d targets=%d", batchSize, seqLen, targetCount)
	}
	targets := int64(targetCount)
	batch := int64(batchSize)
	seq := int64(seqLen)
	switch len(info.Dims) {
	case 2:
		if !dimMatches(info.Dims[0], batch) || !dimMatches(info.Dims[1], targets) {
			return logitOutputLayout{}, fmt.Errorf(
				"laya: compact onnx output %q shape %v does not match [batch=%d, targets=%d]",
				info.Name, info.Dims, batchSize, targetCount,
			)
		}
		return logitOutputLayout{
			Compact:     true,
			Shape:       []int64{batch, targets},
			Elements:    batch * targets,
			TargetCount: targetCount,
			DType:       info.DType,
		}, nil
	case 3:
		if isCompactOutputName(info.Name) || (info.Dims[1] == 1 && (info.Dims[2] <= 0 || info.Dims[2] == targets)) {
			if !dimMatches(info.Dims[0], batch) || (info.Dims[1] > 0 && info.Dims[1] != 1) || !dimMatches(info.Dims[2], targets) {
				return logitOutputLayout{}, fmt.Errorf(
					"laya: compact masked onnx output %q shape %v does not match [batch=%d, 1, targets=%d]",
					info.Name, info.Dims, batchSize, targetCount,
				)
			}
			return logitOutputLayout{
				Compact:     true,
				Shape:       []int64{batch, 1, targets},
				Elements:    batch * targets,
				TargetCount: targetCount,
				DType:       info.DType,
			}, nil
		}
		vocab := info.Dims[2]
		if vocab <= 0 {
			vocab = vocabSize
		}
		if vocab <= 0 {
			return logitOutputLayout{}, fmt.Errorf("laya: cannot determine vocabulary size for onnx output %q shape %v", info.Name, info.Dims)
		}
		if !dimMatches(info.Dims[0], batch) || !dimMatches(info.Dims[1], seq) {
			return logitOutputLayout{}, fmt.Errorf(
				"laya: full onnx logits output %q shape %v does not match batch/seq [%d, %d]",
				info.Name, info.Dims, batchSize, seqLen,
			)
		}
		if batch > maxFullLogitsElements/seq {
			return logitOutputLayout{}, fmt.Errorf(
				"laya: full vocabulary logits for batch=%d seq=%d vocab=%d exceed the bounded output limit; export masked/selected target logits",
				batchSize, seqLen, vocab,
			)
		}
		elements := batch * seq
		if elements > maxFullLogitsElements/vocab {
			return logitOutputLayout{}, fmt.Errorf(
				"laya: full vocabulary logits for batch=%d seq=%d vocab=%d exceed the bounded output limit; export masked/selected target logits",
				batchSize, seqLen, vocab,
			)
		}
		elements *= vocab
		return logitOutputLayout{
			Compact:     false,
			Shape:       []int64{batch, seq, vocab},
			Elements:    elements,
			TargetCount: targetCount,
			DType:       info.DType,
		}, nil
	default:
		return logitOutputLayout{}, fmt.Errorf(
			"laya: unsupported onnx logits rank %d for output %q (want compact rank 2/3 or full [batch, seq, vocab])",
			len(info.Dims), info.Name,
		)
	}
}

type targetLogitReader interface {
	Element(index int64) (float64, error)
}

type logitBuffer struct {
	DType    tensorDType
	Shape    []int64
	Elements int64
	f32      []float32
	f64      []float64
	raw      []byte
}

func allocateLogitBuffer(layout logitOutputLayout) (*logitBuffer, error) {
	if layout.Elements <= 0 {
		return nil, fmt.Errorf("laya: invalid output element count %d", layout.Elements)
	}
	buffer := &logitBuffer{
		DType:    layout.DType,
		Shape:    append([]int64(nil), layout.Shape...),
		Elements: layout.Elements,
	}
	switch layout.DType {
	case tensorDTypeFloat32:
		buffer.f32 = make([]float32, layout.Elements)
	case tensorDTypeFloat64:
		buffer.f64 = make([]float64, layout.Elements)
	case tensorDTypeFloat16, tensorDTypeBFloat16:
		buffer.raw = make([]byte, layout.Elements*2)
	default:
		return nil, fmt.Errorf("laya: unsupported onnx logits dtype %q", layout.DType)
	}
	return buffer, nil
}

func (b *logitBuffer) Element(index int64) (float64, error) {
	if b == nil || index < 0 || index >= b.Elements {
		return 0, fmt.Errorf("laya: logits index %d is outside output length %d", index, b.elements())
	}
	switch b.DType {
	case tensorDTypeFloat32:
		return float64(b.f32[index]), nil
	case tensorDTypeFloat64:
		return b.f64[index], nil
	case tensorDTypeFloat16:
		bits := binary.LittleEndian.Uint16(b.raw[index*2 : index*2+2])
		return halfBitsToFloat64(bits), nil
	case tensorDTypeBFloat16:
		bits := binary.LittleEndian.Uint16(b.raw[index*2 : index*2+2])
		return float64(math.Float32frombits(uint32(bits) << 16)), nil
	default:
		return 0, fmt.Errorf("laya: unsupported logits dtype %q", b.DType)
	}
}

func (b *logitBuffer) elements() int64 {
	if b == nil {
		return 0
	}
	return b.Elements
}

func halfBitsToFloat64(bits uint16) float64 {
	sign := uint32(bits>>15) & 1
	exponent := uint32(bits>>10) & 0x1f
	fraction := uint32(bits) & 0x3ff
	var value float32
	switch exponent {
	case 0:
		if fraction == 0 {
			value = math.Float32frombits(sign << 31)
		} else {
			exponent32 := uint32(127 - 15 + 1)
			for fraction&0x400 == 0 {
				fraction <<= 1
				exponent32--
			}
			fraction &= 0x3ff
			value = math.Float32frombits(sign<<31 | exponent32<<23 | fraction<<13)
		}
	case 0x1f:
		value = math.Float32frombits(sign<<31 | 0xff<<23 | fraction<<13)
	default:
		value = math.Float32frombits(sign<<31 | (exponent+112)<<23 | fraction<<13)
	}
	return float64(value)
}

type promptTargetSpec struct {
	MaskPos   int
	TargetIDs []int64
}

func extractTargetLogits(reader targetLogitReader, layout logitOutputLayout, rows []promptTargetSpec) ([][]float64, error) {
	if reader == nil {
		return nil, errors.New("laya: logit reader is nil")
	}
	batchSize := int(layout.Shape[0])
	if batchSize != len(rows) {
		return nil, fmt.Errorf("laya: output batch %d does not match %d prepared rows", batchSize, len(rows))
	}
	results := make([][]float64, len(rows))
	for batchIndex, row := range rows {
		if len(row.TargetIDs) != layout.TargetCount {
			return nil, fmt.Errorf(
				"laya: row %d has %d target IDs, output layout expects %d",
				batchIndex, len(row.TargetIDs), layout.TargetCount,
			)
		}
		values := make([]float64, len(row.TargetIDs))
		for targetIndex, targetID := range row.TargetIDs {
			var offset int64
			if layout.Compact {
				offset = int64(batchIndex)*int64(layout.TargetCount) + int64(targetIndex)
			} else {
				if len(layout.Shape) != 3 {
					return nil, fmt.Errorf("laya: full logits layout must be rank 3, got %v", layout.Shape)
				}
				seqLen := layout.Shape[1]
				vocab := layout.Shape[2]
				if row.MaskPos < 0 || int64(row.MaskPos) >= seqLen {
					return nil, fmt.Errorf("laya: mask position %d is outside sequence length %d", row.MaskPos, seqLen)
				}
				if targetID < 0 || targetID >= vocab {
					return nil, fmt.Errorf("laya: target token %d is outside vocab size %d", targetID, vocab)
				}
				offset = (int64(batchIndex)*seqLen+int64(row.MaskPos))*vocab + targetID
			}
			value, err := reader.Element(offset)
			if err != nil {
				return nil, err
			}
			if err := validateFinite(fmt.Sprintf("logit[%d][%d]", batchIndex, targetIndex), value); err != nil {
				return nil, err
			}
			values[targetIndex] = value
		}
		results[batchIndex] = values
	}
	return results, nil
}

type cancellableRunControl struct {
	terminate func() error
	cleanup   func()
}

type cancellableRunSetup func() (cancellableRunControl, func() error, error)

// serializedCancellableRunner serializes native runs with cancellable queue
// acquisition and connects each active run's context to a termination hook.
type serializedCancellableRunner struct {
	slot chan struct{}
}

func newSerializedCancellableRunner() *serializedCancellableRunner {
	return &serializedCancellableRunner{slot: make(chan struct{}, 1)}
}

func (r *serializedCancellableRunner) Run(ctx context.Context, setup cancellableRunSetup) error {
	select {
	case r.slot <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-r.slot
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-r.slot }()
	if err := ctx.Err(); err != nil {
		return err
	}
	return executeCancellableRun(ctx, setup)
}

func executeCancellableRun(ctx context.Context, setup cancellableRunSetup) error {
	control, run, err := setup()
	if err != nil {
		return err
	}
	if control.cleanup != nil {
		defer control.cleanup()
	}
	stopWatcher := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			if control.terminate != nil {
				_ = control.terminate()
			}
		case <-stopWatcher:
		}
	}()
	runErr := run()
	close(stopWatcher)
	<-watcherDone
	if runErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return runErr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return nil
}
