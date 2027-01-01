package judgepool_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/judgepool"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

var poolFixedTime = time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)

type fakeEvaluator struct {
	kind     string
	calls    atomic.Int32
	mu       sync.Mutex
	received []spi.JudgeRequest
	fn       func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error)
}

func (f *fakeEvaluator) Kind() string {
	if f.kind == "" {
		return "fixture"
	}
	return f.kind
}

func (f *fakeEvaluator) Evaluate(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
	f.calls.Add(1)
	f.mu.Lock()
	f.received = append(f.received, req)
	f.mu.Unlock()
	if f.fn != nil {
		return f.fn(ctx, req)
	}
	return answeredEnvelope(req, 0.9), nil
}

func (f *fakeEvaluator) receivedTexts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.received))
	for _, req := range f.received {
		out = append(out, req.Text)
	}
	return out
}

func answeredEnvelope(req spi.JudgeRequest, prob float64) protocol.JudgeResultEnvelope {
	p := prob
	return protocol.JudgeResultEnvelope{
		OperationID:  req.OperationID,
		Model:        req.Model,
		Outcome:      protocol.JudgeOutcomeAnswered,
		Answer:       &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Prob: &p}},
		ObservedAt:   poolFixedTime,
		PromptTokens: 3,
	}
}

func validRequest(text string) spi.JudgeRequest {
	return spi.JudgeRequest{
		OperationID: "op-1",
		Provider:    "fixture",
		JudgeType:   "fixture_noul",
		Kind:        spi.JudgeKindNoul,
		Model:       "gpt-4.1-2025-04-14",
		Execution:   spi.ExecutionPureNetworkIO,
		Text:        text,
		Causal: protocol.CausalEnvelope{
			ResourceKey:      "res-1",
			EventID:          "ev-1",
			OperationID:      "op-1",
			PlanRevision:     "rev-1",
			SnapshotRevision: 1,
			AuthzEpoch:       1,
		},
	}
}

func baseJob(eval spi.JudgeEvaluator, text string) judgepool.JudgeJob {
	return judgepool.JudgeJob{
		UnitID:       "unit-1",
		JudgeAddr:    "judge.fixture_noul.intent",
		ResourceKey:  "res-1",
		Request:      validRequest(text),
		Evaluator:    eval,
		EgressPolicy: policy.EgressPolicy{},
		EgressRequest: policy.EgressRequest{
			DirPath:             "/",
			EffectiveVisibility: store.VisibilityPublic,
			EndpointTrust:       policy.EndpointLocal,
			EndpointHost:        "localhost",
		},
	}
}

func newPool(t *testing.T, cfg judgepool.PoolConfig) *judgepool.Pool {
	t.Helper()
	pool, err := judgepool.NewPool(cfg)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = pool.Close(ctx)
	})
	return pool
}

func waitChan[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func TestJudgePool_Validation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		cfg  judgepool.PoolConfig
	}{
		{name: "zero concurrency", cfg: judgepool.PoolConfig{MaxConcurrency: 0}},
		{name: "negative concurrency", cfg: judgepool.PoolConfig{MaxConcurrency: -1}},
		{name: "negative cache", cfg: judgepool.PoolConfig{MaxConcurrency: 1, CacheSize: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if _, err := judgepool.NewPool(tc.cfg); err == nil {
				t.Fatalf("NewPool(%+v) succeeded, want error", tc.cfg)
			}
		})
	}
	defaults := judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 0, CacheSize: 0}
	pool, err := judgepool.NewPool(defaults)
	if err != nil {
		t.Fatalf("NewPool(default timeout): %v", err)
	}
	defer func() { _ = pool.Close(context.Background()) }()
}

func TestJudgePool_ConcurrencyLimitAndClose(t *testing.T) {
	t.Parallel()
	pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: 5 * time.Second, CacheSize: 0})

	var active, peak int
	var mu sync.Mutex
	started := make(chan struct{}, 6)
	release := make(chan struct{})
	eval := &fakeEvaluator{fn: func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		mu.Lock()
		active++
		if active > peak {
			peak = active
		}
		mu.Unlock()
		started <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		mu.Lock()
		active--
		mu.Unlock()
		return answeredEnvelope(req, 0.9), nil
	}}

	var doneWg sync.WaitGroup
	doneWg.Add(6)
	results := make(chan protocol.JudgeResultEnvelope, 6)
	for i := 0; i < 6; i++ {
		job := baseJob(eval, "hello")
		job.Request.OperationID = string(rune('a'+i)) + "-op"
		job.Request.Causal.OperationID = job.Request.OperationID
		if err := pool.Submit(context.Background(), job, func(env protocol.JudgeResultEnvelope) {
			results <- env
			doneWg.Done()
		}); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}
	waitChan(t, started, "first evaluator start")
	waitChan(t, started, "second evaluator start")
	select {
	case <-started:
		t.Fatal("third evaluator started while MaxConcurrency=2")
	default:
	}
	close(release)
	waitWg(t, &doneWg)
	close(results)
	count := 0
	for env := range results {
		if env.Outcome != protocol.JudgeOutcomeAnswered || env.Answer == nil {
			t.Fatalf("unexpected outcome: %+v", env)
		}
		count++
	}
	if count != 6 {
		t.Fatalf("completed %d jobs, want 6", count)
	}
	mu.Lock()
	gotPeak := peak
	mu.Unlock()
	if gotPeak != 2 {
		t.Fatalf("peak concurrency = %d, want 2", gotPeak)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := pool.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := pool.Submit(ctx, baseJob(eval, "after-close"), nil); !errors.Is(err, judgepool.ErrPoolClosed) {
		t.Fatalf("Submit after Close = %v, want ErrPoolClosed", err)
	}
	if err := pool.Close(ctx); err != nil {
		t.Fatalf("second Close = %v, want nil (idempotent)", err)
	}
}

func TestJudgePool_CloseCancelsBlockedEvaluation(t *testing.T) {
	t.Parallel()
	pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 5 * time.Second})
	entered := make(chan struct{})
	onDone := make(chan protocol.JudgeResultEnvelope, 1)
	eval := &fakeEvaluator{fn: func(ctx context.Context, _ spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		close(entered)
		<-ctx.Done()
		return protocol.JudgeResultEnvelope{}, ctx.Err()
	}}
	if err := pool.Submit(context.Background(), baseJob(eval, "block"), func(env protocol.JudgeResultEnvelope) {
		onDone <- env
	}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	waitChan(t, entered, "evaluator entry")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := pool.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	env := waitChan(t, onDone, "onDone callback")
	if env.Outcome == protocol.JudgeOutcomeAnswered {
		t.Fatalf("canceled evaluation returned answered: %+v", env)
	}
	if env.Answer != nil {
		t.Fatalf("canceled evaluation carried answer: %+v", env.Answer)
	}
}

func TestJudgePool_TimeoutAndNoCache(t *testing.T) {
	t.Parallel()
	pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 20 * time.Millisecond, CacheSize: 8})
	eval := &fakeEvaluator{fn: func(ctx context.Context, _ spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		<-ctx.Done()
		return protocol.JudgeResultEnvelope{}, ctx.Err()
	}}
	job := baseJob(eval, "slow")
	env := pool.EvaluateSync(context.Background(), job)
	if env.Outcome != protocol.JudgeOutcomeTimeout || env.Answer != nil {
		t.Fatalf("timeout outcome = %+v, want timeout with nil answer", env)
	}
	if eval.calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", eval.calls.Load())
	}
	// Timeout must never be cached: same input calls Evaluate again.
	env = pool.EvaluateSync(context.Background(), job)
	if env.Outcome != protocol.JudgeOutcomeTimeout {
		t.Fatalf("second timeout outcome = %+v", env)
	}
	if eval.calls.Load() != 2 {
		t.Fatalf("calls after second timeout = %d, want 2 (timeout must not cache)", eval.calls.Load())
	}
}

func TestJudgePool_CacheAnsweredOnlyAndKeyIsolation(t *testing.T) {
	t.Parallel()
	pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 2})
	eval := &fakeEvaluator{}
	job := baseJob(eval, "cached")

	first := pool.EvaluateSync(context.Background(), job)
	if first.Outcome != protocol.JudgeOutcomeAnswered || first.Answer == nil || first.Answer.Prob == nil {
		t.Fatalf("first outcome = %+v", first)
	}
	original := *first.Answer.Prob.Prob
	// Mutating the returned clone must not corrupt the cached envelope.
	*first.Answer.Prob.Prob = 0.01

	second := pool.EvaluateSync(context.Background(), job)
	if eval.calls.Load() != 1 {
		t.Fatalf("cache miss on identical input: calls = %d, want 1", eval.calls.Load())
	}
	if second.Answer == nil || second.Answer.Prob == nil || *second.Answer.Prob.Prob != original {
		t.Fatalf("cached answer mutated: %+v, want %v", second, original)
	}

	// Field-boundary collision resistance: Text="a|b", Criteria="c" vs Text="a", Criteria="b|c".
	left := baseJob(eval, "a|b")
	left.Request.Criteria = "c"
	right := baseJob(eval, "a")
	right.Request.Criteria = "b|c"
	pool.EvaluateSync(context.Background(), left)
	pool.EvaluateSync(context.Background(), right)
	if eval.calls.Load() != 3 {
		t.Fatalf("calls after boundary keys = %d, want 3", eval.calls.Load())
	}

	// Options order is canonicalized: same set in a different order hits cache.
	choiceA := baseJob(eval, "choice")
	choiceA.Request.Kind = spi.JudgeKindChoice
	choiceA.Request.Options = []string{"b", "a"}
	choiceB := choiceA
	choiceB.Request.Options = []string{"a", "b"}
	pool.EvaluateSync(context.Background(), choiceA)
	beforeChoice := eval.calls.Load()
	pool.EvaluateSync(context.Background(), choiceB)
	if eval.calls.Load() != beforeChoice {
		t.Fatalf("sorted options did not hit cache: calls %d -> %d", beforeChoice, eval.calls.Load())
	}

	// Non-Answered outcomes are never cached.
	failures := []struct {
		name string
		env  functionEnvelope
	}{
		{name: "error", env: func(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
			return protocol.JudgeResultEnvelope{OperationID: req.OperationID, Model: req.Model, Outcome: protocol.JudgeOutcomeError, ErrorMessage: "boom", ObservedAt: poolFixedTime}
		}},
		{name: "abstain", env: func(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
			return protocol.JudgeResultEnvelope{OperationID: req.OperationID, Model: req.Model, Outcome: protocol.JudgeOutcomeAbstain, ErrorMessage: "deny", ObservedAt: poolFixedTime}
		}},
	}
	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			specialEval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
				return tc.env(req), nil
			}}
			specialPool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 4})
			specialJob := baseJob(specialEval, "uncached-"+tc.name)
			_ = specialPool.EvaluateSync(context.Background(), specialJob)
			_ = specialPool.EvaluateSync(context.Background(), specialJob)
			if specialEval.calls.Load() != 2 {
				t.Fatalf("%s was cached: calls = %d, want 2", tc.name, specialEval.calls.Load())
			}
		})
	}
}

type functionEnvelope func(req spi.JudgeRequest) protocol.JudgeResultEnvelope

func TestJudgePool_CacheBoundedFIFOAndDisabled(t *testing.T) {
	t.Parallel()
	pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 2})
	eval := &fakeEvaluator{}
	for _, text := range []string{"a", "b", "c"} {
		pool.EvaluateSync(context.Background(), baseJob(eval, text))
	}
	if eval.calls.Load() != 3 {
		t.Fatalf("initial calls = %d, want 3", eval.calls.Load())
	}
	// "a" was evicted by FIFO when "c" was inserted.
	pool.EvaluateSync(context.Background(), baseJob(eval, "a"))
	if eval.calls.Load() != 4 {
		t.Fatalf("evicted key did not miss: calls = %d, want 4", eval.calls.Load())
	}
	// "c" is still cached.
	pool.EvaluateSync(context.Background(), baseJob(eval, "c"))
	if eval.calls.Load() != 4 {
		t.Fatalf("live key missed cache: calls = %d, want 4", eval.calls.Load())
	}

	disabled := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
	disabledEval := &fakeEvaluator{}
	job := baseJob(disabledEval, "same")
	disabled.EvaluateSync(context.Background(), job)
	disabled.EvaluateSync(context.Background(), job)
	if disabledEval.calls.Load() != 2 {
		t.Fatalf("CacheSize=0 cached results: calls = %d, want 2", disabledEval.calls.Load())
	}
}

func TestJudgePool_EgressAndLocalSafety(t *testing.T) {
	t.Parallel()

	t.Run("vault fence blocks external with zero evaluator calls", func(t *testing.T) {
		eval := &fakeEvaluator{}
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		job := baseJob(eval, "secret")
		job.EgressRequest.HasVaultFence = true
		job.EgressRequest.EndpointTrust = policy.EndpointExternalCloud
		job.EgressRequest.EndpointHost = "api.example.com"
		env := pool.EvaluateSync(context.Background(), job)
		if env.Outcome != protocol.JudgeOutcomeAbstain || env.Answer != nil {
			t.Fatalf("outcome = %+v, want abstain", env)
		}
		if !strings.Contains(env.ErrorMessage, "vault_fence") {
			t.Fatalf("error message = %q, want vault fence reason", env.ErrorMessage)
		}
		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator called %d times, want 0", eval.calls.Load())
		}
	})

	t.Run("private directory blocks external with zero evaluator calls", func(t *testing.T) {
		eval := &fakeEvaluator{}
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		job := baseJob(eval, "secret")
		job.EgressRequest.DirPath = "/secret"
		job.EgressRequest.EffectiveVisibility = store.VisibilityPrivate
		job.EgressRequest.EndpointTrust = policy.EndpointExternalCloud
		env := pool.EvaluateSync(context.Background(), job)
		if env.Outcome != protocol.JudgeOutcomeAbstain || env.Answer != nil {
			t.Fatalf("outcome = %+v, want abstain", env)
		}
		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator called %d times, want 0", eval.calls.Load())
		}
	})

	t.Run("allowed payload is redacted before evaluator", func(t *testing.T) {
		eval := &fakeEvaluator{}
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		payload := "please review token ghp_abcdefghijklmnopqrstuvwxyz0123456789 now"
		env := pool.EvaluateSync(context.Background(), baseJob(eval, payload))
		if env.Outcome != protocol.JudgeOutcomeAnswered {
			t.Fatalf("outcome = %+v, want answered", env)
		}
		texts := eval.receivedTexts()
		if len(texts) != 1 {
			t.Fatalf("received %d calls", len(texts))
		}
		if strings.Contains(texts[0], "ghp_") || !strings.Contains(texts[0], "[REDACTED]") {
			t.Fatalf("evaluator received unredacted payload: %q", texts[0])
		}
	})

	t.Run("complex offload blocked for non-nib evaluator", func(t *testing.T) {
		eval := &fakeEvaluator{kind: "fixture"}
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		job := baseJob(eval, "hello")
		job.Request.Execution = spi.ExecutionComplexOffload
		env := pool.EvaluateSync(context.Background(), job)
		if env.Outcome != protocol.JudgeOutcomeError || env.Answer != nil {
			t.Fatalf("outcome = %+v, want error", env)
		}
		if eval.calls.Load() != 0 {
			t.Fatalf("non-nib evaluator called %d times, want 0", eval.calls.Load())
		}
	})

	t.Run("nib evaluator may execute complex offload", func(t *testing.T) {
		eval := &fakeEvaluator{kind: "nib"}
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		job := baseJob(eval, "hello")
		job.Request.Execution = spi.ExecutionComplexOffload
		env := pool.EvaluateSync(context.Background(), job)
		if env.Outcome != protocol.JudgeOutcomeAnswered {
			t.Fatalf("outcome = %+v, want answered for nib evaluator", env)
		}
		if eval.calls.Load() != 1 {
			t.Fatalf("nib evaluator calls = %d, want 1", eval.calls.Load())
		}
	})

	t.Run("invalid request and nil evaluator fail closed", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		bad := baseJob(&fakeEvaluator{}, "hello")
		bad.Request.OperationID = ""
		env := pool.EvaluateSync(context.Background(), bad)
		if env.Outcome != protocol.JudgeOutcomeError || env.Answer != nil {
			t.Fatalf("invalid request outcome = %+v, want error", env)
		}
		env = pool.EvaluateSync(context.Background(), baseJob(nil, "hello"))
		if env.Outcome != protocol.JudgeOutcomeError || env.Answer != nil {
			t.Fatalf("nil evaluator outcome = %+v, want error", env)
		}
	})
}

func TestJudgePool_StaleDoubleCheckAndMalformed(t *testing.T) {
	t.Parallel()

	t.Run("post-evaluation stale drops high confidence answer and skips cache", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 4})
		entered := make(chan struct{})
		release := make(chan struct{})
		var enteredOnce sync.Once
		var stale atomic.Bool
		eval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return answeredEnvelope(req, 0.99), nil
		}}
		job := baseJob(eval, "stale")
		job.StaleCheck = stale.Load
		done := make(chan protocol.JudgeResultEnvelope, 1)
		if err := pool.Submit(context.Background(), job, func(env protocol.JudgeResultEnvelope) {
			done <- env
		}); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		waitChan(t, entered, "evaluation entry")
		stale.Store(true)
		close(release)
		env := waitChan(t, done, "stale result")
		if env.Outcome != protocol.JudgeOutcomeStale || env.Answer != nil {
			t.Fatalf("outcome = %+v, want stale without answer", env)
		}
		// Stale result must not be cached: another call still evaluates.
		stale.Store(false)
		second := pool.EvaluateSync(context.Background(), job)
		if second.Outcome != protocol.JudgeOutcomeAnswered {
			t.Fatalf("second outcome = %+v, want answered", second)
		}
		if eval.calls.Load() != 2 {
			t.Fatalf("calls = %d, want 2 (stale must not populate cache)", eval.calls.Load())
		}
	})

	t.Run("pre-evaluation stale makes zero evaluator calls", func(t *testing.T) {
		eval := &fakeEvaluator{}
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		job := baseJob(eval, "stale")
		job.StaleCheck = func() bool { return true }
		env := pool.EvaluateSync(context.Background(), job)
		if env.Outcome != protocol.JudgeOutcomeStale || env.Answer != nil {
			t.Fatalf("outcome = %+v, want stale", env)
		}
		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator called %d times, want 0", eval.calls.Load())
		}
	})

	t.Run("cache hit re-checks stale and never returns cached answer", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 4})
		eval := &fakeEvaluator{}
		job := baseJob(eval, "cached")
		first := pool.EvaluateSync(context.Background(), job)
		if first.Outcome != protocol.JudgeOutcomeAnswered {
			t.Fatalf("first outcome = %+v", first)
		}
		var checks atomic.Int32
		job.StaleCheck = func() bool { return checks.Add(1) > 1 }
		second := pool.EvaluateSync(context.Background(), job)
		if second.Outcome != protocol.JudgeOutcomeStale || second.Answer != nil {
			t.Fatalf("cache hit with stale = %+v, want stale", second)
		}
		if checks.Load() < 2 {
			t.Fatalf("stale checks on cache hit = %d, want early and post-lookup checks", checks.Load())
		}
		if eval.calls.Load() != 1 {
			t.Fatalf("calls = %d, want 1", eval.calls.Load())
		}
	})

	t.Run("NaN probability and malformed envelopes become error", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		nanEval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			p := math.NaN()
			return protocol.JudgeResultEnvelope{
				OperationID: req.OperationID, Model: req.Model, Outcome: protocol.JudgeOutcomeAnswered,
				Answer: &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Prob: &p}}, ObservedAt: poolFixedTime,
			}, nil
		}}
		env := pool.EvaluateSync(context.Background(), baseJob(nanEval, "nan"))
		if env.Outcome != protocol.JudgeOutcomeError || env.Answer != nil {
			t.Fatalf("NaN outcome = %+v, want error without answer", env)
		}

		missingAnswer := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return protocol.JudgeResultEnvelope{
				OperationID: req.OperationID, Model: req.Model, Outcome: protocol.JudgeOutcomeAnswered, ObservedAt: poolFixedTime,
			}, nil
		}}
		env = pool.EvaluateSync(context.Background(), baseJob(missingAnswer, "malformed"))
		if env.Outcome != protocol.JudgeOutcomeError || env.Answer != nil {
			t.Fatalf("malformed outcome = %+v, want error", env)
		}

		evalErr := &fakeEvaluator{fn: func(context.Context, spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return protocol.JudgeResultEnvelope{}, errors.New("provider exploded")
		}}
		env = pool.EvaluateSync(context.Background(), baseJob(evalErr, "err"))
		if env.Outcome != protocol.JudgeOutcomeError || env.Answer != nil {
			t.Fatalf("evaluator error outcome = %+v, want error", env)
		}
	})
}

func TestJudgePool_QueuedStaleBeforeSlotAcquisition(t *testing.T) {
	t.Parallel()
	pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	precheck := make(chan struct{})
	var precheckOnce sync.Once
	var stale atomic.Bool
	var secondCalls atomic.Int32
	eval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		if req.OperationID == "first-op" {
			close(firstEntered)
			<-releaseFirst
			return answeredEnvelope(req, 0.9), nil
		}
		secondCalls.Add(1)
		return answeredEnvelope(req, 0.9), nil
	}}
	firstJob := baseJob(eval, "first")
	firstJob.Request.OperationID = "first-op"
	firstJob.Request.Causal.OperationID = "first-op"
	secondJob := baseJob(eval, "second")
	secondJob.Request.OperationID = "second-op"
	secondJob.Request.Causal.OperationID = "second-op"
	secondJob.StaleCheck = func() bool {
		precheckOnce.Do(func() { close(precheck) })
		return stale.Load()
	}

	firstDone := make(chan protocol.JudgeResultEnvelope, 1)
	secondDone := make(chan protocol.JudgeResultEnvelope, 1)
	if err := pool.Submit(context.Background(), firstJob, func(env protocol.JudgeResultEnvelope) { firstDone <- env }); err != nil {
		t.Fatalf("Submit first: %v", err)
	}
	waitChan(t, firstEntered, "first evaluator entry")
	if err := pool.Submit(context.Background(), secondJob, func(env protocol.JudgeResultEnvelope) { secondDone <- env }); err != nil {
		t.Fatalf("Submit second: %v", err)
	}
	waitChan(t, precheck, "second job precheck")
	stale.Store(true)
	close(releaseFirst)

	if env := waitChan(t, firstDone, "first outcome"); env.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("first outcome = %+v, want answered", env)
	}
	second := waitChan(t, secondDone, "second outcome")
	if second.Outcome != protocol.JudgeOutcomeStale || second.Answer != nil {
		t.Fatalf("queued revoked job outcome = %+v, want stale without answer", second)
	}
	if secondCalls.Load() != 0 {
		t.Fatalf("second evaluator calls = %d, want 0", secondCalls.Load())
	}
}

func TestJudgePool_CancellationBeforeCacheOrProvider(t *testing.T) {
	t.Parallel()

	t.Run("canceled in-flight response is rejected and not cached", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 4})
		entered := make(chan struct{})
		release := make(chan struct{})
		var arrivals atomic.Int32
		eval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			if arrivals.Add(1) == 1 {
				close(entered)
				<-release
			}
			return answeredEnvelope(req, 0.91), nil
		}}
		jobCtx, cancelJob := context.WithCancel(context.Background())
		done := make(chan protocol.JudgeResultEnvelope, 1)
		if err := pool.Submit(jobCtx, baseJob(eval, "cancel-race"), func(env protocol.JudgeResultEnvelope) { done <- env }); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		waitChan(t, entered, "evaluation entry")
		cancelJob()
		close(release)
		canceled := waitChan(t, done, "canceled in-flight outcome")
		if canceled.Outcome == protocol.JudgeOutcomeAnswered || canceled.Answer != nil {
			t.Fatalf("canceled evaluation published answer: %+v", canceled)
		}
		fresh := pool.EvaluateSync(context.Background(), baseJob(eval, "cancel-race"))
		if fresh.Outcome != protocol.JudgeOutcomeAnswered || fresh.Answer == nil {
			t.Fatalf("fresh evaluation = %+v, want answered", fresh)
		}
		if eval.calls.Load() != 2 {
			t.Fatalf("evaluator calls = %d, want 2 (canceled response must not be cached)", eval.calls.Load())
		}
	})

	t.Run("pre-canceled queued request makes zero provider calls", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		queued := make(chan struct{})
		var queuedOnce sync.Once
		var secondCalls atomic.Int32
		eval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			if req.OperationID == "hold-op" {
				close(firstEntered)
				<-releaseFirst
				return answeredEnvelope(req, 0.9), nil
			}
			secondCalls.Add(1)
			return answeredEnvelope(req, 0.9), nil
		}}
		firstJob := baseJob(eval, "first")
		firstJob.Request.OperationID = "hold-op"
		firstJob.Request.Causal.OperationID = "hold-op"
		secondJob := baseJob(eval, "second")
		secondJob.Request.OperationID = "canceled-op"
		secondJob.Request.Causal.OperationID = "canceled-op"
		secondJob.StaleCheck = func() bool {
			queuedOnce.Do(func() { close(queued) })
			return false
		}
		firstDone := make(chan protocol.JudgeResultEnvelope, 1)
		secondDone := make(chan protocol.JudgeResultEnvelope, 1)
		if err := pool.Submit(context.Background(), firstJob, func(env protocol.JudgeResultEnvelope) { firstDone <- env }); err != nil {
			t.Fatalf("Submit first: %v", err)
		}
		waitChan(t, firstEntered, "first evaluator entry")
		jobCtx, cancelJob := context.WithCancel(context.Background())
		if err := pool.Submit(jobCtx, secondJob, func(env protocol.JudgeResultEnvelope) { secondDone <- env }); err != nil {
			t.Fatalf("Submit second: %v", err)
		}
		waitChan(t, queued, "second job queue admission")
		cancelJob()
		close(releaseFirst)
		_ = waitChan(t, firstDone, "first outcome")
		second := waitChan(t, secondDone, "canceled queued outcome")
		if second.Answer != nil || second.Outcome == protocol.JudgeOutcomeAnswered {
			t.Fatalf("pre-canceled queued outcome = %+v", second)
		}
		if secondCalls.Load() != 0 {
			t.Fatalf("second evaluator calls = %d, want 0", secondCalls.Load())
		}
	})
}

func TestJudgePool_DeadlineDuringFinalStaleCheck(t *testing.T) {
	t.Parallel()

	pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 5 * time.Second, CacheSize: 4})
	var evaluated atomic.Bool
	eval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		evaluated.Store(true)
		return answeredEnvelope(req, 0.93), nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	job := baseJob(eval, "deadline-during-final-stale-check")
	var held atomic.Bool
	job.StaleCheck = func() bool {
		if evaluated.Load() && held.CompareAndSwap(false, true) {
			<-ctx.Done()
		}
		return false
	}
	env := pool.EvaluateSync(ctx, job)
	if env.Outcome != protocol.JudgeOutcomeTimeout || env.Answer != nil {
		t.Fatalf("expired final stale check outcome = %+v, want timeout without answer", env)
	}
	job.StaleCheck = nil
	fresh := pool.EvaluateSync(context.Background(), job)
	if fresh.Outcome != protocol.JudgeOutcomeAnswered || fresh.Answer == nil {
		t.Fatalf("fresh outcome = %+v, want answered", fresh)
	}
	if eval.calls.Load() != 2 {
		t.Fatalf("evaluator calls = %d, want 2 (expired result must not be cached)", eval.calls.Load())
	}
}

func TestJudgePool_Adversarial(t *testing.T) {
	// Probe 1: sibling-method interference — Close cancels Submit without panic and Close is idempotent.
	// Probe 2: key/quota collisions — field-boundary cache keys, option canonicalization, FIFO eviction.
	// Probe 3: weak oracles — NaN/malformed envelopes and timeout/error/stale distinctions.
	// Probe 4: fault-rollback pollution — stale and non-Answered outcomes never poison the cache.
	// Probe 5: in-memory seam bypass — egress policy and RequireLocalSafe gates precede evaluator.
	t.Parallel()
	t.Run("Probe1_SiblingMethodInterference", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 50 * time.Millisecond})
		eval := &fakeEvaluator{fn: func(ctx context.Context, _ spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			<-ctx.Done()
			return protocol.JudgeResultEnvelope{}, ctx.Err()
		}}
		done := make(chan protocol.JudgeResultEnvelope, 1)
		if err := pool.Submit(context.Background(), baseJob(eval, "a"), func(env protocol.JudgeResultEnvelope) { done <- env }); err != nil {
			t.Fatalf("Submit: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := pool.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		env := waitChan(t, done, "canceled outcome")
		if env.Outcome != protocol.JudgeOutcomeError && env.Outcome != protocol.JudgeOutcomeTimeout {
			t.Fatalf("canceled outcome = %+v", env)
		}
		if err := pool.Submit(context.Background(), baseJob(eval, "b"), nil); !errors.Is(err, judgepool.ErrPoolClosed) {
			t.Fatalf("Submit after Close = %v, want ErrPoolClosed", err)
		}
	})

	t.Run("Probe2_KeyAndQuotaCollisions", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 1})
		eval := &fakeEvaluator{}
		left := baseJob(eval, "x|y")
		left.Request.Criteria = "z"
		right := baseJob(eval, "x")
		right.Request.Criteria = "y|z"
		pool.EvaluateSync(context.Background(), left)
		pool.EvaluateSync(context.Background(), right)
		if eval.calls.Load() != 2 {
			t.Fatalf("boundary collision: calls = %d, want 2", eval.calls.Load())
		}
		pool.EvaluateSync(context.Background(), left)
		if eval.calls.Load() != 3 {
			t.Fatalf("FIFO quota eviction failed: calls = %d, want 3", eval.calls.Load())
		}
	})

	t.Run("Probe3_WeakORacles", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 25 * time.Millisecond})
		nanEval := &fakeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			p := math.Inf(1)
			return protocol.JudgeResultEnvelope{
				OperationID: req.OperationID, Model: req.Model, Outcome: protocol.JudgeOutcomeAnswered,
				Answer: &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Prob: &p}}, ObservedAt: poolFixedTime,
			}, nil
		}}
		env := pool.EvaluateSync(context.Background(), baseJob(nanEval, "inf"))
		if env.Outcome != protocol.JudgeOutcomeError || env.Answer != nil {
			t.Fatalf("Inf outcome = %+v, want error", env)
		}
		timeoutEval := &fakeEvaluator{fn: func(ctx context.Context, _ spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			<-ctx.Done()
			return protocol.JudgeResultEnvelope{}, ctx.Err()
		}}
		env = pool.EvaluateSync(context.Background(), baseJob(timeoutEval, "timeout"))
		if env.Outcome != protocol.JudgeOutcomeTimeout || env.Answer != nil {
			t.Fatalf("timeout outcome = %+v", env)
		}
	})

	t.Run("Probe4_FaultRollbackPollution", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 4})
		var stale atomic.Bool
		eval := &fakeEvaluator{}
		job := baseJob(eval, "pollute")
		job.StaleCheck = stale.Load
		stale.Store(true)
		if env := pool.EvaluateSync(context.Background(), job); env.Outcome != protocol.JudgeOutcomeStale {
			t.Fatalf("outcome = %+v, want stale", env)
		}
		stale.Store(false)
		if env := pool.EvaluateSync(context.Background(), job); env.Outcome != protocol.JudgeOutcomeAnswered {
			t.Fatalf("outcome after stale = %+v, want answered", env)
		}
		if eval.calls.Load() != 1 {
			t.Fatalf("stale poisoned cache: calls = %d, want 1", eval.calls.Load())
		}
	})

	t.Run("Probe5_InMemorySeamBypass", func(t *testing.T) {
		pool := newPool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second})
		eval := &fakeEvaluator{}
		job := baseJob(eval, "ghp_abcdefghijklmnopqrstuvwxyz0123456789")
		job.EgressRequest.HasVaultFence = true
		job.EgressRequest.EndpointTrust = policy.EndpointExternalCloud
		job.EgressPolicy = policy.EgressPolicy{AllowPrivateCloudDirs: []string{"/"}}
		env := pool.EvaluateSync(context.Background(), job)
		if env.Outcome != protocol.JudgeOutcomeAbstain {
			t.Fatalf("vault fence bypassed by allowlist: %+v", env)
		}
		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator called despite egress deny: %d", eval.calls.Load())
		}
		offload := baseJob(eval, "offload")
		offload.Request.Execution = spi.ExecutionComplexOffload
		env = pool.EvaluateSync(context.Background(), offload)
		if env.Outcome != protocol.JudgeOutcomeError {
			t.Fatalf("RequireLocalSafe bypassed: %+v", env)
		}
		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator called despite RequireLocalSafe: %d", eval.calls.Load())
		}
	})
}

func waitWg(t *testing.T, wg *sync.WaitGroup) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	waitChan(t, done, "wait group")
}
