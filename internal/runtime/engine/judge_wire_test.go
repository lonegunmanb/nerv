package engine_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	gategen "github.com/lonegunmanb/nerv/internal/actor/gen/gate"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/replay"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/runtime/judgepool"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/zclconf/go-cty/cty"
)

const judgeSignal = `signal "fixture_status" "run" {}`

const judgeChoiceRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "auto_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}

reflex "fixture_alert" "needs_human" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "needs_human"
}
`

const judgeChoiceAttrErrorRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.status.missing
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_alert" "needs_human" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "needs_human"
}
`

const judgeNoulScoreRules = judgeSignal + `
judge "typesafe_noul" "intent" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "multi hypothesis intent"
  questions = { intent_a = "Is A?", intent_b = "Is B?" }
  model = "gpt-4.1-2025-04-14"
}

judge "typesafe_score" "severity" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "severity"
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "noul_high" {
  on = judge.typesafe_noul.intent.completed
  subject = self.key
  when = prob_above(judge.typesafe_noul.intent.intent_a, 0.8) && prob_above(self.result.intent_a, 0.8)
}

reflex "fixture_alert" "score_high" {
  on = judge.typesafe_score.severity.completed
  subject = self.key
  when = score_above(judge.typesafe_score.severity.answer, 40) && score_above(self.result.answer, 40)
}
`

const judgeWhenRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  when = self.event.status == "run"
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "auto_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}
`

const judgeChoiceSelfResultRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "self_result_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(self.result.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}

reflex "fixture_alert" "self_result_brake" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(self.result.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "needs_human"
}
`

const judgeNoulGateRules = judgeSignal + `
judge "typesafe_plain_noul" "intent" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "multi hypothesis intent"
  questions = { intent_a = "Is A?", intent_b = "Is B?" }
  model = "gpt-4.1-2025-04-14"
}

gate "intent_gate" {
  key_by = string
  on "judged" {
    from = judge.typesafe_plain_noul.intent.completed
    key = self.event.id
  }
  merge { intent_a = latest_by_revision(on.judged.rev, on.judged.intent_a) }
  derived { confident = intent_a > 0.8 }
}

reflex "fixture_merge" "gate_confident" {
  on = rising(gate.intent_gate.confident)
  subject = self.key
}
`

const judgeGateErrorRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

gate "broken_gate" {
  key_by = string
  on "judged" {
    from = judge.typesafe_choice.triage.completed
    key = regex("[", self.event.id)
  }
  merge { status = latest_by_revision(on.judged.rev, "broken") }
  derived { active = status != null }
}

reflex "fixture_merge" "still_runs" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}
`

const nonJudgeGateErrorRules = judgeSignal + `
gate "status_gate" {
  key_by = string
  on "observed" {
    from = signal.fixture_status.run
    key = self.event.id
  }
  merge { status = latest_by_revision(on.observed.rev, on.observed.status) }
  derived { active = status != null }
}

reflex "fixture_merge" "after_gate" {
  on = signal.fixture_status.run
  subject = self.key
}
`

const judgeDrainSupersessionRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  when = self.event.status != "block"
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_reconcile" "unrelated" {
  on = signal.fixture_status.run
  subject = self.key
  when = self.event.status == "block"
}

reflex "fixture_merge" "superseded_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}

reflex "fixture_alert" "latest_brake" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "needs_human"
}
`

const judgeBlobRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.body
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "blob_body" {
  on = judge.typesafe_choice.triage.completed
  subject = self.event.body
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}

reflex "fixture_alert" "blob_brake" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "needs_human"
}
`

const judgeUnconditionalNoulRules = judgeSignal + `
judge "typesafe_noul" "intent" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "multi hypothesis intent"
  questions = { intent_a = "Is A?", intent_b = "Is B?" }
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "noul_completed" {
  on = judge.typesafe_noul.intent.completed
  subject = self.key
}
`

const judgeUnconditionalScoreRules = judgeSignal + `
judge "typesafe_score" "severity" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "severity"
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_alert" "score_completed" {
  on = judge.typesafe_score.severity.completed
  subject = self.key
}
`

const judgeMaxDrainRules = judgeSignal + `
judge "typesafe_choice" "triage" {
  on = signal.fixture_status.run
  text = self.event.status
  criteria = "triage issue"
  options = ["bug", "question", "other"]
  model = "gpt-4.1-2025-04-14"
}

reflex "fixture_merge" "auto_fix" {
  on = judge.typesafe_choice.triage.completed
  subject = self.key
  when = match_answer(judge.typesafe_choice.triage.answer, { min_prob = 0.70 }, { bug = "auto_fix", uncertain = "needs_human" }) == "auto_fix"
}

reflex "fixture_alert" "after_fix" {
  on = reflex.fixture_merge.auto_fix.succeeded
  subject = self.key
}
`

type rootMissingStore struct {
	store.Store
}

func (s rootMissingStore) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	if path == "/" {
		return store.DirectoryRecord{}, false, nil
	}
	return s.Store.GetDirectory(ctx, path)
}

type saveHookStore struct {
	store.Store
	before func(ctx context.Context, actorType, actorID string, sm actorrt.StateManager) error
	after  func(ctx context.Context, actorType, actorID string, sm actorrt.StateManager)
}

func (s *saveHookStore) StateManager(actorType, actorID string) (actorrt.StateManager, error) {
	sm, err := s.Store.StateManager(actorType, actorID)
	if err != nil {
		return nil, err
	}
	return &saveHookStateManager{
		StateManager: sm,
		actorType:    actorType,
		actorID:      actorID,
		before:       s.before,
		after:        s.after,
	}, nil
}

type saveHookStateManager struct {
	actorrt.StateManager
	actorType string
	actorID   string
	before    func(ctx context.Context, actorType, actorID string, sm actorrt.StateManager) error
	after     func(ctx context.Context, actorType, actorID string, sm actorrt.StateManager)
}

func (m *saveHookStateManager) Save(ctx context.Context) error {
	if m.before != nil {
		if err := m.before(ctx, m.actorType, m.actorID, m.StateManager); err != nil {
			return err
		}
	}
	if err := m.StateManager.Save(ctx); err != nil {
		return err
	}
	if m.after != nil {
		m.after(ctx, m.actorType, m.actorID, m.StateManager)
	}
	return nil
}

type unitReadFailureStore struct {
	store.Store
	fail atomic.Bool
}

func (s *unitReadFailureStore) GetUnit(ctx context.Context, unitID string) (store.UnitRecord, bool, error) {
	if s.fail.Load() {
		return store.UnitRecord{}, false, errors.New("injected unit metadata read failure")
	}
	return s.Store.GetUnit(ctx, unitID)
}

type doneSignalContext struct {
	context.Context
	done chan struct{}
	once sync.Once
}

func newDoneSignalContext(parent context.Context) (*doneSignalContext, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	return &doneSignalContext{Context: ctx, done: make(chan struct{})}, cancel
}

func (c *doneSignalContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.done) })
	return c.Context.Done()
}

type blockingActionRunner struct {
	spi.ActionRunner
	blockType string
	entered   chan struct{}
	release   chan struct{}
	once      sync.Once
}

func (r *blockingActionRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	if req.ActionType == r.blockType {
		r.once.Do(func() { close(r.entered) })
		select {
		case <-r.release:
		case <-ctx.Done():
			return spi.ActionReceipt{}, ctx.Err()
		}
	}
	return r.ActionRunner.Execute(ctx, req)
}

type testBlobStore struct {
	mu      sync.Mutex
	data    map[string][]byte
	corrupt map[string][]byte
}

func newTestBlobStore() *testBlobStore {
	return &testBlobStore{data: make(map[string][]byte), corrupt: make(map[string][]byte)}
}

func (*testBlobStore) digest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (s *testBlobStore) Put(ctx context.Context, data []byte, contentType string) (spi.BlobRef, error) {
	if err := ctx.Err(); err != nil {
		return spi.BlobRef{}, err
	}
	digest := s.digest(data)
	s.mu.Lock()
	s.data[digest] = append([]byte(nil), data...)
	s.mu.Unlock()
	return spi.BlobRef{Digest: digest, SizeBytes: int64(len(data)), ContentType: contentType}, nil
}

func (s *testBlobStore) Get(ctx context.Context, digest string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if data, ok := s.corrupt[digest]; ok {
		return append([]byte(nil), data...), nil
	}
	data, ok := s.data[digest]
	if !ok {
		return nil, errors.New("injected missing blob")
	}
	return append([]byte(nil), data...), nil
}

func (s *testBlobStore) Stat(ctx context.Context, digest string) (spi.BlobRef, error) {
	if err := ctx.Err(); err != nil {
		return spi.BlobRef{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.data[digest]
	if !ok {
		return spi.BlobRef{}, errors.New("injected missing blob")
	}
	return spi.BlobRef{Digest: digest, SizeBytes: int64(len(data))}, nil
}

func (s *testBlobStore) Delete(ctx context.Context, digest string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	delete(s.data, digest)
	delete(s.corrupt, digest)
	s.mu.Unlock()
	return nil
}

type fakeJudgeEvaluator struct {
	kind     string
	calls    atomic.Int32
	mu       sync.Mutex
	received []spi.JudgeRequest
	fn       func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error)
}

func (f *fakeJudgeEvaluator) Kind() string {
	if f.kind == "" {
		return "fixture"
	}
	return f.kind
}

func (f *fakeJudgeEvaluator) Evaluate(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
	f.calls.Add(1)
	f.mu.Lock()
	f.received = append(f.received, req)
	f.mu.Unlock()
	if f.fn != nil {
		return f.fn(ctx, req)
	}
	return protocol.JudgeResultEnvelope{}, errors.New("fake judge evaluator: no behavior configured")
}

func (f *fakeJudgeEvaluator) receivedRequests() []spi.JudgeRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.received)
}

func judgeBaseEnvelope(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
	return protocol.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		ObservedAt:  epoch(),
	}
}

func answeredChoiceEnvelope(req spi.JudgeRequest, topLabel string, distribution map[string]float64) protocol.JudgeResultEnvelope {
	env := judgeBaseEnvelope(req)
	env.Outcome = protocol.JudgeOutcomeAnswered
	env.Answer = &protocol.JudgeAnswer{Class: &protocol.ClassAnswer{Distribution: distribution, TopLabel: topLabel}}
	return env
}

func answeredNoulProbsEnvelope(req spi.JudgeRequest, probs map[string]float64) protocol.JudgeResultEnvelope {
	env := judgeBaseEnvelope(req)
	env.Outcome = protocol.JudgeOutcomeAnswered
	env.Answer = &protocol.JudgeAnswer{Prob: &protocol.ProbAnswer{Probs: probs}}
	return env
}

func outcomeJudgeEnvelope(req spi.JudgeRequest, outcome protocol.JudgeOutcome, message string) protocol.JudgeResultEnvelope {
	env := judgeBaseEnvelope(req)
	env.Outcome = outcome
	env.ErrorMessage = message
	return env
}

func compileJudgePlan(t *testing.T, source string) (*lang.CompiledPlan, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "judge.nerv.hcl")
	must(t, os.WriteFile(path, []byte(source), 0o600))
	registry := lang.NewSchemaRegistry()
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindSignal, Provider: "fixture", TypeName: "fixture_status", Execution: spi.ExecutionPureNetworkIO,
		Outputs: map[string]cty.Type{"id": cty.String, "rev": cty.Number, "status": cty.String},
	}))
	for _, tc := range []struct {
		typ  string
		mode spi.IdempotencyClass
	}{
		{"fixture_merge", spi.IdempotencyIdempotent}, {"fixture_alert", spi.IdempotencyIdempotent},
		{"fixture_reconcile", spi.IdempotencyReconcilable},
	} {
		must(t, registry.Register(lang.BlockSchema{
			Kind: lang.KindReflex, Provider: "fixture", TypeName: tc.typ, Execution: spi.ExecutionPureNetworkIO, Idempotency: tc.mode,
			Attributes: map[string]lang.AttrSchema{"subject": {Name: "subject", Type: cty.String, Required: true}},
		}))
	}
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindJudge, Provider: "typesafe", TypeName: "typesafe_choice", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
			"options":  {Name: "options", Type: cty.List(cty.String), Required: true},
		},
		OutputAnswers: map[string]lang.AnswerKind{"answer": lang.AnswerClass},
	}))
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindJudge, Provider: "typesafe", TypeName: "typesafe_noul", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{
			"text":      {Name: "text", Type: cty.String, Required: true},
			"criteria":  {Name: "criteria", Type: cty.String},
			"questions": {Name: "questions", Type: cty.Map(cty.String)},
		},
		OutputAnswers:     map[string]lang.AnswerKind{"answer": lang.AnswerProb},
		DynamicAnswerAttr: "questions",
		DynamicAnswerKind: lang.AnswerProb,
	}))
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindJudge, Provider: "typesafe", TypeName: "typesafe_plain_noul", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{
			"text":      {Name: "text", Type: cty.String, Required: true},
			"criteria":  {Name: "criteria", Type: cty.String},
			"questions": {Name: "questions", Type: cty.Map(cty.String)},
		},
		Outputs: map[string]cty.Type{"intent_a": cty.Number, "intent_b": cty.Number},
	}))
	must(t, registry.Register(lang.BlockSchema{
		Kind: lang.KindJudge, Provider: "typesafe", TypeName: "typesafe_score", Execution: spi.ExecutionPureNetworkIO,
		Attributes: map[string]lang.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
		},
		OutputAnswers: map[string]lang.AnswerKind{"answer": lang.AnswerScore},
	}))
	plan, diags, err := lang.CompileDir(t.Context(), dir, registry, lang.ValidateOptions{})
	if err != nil || diags.HasErrors() || plan == nil || plan.PlanRevision == "" {
		t.Fatalf("compile judge fixture: err=%v diagnostics=%s", err, diags)
	}
	_, err = replay.NewExprEvaluator(plan)
	must(t, err)
	return plan, path
}

func newJudgePool(t *testing.T, cfg judgepool.PoolConfig) *judgepool.Pool {
	t.Helper()
	pool, err := judgepool.NewPool(cfg)
	must(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = pool.Close(ctx)
	})
	return pool
}

func seedJudgeUnit(t *testing.T, s store.Store, id, path string, plan *lang.CompiledPlan, dirPath string, visibility store.Visibility) {
	t.Helper()
	at := epoch().Add(-time.Hour)
	rec := store.UnitRecord{
		UnitID: id, SourcePath: path, PlanRevision: plan.PlanRevision, Status: store.UnitStatusActive,
		AuthzEpoch: 7, CreatedAt: at, UpdatedAt: at, DirPath: dirPath, Visibility: visibility,
	}
	must(t, s.UpsertUnit(t.Context(), rec))
}

func newJudgeEngine(t *testing.T, poolCfg judgepool.PoolConfig, resolver func(unitID, judgeAddr, provider, judgeType string) (engine.JudgeBinding, bool)) (*engine.Engine, store.Store, *effectsLog, *judgepool.Pool) {
	t.Helper()
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	pool := newJudgePool(t, poolCfg)
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:         st,
		Collectors:    &collectorLog{},
		Runner:        localRunner(t, log),
		JudgePool:     pool,
		JudgeResolver: resolver,
		Now:           epoch,
	})
	return e, st, log, pool
}

func fixedChoiceResolver(eval *fakeJudgeEvaluator, trust policy.EndpointTrust, host string) func(string, string, string, string) (engine.JudgeBinding, bool) {
	return func(_, _, _, judgeType string) (engine.JudgeBinding, bool) {
		if judgeType != "typesafe_choice" {
			return engine.JudgeBinding{}, false
		}
		return engine.JudgeBinding{Evaluator: eval, EndpointTrust: trust, EndpointHost: host}, true
	}
}

func TestEngine_JudgeChoiceSafetyBrake(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	cases := []struct {
		name        string
		envelope    func(req spi.JudgeRequest) protocol.JudgeResultEnvelope
		wantOutcome protocol.JudgeOutcome
		wantAutoFix int
		wantBrake   int
	}{
		{
			name: "low confidence hits needs_human brake",
			envelope: func(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
				return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.48, "question": 0.27, "other": 0.25})
			},
			wantOutcome: protocol.JudgeOutcomeAnswered,
			wantAutoFix: 0,
			wantBrake:   1,
		},
		{
			name: "abstain hits needs_human brake",
			envelope: func(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
				return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "judge abstained")
			},
			wantOutcome: protocol.JudgeOutcomeAbstain,
			wantAutoFix: 0,
			wantBrake:   1,
		},
		{
			name: "high confidence drives auto_fix action",
			envelope: func(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
				return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.90, "question": 0.10})
			},
			wantOutcome: protocol.JudgeOutcomeAnswered,
			wantAutoFix: 1,
			wantBrake:   0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
				return tc.envelope(req), nil
			}}
			e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: time.Second, CacheSize: 8},
				fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
			seedJudgeUnit(t, st, unitA, path, plan, "", "")
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			must(t, e.LoadUnit(ctx, unitA, path, plan))
			must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-choice", resource, "issue body", 1, epoch())))
			must(t, e.WaitJudgeIdle(ctx))

			requireEffects(t, log, resource, "fixture_merge", tc.wantAutoFix)
			requireEffects(t, log, resource, "fixture_alert", tc.wantBrake)
			if eval.calls.Load() != 1 {
				t.Fatalf("evaluator calls = %d, want 1", eval.calls.Load())
			}
			requests := eval.receivedRequests()
			if len(requests) != 1 || requests[0].Text != "issue body" || requests[0].Kind != spi.JudgeKindChoice {
				t.Fatalf("judge requests = %+v, want one choice request with text %q", requests, "issue body")
			}
			actorID := persistedID(unitA, "judge.typesafe_choice.triage", resource)
			record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", actorID, engine.KeyJudgeResult)
			if record.Outcome != tc.wantOutcome {
				t.Fatalf("telemetry outcome = %q, want %q (record=%+v)", record.Outcome, tc.wantOutcome, record)
			}
			if record.Model != "gpt-4.1-2025-04-14" {
				t.Fatalf("telemetry model = %q", record.Model)
			}
		})
	}

	t.Run("resolver unavailable fails closed with needs_human brake", func(t *testing.T) {
		e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8}, nil)
		seedJudgeUnit(t, st, unitA, path, plan, "", "")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-no-resolver", resource, "issue body", 1, epoch())))
		must(t, e.WaitJudgeIdle(ctx))

		requireEffects(t, log, resource, "fixture_merge", 0)
		requireEffects(t, log, resource, "fixture_alert", 1)
		record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
		if record.Outcome != protocol.JudgeOutcomeError {
			t.Fatalf("telemetry outcome = %q, want error", record.Outcome)
		}
		if record.ErrorMessage == "" {
			t.Fatal("resolver failure telemetry missing error message")
		}
	})

	t.Run("attribute evaluation error fails closed with needs_human brake", func(t *testing.T) {
		attrPlan, attrPath := compileJudgePlan(t, judgeChoiceAttrErrorRules)
		eval := &fakeJudgeEvaluator{}
		e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
			fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
		seedJudgeUnit(t, st, unitA, attrPath, attrPlan, "", "")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, attrPath, attrPlan))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-attr-error", resource, "issue body", 1, epoch())))
		must(t, e.WaitJudgeIdle(ctx))

		requireEffects(t, log, resource, "fixture_alert", 1)
		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator calls = %d, want 0 for attribute evaluation error", eval.calls.Load())
		}
		record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
		if record.Outcome != protocol.JudgeOutcomeError {
			t.Fatalf("telemetry outcome = %q, want error", record.Outcome)
		}
	})
}

func TestEngine_JudgeNoulMultiHypothesisAndScoreFailClosed(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeNoulScoreRules)

	t.Run("answered noul multi-hypothesis fires and error score does not", func(t *testing.T) {
		noulEval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return answeredNoulProbsEnvelope(req, map[string]float64{"intent_a": 0.9, "intent_b": 0.1}), nil
		}}
		scoreEval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return protocol.JudgeResultEnvelope{}, errors.New("score upstream failed")
		}}
		resolver := func(_, _, _, judgeType string) (engine.JudgeBinding, bool) {
			switch judgeType {
			case "typesafe_noul":
				return engine.JudgeBinding{Evaluator: noulEval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
			case "typesafe_score":
				return engine.JudgeBinding{Evaluator: scoreEval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
			default:
				return engine.JudgeBinding{}, false
			}
		}
		e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: time.Second, CacheSize: 8}, resolver)
		seedJudgeUnit(t, st, unitA, path, plan, "", "")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-noul", resource, "multi", 1, epoch())))
		must(t, e.WaitJudgeIdle(ctx))

		requireEffects(t, log, resource, "fixture_merge", 1)
		requireEffects(t, log, resource, "fixture_alert", 0)
		noulRecord := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_noul.intent", resource), engine.KeyJudgeResult)
		if noulRecord.Outcome != protocol.JudgeOutcomeAnswered {
			t.Fatalf("noul telemetry outcome = %q, want answered", noulRecord.Outcome)
		}
		scoreRecord := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_score.severity", resource), engine.KeyJudgeResult)
		if scoreRecord.Outcome != protocol.JudgeOutcomeError {
			t.Fatalf("score telemetry outcome = %q, want error", scoreRecord.Outcome)
		}
	})

	t.Run("abstain noul and score never fabricate completed flow", func(t *testing.T) {
		noulEval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "noul abstained"), nil
		}}
		scoreEval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "score abstained"), nil
		}}
		resolver := func(_, _, _, judgeType string) (engine.JudgeBinding, bool) {
			switch judgeType {
			case "typesafe_noul":
				return engine.JudgeBinding{Evaluator: noulEval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
			case "typesafe_score":
				return engine.JudgeBinding{Evaluator: scoreEval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
			default:
				return engine.JudgeBinding{}, false
			}
		}
		e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: time.Second, CacheSize: 8}, resolver)
		seedJudgeUnit(t, st, unitA, path, plan, "", "")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-abstain", resource, "abstain", 1, epoch())))
		must(t, e.WaitJudgeIdle(ctx))

		requireEffects(t, log, resource, "fixture_merge", 0)
		requireEffects(t, log, resource, "fixture_alert", 0)
		for _, addr := range []string{"judge.typesafe_noul.intent", "judge.typesafe_score.severity"} {
			record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, addr, resource), engine.KeyJudgeResult)
			if record.Outcome != protocol.JudgeOutcomeAbstain {
				t.Fatalf("%s telemetry outcome = %q, want abstain", addr, record.Outcome)
			}
		}
	})

	t.Run("timeout noul never fabricates completed flow", func(t *testing.T) {
		noulEval := &fakeJudgeEvaluator{fn: func(ctx context.Context, _ spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			<-ctx.Done()
			return protocol.JudgeResultEnvelope{}, ctx.Err()
		}}
		scoreEval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeError, "score error"), nil
		}}
		resolver := func(_, _, _, judgeType string) (engine.JudgeBinding, bool) {
			switch judgeType {
			case "typesafe_noul":
				return engine.JudgeBinding{Evaluator: noulEval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
			case "typesafe_score":
				return engine.JudgeBinding{Evaluator: scoreEval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
			default:
				return engine.JudgeBinding{}, false
			}
		}
		e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: 25 * time.Millisecond, CacheSize: 8}, resolver)
		seedJudgeUnit(t, st, unitA, path, plan, "", "")
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-timeout", resource, "timeout", 1, epoch())))
		must(t, e.WaitJudgeIdle(ctx))

		requireEffects(t, log, resource, "fixture_merge", 0)
		requireEffects(t, log, resource, "fixture_alert", 0)
		noulRecord := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_noul.intent", resource), engine.KeyJudgeResult)
		if noulRecord.Outcome != protocol.JudgeOutcomeTimeout {
			t.Fatalf("noul telemetry outcome = %q, want timeout", noulRecord.Outcome)
		}
	})
}

func TestEngine_JudgeDirectoryPrivacyBlock(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	cases := []struct {
		name     string
		dirPath  string
		seedDir  string
		seedVis  store.Visibility
		seedFenc bool
	}{
		{name: "vault fence private directory", dirPath: "/secrets", seedDir: "/secrets", seedVis: store.VisibilityPrivate, seedFenc: true},
		{name: "missing non-root ancestor fails closed", dirPath: "/ghost/child", seedDir: "", seedVis: "", seedFenc: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
				return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
			}}
			e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
				fixedChoiceResolver(eval, policy.EndpointExternalCloud, "api.typesafe.example"))
			if tc.seedDir != "" {
				at := epoch()
				must(t, st.UpsertDirectory(t.Context(), store.DirectoryRecord{
					Path: tc.seedDir, Visibility: tc.seedVis, VaultFence: tc.seedFenc, CreatedAt: at, UpdatedAt: at,
				}))
			}
			seedJudgeUnit(t, st, unitA, path, plan, tc.dirPath, store.VisibilityPrivate)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			must(t, e.LoadUnit(ctx, unitA, path, plan))
			must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-private", resource, "secret issue", 1, epoch())))
			must(t, e.WaitJudgeIdle(ctx))

			if eval.calls.Load() != 0 {
				t.Fatalf("external cloud evaluator called %d times, want 0", eval.calls.Load())
			}
			requireEffects(t, log, resource, "fixture_merge", 0)
			requireEffects(t, log, resource, "fixture_alert", 1)
			record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
			if record.Outcome != protocol.JudgeOutcomeAbstain {
				t.Fatalf("telemetry outcome = %q, want abstain", record.Outcome)
			}
			if record.ErrorMessage == "" {
				t.Fatal("privacy block telemetry missing denial reason")
			}
		})
	}
}

func TestEngine_JudgeDirectoryPrivacyRootFallback(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	cases := []struct {
		name        string
		visibility  store.Visibility
		wantCalls   int32
		wantAutoFix int
		wantBrake   int
		wantOutcome protocol.JudgeOutcome
	}{
		{name: "missing root with empty visibility falls back to public", visibility: "", wantCalls: 1, wantAutoFix: 1, wantBrake: 0, wantOutcome: protocol.JudgeOutcomeAnswered},
		{name: "missing root with private visibility blocks external cloud", visibility: store.VisibilityPrivate, wantCalls: 0, wantAutoFix: 0, wantBrake: 1, wantOutcome: protocol.JudgeOutcomeAbstain},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
				return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
			}}
			st := store.NewMemStore()
			t.Cleanup(func() { must(t, st.Close()) })
			pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8})
			log := &effectsLog{}
			e := newEngine(t, engine.EngineConfig{
				Store:         rootMissingStore{Store: st},
				Collectors:    &collectorLog{},
				Runner:        localRunner(t, log),
				JudgePool:     pool,
				JudgeResolver: fixedChoiceResolver(eval, policy.EndpointExternalCloud, "api.typesafe.example"),
				Now:           epoch,
			})
			seedJudgeUnit(t, st, unitA, path, plan, "", tc.visibility)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			must(t, e.LoadUnit(ctx, unitA, path, plan))
			must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-root-fallback", resource, "issue body", 1, epoch())))
			must(t, e.WaitJudgeIdle(ctx))

			if eval.calls.Load() != tc.wantCalls {
				t.Fatalf("evaluator calls = %d, want %d", eval.calls.Load(), tc.wantCalls)
			}
			requireEffects(t, log, resource, "fixture_merge", tc.wantAutoFix)
			requireEffects(t, log, resource, "fixture_alert", tc.wantBrake)
			record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
			if record.Outcome != tc.wantOutcome {
				t.Fatalf("telemetry outcome = %q, want %q", record.Outcome, tc.wantOutcome)
			}
		})
	}
}

func TestEngine_JudgeWhenFalseSkipsDispatch(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeWhenRules)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
		fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
	seedJudgeUnit(t, st, unitA, path, plan, "", "")
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-skip", resource, "skip", 1, epoch())))
	must(t, e.WaitJudgeIdle(ctx))
	if eval.calls.Load() != 0 {
		t.Fatalf("judge when=false called evaluator %d times, want 0", eval.calls.Load())
	}
	requireEffects(t, log, resource, "fixture_merge", 0)

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-run", resource, "run", 2, epoch())))
	must(t, e.WaitJudgeIdle(ctx))
	if eval.calls.Load() != 1 {
		t.Fatalf("judge when=true calls = %d, want 1", eval.calls.Load())
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
}

func TestEngine_JudgeStaleDropAndTelemetry(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	firstEntered := make(chan struct{})
	secondEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var calls atomic.Int32
	eval := &fakeJudgeEvaluator{fn: func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		switch calls.Add(1) {
		case 1:
			close(firstEntered)
			select {
			case <-releaseFirst:
			case <-ctx.Done():
				return protocol.JudgeResultEnvelope{}, ctx.Err()
			}
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
		case 2:
			close(secondEntered)
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.48, "question": 0.27, "other": 0.25}), nil
		default:
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
		}
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: 2 * time.Second, CacheSize: 8},
		fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
	seedJudgeUnit(t, st, unitA, path, plan, "", "")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-stale-1", resource, "first payload", 1, epoch())))
	select {
	case <-firstEntered:
	case <-ctx.Done():
		t.Fatal("first evaluation did not start")
	}
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-stale-2", resource, "second payload", 2, epoch())))
	select {
	case <-secondEntered:
	case <-ctx.Done():
		t.Fatal("second evaluation did not start")
	}
	close(releaseFirst)
	must(t, e.WaitJudgeIdle(ctx))

	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 1)
	if eval.calls.Load() != 2 {
		t.Fatalf("evaluator calls = %d, want 2", eval.calls.Load())
	}
	requests := eval.receivedRequests()
	if len(requests) != 2 {
		t.Fatalf("evaluator requests = %d, want 2", len(requests))
	}
	record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
	if record.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("telemetry outcome = %q, want answered", record.Outcome)
	}
	if record.OperationID != requests[1].OperationID {
		t.Fatalf("latest telemetry operation ID = %q, want second event %q", record.OperationID, requests[1].OperationID)
	}
	audit := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.JudgeAuditStateKey(requests[0].OperationID))
	if audit.Outcome != protocol.JudgeOutcomeStale {
		t.Fatalf("first operation audit outcome = %q, want stale", audit.Outcome)
	}
}

func TestEngine_JudgeStopCancelsBlockedEvaluation(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	entered := make(chan struct{})
	canceled := make(chan struct{})
	eval := &fakeJudgeEvaluator{fn: func(ctx context.Context, _ spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		close(entered)
		<-ctx.Done()
		close(canceled)
		return protocol.JudgeResultEnvelope{}, ctx.Err()
	}}
	e, st, _, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 10 * time.Second, CacheSize: 0},
		fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
	seedJudgeUnit(t, st, unitA, path, plan, "", "")
	loadCtx, loadCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer loadCancel()
	must(t, e.LoadUnit(loadCtx, unitA, path, plan))
	must(t, e.IngestEvent(loadCtx, unitA, statusEvent(t, "ev-stop", resource, "blocked", 1, epoch())))
	select {
	case <-entered:
	case <-loadCtx.Done():
		t.Fatal("judge evaluation did not start")
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := e.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case <-canceled:
	default:
		t.Fatal("blocked judge evaluator did not observe context cancellation")
	}
	idleCtx, idleCancel := context.WithTimeout(context.Background(), time.Second)
	defer idleCancel()
	if err := e.WaitJudgeIdle(idleCtx); err != nil {
		t.Fatalf("WaitJudgeIdle after Stop: %v", err)
	}
}

func TestEngine_JudgeStaleOnUnitUnload(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	entered := make(chan struct{})
	release := make(chan struct{})
	eval := &fakeJudgeEvaluator{fn: func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return protocol.JudgeResultEnvelope{}, ctx.Err()
		}
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: 2 * time.Second, CacheSize: 8},
		fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
	seedJudgeUnit(t, st, unitA, path, plan, "", "")
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-unload", resource, "in flight", 1, epoch())))
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("judge evaluation did not start")
	}
	must(t, e.UnloadUnit(ctx, unitA, "revoked"))
	close(release)
	must(t, e.WaitJudgeIdle(ctx))

	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 0)
	record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
	if record.Outcome != protocol.JudgeOutcomeStale {
		t.Fatalf("telemetry outcome = %q, want stale", record.Outcome)
	}
}

func TestEngine_JudgeMoveToFencedDirectoryBlocksEgress(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
		fixedChoiceResolver(eval, policy.EndpointExternalCloud, "api.typesafe.example"))
	at := epoch()
	must(t, st.UpsertDirectory(t.Context(), store.DirectoryRecord{
		Path: "/secrets", Visibility: store.VisibilityPrivate, VaultFence: true, CreatedAt: at, UpdatedAt: at,
	}))
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	rec, found, err := st.GetUnit(ctx, unitA)
	must(t, err)
	if !found {
		t.Fatal("loaded unit not found")
	}
	epochBefore := rec.AuthzEpoch
	rec.DirPath = "/secrets"
	rec.UpdatedAt = epoch()
	must(t, st.UpsertUnit(ctx, rec))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-moved", resource, "secret issue", 1, epoch())))
	must(t, e.WaitJudgeIdle(ctx))

	rec, found, err = st.GetUnit(ctx, unitA)
	must(t, err)
	if !found || rec.AuthzEpoch != epochBefore {
		t.Fatalf("move changed unit epoch: found=%v epoch=%d, want %d", found, rec.AuthzEpoch, epochBefore)
	}
	if eval.calls.Load() != 0 {
		t.Fatalf("external cloud evaluator calls = %d, want 0 after move to fenced directory", eval.calls.Load())
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 1)
	record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
	if record.Outcome != protocol.JudgeOutcomeAbstain {
		t.Fatalf("telemetry outcome = %q, want abstain", record.Outcome)
	}
}

func TestEngine_JudgeEgressMetadataReadFailureFailsClosed(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
	}}
	backing := store.NewMemStore()
	t.Cleanup(func() { must(t, backing.Close()) })
	st := &unitReadFailureStore{Store: backing}
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store:         st,
		Collectors:    &collectorLog{},
		Runner:        localRunner(t, log),
		JudgePool:     pool,
		JudgeResolver: fixedChoiceResolver(eval, policy.EndpointExternalCloud, "api.typesafe.example"),
		Now:           epoch,
	})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	st.fail.Store(true)
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-meta-error", resource, "issue", 1, epoch())))
	must(t, e.WaitJudgeIdle(ctx))

	if eval.calls.Load() != 0 {
		t.Fatalf("evaluator calls = %d, want 0 on metadata read failure", eval.calls.Load())
	}
	requireEffects(t, log, resource, "fixture_alert", 1)
	record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
	if record.Outcome != protocol.JudgeOutcomeAbstain || record.ErrorMessage == "" {
		t.Fatalf("metadata failure telemetry = %+v, want abstain with reason", record)
	}
}

func TestEngine_JudgeQueuedRequestRechecksDirectoryFence(t *testing.T) {
	const resourceB = "org|repo#2"
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var secondCalls atomic.Int32
	eval := &fakeJudgeEvaluator{fn: func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		if req.Causal.ResourceKey == resource {
			close(firstEntered)
			select {
			case <-releaseFirst:
			case <-ctx.Done():
				return protocol.JudgeResultEnvelope{}, ctx.Err()
			}
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
		}
		secondCalls.Add(1)
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
		fixedChoiceResolver(eval, policy.EndpointExternalCloud, "api.typesafe.example"))
	at := epoch()
	must(t, st.UpsertDirectory(t.Context(), store.DirectoryRecord{
		Path: "/public", Visibility: store.VisibilityPublic, CreatedAt: at, UpdatedAt: at,
	}))
	seedJudgeUnit(t, st, unitA, path, plan, "/public", store.VisibilityPublic)
	seedJudgeUnit(t, st, unitB, path, plan, "/public", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.LoadUnit(ctx, unitB, path, plan))

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-slot-first", resource, "first", 1, epoch())))
	select {
	case <-firstEntered:
	case <-ctx.Done():
		t.Fatal("first evaluation did not hold the sole pool slot")
	}
	must(t, e.IngestEvent(ctx, unitB, statusEvent(t, "ev-slot-queued", resourceB, "queued", 1, epoch())))
	if secondCalls.Load() != 0 {
		t.Fatalf("queued evaluator started while slot was held: calls=%d", secondCalls.Load())
	}
	must(t, st.UpsertDirectory(ctx, store.DirectoryRecord{
		Path: "/public", Visibility: store.VisibilityPublic, VaultFence: true, CreatedAt: at, UpdatedAt: epoch(),
	}))
	close(releaseFirst)
	must(t, e.WaitJudgeIdle(ctx))

	if eval.calls.Load() != 1 || secondCalls.Load() != 0 {
		t.Fatalf("evaluator calls total=%d queued=%d, want 1 and 0", eval.calls.Load(), secondCalls.Load())
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resourceB, "fixture_merge", 0)
	requireEffects(t, log, resourceB, "fixture_alert", 1)
	record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitB, "judge.typesafe_choice.triage", resourceB), engine.KeyJudgeResult)
	if record.Outcome != protocol.JudgeOutcomeAbstain {
		t.Fatalf("queued telemetry outcome = %q, want abstain", record.Outcome)
	}
}

func TestEngine_JudgeModelInheritanceAndOverride(t *testing.T) {
	const providerRules = "provider \"typesafe\" { model = \"provider-pinned-2025-01-01\" }\n"
	inheritedRules := providerRules + strings.Replace(judgeChoiceRules, "  model = \"gpt-4.1-2025-04-14\"\n", "", 1)
	cases := []struct {
		name string
		src  string
		want string
	}{
		{name: "inherited from provider", src: inheritedRules, want: "provider-pinned-2025-01-01"},
		{name: "judge override wins", src: providerRules + judgeChoiceRules, want: "gpt-4.1-2025-04-14"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, path := compileJudgePlan(t, tc.src)
			eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
				return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
			}}
			e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
				fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
			seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			must(t, e.LoadUnit(ctx, unitA, path, plan))
			must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-model", resource, "issue", 1, epoch())))
			must(t, e.WaitJudgeIdle(ctx))

			requests := eval.receivedRequests()
			if len(requests) != 1 || requests[0].Model != tc.want {
				t.Fatalf("judge requests = %+v, want one with model %q", requests, tc.want)
			}
			record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
			if record.Model != tc.want || record.Outcome != protocol.JudgeOutcomeAnswered {
				t.Fatalf("telemetry = %+v, want model %q answered", record, tc.want)
			}
			requireEffects(t, log, resource, "fixture_merge", 1)
		})
	}
}

func TestEngine_JudgeChoiceSelfResultAnswerProjection(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceSelfResultRules)
	cases := []struct {
		name        string
		envelope    func(req spi.JudgeRequest) protocol.JudgeResultEnvelope
		wantAutoFix int
		wantBrake   int
	}{
		{
			name: "answered high confidence drives auto fix",
			envelope: func(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
				return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05})
			},
			wantAutoFix: 1,
			wantBrake:   0,
		},
		{
			name: "abstain outcome-only answer drives safe brake",
			envelope: func(req spi.JudgeRequest) protocol.JudgeResultEnvelope {
				return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "judge abstained")
			},
			wantAutoFix: 0,
			wantBrake:   1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
				return tc.envelope(req), nil
			}}
			e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
				fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
			seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			must(t, e.LoadUnit(ctx, unitA, path, plan))
			must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-self-result", resource, "issue", 1, epoch())))
			must(t, e.WaitJudgeIdle(ctx))

			requireEffects(t, log, resource, "fixture_merge", tc.wantAutoFix)
			requireEffects(t, log, resource, "fixture_alert", tc.wantBrake)
		})
	}
}

func TestEngine_JudgeNoulResultMergedIntoGateObservation(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeNoulGateRules)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return answeredNoulProbsEnvelope(req, map[string]float64{"intent_a": 0.9, "intent_b": 0.1}), nil
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
		func(_, _, _, judgeType string) (engine.JudgeBinding, bool) {
			if judgeType != "typesafe_plain_noul" {
				return engine.JudgeBinding{}, false
			}
			return engine.JudgeBinding{Evaluator: eval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
		})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-gate-merge", resource, "issue body", 1, epoch())))
	must(t, e.WaitJudgeIdle(ctx))

	requireEffects(t, log, resource, "fixture_merge", 1)
	record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_plain_noul.intent", resource), engine.KeyJudgeResult)
	if record.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("noul telemetry outcome = %q, want answered", record.Outcome)
	}
	gateState := readState[gatedomain.GateState](t, st, "gate", persistedID(unitA, "gate.intent_gate", resource), gategen.KeyGateDomainState)
	slot, ok := gateState.Slots["intent_a"]
	if !ok {
		t.Fatalf("gate slots missing intent_a: %+v", gateState.Slots)
	}
	if string(slot.ValueJSON) != "0.9" || slot.Rev != 1 {
		t.Fatalf("gate intent_a slot = %+v, want value 0.9 rev 1 from noul result merged with triggering event rev", slot)
	}
	if gateState.Pins["confident"] != gatedomain.TriTrue {
		t.Fatalf("gate confident pin = %v, want TriTrue (state=%+v)", gateState.Pins["confident"], gateState)
	}
}

func waitJudgeSignal(t *testing.T, ctx context.Context, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s: %v", what, ctx.Err())
	}
}

func waitJudgeValue[T any](t *testing.T, ctx context.Context, ch <-chan T, what string) T {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-ctx.Done():
		t.Fatalf("timed out waiting for %s: %v", what, ctx.Err())
		var zero T
		return zero
	}
}

func requireWaitJudgeIdleBlocked(t *testing.T, e *engine.Engine, what string) (chan error, func()) {
	t.Helper()
	parent, parentCancel := context.WithTimeout(context.Background(), 2*time.Second)
	sig, cancelSig := newDoneSignalContext(parent)
	done := make(chan error, 1)
	go func() { done <- e.WaitJudgeIdle(sig) }()
	select {
	case <-sig.done:
	case err := <-done:
		cancelSig()
		parentCancel()
		t.Fatalf("WaitJudgeIdle returned %v before %s", err, what)
	case <-parent.Done():
		cancelSig()
		parentCancel()
		t.Fatalf("WaitJudgeIdle did not block before %s", what)
	}
	return done, func() {
		cancelSig()
		parentCancel()
	}
}

func findActions(t *testing.T, log *effectsLog, key, typ string) []spi.ActionRequest {
	t.Helper()
	writes, _ := log.snapshot()
	var out []spi.ActionRequest
	for _, req := range writes {
		if req.Causal.ResourceKey == key && req.ActionType == typ {
			out = append(out, req)
		}
	}
	return out
}

func judgeRefEvent(t *testing.T, id, key string, at time.Time, digest string) protocol.EventEnvelope {
	t.Helper()
	ev := protocol.EventEnvelope{
		EventID: id, RootEventIDs: []string{id}, SignalType: "fixture_status", SignalName: "run", ResourceKey: key,
		ObservedAt: at, OccurredAt: &at, PayloadRef: digest,
	}
	must(t, ev.Validate())
	return ev
}

func TestEngine_JudgeClaimCheckBlobHydration(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeBlobRules)
	body := strings.Repeat("p", 5*1024)
	payload, err := json.Marshal(map[string]any{"id": resource, "rev": 1, "status": "issue", "body": body})
	must(t, err)
	blobs := newTestBlobStore()
	ref, err := blobs.Put(t.Context(), payload, "application/json")
	must(t, err)

	newBlobEngine := func(t *testing.T, blobs spi.BlobStore, eval *fakeJudgeEvaluator) (*engine.Engine, store.Store, *effectsLog) {
		t.Helper()
		st := store.NewMemStore()
		t.Cleanup(func() { must(t, st.Close()) })
		pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
		log := &effectsLog{}
		e := newEngine(t, engine.EngineConfig{
			Store: st, Blobs: blobs, Collectors: &collectorLog{}, Runner: localRunner(t, log),
			JudgePool: pool, JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
		})
		seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
		return e, st, log
	}

	highConfidence := func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
	}

	t.Run("valid ref-only signal hydrates 5KiB body for evaluation and completion", func(t *testing.T) {
		eval := &fakeJudgeEvaluator{fn: highConfidence}
		e, _, log := newBlobEngine(t, blobs, eval)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, judgeRefEvent(t, "ev-blob-valid", resource, epoch(), ref.Digest)))
		must(t, e.WaitJudgeIdle(ctx))

		requests := eval.receivedRequests()
		if len(requests) != 1 || requests[0].Text != body {
			t.Fatalf("evaluator requests = %+v, want one with hydrated 5KiB body", requests)
		}
		actions := findActions(t, log, resource, "fixture_merge")
		if len(actions) != 1 {
			t.Fatalf("fixture_merge actions = %d, want 1", len(actions))
		}
		var attrs map[string]any
		must(t, json.Unmarshal(actions[0].PayloadJSON, &attrs))
		if attrs["subject"] != body {
			t.Fatalf("completion reflex subject = %v, want hydrated blob body", attrs["subject"])
		}
		requireEffects(t, log, resource, "fixture_alert", 0)
	})

	t.Run("missing blob fails closed with zero evaluator calls", func(t *testing.T) {
		missing := newTestBlobStore()
		digest := missing.digest([]byte(`{"id":"absent","body":"never stored"}`))
		eval := &fakeJudgeEvaluator{fn: highConfidence}
		e, st, log := newBlobEngine(t, missing, eval)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, judgeRefEvent(t, "ev-blob-missing", resource, epoch(), digest)))
		must(t, e.WaitJudgeIdle(ctx))

		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator calls = %d, want 0 for missing blob", eval.calls.Load())
		}
		requireEffects(t, log, resource, "fixture_merge", 0)
		requireEffects(t, log, resource, "fixture_alert", 1)
		record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
		if record.Outcome != protocol.JudgeOutcomeError || record.ErrorMessage == "" {
			t.Fatalf("missing blob telemetry = %+v, want error with reason", record)
		}
	})

	t.Run("corrupt blob fails closed with zero evaluator calls", func(t *testing.T) {
		corrupt := newTestBlobStore()
		ref, err := corrupt.Put(t.Context(), payload, "application/json")
		must(t, err)
		corrupt.corrupt[ref.Digest] = []byte(`{"id":"tampered","body":"tampered"}`)
		eval := &fakeJudgeEvaluator{fn: highConfidence}
		e, st, log := newBlobEngine(t, corrupt, eval)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		must(t, e.IngestEvent(ctx, unitA, judgeRefEvent(t, "ev-blob-corrupt", resource, epoch(), ref.Digest)))
		must(t, e.WaitJudgeIdle(ctx))

		if eval.calls.Load() != 0 {
			t.Fatalf("evaluator calls = %d, want 0 for corrupt blob", eval.calls.Load())
		}
		requireEffects(t, log, resource, "fixture_merge", 0)
		requireEffects(t, log, resource, "fixture_alert", 1)
		record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
		if record.Outcome != protocol.JudgeOutcomeError || record.ErrorMessage == "" {
			t.Fatalf("corrupt blob telemetry = %+v, want error with reason", record)
		}
	})
}

func TestEngine_JudgeNonAnsweredFamiliesEmitNoCompletion(t *testing.T) {
	families := []struct {
		name       string
		rules      string
		judgeType  string
		judgeAddr  string
		actionType string
	}{
		{name: "noul", rules: judgeUnconditionalNoulRules, judgeType: "typesafe_noul", judgeAddr: "judge.typesafe_noul.intent", actionType: "fixture_merge"},
		{name: "score", rules: judgeUnconditionalScoreRules, judgeType: "typesafe_score", judgeAddr: "judge.typesafe_score.severity", actionType: "fixture_alert"},
	}
	for _, family := range families {
		family := family
		t.Run(family.name, func(t *testing.T) {
			plan, path := compileJudgePlan(t, family.rules)
			cases := []struct {
				name       string
				want       protocol.JudgeOutcome
				wantEffect int
				envelope   func(req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error)
			}{
				{
					name: "error",
					want: protocol.JudgeOutcomeError,
					envelope: func(spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
						return protocol.JudgeResultEnvelope{}, errors.New("upstream failure")
					},
				},
				{
					name: "abstain",
					want: protocol.JudgeOutcomeAbstain,
					envelope: func(req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
						return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "judge abstained"), nil
					},
				},
				{
					name: "timeout",
					want: protocol.JudgeOutcomeTimeout,
					envelope: func(spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
						return protocol.JudgeResultEnvelope{}, context.DeadlineExceeded
					},
				},
				{
					name:       "answered positive control",
					want:       protocol.JudgeOutcomeAnswered,
					wantEffect: 1,
					envelope: func(req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
						if family.judgeType == "typesafe_noul" {
							return answeredNoulProbsEnvelope(req, map[string]float64{"intent_a": 0.95, "intent_b": 0.05}), nil
						}
						env := judgeBaseEnvelope(req)
						env.Outcome = protocol.JudgeOutcomeAnswered
						env.Answer = &protocol.JudgeAnswer{Score: &protocol.ScoreAnswer{Kind: protocol.ScoreKindScalar, Value: 90, Confidence: 0.95}}
						return env, nil
					},
				},
			}
			for _, tc := range cases {
				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
						return tc.envelope(req)
					}}
					resolver := func(_, _, _, judgeType string) (engine.JudgeBinding, bool) {
						if judgeType != family.judgeType {
							return engine.JudgeBinding{}, false
						}
						return engine.JudgeBinding{Evaluator: eval, EndpointTrust: policy.EndpointLocal, EndpointHost: "localhost"}, true
					}
					e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0}, resolver)
					seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
					ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
					defer cancel()
					must(t, e.LoadUnit(ctx, unitA, path, plan))
					must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-family-"+family.name+"-"+tc.name, resource, "issue", 1, epoch())))
					must(t, e.WaitJudgeIdle(ctx))

					if eval.calls.Load() != 1 {
						t.Fatalf("evaluator calls = %d, want 1", eval.calls.Load())
					}
					requireEffects(t, log, resource, family.actionType, tc.wantEffect)
					record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, family.judgeAddr, resource), engine.KeyJudgeResult)
					if record.Outcome != tc.want {
						t.Fatalf("telemetry outcome = %q, want %q", record.Outcome, tc.want)
					}
				})
			}
		})
	}
}

func TestEngine_JudgeGateErrorDoesNotBlockLaterReflex(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeGateErrorRules)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0},
		fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
	reflexDone := make(chan struct{})
	var reflexOnce sync.Once
	e.SetInternalEventHookForTest(func(signalType, signalName string, isJudge bool) {
		if !isJudge && signalType == "reflex" && signalName == "reflex.fixture_merge.still_runs.succeeded" {
			reflexOnce.Do(func() { close(reflexDone) })
		}
	})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-gate-error", resource, "issue", 1, epoch())))
	err := e.WaitJudgeIdle(ctx)
	if err == nil {
		t.Fatal("WaitJudgeIdle = nil, want gate evaluation error")
	}
	waitJudgeSignal(t, ctx, reflexDone, "later reflex to complete after gate error")
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)
	if err := e.TickNow(ctx); err != nil {
		t.Fatalf("TickNow after gate error: %v", err)
	}
}

func TestEngine_NonJudgeGateErrorStopsLaterReflex(t *testing.T) {
	plan, path := compileJudgePlan(t, nonJudgeGateErrorRules)
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	gateSaveErr := errors.New("fixture: injected gate save error")
	var failGate atomic.Bool
	failing := &saveHookStore{
		Store: st,
		before: func(_ context.Context, actorType, _ string, _ actorrt.StateManager) error {
			if actorType == "gate" && failGate.Load() {
				return gateSaveErr
			}
			return nil
		},
	}
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: failing, Collectors: &collectorLog{}, Runner: localRunner(t, log), Now: epoch,
	})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	failGate.Store(true)
	err := e.IngestEvent(ctx, unitA, statusEvent(t, "ev-gate-save-error", resource, "issue", 1, epoch()))
	if !errors.Is(err, gateSaveErr) {
		t.Fatalf("IngestEvent error = %v, want injected gate save error", err)
	}
	if err := e.TickNow(ctx); err != nil {
		t.Fatalf("TickNow after rejected signal: %v", err)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
}

func TestEngine_JudgeDrainSupersessionRevalidatesCompletion(t *testing.T) {
	const resourceBlock = "org|repo#9"
	plan, path := compileJudgePlan(t, judgeDrainSupersessionRules)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		switch req.Causal.EventID {
		case "ev-supersede-1":
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
		case "ev-supersede-2":
			return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "superseding uncertain judge"), nil
		default:
			return protocol.JudgeResultEnvelope{}, errors.New("unexpected judge event")
		}
	}}
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: time.Second, CacheSize: 0})
	log := &effectsLog{}
	runner := &blockingActionRunner{
		ActionRunner: localRunner(t, log),
		blockType:    "fixture_reconcile",
		entered:      make(chan struct{}),
		release:      make(chan struct{}),
	}
	var releaseOnce sync.Once
	releaseDrain := func() { releaseOnce.Do(func() { close(runner.release) }) }
	t.Cleanup(releaseDrain)
	e := newEngine(t, engine.EngineConfig{
		Store: st, Collectors: &collectorLog{}, Runner: runner, JudgePool: pool,
		JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
	})
	completions := make(chan uint64, 4)
	e.SetJudgeCompletionHookForTest(func(_ string, seq uint64) { completions <- seq })
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))

	blockDone := make(chan error, 1)
	go func() {
		blockDone <- e.IngestEvent(ctx, unitA, statusEvent(t, "ev-drain-block", resourceBlock, "block", 1, epoch()))
	}()
	waitJudgeSignal(t, ctx, runner.entered, "unrelated context-aware runner to occupy drain")

	seq1Done := make(chan error, 1)
	go func() {
		seq1Done <- e.IngestEvent(ctx, unitA, statusEvent(t, "ev-supersede-1", resource, "first issue", 1, epoch()))
	}()
	if seq := waitJudgeValue(t, ctx, completions, "sequence 1 completion enqueue"); seq != 1 {
		t.Fatalf("first enqueued judge completion seq = %d, want 1", seq)
	}

	seq2Done := make(chan error, 1)
	go func() {
		seq2Done <- e.IngestEvent(ctx, unitA, statusEvent(t, "ev-supersede-2", resource, "second issue", 2, epoch()))
	}()
	if seq := waitJudgeValue(t, ctx, completions, "sequence 2 completion enqueue"); seq != 2 {
		t.Fatalf("second enqueued judge completion seq = %d, want 2", seq)
	}

	releaseDrain()
	for name, done := range map[string]chan error{"blocking ingest": blockDone, "sequence 1 ingest": seq1Done, "sequence 2 ingest": seq2Done} {
		if err := waitJudgeValue(t, ctx, done, name); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	must(t, e.WaitJudgeIdle(ctx))

	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 1)
	requireEffects(t, log, resourceBlock, "fixture_reconcile", 1)
	requests := eval.receivedRequests()
	var seq1Op, seq2Op string
	for _, req := range requests {
		switch req.Causal.EventID {
		case "ev-supersede-1":
			seq1Op = req.OperationID
		case "ev-supersede-2":
			seq2Op = req.OperationID
		}
	}
	latest := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
	if latest.OperationID != seq2Op || latest.Outcome != protocol.JudgeOutcomeAbstain {
		t.Fatalf("latest telemetry = %+v, want sequence 2 (%s) abstain; sequence 1 was %s", latest, seq2Op, seq1Op)
	}
}

func TestEngine_JudgeTelemetrySaveOrdering(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	backing := store.NewMemStore()
	t.Cleanup(func() { must(t, backing.Close()) })
	firstSaveEntered := make(chan struct{})
	releaseFirstSave := make(chan struct{})
	secondSaveEntered := make(chan struct{})
	var releaseOnce sync.Once
	releaseFirst := func() { releaseOnce.Do(func() { close(releaseFirstSave) }) }
	t.Cleanup(releaseFirst)
	var saveCount atomic.Int32
	st := &saveHookStore{Store: backing, before: func(ctx context.Context, actorType, _ string, _ actorrt.StateManager) error {
		if actorType != "judge_result" {
			return nil
		}
		switch saveCount.Add(1) {
		case 1:
			close(firstSaveEntered)
			select {
			case <-releaseFirstSave:
			case <-ctx.Done():
				return ctx.Err()
			}
		case 2:
			close(secondSaveEntered)
		}
		return nil
	}}
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		if req.Causal.EventID == "ev-order-1" {
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
		}
		return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "later run abstains"), nil
	}}
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: time.Second, CacheSize: 0})
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: st, Collectors: &collectorLog{}, Runner: localRunner(t, log), JudgePool: pool,
		JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
	})
	writeBlocked := make(chan struct{})
	var blockedOnce sync.Once
	e.SetJudgeWriteBlockedHookForTest(func() { blockedOnce.Do(func() { close(writeBlocked) }) })
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-order-1", resource, "first issue", 1, epoch())))
	waitJudgeSignal(t, ctx, firstSaveEntered, "first judge_result Save to block")
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-order-2", resource, "second issue", 2, epoch())))
	select {
	case <-writeBlocked:
		releaseFirst()
	case <-secondSaveEntered:
		releaseFirst()
	case <-ctx.Done():
		t.Fatal("timed out waiting for second telemetry write admission")
	}
	must(t, e.WaitJudgeIdle(ctx))

	requests := eval.receivedRequests()
	if len(requests) != 2 {
		t.Fatalf("evaluator requests = %d, want 2", len(requests))
	}
	var seq1Op, seq2Op string
	for _, req := range requests {
		switch req.Causal.EventID {
		case "ev-order-1":
			seq1Op = req.OperationID
		case "ev-order-2":
			seq2Op = req.OperationID
		}
	}
	var latest engine.JudgeTelemetryRecord
	must(t, stateManager(t, backing, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource)).Get(ctx, engine.KeyJudgeResult, &latest))
	if latest.OperationID != seq2Op || latest.Outcome != protocol.JudgeOutcomeAbstain {
		t.Fatalf("fresh StateManager latest = %+v, want newer operation %s abstain (older was %s)", latest, seq2Op, seq1Op)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 1)
}

func TestEngine_JudgeCompletionIdentityStableAcrossRetryAndRestart(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	log := &effectsLog{}
	sharedRunner := localRunner(t, log)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	newEngineOn := func() *engine.Engine {
		eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
		}}
		pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
		e := newEngine(t, engine.EngineConfig{
			Store: st, Collectors: &collectorLog{}, Runner: sharedRunner, JudgePool: pool,
			JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
		})
		must(t, e.LoadUnit(ctx, unitA, path, plan))
		return e
	}

	e1 := newEngineOn()
	ev1 := statusEvent(t, "ev-identity-1", resource, "issue", 1, epoch())
	must(t, e1.IngestEvent(ctx, unitA, ev1))
	must(t, e1.WaitJudgeIdle(ctx))
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)

	must(t, e1.IngestEvent(ctx, unitA, ev1))
	must(t, e1.WaitJudgeIdle(ctx))
	requireEffects(t, log, resource, "fixture_merge", 1)

	e2 := newEngineOn()
	ev2 := statusEvent(t, "ev-identity-2", resource, "issue", 2, epoch())
	must(t, e2.IngestEvent(ctx, unitA, ev2))
	must(t, e2.WaitJudgeIdle(ctx))

	actions := findActions(t, log, resource, "fixture_merge")
	if len(actions) != 2 {
		t.Fatalf("fixture_merge actions = %d, want 2 (one per distinct source event across restart)", len(actions))
	}
	if actions[0].Causal.OperationID == actions[1].Causal.OperationID || actions[0].Causal.EventID == actions[1].Causal.EventID {
		t.Fatalf("post-restart action reused identity: first=%+v second=%+v", actions[0].Causal, actions[1].Causal)
	}
	for _, action := range actions {
		if !strings.HasPrefix(action.Causal.EventID, "judge.completed:judge:") {
			t.Fatalf("action event ID %q is not bound to a judge operation ID", action.Causal.EventID)
		}
	}
}

func TestEngine_JudgeCacheHitTelemetryAttribution(t *testing.T) {
	const resourceB = "org|repo#2"
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		env := answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05})
		env.PromptTokens = 11
		env.CompletionTokens = 7
		env.CostUSD = 0.25
		return env, nil
	}}
	e, st, log, _ := newJudgeEngine(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 8},
		fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"))
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-cache-a", resource, "identical issue text", 1, epoch())))
	must(t, e.WaitJudgeIdle(ctx))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-cache-b", resourceB, "identical issue text", 1, epoch())))
	must(t, e.WaitJudgeIdle(ctx))

	if eval.calls.Load() != 1 {
		t.Fatalf("evaluator calls = %d, want 1 (second resource must hit cache)", eval.calls.Load())
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resourceB, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)
	requireEffects(t, log, resourceB, "fixture_alert", 0)

	actorID := persistedID(unitA, "judge.typesafe_choice.triage", resource)
	recordA := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", actorID, engine.KeyJudgeResult)
	recordB := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resourceB), engine.KeyJudgeResult)
	if recordA.PromptTokens != 11 || recordA.CompletionTokens != 7 || recordA.CostUSD != 0.25 {
		t.Fatalf("first telemetry usage = %+v, want 11 prompt / 7 completion / 0.25 cost", recordA)
	}
	if recordB.OperationID == "" || recordB.OperationID == recordA.OperationID {
		t.Fatalf("cache-hit telemetry operation ID = %q, want distinct from first %q", recordB.OperationID, recordA.OperationID)
	}
	if recordB.PromptTokens != 0 || recordB.CompletionTokens != 0 || recordB.CostUSD != 0 {
		t.Fatalf("cache-hit telemetry recorded fresh provider usage: %+v", recordB)
	}
	if recordB.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("cache-hit telemetry outcome = %q, want answered", recordB.Outcome)
	}
	auditB := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resourceB), engine.JudgeAuditStateKey(recordB.OperationID))
	if auditB.OperationID != recordB.OperationID || auditB.PromptTokens != 0 || auditB.CompletionTokens != 0 || auditB.CostUSD != 0 {
		t.Fatalf("cache-hit audit = %+v, want current operation with zero fresh usage", auditB)
	}
	actionsB := findActions(t, log, resourceB, "fixture_merge")
	if len(actionsB) != 1 {
		t.Fatalf("fixture_merge actions for second resource = %d, want 1", len(actionsB))
	}
	if want := "judge.completed:" + recordB.OperationID; actionsB[0].Causal.EventID != want {
		t.Fatalf("second resource action EventID = %q, want %q", actionsB[0].Causal.EventID, want)
	}
}

func TestEngine_JudgeFailureLifecycleAndPostStop(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)

	t.Run("nil resolver delayed save and brake remain tracked through post stop", func(t *testing.T) {
		backing := store.NewMemStore()
		t.Cleanup(func() { must(t, backing.Close()) })
		saveEntered := make(chan struct{})
		releaseSave := make(chan struct{})
		var saveReleaseOnce sync.Once
		releaseSaveFn := func() { saveReleaseOnce.Do(func() { close(releaseSave) }) }
		t.Cleanup(releaseSaveFn)
		var saveOnce sync.Once
		st := &saveHookStore{Store: backing, before: func(ctx context.Context, actorType, _ string, _ actorrt.StateManager) error {
			if actorType != "judge_result" {
				return nil
			}
			saveOnce.Do(func() { close(saveEntered) })
			select {
			case <-releaseSave:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		}}
		pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
		log := &effectsLog{}
		brakeEntered := make(chan struct{})
		releaseBrake := make(chan struct{})
		var brakeReleaseOnce sync.Once
		releaseBrakeFn := func() { brakeReleaseOnce.Do(func() { close(releaseBrake) }) }
		t.Cleanup(releaseBrakeFn)
		runner := &blockingActionRunner{
			ActionRunner: localRunner(t, log),
			blockType:    "fixture_alert",
			entered:      brakeEntered,
			release:      releaseBrake,
		}
		e := newEngine(t, engine.EngineConfig{
			Store: st, Collectors: &collectorLog{}, Runner: runner, JudgePool: pool,
			JudgeResolver: nil, Now: epoch,
		})
		seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))

		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-nil-resolver", resource, "issue", 1, epoch())))
		waitJudgeSignal(t, ctx, saveEntered, "nil resolver telemetry Save to start")
		idleDone1, cleanup1 := requireWaitJudgeIdleBlocked(t, e, "delayed telemetry Save completes")
		defer cleanup1()

		releaseSaveFn()
		waitJudgeSignal(t, ctx, brakeEntered, "Choice brake to start after telemetry Save")
		idleDone2, cleanup2 := requireWaitJudgeIdleBlocked(t, e, "blocked Choice brake drains")
		defer cleanup2()

		releaseBrakeFn()
		if err := waitJudgeValue(t, ctx, idleDone1, "first WaitJudgeIdle"); err != nil {
			t.Fatalf("first WaitJudgeIdle: %v", err)
		}
		if err := waitJudgeValue(t, ctx, idleDone2, "second WaitJudgeIdle"); err != nil {
			t.Fatalf("second WaitJudgeIdle: %v", err)
		}
		requireEffects(t, log, resource, "fixture_alert", 1)
		requireEffects(t, log, resource, "fixture_merge", 0)
		beforeStop := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
		if beforeStop.Outcome != protocol.JudgeOutcomeError || beforeStop.OperationID == "" {
			t.Fatalf("nil resolver telemetry = %+v, want error", beforeStop)
		}

		stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
		defer stopCancel()
		must(t, e.Stop(stopCtx))

		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-post-stop", resource, "post stop issue", 2, epoch())))
		requireEffects(t, log, resource, "fixture_alert", 1)
		requireEffects(t, log, resource, "fixture_merge", 0)
		afterStop := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
		if afterStop.OperationID != beforeStop.OperationID || afterStop.Outcome != beforeStop.Outcome {
			t.Fatalf("post-Stop input produced new judge telemetry: before=%+v after=%+v", beforeStop, afterStop)
		}
	})

	t.Run("closed pool before submission tracks synthetic failure through drain", func(t *testing.T) {
		backing := store.NewMemStore()
		t.Cleanup(func() { must(t, backing.Close()) })
		saveEntered := make(chan struct{})
		releaseSave := make(chan struct{})
		var saveReleaseOnce sync.Once
		releaseSaveFn := func() { saveReleaseOnce.Do(func() { close(releaseSave) }) }
		t.Cleanup(releaseSaveFn)
		var saveOnce sync.Once
		st := &saveHookStore{Store: backing, before: func(ctx context.Context, actorType, _ string, _ actorrt.StateManager) error {
			if actorType != "judge_result" {
				return nil
			}
			saveOnce.Do(func() { close(saveEntered) })
			select {
			case <-releaseSave:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		}}
		pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
		closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Second)
		must(t, pool.Close(closeCtx))
		closeCancel()
		eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
		}}
		log := &effectsLog{}
		brakeEntered := make(chan struct{})
		releaseBrake := make(chan struct{})
		var brakeReleaseOnce sync.Once
		releaseBrakeFn := func() { brakeReleaseOnce.Do(func() { close(releaseBrake) }) }
		t.Cleanup(releaseBrakeFn)
		runner := &blockingActionRunner{
			ActionRunner: localRunner(t, log),
			blockType:    "fixture_alert",
			entered:      brakeEntered,
			release:      releaseBrake,
		}
		e := newEngine(t, engine.EngineConfig{
			Store: st, Collectors: &collectorLog{}, Runner: runner, JudgePool: pool,
			JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
		})
		seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		must(t, e.LoadUnit(ctx, unitA, path, plan))

		must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-closed-pool", resource, "issue", 1, epoch())))
		waitJudgeSignal(t, ctx, saveEntered, "closed pool telemetry Save to start")
		idleDone1, cleanup1 := requireWaitJudgeIdleBlocked(t, e, "delayed closed-pool telemetry Save completes")
		defer cleanup1()

		releaseSaveFn()
		waitJudgeSignal(t, ctx, brakeEntered, "closed pool Choice brake to start")
		idleDone2, cleanup2 := requireWaitJudgeIdleBlocked(t, e, "blocked closed-pool brake drains")
		defer cleanup2()

		releaseBrakeFn()
		if err := waitJudgeValue(t, ctx, idleDone1, "first closed-pool WaitJudgeIdle"); err != nil {
			t.Fatalf("first closed-pool WaitJudgeIdle: %v", err)
		}
		if err := waitJudgeValue(t, ctx, idleDone2, "second closed-pool WaitJudgeIdle"); err != nil {
			t.Fatalf("second closed-pool WaitJudgeIdle: %v", err)
		}
		if eval.calls.Load() != 0 {
			t.Fatalf("closed pool evaluator calls = %d, want 0", eval.calls.Load())
		}
		requireEffects(t, log, resource, "fixture_alert", 1)
		requireEffects(t, log, resource, "fixture_merge", 0)
		record := readState[engine.JudgeTelemetryRecord](t, st, "judge_result", persistedID(unitA, "judge.typesafe_choice.triage", resource), engine.KeyJudgeResult)
		if record.Outcome != protocol.JudgeOutcomeError || record.ErrorMessage == "" {
			t.Fatalf("closed pool telemetry = %+v, want error with reason", record)
		}
	})
}

func TestEngine_JudgeIdlePropagatesTelemetrySaveFailure(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeChoiceRules)
	backing := store.NewMemStore()
	t.Cleanup(func() { must(t, backing.Close()) })
	var failed atomic.Bool
	st := &saveHookStore{Store: backing, before: func(_ context.Context, actorType, _ string, _ actorrt.StateManager) error {
		if actorType == "judge_result" && failed.CompareAndSwap(false, true) {
			return errors.New("injected telemetry save failure")
		}
		return nil
	}}
	eval := &fakeJudgeEvaluator{fn: func(_ context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		return outcomeJudgeEnvelope(req, protocol.JudgeOutcomeAbstain, "judge abstained"), nil
	}}
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: st, Collectors: &collectorLog{}, Runner: localRunner(t, log), JudgePool: pool,
		JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
	})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-save-fail", resource, "issue", 1, epoch())))
	err := e.WaitJudgeIdle(ctx)
	if err == nil || !strings.Contains(err.Error(), "persist judge telemetry") {
		t.Fatalf("WaitJudgeIdle after telemetry Save failure = %v, want persistence error", err)
	}
	requireEffects(t, log, resource, "fixture_alert", 1)
	requireEffects(t, log, resource, "fixture_merge", 0)
}

func TestEngine_JudgeIdlePropagatesDrainFailureWithQueuedListener(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeMaxDrainRules)
	evalEntered := make(chan struct{})
	releaseEval := make(chan struct{})
	var releaseOnce sync.Once
	releaseEvalFn := func() { releaseOnce.Do(func() { close(releaseEval) }) }
	t.Cleanup(releaseEvalFn)
	eval := &fakeJudgeEvaluator{fn: func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		close(evalEntered)
		select {
		case <-releaseEval:
		case <-ctx.Done():
			return protocol.JudgeResultEnvelope{}, ctx.Err()
		}
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.95, "question": 0.05}), nil
	}}
	st := store.NewMemStore()
	t.Cleanup(func() { must(t, st.Close()) })
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 1, DefaultTimeout: time.Second, CacheSize: 0})
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: st, Collectors: &collectorLog{}, Runner: localRunner(t, log), JudgePool: pool,
		JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), MaxDrainSteps: 1, Now: epoch,
	})
	reflexSucceeded := make(chan struct{})
	listenerSucceeded := make(chan struct{})
	var succeededOnce sync.Once
	var listenerOnce sync.Once
	e.SetInternalEventHookForTest(func(signalType, signalName string, isJudge bool) {
		if isJudge || signalType != "reflex" {
			return
		}
		switch signalName {
		case "reflex.fixture_merge.auto_fix.succeeded":
			succeededOnce.Do(func() { close(reflexSucceeded) })
		case "reflex.fixture_alert.after_fix.succeeded":
			listenerOnce.Do(func() { close(listenerSucceeded) })
		}
	})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-drain-budget", resource, "issue", 1, epoch())))
	waitJudgeSignal(t, ctx, evalEntered, "judge evaluation to start")
	releaseEvalFn()
	waitJudgeSignal(t, ctx, reflexSucceeded, "reflex success event to queue behind drain limit")
	err := e.WaitJudgeIdle(ctx)
	if !errors.Is(err, engine.ErrMaxDrainStepsExceeded) {
		t.Fatalf("WaitJudgeIdle = %v, want ErrMaxDrainStepsExceeded while reflex listener remains queued", err)
	}
	requireEffects(t, log, resource, "fixture_merge", 1)
	requireEffects(t, log, resource, "fixture_alert", 0)
	if err := e.TickNow(ctx); !errors.Is(err, engine.ErrMaxDrainStepsExceeded) {
		t.Fatalf("TickNow = %v, want drain limit when processing the previously queued listener", err)
	}
	waitJudgeSignal(t, ctx, listenerSucceeded, "queued listener reflex to execute after TickNow")
	requireEffects(t, log, resource, "fixture_alert", 1)
}

func TestEngine_JudgeSupersededRunPersistsStaleAudit(t *testing.T) {
	plan, path := compileJudgePlan(t, judgeDrainSupersessionRules)
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var releaseOnce sync.Once
	releaseFirstFn := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	t.Cleanup(releaseFirstFn)
	seq1Op := make(chan string, 1)
	seq2Op := make(chan string, 1)
	eval := &fakeJudgeEvaluator{fn: func(ctx context.Context, req spi.JudgeRequest) (protocol.JudgeResultEnvelope, error) {
		if req.Causal.EventID == "ev-audit-seq1" {
			seq1Op <- req.OperationID
			close(firstEntered)
			select {
			case <-releaseFirst:
			case <-ctx.Done():
				return protocol.JudgeResultEnvelope{}, ctx.Err()
			}
			return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.99, "question": 0.01}), nil
		}
		seq2Op <- req.OperationID
		return answeredChoiceEnvelope(req, "bug", map[string]float64{"bug": 0.45, "question": 0.35, "other": 0.20}), nil
	}}
	backing := store.NewMemStore()
	t.Cleanup(func() { must(t, backing.Close()) })
	seq2Committed := make(chan struct{})
	var committedOnce sync.Once
	st := &saveHookStore{Store: backing, after: func(_ context.Context, actorType, _ string, _ actorrt.StateManager) {
		if actorType == "judge_result" {
			committedOnce.Do(func() { close(seq2Committed) })
		}
	}}
	pool := newJudgePool(t, judgepool.PoolConfig{MaxConcurrency: 2, DefaultTimeout: time.Second, CacheSize: 0})
	log := &effectsLog{}
	e := newEngine(t, engine.EngineConfig{
		Store: st, Collectors: &collectorLog{}, Runner: localRunner(t, log), JudgePool: pool,
		JudgeResolver: fixedChoiceResolver(eval, policy.EndpointLocal, "localhost"), Now: epoch,
	})
	seedJudgeUnit(t, st, unitA, path, plan, "/", store.VisibilityPublic)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	must(t, e.LoadUnit(ctx, unitA, path, plan))

	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-audit-seq1", resource, "first issue", 1, epoch())))
	waitJudgeSignal(t, ctx, firstEntered, "first evaluator to block")
	must(t, e.IngestEvent(ctx, unitA, statusEvent(t, "ev-audit-seq2", resource, "second issue", 2, epoch())))
	waitJudgeSignal(t, ctx, seq2Committed, "sequence 2 answered telemetry to commit")

	releaseFirstFn()
	must(t, e.WaitJudgeIdle(ctx))

	op1 := waitJudgeValue(t, ctx, seq1Op, "sequence 1 operation ID")
	op2 := waitJudgeValue(t, ctx, seq2Op, "sequence 2 operation ID")
	actorID := persistedID(unitA, "judge.typesafe_choice.triage", resource)
	sm := stateManager(t, backing, "judge_result", actorID)
	var latest, audit1, audit2 engine.JudgeTelemetryRecord
	must(t, sm.Get(ctx, engine.KeyJudgeResult, &latest))
	must(t, sm.Get(ctx, engine.JudgeAuditStateKey(op1), &audit1))
	must(t, sm.Get(ctx, engine.JudgeAuditStateKey(op2), &audit2))
	if audit1.OperationID != op1 || audit1.Outcome != protocol.JudgeOutcomeStale {
		t.Fatalf("superseded audit record = %+v, want stale telemetry for %s", audit1, op1)
	}
	if audit2.OperationID != op2 || audit2.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("latest run audit record = %+v, want answered telemetry for %s", audit2, op2)
	}
	if latest.OperationID != op2 || latest.Outcome != protocol.JudgeOutcomeAnswered {
		t.Fatalf("latest result view = %+v, want sequence 2 %s answered", latest, op2)
	}
	requireEffects(t, log, resource, "fixture_merge", 0)
	requireEffects(t, log, resource, "fixture_alert", 1)
}

func TestEngine_JudgeProductionImports(t *testing.T) {
	for _, dir := range []string{".", "../judgepool"} {
		files, err := os.ReadDir(dir)
		must(t, err)
		for _, f := range files {
			name := f.Name()
			if f.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			parsed, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
			must(t, err)
			for _, spec := range parsed.Imports {
				path, err := strconv.Unquote(spec.Path.Value)
				must(t, err)
				if forbiddenJudgeImport(path) {
					t.Errorf("%s/%s imports forbidden production dependency %s", dir, name, path)
				}
			}
		}
	}
}

func forbiddenJudgeImport(path string) bool {
	if path == "database/sql" || strings.HasPrefix(path, "database/sql/") ||
		path == "modernc.org/sqlite" || strings.HasPrefix(path, "modernc.org/sqlite/") {
		return true
	}
	if path == "github.com/lonegunmanb/nerv/internal/authz" || strings.HasPrefix(path, "github.com/lonegunmanb/nerv/internal/authz/") ||
		path == "github.com/lonegunmanb/nerv/internal/server" || strings.HasPrefix(path, "github.com/lonegunmanb/nerv/internal/server/") {
		return true
	}
	return slices.Contains(strings.Split(path, "/"), "nib")
}
