package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"net"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	goplugin "github.com/hashicorp/go-plugin"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc/proto"
	"github.com/zclconf/go-cty/cty"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const (
	fixtureProviderName = "fixture"
	fixtureSignalType   = "fixture_signal"
	fixtureJudgeType    = "fixture_judge"
	fixtureTaskType     = "fixture_task"
	fixtureActionType   = "fixture_action"
)

var (
	fixedOccurredAt = time.Date(2026, 1, 2, 3, 4, 5, 111111111, time.UTC)
	fixedObservedAt = time.Date(2026, 1, 2, 3, 4, 6, 222222222, time.UTC)
	fixedIngestedAt = time.Date(2026, 1, 2, 3, 4, 7, 333333333, time.UTC)
	fixedCausal     = plugin.CausalEnvelope{
		ResourceKey:      "resource-1",
		EventID:          "event-1",
		OperationID:      "op-1",
		PlanRevision:     "rev-1",
		SnapshotRevision: 7,
		AuthzEpoch:       3,
	}
)

func fixtureSchemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{
		{
			Kind:       plugin.KindSignal,
			Provider:   fixtureProviderName,
			TypeName:   fixtureSignalType,
			Execution:  plugin.ExecutionPureNetworkIO,
			MaxTimeout: 5 * time.Second,
			Attributes: map[string]plugin.AttrSchema{
				"repo":      {Name: "repo", Type: cty.String, Required: true},
				"token_ref": {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
				"tags":      {Name: "tags", Type: cty.List(cty.String)},
				"labels":    {Name: "labels", Type: cty.Map(cty.String)},
				"filter": {Name: "filter", Type: cty.Object(map[string]cty.Type{
					"name":  cty.String,
					"count": cty.Number,
				})},
				"declared_secret": {Name: "declared_secret", Type: cty.String, SecretRef: true},
			},
			Outputs: map[string]cty.Type{
				"items":  cty.List(cty.String),
				"counts": cty.Map(cty.Number),
				"nested": cty.Object(map[string]cty.Type{
					"ok":     cty.Bool,
					"labels": cty.List(cty.String),
				}),
			},
		},
		{
			Kind:       plugin.KindJudge,
			Provider:   fixtureProviderName,
			TypeName:   fixtureJudgeType,
			Execution:  plugin.ExecutionPureNetworkIO,
			MaxTimeout: 10 * time.Second,
			Attributes: map[string]plugin.AttrSchema{
				"prompt":      {Name: "prompt", Type: cty.String, Required: true},
				"api_key_ref": {Name: "api_key_ref", Type: cty.String, Required: true, SecretRef: true},
			},
			Outputs: map[string]cty.Type{
				"answer":     cty.String,
				"confidence": cty.Number,
			},
			OutputAnswers: map[string]plugin.AnswerKind{
				"answer":     plugin.AnswerProb,
				"confidence": plugin.AnswerScore,
			},
			DynamicAnswerAttr: "prompt",
			DynamicAnswerKind: plugin.AnswerClass,
		},
		{
			Kind:        plugin.KindTask,
			Provider:    fixtureProviderName,
			TypeName:    fixtureTaskType,
			Execution:   plugin.ExecutionComplexOffload,
			Idempotency: plugin.IdempotencyNonReplayable,
			MaxTimeout:  90 * time.Second,
			Attributes: map[string]plugin.AttrSchema{
				"token_ref": {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
				"work":      {Name: "work", Type: cty.String, Required: true},
			},
			Outputs: map[string]cty.Type{
				"ok": cty.Bool,
			},
		},
		{
			Kind:        plugin.KindReflex,
			Provider:    fixtureProviderName,
			TypeName:    fixtureActionType,
			Execution:   plugin.ExecutionPureNetworkIO,
			Idempotency: plugin.IdempotencyReconcilable,
			MaxTimeout:  15 * time.Second,
			Attributes: map[string]plugin.AttrSchema{
				"token_ref":   {Name: "token_ref", Type: cty.String, Required: true, SecretRef: true},
				"body_secret": {Name: "body_secret", Type: cty.String, SecretRef: true},
				"target":      {Name: "target", Type: cty.String, Required: true},
			},
		},
		{
			Kind:      plugin.KindSignal,
			Provider:  fixtureProviderName,
			TypeName:  "fixture_minimal",
			Execution: plugin.ExecutionPureNetworkIO,
		},
	}
}

type reconcileRecord struct {
	operationID string
	remoteRef   string
}

type fixtureProvider struct {
	mu                 sync.Mutex
	receivedPollSpecs  []plugin.CollectorSpec
	receivedCursors    []string
	receivedActions    []plugin.ActionRequest
	receivedReconciles []reconcileRecord
	receivedJudges     []plugin.JudgeRequest
	receivedTasks      []plugin.TaskInvocation
	secretValues       []string
	actionSecrets      map[string]string
	serverDone         chan struct{}
	serverDoneOnce     sync.Once
}

func newFixtureProvider() *fixtureProvider {
	return &fixtureProvider{
		actionSecrets: make(map[string]string),
		serverDone:    make(chan struct{}),
	}
}

func (p *fixtureProvider) Name() string { return fixtureProviderName }

func (p *fixtureProvider) Schemas() []plugin.BlockSchema { return fixtureSchemas() }

func (p *fixtureProvider) recordSecret(value string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.secretValues = append(p.secretValues, value)
}

func (p *fixtureProvider) recordActionSecret(opID, value string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.actionSecrets[opID] = value
}

func (p *fixtureProvider) actionSecret(opID string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.actionSecrets[opID]
}

func (p *fixtureProvider) pollCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.receivedPollSpecs)
}

func (p *fixtureProvider) actionRequests() []plugin.ActionRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.receivedActions)
}

func (p *fixtureProvider) judgeRequests() []plugin.JudgeRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.receivedJudges)
}

func (p *fixtureProvider) taskRequests() []plugin.TaskInvocation {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.receivedTasks)
}

type fixturePollConfig struct {
	TokenRef     string   `json:"token_ref"`
	Block        bool     `json:"block"`
	SecretEcho   bool     `json:"secret_echo"`
	Unauthorized bool     `json:"unauthorized"`
	RequireRefs  []string `json:"require_refs"`
	ForbidRefs   []string `json:"forbid_refs"`
	EchoAuthor   string   `json:"echo_author"`
	EchoBody     string   `json:"echo_body"`
}

func (p *fixtureProvider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	if spec.SignalType != fixtureSignalType && spec.SignalType != "fixture_minimal" {
		return nil, fmt.Errorf("fixture: unsupported signal type %q", spec.SignalType)
	}
	if err := spi.RequireLocalSafe(spec.Execution); err != nil {
		return nil, err
	}
	var cfg fixturePollConfig
	if len(spec.ConfigJSON) > 0 {
		if err := json.Unmarshal(spec.ConfigJSON, &cfg); err != nil {
			return nil, fmt.Errorf("fixture: decode poll config: %w", err)
		}
	}
	return func(ctx context.Context, cursor string) (plugin.PollResult, error) {
		p.mu.Lock()
		p.receivedPollSpecs = append(p.receivedPollSpecs, spec)
		p.receivedCursors = append(p.receivedCursors, cursor)
		p.mu.Unlock()
		if cfg.Block {
			<-ctx.Done()
			p.serverDoneOnce.Do(func() { close(p.serverDone) })
			return plugin.PollResult{}, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return plugin.PollResult{}, err
		}
		secretValue := ""
		if cfg.TokenRef != "" {
			resolved, err := deps.Secrets.Resolve(ctx, cfg.TokenRef)
			if err != nil {
				return plugin.PollResult{}, err
			}
			secretValue = resolved.Value()
			p.recordSecret(secretValue)
		}
		if err := checkRefs(ctx, deps.Secrets, cfg.RequireRefs, cfg.ForbidRefs); err != nil {
			return plugin.PollResult{}, err
		}
		if cfg.Unauthorized {
			_, err := deps.Secrets.Resolve(ctx, "secret.unauthorized.ref")
			if err == nil {
				return plugin.PollResult{}, errors.New("fixture: unauthorized ref resolved")
			}
			return plugin.PollResult{}, fmt.Errorf("fixture: unauthorized lookup failed: %w (token=%s)", err, secretValue)
		}
		payload := []byte(`{"author":"nerv-bot","body":"hello"}`)
		if cfg.SecretEcho {
			payload = []byte(fmt.Sprintf(`{"secret":%q}`, secretValue))
		}
		if cfg.EchoBody != "" {
			author := cfg.EchoAuthor
			if author == "" {
				author = "nerv-bot"
			}
			payload = []byte(fmt.Sprintf(`{"author":%q,"body":%q}`, author, cfg.EchoBody))
		}
		return plugin.PollResult{
			Events:     []plugin.EventEnvelope{fixtureEvent(spec, payload)},
			NextCursor: "cursor-2",
			RetryAfter: 1500 * time.Millisecond,
		}, nil
	}, nil
}

func checkRefs(ctx context.Context, resolver plugin.SecretResolver, require, forbid []string) error {
	for _, ref := range require {
		if _, err := resolver.Resolve(ctx, ref); err != nil {
			return fmt.Errorf("fixture: required ref %q missing: %w", ref, err)
		}
	}
	for _, ref := range forbid {
		if _, err := resolver.Resolve(ctx, ref); err == nil {
			return fmt.Errorf("fixture: forbidden ref %q unexpectedly resolved", ref)
		}
	}
	return nil
}

func fixtureEvent(spec plugin.CollectorSpec, payload []byte) plugin.EventEnvelope {
	occurred := fixedOccurredAt
	return plugin.EventEnvelope{
		EventID:      "evt-1",
		RootEventIDs: []string{"root-a", "root-b"},
		EvidenceKey:  "evidence-1",
		OccurredAt:   &occurred,
		ObservedAt:   fixedObservedAt,
		IngestedAt:   fixedIngestedAt,
		SignalType:   spec.SignalType,
		SignalName:   spec.ID,
		ResourceKey:  "resource-1",
		Payload:      payload,
	}
}

type fixtureActionConfig struct {
	TokenRef string `json:"token_ref"`
}

type fixtureActionHandler struct {
	provider *fixtureProvider
	deps     plugin.ProviderDeps
	cfg      fixtureActionConfig
	mu       sync.Mutex
	targets  map[string]string
}

func (p *fixtureProvider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	if actionType != fixtureActionType {
		return nil, fmt.Errorf("fixture: unsupported action type %q", actionType)
	}
	var cfg fixtureActionConfig
	if len(cfgJSON) > 0 {
		if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
			return nil, fmt.Errorf("fixture: decode action config: %w", err)
		}
	}
	return &fixtureActionHandler{provider: p, deps: deps, cfg: cfg, targets: make(map[string]string)}, nil
}

func (h *fixtureActionHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	h.provider.mu.Lock()
	h.provider.receivedActions = append(h.provider.receivedActions, req)
	h.provider.mu.Unlock()
	if err := spi.RequireLocalSafe(req.Execution); err != nil {
		return plugin.ActionReceipt{}, err
	}
	if h.cfg.TokenRef != "" {
		resolved, err := h.deps.Secrets.Resolve(ctx, h.cfg.TokenRef)
		if err != nil {
			return plugin.ActionReceipt{}, err
		}
		h.provider.recordActionSecret(req.Causal.OperationID, resolved.Value())
	}
	var payload struct {
		Status     string `json:"status"`
		BodySecret string `json:"body_secret"`
	}
	if len(req.PayloadJSON) > 0 {
		if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil {
			return plugin.ActionReceipt{}, fmt.Errorf("fixture: decode action payload: %w", err)
		}
	}
	if payload.BodySecret != "" {
		resolved, err := h.deps.Secrets.Resolve(ctx, payload.BodySecret)
		if err != nil {
			return plugin.ActionReceipt{}, err
		}
		h.provider.recordSecret(resolved.Value())
	}
	opID := req.Causal.OperationID
	status := plugin.ActionStatusSucceeded
	remoteRef := "remote/" + opID
	switch payload.Status {
	case "conflict":
		status = plugin.ActionStatusConflict
		remoteRef = ""
	case "unknown":
		status = plugin.ActionStatusUnknown
		remoteRef = ""
	}
	if status == plugin.ActionStatusSucceeded {
		h.mu.Lock()
		h.targets[opID] = remoteRef
		h.mu.Unlock()
	}
	return plugin.ActionReceipt{
		OperationID: opID,
		Status:      status,
		RemoteRef:   remoteRef,
		ObservedAt:  fixedObservedAt,
	}, nil
}

func (h *fixtureActionHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	h.provider.mu.Lock()
	h.provider.receivedReconciles = append(h.provider.receivedReconciles, reconcileRecord{operationID, remoteRef})
	h.provider.mu.Unlock()
	if h.cfg.TokenRef != "" {
		if _, err := h.deps.Secrets.Resolve(ctx, h.cfg.TokenRef); err != nil {
			return plugin.ActionReceipt{}, err
		}
	}
	resolvedRef := remoteRef
	h.mu.Lock()
	if stored, ok := h.targets[operationID]; ok && resolvedRef == "" {
		resolvedRef = stored
	}
	h.mu.Unlock()
	if resolvedRef == "" {
		return plugin.ActionReceipt{OperationID: operationID, Status: plugin.ActionStatusUnknown, ObservedAt: fixedObservedAt}, nil
	}
	return plugin.ActionReceipt{
		OperationID: operationID,
		Status:      plugin.ActionStatusSucceeded,
		RemoteRef:   resolvedRef,
		ObservedAt:  fixedObservedAt,
	}, nil
}

type fixtureJudgeConfig struct {
	EndpointHost  string `json:"endpoint_host"`
	EndpointTrust string `json:"endpoint_trust"`
	APIKeyRef     string `json:"api_key_ref"`
	Reject        bool   `json:"reject"`
}

type fixtureJudgeEvaluator struct {
	provider *fixtureProvider
	deps     plugin.ProviderDeps
	cfg      fixtureJudgeConfig
}

func (p *fixtureProvider) NewJudgeEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	var cfg fixtureJudgeConfig
	if len(cfgJSON) > 0 {
		if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
			return nil, "", "", fmt.Errorf("fixture: decode judge config: %w", err)
		}
	}
	if cfg.Reject {
		return nil, "", "", errors.New("fixture: judge config rejected")
	}
	if cfg.APIKeyRef != "" {
		if _, err := plugin.ParseSecretRef(cfg.APIKeyRef); err != nil {
			return nil, "", "", err
		}
	}
	trust := plugin.EndpointTrust(cfg.EndpointTrust)
	if trust == "" {
		trust = plugin.EndpointLocal
	}
	host := cfg.EndpointHost
	if host == "" {
		host = "http://127.0.0.1:8080"
	}
	return &fixtureJudgeEvaluator{provider: p, deps: deps, cfg: cfg}, trust, host, nil
}

func (*fixtureJudgeEvaluator) Kind() string { return fixtureJudgeType }

func (e *fixtureJudgeEvaluator) Evaluate(ctx context.Context, req plugin.JudgeRequest) (plugin.JudgeResultEnvelope, error) {
	e.provider.mu.Lock()
	e.provider.receivedJudges = append(e.provider.receivedJudges, req)
	e.provider.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	if e.cfg.APIKeyRef != "" {
		resolved, err := e.deps.Secrets.Resolve(ctx, e.cfg.APIKeyRef)
		if err != nil {
			return plugin.JudgeResultEnvelope{}, err
		}
		e.provider.recordSecret(resolved.Value())
	}
	envelope := plugin.JudgeResultEnvelope{
		OperationID:      req.OperationID,
		Model:            req.Model,
		Outcome:          plugin.JudgeOutcomeAnswered,
		LatencyMS:        42,
		PromptTokens:     100,
		CompletionTokens: 25,
		CostUSD:          0.0125,
		ObservedAt:       fixedObservedAt,
	}
	switch req.Model {
	case "abstain":
		envelope.Outcome = plugin.JudgeOutcomeAbstain
		envelope.ErrorMessage = "abstained"
		return envelope, nil
	case "error":
		envelope.Outcome = plugin.JudgeOutcomeError
		envelope.ErrorMessage = "judge error"
		return envelope, nil
	case "timeout":
		envelope.Outcome = plugin.JudgeOutcomeTimeout
		envelope.ErrorMessage = "judge timeout"
		return envelope, nil
	case "stale":
		envelope.Outcome = plugin.JudgeOutcomeStale
		envelope.ErrorMessage = "stale result"
		return envelope, nil
	}
	envelope.Answer = fixtureJudgeAnswer(req)
	return envelope, nil
}

func fixtureJudgeAnswer(req plugin.JudgeRequest) *plugin.JudgeAnswer {
	switch req.Kind {
	case plugin.JudgeKindNoul:
		if len(req.Questions) > 0 {
			return &plugin.JudgeAnswer{Prob: &plugin.ProbAnswer{
				Probs: map[string]float64{"first": 0.9, "second": 0.2},
			}}
		}
		prob := 0.75
		return &plugin.JudgeAnswer{Prob: &plugin.ProbAnswer{Prob: &prob}}
	case plugin.JudgeKindChoice:
		return &plugin.JudgeAnswer{Class: &plugin.ClassAnswer{
			Distribution: map[string]float64{"yes": 0.8, "no": 0.2},
			TopLabel:     "yes",
		}}
	default:
		return &plugin.JudgeAnswer{Score: &plugin.ScoreAnswer{
			Kind:         plugin.ScoreKindOrdinal,
			Value:        4,
			Confidence:   0.9,
			Distribution: map[string]float64{"low": 0.1, "high": 0.9},
		}}
	}
}

type fixtureTaskConfig struct {
	TokenRef string `json:"token_ref"`
}

type fixtureTaskExecutor struct {
	provider *fixtureProvider
	deps     plugin.ProviderDeps
	cfg      fixtureTaskConfig
}

func (p *fixtureProvider) NewTaskExecutor(taskType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.TaskExecutor, error) {
	if taskType != fixtureTaskType {
		return nil, fmt.Errorf("fixture: unsupported task type %q", taskType)
	}
	var cfg fixtureTaskConfig
	if len(cfgJSON) > 0 {
		if err := json.Unmarshal(cfgJSON, &cfg); err != nil {
			return nil, fmt.Errorf("fixture: decode task config: %w", err)
		}
	}
	return &fixtureTaskExecutor{provider: p, deps: deps, cfg: cfg}, nil
}

func (e *fixtureTaskExecutor) Run(ctx context.Context, req plugin.TaskInvocation) (plugin.TaskOutcome, error) {
	e.provider.mu.Lock()
	e.provider.receivedTasks = append(e.provider.receivedTasks, req)
	e.provider.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return plugin.TaskOutcome{}, err
	}
	if e.cfg.TokenRef != "" {
		resolved, err := e.deps.Secrets.Resolve(ctx, e.cfg.TokenRef)
		if err != nil {
			return plugin.TaskOutcome{}, err
		}
		e.provider.recordSecret(resolved.Value())
	}
	var payload struct {
		Fail string `json:"fail"`
		Warn bool   `json:"warn"`
	}
	if len(req.PayloadJSON) > 0 {
		if err := json.Unmarshal(req.PayloadJSON, &payload); err != nil {
			return plugin.TaskOutcome{}, fmt.Errorf("fixture: decode task payload: %w", err)
		}
	}
	switch payload.Fail {
	case "nib":
		return plugin.TaskOutcome{}, spi.ErrNibRequired
	case "canceled":
		return plugin.TaskOutcome{}, context.Canceled
	case "deadline":
		return plugin.TaskOutcome{}, context.DeadlineExceeded
	case "secret":
		return plugin.TaskOutcome{}, plugin.ErrSecretNotFound
	}
	outcome := plugin.TaskOutcome{
		OperationID: req.OperationID,
		Status:      plugin.ActionStatusSucceeded,
		OutputJSON:  []byte(`{"ok":true}`),
		ObservedAt:  fixedObservedAt,
	}
	if payload.Warn {
		outcome.ErrorMessage = "warning"
	}
	return outcome, nil
}

type plainProvider struct{}

func (plainProvider) Name() string { return "plain" }

func (plainProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:       plugin.KindSignal,
		Provider:   "plain",
		TypeName:   "plain_signal",
		Execution:  plugin.ExecutionPureNetworkIO,
		MaxTimeout: time.Second,
	}}
}

func (plainProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return func(context.Context, string) (plugin.PollResult, error) { return plugin.PollResult{}, nil }, nil
}

func (plainProvider) NewActionHandler(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, errors.New("plain: actions unsupported")
}

type badSchemaProvider struct{ plainProvider }

func (badSchemaProvider) Name() string { return "bad" }

func (badSchemaProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:       plugin.KindSignal,
		Provider:   "bad",
		TypeName:   "bad_signal",
		Execution:  plugin.ExecutionPureNetworkIO,
		MaxTimeout: time.Second,
		Outputs:    map[string]cty.Type{"bad": cty.NilType},
	}}
}

type malformedMetadataServer struct {
	proto.UnimplementedProviderServiceServer
}

func (malformedMetadataServer) GetMetadata(context.Context, *proto.GetMetadataRequest) (*proto.GetMetadataResponse, error) {
	return &proto.GetMetadataResponse{
		Name:            "malformed",
		ProtocolVersion: int32(rpc.ProtocolVersion),
		Schemas: []*proto.BlockSchema{{
			Kind:       string(plugin.KindSignal),
			Provider:   "malformed",
			TypeName:   "malformed_signal",
			Execution:  string(plugin.ExecutionPureNetworkIO),
			Attributes: map[string]*proto.AttrSchema{"bad": {Name: "bad", CtyTypeJson: []byte("{not-json")}},
		}},
	}, nil
}

type recordingResolver struct {
	mu     sync.Mutex
	values map[string]string
	refs   []string
}

func (r *recordingResolver) Resolve(ctx context.Context, ref string) (plugin.SecretValue, error) {
	if err := ctx.Err(); err != nil {
		return plugin.SecretValue{}, err
	}
	r.mu.Lock()
	r.refs = append(r.refs, ref)
	r.mu.Unlock()
	name, err := plugin.ParseSecretRef(ref)
	if err != nil {
		return plugin.SecretValue{}, err
	}
	value, ok := r.values[name]
	if !ok {
		return plugin.SecretValue{}, plugin.ErrSecretNotFound
	}
	return plugin.NewSecretValue(value), nil
}

func (r *recordingResolver) seenRefs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.refs)
}

func startBufconn(t *testing.T, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer(rpc.ServerOptions()...)
	register(srv)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
		_ = lis.Close()
	})
	return conn
}

func startProviderBufconn(t *testing.T, provider plugin.Provider) *grpc.ClientConn {
	t.Helper()
	return startBufconn(t, func(s *grpc.Server) {
		proto.RegisterProviderServiceServer(s, rpc.NewServer(provider))
	})
}

func waitFor(t *testing.T, condition func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}

func TestPluginRPC_HandshakeAndPluginMap(t *testing.T) {
	if rpc.ProtocolVersion != 1 {
		t.Fatalf("ProtocolVersion = %d, want 1", rpc.ProtocolVersion)
	}
	if rpc.MagicCookieKey != "NERV_PLUGIN_MAGIC_COOKIE" || rpc.MagicCookieValue != "nerv-provider-grpc-v1" {
		t.Fatalf("unexpected magic cookie %q=%q", rpc.MagicCookieKey, rpc.MagicCookieValue)
	}
	if rpc.HandshakeConfig.ProtocolVersion != rpc.ProtocolVersion ||
		rpc.HandshakeConfig.MagicCookieKey != rpc.MagicCookieKey ||
		rpc.HandshakeConfig.MagicCookieValue != rpc.MagicCookieValue {
		t.Fatalf("HandshakeConfig mismatch: %+v", rpc.HandshakeConfig)
	}
	raw, ok := rpc.PluginMap["provider"]
	if !ok {
		t.Fatal("PluginMap missing provider entry")
	}
	if _, ok := raw.(goplugin.GRPCPlugin); !ok {
		t.Fatalf("PluginMap provider %T does not implement GRPCPlugin", raw)
	}
	if _, ok := raw.(*rpc.GRPCPlugin); !ok {
		t.Fatalf("PluginMap provider %T is not *rpc.GRPCPlugin", raw)
	}
}

func TestPluginRPC_Adversarial(t *testing.T) {
	t.Run("Probe1_FullSchemaRoundTrip", probe1FullSchemaRoundTrip)
	t.Run("Probe2_AllRPCsRoundTrip", probe2AllRPCsRoundTrip)
	t.Run("Probe3_SecretScopeIsolationAndRedaction", probe3SecretScopeIsolationAndRedaction)
	t.Run("Probe4_ContextCancellationAndUnimplemented", probe4ContextCancellationAndUnimplemented)
	t.Run("Probe5_SizeLimitMalformedTypeAndImportHygiene", probe5SizeLimitMalformedTypeAndImportHygiene)
}

func probe1FullSchemaRoundTrip(t *testing.T) {
	conn := startProviderBufconn(t, newFixtureProvider())
	client := rpc.NewClient(conn)
	if client.Name() != fixtureProviderName {
		t.Fatalf("Name() = %q, want %q", client.Name(), fixtureProviderName)
	}
	want := fixtureSchemas()
	got := client.Schemas()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Schemas() roundtrip mismatch:\n got: %#v\nwant: %#v", got, want)
	}
	if err := plugin.NewRegistry().Register(client); err != nil {
		t.Fatalf("roundtripped client rejected by Registry: %v", err)
	}
	raw := proto.NewProviderServiceClient(conn)
	meta, err := raw.GetMetadata(context.Background(), &proto.GetMetadataRequest{})
	if err != nil {
		t.Fatalf("GetMetadata: %v", err)
	}
	if meta.GetProtocolVersion() != int32(rpc.ProtocolVersion) {
		t.Fatalf("protocol_version = %d, want %d", meta.GetProtocolVersion(), rpc.ProtocolVersion)
	}
	if !meta.GetSupportsJudge() || !meta.GetSupportsTask() {
		t.Fatalf("capabilities = judge:%v task:%v, want both true", meta.GetSupportsJudge(), meta.GetSupportsTask())
	}
	wantSecretKeys := []string{"api_key_ref", "body_secret", "declared_secret", "token_ref"}
	if !reflect.DeepEqual(meta.GetConfigSecretKeys(), wantSecretKeys) {
		t.Fatalf("config_secret_keys = %v, want %v", meta.GetConfigSecretKeys(), wantSecretKeys)
	}
}

func probe2AllRPCsRoundTrip(t *testing.T) {
	provider := newFixtureProvider()
	conn := startProviderBufconn(t, provider)
	client := rpc.NewClient(conn)
	ctx := context.Background()

	ok, msg, err := client.HealthCheck(ctx)
	if err != nil || !ok || msg != "ok" {
		t.Fatalf("HealthCheck = (%v, %q, %v), want (true, ok, nil)", ok, msg, err)
	}

	// Poll roundtrip.
	pollResolver, err := plugin.NewStaticSecretResolver(map[string]string{"secret.poll.ref": "poll-secret"})
	if err != nil {
		t.Fatalf("NewStaticSecretResolver: %v", err)
	}
	pollSpec := plugin.CollectorSpec{
		ID:           "collector-1",
		Provider:     fixtureProviderName,
		SignalType:   fixtureSignalType,
		Execution:    plugin.ExecutionPureNetworkIO,
		Guarantee:    plugin.DeliveryEvent,
		PollInterval: 30 * time.Second,
		ConfigJSON:   []byte(`{"token_ref":"secret.poll.ref"}`),
	}
	poll, err := client.NewPoller(pollSpec, plugin.ProviderDeps{Secrets: pollResolver})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	pollResult, err := poll(ctx, "cursor-1")
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	wantEvents := []plugin.EventEnvelope{fixtureEvent(pollSpec, []byte(`{"author":"nerv-bot","body":"hello"}`))}
	if !reflect.DeepEqual(pollResult.Events, wantEvents) {
		t.Fatalf("Poll events mismatch:\n got: %#v\nwant: %#v", pollResult.Events, wantEvents)
	}
	if pollResult.NextCursor != "cursor-2" || pollResult.RetryAfter != 1500*time.Millisecond {
		t.Fatalf("Poll cursor/retry = (%q, %s), want (cursor-2, 1.5s)", pollResult.NextCursor, pollResult.RetryAfter)
	}

	// ExecuteAction + ReconcileAction roundtrip.
	actionResolver, err := plugin.NewStaticSecretResolver(map[string]string{
		"secret.action.ref":  "action-secret",
		"secret.payload.ref": "payload-secret",
	})
	if err != nil {
		t.Fatalf("NewStaticSecretResolver: %v", err)
	}
	actionCfg := []byte(`{"token_ref":"secret.action.ref"}`)
	handler, err := client.NewActionHandler(fixtureActionType, actionCfg, plugin.ProviderDeps{Secrets: actionResolver})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	actionReq := plugin.ActionRequest{
		Causal:      fixedCausal,
		Provider:    fixtureProviderName,
		ActionType:  fixtureActionType,
		Idempotency: plugin.IdempotencyReconcilable,
		Execution:   plugin.ExecutionPureNetworkIO,
		Timeout:     3 * time.Second,
		PayloadJSON: []byte(`{"status":"succeeded","body_secret":"secret.payload.ref"}`),
	}
	receipt, err := handler.Execute(ctx, actionReq)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	wantReceipt := plugin.ActionReceipt{
		OperationID: "op-1",
		Status:      plugin.ActionStatusSucceeded,
		RemoteRef:   "remote/op-1",
		ObservedAt:  fixedObservedAt,
	}
	if !reflect.DeepEqual(receipt, wantReceipt) {
		t.Fatalf("Execute receipt mismatch:\n got: %#v\nwant: %#v", receipt, wantReceipt)
	}
	if got := provider.actionRequests(); len(got) != 1 || !reflect.DeepEqual(got[0], actionReq) {
		t.Fatalf("provider received actions = %#v, want %#v", got, []plugin.ActionRequest{actionReq})
	}
	reconciled, err := handler.Reconcile(ctx, "op-1", "")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !reflect.DeepEqual(reconciled, wantReceipt) {
		t.Fatalf("Reconcile receipt mismatch:\n got: %#v\nwant: %#v", reconciled, wantReceipt)
	}

	conflictReceipt, err := handler.Execute(ctx, actionRequestWithStatus(fixedCausal.OperationID, "conflict"))
	if err != nil {
		t.Fatalf("Execute conflict: %v", err)
	}
	if conflictReceipt.Status != plugin.ActionStatusConflict || conflictReceipt.RemoteRef != "" {
		t.Fatalf("conflict receipt = %#v, want status conflict with empty remote ref", conflictReceipt)
	}
	unknownReceipt, err := handler.Execute(ctx, actionRequestWithStatus("op-unknown", "unknown"))
	if err != nil {
		t.Fatalf("Execute unknown: %v", err)
	}
	if unknownReceipt.Status != plugin.ActionStatusUnknown || unknownReceipt.RemoteRef != "" {
		t.Fatalf("unknown receipt = %#v, want status unknown with empty remote ref", unknownReceipt)
	}
	unknownReconcile, err := handler.Reconcile(ctx, "op-missing", "")
	if err != nil {
		t.Fatalf("Reconcile missing: %v", err)
	}
	if unknownReconcile.Status != plugin.ActionStatusUnknown || unknownReconcile.RemoteRef != "" {
		t.Fatalf("reconcile missing = %#v, want status unknown", unknownReconcile)
	}

	// PrepareJudge + EvaluateJudge roundtrip.
	judgeResolver, err := plugin.NewStaticSecretResolver(map[string]string{"secret.judge.ref": "judge-secret"})
	if err != nil {
		t.Fatalf("NewStaticSecretResolver: %v", err)
	}
	judgeCfg := []byte(`{"endpoint_host":"http://judge.local:9000","endpoint_trust":"trusted_private","api_key_ref":"secret.judge.ref"}`)
	evaluator, trust, host, err := client.NewJudgeEvaluator(judgeCfg, plugin.ProviderDeps{Secrets: judgeResolver})
	if err != nil {
		t.Fatalf("NewJudgeEvaluator: %v", err)
	}
	if trust != plugin.EndpointTrustedPrivate || host != "http://judge.local:9000" || evaluator.Kind() != fixtureJudgeType {
		t.Fatalf("PrepareJudge = (%v, %q, %q), want (trusted_private, http://judge.local:9000, %s)", trust, host, evaluator.Kind(), fixtureJudgeType)
	}
	judgeCases := []struct {
		name string
		req  plugin.JudgeRequest
		want plugin.JudgeResultEnvelope
	}{
		{
			name: "prob_multi_question",
			req: plugin.JudgeRequest{
				OperationID: "judge-1", Provider: fixtureProviderName, JudgeType: fixtureJudgeType,
				Kind: plugin.JudgeKindNoul, Model: "model-1", Execution: plugin.ExecutionPureNetworkIO,
				Timeout: 5 * time.Second, Text: "hello", Criteria: "criteria",
				Questions: map[string]string{"first": "is it delayed?", "second": "is it urgent?"},
				Causal:    fixedCausal,
			},
			want: plugin.JudgeResultEnvelope{
				OperationID: "judge-1", Model: "model-1", Outcome: plugin.JudgeOutcomeAnswered,
				Answer: &plugin.JudgeAnswer{Prob: &plugin.ProbAnswer{
					Probs: map[string]float64{"first": 0.9, "second": 0.2},
				}},
				LatencyMS: 42, PromptTokens: 100, CompletionTokens: 25, CostUSD: 0.0125, ObservedAt: fixedObservedAt,
			},
		},
		{
			name: "class",
			req: plugin.JudgeRequest{
				OperationID: "judge-2", Provider: fixtureProviderName, JudgeType: fixtureJudgeType,
				Kind: plugin.JudgeKindChoice, Model: "model-1", Execution: plugin.ExecutionPureNetworkIO,
				Timeout: 5 * time.Second, Text: "hello", Options: []string{"yes", "no"}, Causal: fixedCausal,
			},
			want: plugin.JudgeResultEnvelope{
				OperationID: "judge-2", Model: "model-1", Outcome: plugin.JudgeOutcomeAnswered,
				Answer: &plugin.JudgeAnswer{Class: &plugin.ClassAnswer{
					Distribution: map[string]float64{"yes": 0.8, "no": 0.2}, TopLabel: "yes",
				}},
				LatencyMS: 42, PromptTokens: 100, CompletionTokens: 25, CostUSD: 0.0125, ObservedAt: fixedObservedAt,
			},
		},
		{
			name: "score",
			req: plugin.JudgeRequest{
				OperationID: "judge-3", Provider: fixtureProviderName, JudgeType: fixtureJudgeType,
				Kind: plugin.JudgeKindScore, Model: "model-1", Execution: plugin.ExecutionPureNetworkIO,
				Timeout: 5 * time.Second, Text: "hello", Causal: fixedCausal,
			},
			want: plugin.JudgeResultEnvelope{
				OperationID: "judge-3", Model: "model-1", Outcome: plugin.JudgeOutcomeAnswered,
				Answer: &plugin.JudgeAnswer{Score: &plugin.ScoreAnswer{
					Kind: plugin.ScoreKindOrdinal, Value: 4, Confidence: 0.9,
					Distribution: map[string]float64{"low": 0.1, "high": 0.9},
				}},
				LatencyMS: 42, PromptTokens: 100, CompletionTokens: 25, CostUSD: 0.0125, ObservedAt: fixedObservedAt,
			},
		},
		{
			name: "abstain",
			req: plugin.JudgeRequest{
				OperationID: "judge-4", Provider: fixtureProviderName, JudgeType: fixtureJudgeType,
				Kind: plugin.JudgeKindNoul, Model: "abstain", Execution: plugin.ExecutionPureNetworkIO,
				Timeout: 5 * time.Second, Text: "hello", Causal: fixedCausal,
			},
			want: plugin.JudgeResultEnvelope{
				OperationID: "judge-4", Model: "abstain", Outcome: plugin.JudgeOutcomeAbstain,
				ErrorMessage: "abstained", LatencyMS: 42, PromptTokens: 100, CompletionTokens: 25,
				CostUSD: 0.0125, ObservedAt: fixedObservedAt,
			},
		},
		{
			name: "error",
			req: plugin.JudgeRequest{
				OperationID: "judge-5", Provider: fixtureProviderName, JudgeType: fixtureJudgeType,
				Kind: plugin.JudgeKindNoul, Model: "error", Execution: plugin.ExecutionPureNetworkIO,
				Timeout: 5 * time.Second, Text: "hello", Causal: fixedCausal,
			},
			want: plugin.JudgeResultEnvelope{
				OperationID: "judge-5", Model: "error", Outcome: plugin.JudgeOutcomeError,
				ErrorMessage: "judge error", LatencyMS: 42, PromptTokens: 100, CompletionTokens: 25,
				CostUSD: 0.0125, ObservedAt: fixedObservedAt,
			},
		},
		{
			name: "timeout",
			req: plugin.JudgeRequest{
				OperationID: "judge-6", Provider: fixtureProviderName, JudgeType: fixtureJudgeType,
				Kind: plugin.JudgeKindNoul, Model: "timeout", Execution: plugin.ExecutionPureNetworkIO,
				Timeout: 5 * time.Second, Text: "hello", Causal: fixedCausal,
			},
			want: plugin.JudgeResultEnvelope{
				OperationID: "judge-6", Model: "timeout", Outcome: plugin.JudgeOutcomeTimeout,
				ErrorMessage: "judge timeout", LatencyMS: 42, PromptTokens: 100, CompletionTokens: 25,
				CostUSD: 0.0125, ObservedAt: fixedObservedAt,
			},
		},
		{
			name: "stale",
			req: plugin.JudgeRequest{
				OperationID: "judge-7", Provider: fixtureProviderName, JudgeType: fixtureJudgeType,
				Kind: plugin.JudgeKindNoul, Model: "stale", Execution: plugin.ExecutionPureNetworkIO,
				Timeout: 5 * time.Second, Text: "hello", Causal: fixedCausal,
			},
			want: plugin.JudgeResultEnvelope{
				OperationID: "judge-7", Model: "stale", Outcome: plugin.JudgeOutcomeStale,
				ErrorMessage: "stale result", LatencyMS: 42, PromptTokens: 100, CompletionTokens: 25,
				CostUSD: 0.0125, ObservedAt: fixedObservedAt,
			},
		},
	}
	for _, tc := range judgeCases {
		t.Run("judge_"+tc.name, func(t *testing.T) {
			got, err := evaluator.Evaluate(ctx, tc.req)
			if err != nil {
				t.Fatalf("Evaluate: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("envelope mismatch:\n got: %#v\nwant: %#v", got, tc.want)
			}
		})
	}
	receivedJudges := provider.judgeRequests()
	if len(receivedJudges) != len(judgeCases) {
		t.Fatalf("provider received %d judge requests, want %d", len(receivedJudges), len(judgeCases))
	}
	for i, tc := range judgeCases {
		if !reflect.DeepEqual(receivedJudges[i], tc.req) {
			t.Fatalf("judge request %d mismatch:\n got: %#v\nwant: %#v", i, receivedJudges[i], tc.req)
		}
	}

	// RunTask roundtrip.
	taskResolver, err := plugin.NewStaticSecretResolver(map[string]string{"secret.task.ref": "task-secret"})
	if err != nil {
		t.Fatalf("NewStaticSecretResolver: %v", err)
	}
	taskCfg := []byte(`{"token_ref":"secret.task.ref"}`)
	executor, err := client.NewTaskExecutor(fixtureTaskType, taskCfg, plugin.ProviderDeps{Secrets: taskResolver})
	if err != nil {
		t.Fatalf("NewTaskExecutor: %v", err)
	}
	taskReq := plugin.TaskInvocation{
		OperationID: "task-op-1",
		Provider:    fixtureProviderName,
		TaskType:    fixtureTaskType,
		Execution:   plugin.ExecutionComplexOffload,
		Timeout:     60 * time.Second,
		PayloadJSON: []byte(`{"warn":true}`),
		Causal:      fixedCausal,
	}
	outcome, err := executor.Run(ctx, taskReq)
	if err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	wantOutcome := plugin.TaskOutcome{
		OperationID:  "task-op-1",
		Status:       plugin.ActionStatusSucceeded,
		OutputJSON:   []byte(`{"ok":true}`),
		ErrorMessage: "warning",
		ObservedAt:   fixedObservedAt,
	}
	if !reflect.DeepEqual(outcome, wantOutcome) {
		t.Fatalf("task outcome mismatch:\n got: %#v\nwant: %#v", outcome, wantOutcome)
	}
	if got := provider.taskRequests(); len(got) != 1 || !reflect.DeepEqual(got[0], taskReq) {
		t.Fatalf("provider received tasks = %#v, want %#v", got, []plugin.TaskInvocation{taskReq})
	}
}

func actionRequestWithStatus(opID, statusValue string) plugin.ActionRequest {
	return plugin.ActionRequest{
		Causal: plugin.CausalEnvelope{
			ResourceKey:      fixedCausal.ResourceKey,
			EventID:          fixedCausal.EventID,
			OperationID:      opID,
			PlanRevision:     fixedCausal.PlanRevision,
			SnapshotRevision: fixedCausal.SnapshotRevision,
			AuthzEpoch:       fixedCausal.AuthzEpoch,
		},
		Provider:    fixtureProviderName,
		ActionType:  fixtureActionType,
		Idempotency: plugin.IdempotencyReconcilable,
		Execution:   plugin.ExecutionPureNetworkIO,
		Timeout:     3 * time.Second,
		PayloadJSON: []byte(fmt.Sprintf(`{"status":%q}`, statusValue)),
	}
}

func probe3SecretScopeIsolationAndRedaction(t *testing.T) {
	provider := newFixtureProvider()
	conn := startProviderBufconn(t, provider)
	client := rpc.NewClient(conn)
	ctx := context.Background()

	rec := &recordingResolver{values: map[string]string{
		"alpha":   "alpha-secret",
		"beta":    "beta-secret",
		"gamma":   "gamma-secret",
		"delta":   "delta-secret",
		"epsilon": "epsilon-secret",
		"shared":  "shared-secret",
		"payload": "payload-secret",
	}}
	cfg := []byte(`{
		"repo":"acme/nerv",
		"token_ref":"secret.alpha.ref",
		"api_key_ref":"secret.beta.ref",
		"extra_secret_ref":"gamma",
		"declared_secret":"delta",
		"unrelated":"epsilon",
		"require_refs":["secret.alpha.ref","secret.beta.ref","gamma","delta"],
		"forbid_refs":["epsilon","acme/nerv","secret.unrelated.ref"]
	}`)
	spec := plugin.CollectorSpec{
		ID:         "collector-1",
		Provider:   fixtureProviderName,
		SignalType: fixtureSignalType,
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
		ConfigJSON: cfg,
	}
	poll, err := client.NewPoller(spec, plugin.ProviderDeps{Secrets: rec})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	if _, err := poll(ctx, ""); err != nil {
		t.Fatalf("Poll with declared refs: %v", err)
	}
	wantRefs := []string{"delta", "gamma", "secret.alpha.ref", "secret.beta.ref"}
	if got := rec.seenRefs(); !reflect.DeepEqual(got, wantRefs) {
		t.Fatalf("host resolved refs = %v, want %v", got, wantRefs)
	}

	// Payload SecretRef extraction.
	actionResolver := &recordingResolver{values: map[string]string{
		"action":  "action-secret",
		"payload": "payload-secret",
		"unused":  "unused-secret",
	}}
	handler, err := client.NewActionHandler(fixtureActionType, []byte(`{"token_ref":"secret.action.ref"}`), plugin.ProviderDeps{Secrets: actionResolver})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	actionReq := plugin.ActionRequest{
		Causal:      fixedCausal,
		Provider:    fixtureProviderName,
		ActionType:  fixtureActionType,
		Idempotency: plugin.IdempotencyReconcilable,
		Execution:   plugin.ExecutionPureNetworkIO,
		Timeout:     3 * time.Second,
		PayloadJSON: []byte(`{"body_secret":"secret.payload.ref","plain":"secret.unused.ref"}`),
	}
	if _, err := handler.Execute(ctx, actionReq); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	wantActionRefs := []string{"secret.action.ref", "secret.payload.ref"}
	if got := actionResolver.seenRefs(); !reflect.DeepEqual(got, wantActionRefs) {
		t.Fatalf("action host resolved refs = %v, want %v", got, wantActionRefs)
	}

	// Adjacent RPC isolation on a shared cached server poller.
	resolverA, _ := plugin.NewStaticSecretResolver(map[string]string{"secret.shared.ref": "secret-A"})
	resolverB, _ := plugin.NewStaticSecretResolver(map[string]string{"secret.shared.ref": "secret-B"})
	sharedSpec := plugin.CollectorSpec{
		ID:         "shared",
		Provider:   fixtureProviderName,
		SignalType: fixtureSignalType,
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
		ConfigJSON: []byte(`{"token_ref":"secret.shared.ref","secret_echo":true}`),
	}
	pollA, err := client.NewPoller(sharedSpec, plugin.ProviderDeps{Secrets: resolverA})
	if err != nil {
		t.Fatalf("NewPoller A: %v", err)
	}
	pollB, err := client.NewPoller(sharedSpec, plugin.ProviderDeps{Secrets: resolverB})
	if err != nil {
		t.Fatalf("NewPoller B: %v", err)
	}
	for i := 0; i < 16; i++ {
		var wg sync.WaitGroup
		wg.Add(2)
		errCh := make(chan error, 2)
		go func() {
			defer wg.Done()
			result, err := pollA(ctx, "")
			if err != nil {
				errCh <- err
				return
			}
			if !strings.Contains(string(result.Events[0].Payload), `"secret-A"`) {
				errCh <- fmt.Errorf("poll A got payload %s", result.Events[0].Payload)
			}
		}()
		go func() {
			defer wg.Done()
			result, err := pollB(ctx, "")
			if err != nil {
				errCh <- err
				return
			}
			if !strings.Contains(string(result.Events[0].Payload), `"secret-B"`) {
				errCh <- fmt.Errorf("poll B got payload %s", result.Events[0].Payload)
			}
		}()
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent secret isolation: %v", err)
		}
	}

	// Adjacent RPC isolation on a shared cached server action handler.
	actionCfg := []byte(`{"token_ref":"secret.shared.ref"}`)
	handlerA, err := client.NewActionHandler(fixtureActionType, actionCfg, plugin.ProviderDeps{Secrets: resolverA})
	if err != nil {
		t.Fatalf("NewActionHandler A: %v", err)
	}
	handlerB, err := client.NewActionHandler(fixtureActionType, actionCfg, plugin.ProviderDeps{Secrets: resolverB})
	if err != nil {
		t.Fatalf("NewActionHandler B: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		opA := fmt.Sprintf("op-a-%d", i)
		opB := fmt.Sprintf("op-b-%d", i)
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := handlerA.Execute(ctx, actionRequestWithStatus(opA, "succeeded")); err != nil {
				t.Errorf("handlerA Execute %s: %v", opA, err)
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := handlerB.Execute(ctx, actionRequestWithStatus(opB, "succeeded")); err != nil {
				t.Errorf("handlerB Execute %s: %v", opB, err)
			}
		}()
	}
	wg.Wait()
	for i := 0; i < 8; i++ {
		opA := fmt.Sprintf("op-a-%d", i)
		opB := fmt.Sprintf("op-b-%d", i)
		if got := provider.actionSecret(opA); got != "secret-A" {
			t.Fatalf("action %s saw secret %q, want secret-A", opA, got)
		}
		if got := provider.actionSecret(opB); got != "secret-B" {
			t.Fatalf("action %s saw secret %q, want secret-B", opB, got)
		}
	}

	// Unauthorized server-side key lookup fails with ErrSecretNotFound and no
	// plaintext secret in the error message.
	canary := "super-secret-canary-value"
	canaryResolver, _ := plugin.NewStaticSecretResolver(map[string]string{"secret.poll.ref": canary})
	unauthSpec := plugin.CollectorSpec{
		ID:         "unauth",
		Provider:   fixtureProviderName,
		SignalType: fixtureSignalType,
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
		ConfigJSON: []byte(`{"token_ref":"secret.poll.ref","unauthorized":true}`),
	}
	unauthPoll, err := client.NewPoller(unauthSpec, plugin.ProviderDeps{Secrets: canaryResolver})
	if err != nil {
		t.Fatalf("NewPoller unauthorized: %v", err)
	}
	_, err = unauthPoll(ctx, "")
	if !errors.Is(err, plugin.ErrSecretNotFound) {
		t.Fatalf("unauthorized error = %v, want ErrSecretNotFound", err)
	}
	if strings.Contains(err.Error(), canary) {
		t.Fatalf("unauthorized error leaked secret: %v", err)
	}

	// Host-side missing ref also fails closed without leaking any canary.
	missingResolver, _ := plugin.NewStaticSecretResolver(map[string]string{"secret.other.ref": canary})
	missingSpec := plugin.CollectorSpec{
		ID:         "missing",
		Provider:   fixtureProviderName,
		SignalType: fixtureSignalType,
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
		ConfigJSON: []byte(`{"token_ref":"secret.missing.ref"}`),
	}
	missingPoll, err := client.NewPoller(missingSpec, plugin.ProviderDeps{Secrets: missingResolver})
	if err != nil {
		t.Fatalf("NewPoller missing: %v", err)
	}
	_, err = missingPoll(ctx, "")
	if !errors.Is(err, plugin.ErrSecretNotFound) {
		t.Fatalf("missing ref error = %v, want ErrSecretNotFound", err)
	}
	if strings.Contains(err.Error(), canary) {
		t.Fatalf("missing ref error leaked secret: %v", err)
	}
}

func probe4ContextCancellationAndUnimplemented(t *testing.T) {
	provider := newFixtureProvider()
	conn := startProviderBufconn(t, provider)
	client := rpc.NewClient(conn)

	blockSpec := plugin.CollectorSpec{
		ID:         "block",
		Provider:   fixtureProviderName,
		SignalType: fixtureSignalType,
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
		ConfigJSON: []byte(`{"block":true}`),
	}
	poll, err := client.NewPoller(blockSpec, plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("NewPoller block: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, err := poll(ctx, "")
		errCh <- err
	}()
	waitFor(t, func() bool { return provider.pollCount() > 0 }, time.Second)
	cancel()
	select {
	case <-provider.serverDone:
	case <-time.After(time.Second):
		t.Fatal("server handler did not observe context cancellation")
	}
	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Poll error = %v, want context.Canceled", err)
	}

	deadlineCtx, deadlineCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer deadlineCancel()
	if _, err := poll(deadlineCtx, ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline Poll error = %v, want context.DeadlineExceeded", err)
	}

	plainConn := startProviderBufconn(t, plainProvider{})
	plainClient := rpc.NewClient(plainConn)
	if _, _, _, err := plainClient.NewJudgeEvaluator([]byte(`{}`), plugin.ProviderDeps{}); !errors.Is(err, rpc.ErrUnimplemented) || status.Code(err) != codes.Unimplemented {
		t.Fatalf("NewJudgeEvaluator on plain provider = %v, want Unimplemented", err)
	}
	if _, err := plainClient.NewTaskExecutor(fixtureTaskType, []byte(`{}`), plugin.ProviderDeps{}); !errors.Is(err, rpc.ErrUnimplemented) || status.Code(err) != codes.Unimplemented {
		t.Fatalf("NewTaskExecutor on plain provider = %v, want Unimplemented", err)
	}
	if _, err := plainClient.NewPoller(plugin.CollectorSpec{SignalType: "unknown_signal"}, plugin.ProviderDeps{}); err == nil {
		t.Fatal("NewPoller accepted unknown signal type")
	}
	if _, err := plainClient.NewActionHandler("unknown_action", nil, plugin.ProviderDeps{}); err == nil {
		t.Fatal("NewActionHandler accepted unknown action type")
	}
	raw := proto.NewProviderServiceClient(plainConn)
	if _, err := raw.PrepareJudge(context.Background(), &proto.PrepareJudgeRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("PrepareJudge code = %v, want Unimplemented", status.Code(err))
	}
	if _, err := raw.EvaluateJudge(context.Background(), &proto.EvaluateJudgeRequest{Request: &proto.JudgeRequest{}}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("EvaluateJudge code = %v, want Unimplemented", status.Code(err))
	}
	if _, err := raw.RunTask(context.Background(), &proto.RunTaskRequest{Request: &proto.TaskInvocation{}}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("RunTask code = %v, want Unimplemented", status.Code(err))
	}
}

func probe5SizeLimitMalformedTypeAndImportHygiene(t *testing.T) {
	provider := newFixtureProvider()
	conn := startProviderBufconn(t, provider)
	client := rpc.NewClient(conn)
	ctx := context.Background()

	// Client-side send ceiling (> 4 MiB).
	handler, err := client.NewActionHandler(fixtureActionType, []byte(`{}`), plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	oversized := bytes.Repeat([]byte("x"), rpc.MaxMessageBytes+1)
	_, err = handler.Execute(ctx, plugin.ActionRequest{
		Causal:      fixedCausal,
		Provider:    fixtureProviderName,
		ActionType:  fixtureActionType,
		Idempotency: plugin.IdempotencyReconcilable,
		Execution:   plugin.ExecutionPureNetworkIO,
		PayloadJSON: oversized,
	})
	if err == nil {
		t.Fatal("oversized client payload was accepted")
	}
	if status.Code(err) != codes.ResourceExhausted && !strings.Contains(err.Error(), "larger than max") {
		t.Fatalf("oversized client error = %v, want ResourceExhausted", err)
	}

	// Server-side receive ceiling (> 4 MiB) using a raw client without limits.
	raw := proto.NewProviderServiceClient(conn)
	oversizedCfg := bytes.Repeat([]byte("y"), rpc.MaxMessageBytes+1)
	_, err = raw.Poll(ctx, &proto.PollRequest{
		Spec: &proto.CollectorSpec{
			Id:         "oversized",
			Provider:   fixtureProviderName,
			SignalType: fixtureSignalType,
			Execution:  string(plugin.ExecutionPureNetworkIO),
			Guarantee:  string(plugin.DeliveryEvent),
			ConfigJson: oversizedCfg,
		},
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized server error code = %v, want ResourceExhausted (%v)", status.Code(err), err)
	}

	// Malformed cty_type_json fails closed on decode.
	malformedConn := startBufconn(t, func(s *grpc.Server) {
		proto.RegisterProviderServiceServer(s, malformedMetadataServer{})
	})
	malformedClient := rpc.NewClient(malformedConn)
	if malformedClient.Name() != "" || malformedClient.Schemas() != nil {
		t.Fatalf("malformed metadata accepted: name=%q schemas=%#v", malformedClient.Name(), malformedClient.Schemas())
	}
	if _, err := malformedClient.NewPoller(plugin.CollectorSpec{SignalType: fixtureSignalType}, plugin.ProviderDeps{}); err == nil {
		t.Fatal("malformed metadata client accepted NewPoller")
	}
	if _, err := malformedClient.NewActionHandler(fixtureActionType, nil, plugin.ProviderDeps{}); err == nil {
		t.Fatal("malformed metadata client accepted NewActionHandler")
	}

	// Malformed cty_type_json fails closed on encode (nil cty type).
	badConn := startProviderBufconn(t, badSchemaProvider{})
	badClient := rpc.NewClient(badConn)
	if badClient.Name() != "" || badClient.Schemas() != nil {
		t.Fatalf("bad schema provider metadata accepted: name=%q schemas=%#v", badClient.Name(), badClient.Schemas())
	}
	if _, err := badClient.NewPoller(plugin.CollectorSpec{SignalType: "bad_signal"}, plugin.ProviderDeps{}); err == nil {
		t.Fatal("bad schema client accepted NewPoller")
	}

	// pkg/plugin/... must have zero CGo and zero nib imports.
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("abs pkg/plugin: %v", err)
	}
	fset := token.NewFileSet()
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if parseErr != nil {
			return parseErr
		}
		for _, imp := range file.Imports {
			importPath := strings.Trim(imp.Path.Value, `"`)
			if importPath == "C" {
				return fmt.Errorf("%s imports CGo", path)
			}
			if strings.Contains(importPath, "nib") {
				return fmt.Errorf("%s imports nib package %s", path, importPath)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("import hygiene check: %v", err)
	}
}

func TestPluginRPC_SentinelErrorFidelity(t *testing.T) {
	provider := newFixtureProvider()
	conn := startProviderBufconn(t, provider)
	client := rpc.NewClient(conn)
	ctx := context.Background()

	actionResolver, _ := plugin.NewStaticSecretResolver(map[string]string{"secret.action.ref": "action-secret"})
	handler, err := client.NewActionHandler(fixtureActionType, []byte(`{"token_ref":"secret.action.ref"}`), plugin.ProviderDeps{Secrets: actionResolver})
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	complexReq := plugin.ActionRequest{
		Causal:      fixedCausal,
		Provider:    fixtureProviderName,
		ActionType:  fixtureActionType,
		Idempotency: plugin.IdempotencyReconcilable,
		Execution:   plugin.ExecutionComplexOffload,
		Timeout:     time.Second,
	}
	if _, err := handler.Execute(ctx, complexReq); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("complex offload Execute error = %v, want ErrNibRequired", err)
	}

	pollSpec := plugin.CollectorSpec{
		ID:         "complex",
		Provider:   fixtureProviderName,
		SignalType: fixtureSignalType,
		Execution:  plugin.ExecutionComplexOffload,
		Guarantee:  plugin.DeliveryEvent,
	}
	poll, err := client.NewPoller(pollSpec, plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	if _, err := poll(ctx, ""); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("complex offload Poll error = %v, want ErrNibRequired", err)
	}

	executor, err := client.NewTaskExecutor(fixtureTaskType, []byte(`{}`), plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("NewTaskExecutor: %v", err)
	}
	for _, tc := range []struct {
		fail string
		want error
	}{
		{"nib", spi.ErrNibRequired},
		{"canceled", context.Canceled},
		{"deadline", context.DeadlineExceeded},
		{"secret", plugin.ErrSecretNotFound},
	} {
		t.Run(tc.fail, func(t *testing.T) {
			_, err := executor.Run(ctx, plugin.TaskInvocation{
				OperationID: "task-" + tc.fail,
				Provider:    fixtureProviderName,
				TaskType:    fixtureTaskType,
				Execution:   plugin.ExecutionComplexOffload,
				Timeout:     time.Second,
				PayloadJSON: []byte(fmt.Sprintf(`{"fail":%q}`, tc.fail)),
				Causal:      fixedCausal,
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("RunTask fail=%s error = %v, want %v", tc.fail, err, tc.want)
			}
		})
	}
}

func TestPluginRPC_HostEchoGuardCoordination(t *testing.T) {
	provider := newFixtureProvider()
	conn := startProviderBufconn(t, provider)
	client := rpc.NewClient(conn)
	ctx := context.Background()

	guard, err := plugin.NewEchoGuard(plugin.EchoGuardOptions{OriginID: "nerv", TrustedSenderIDs: []string{"nerv-bot"}})
	if err != nil {
		t.Fatalf("NewEchoGuard: %v", err)
	}
	deps := plugin.ProviderDeps{Echo: guard}

	handler, err := client.NewActionHandler(fixtureActionType, []byte(`{}`), deps)
	if err != nil {
		t.Fatalf("NewActionHandler: %v", err)
	}
	if _, err := handler.Execute(ctx, actionRequestWithStatus("echo-op-1", "succeeded")); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	markers, err := plugin.FormatMarkers("nerv", "echo-op-1")
	if err != nil {
		t.Fatalf("FormatMarkers: %v", err)
	}
	pollSpec := plugin.CollectorSpec{
		ID:         "echo",
		Provider:   fixtureProviderName,
		SignalType: fixtureSignalType,
		Execution:  plugin.ExecutionPureNetworkIO,
		Guarantee:  plugin.DeliveryEvent,
		ConfigJSON: []byte(fmt.Sprintf(`{"echo_author":"nerv-bot","echo_body":%q}`, "reply\n"+markers)),
	}
	poll, err := client.NewPoller(pollSpec, deps)
	if err != nil {
		t.Fatalf("NewPoller: %v", err)
	}
	result, err := poll(ctx, "")
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if len(result.Events) != 0 {
		t.Fatalf("trusted self-echo event was not filtered: %#v", result.Events)
	}

	// Untrusted senders carrying the same marker are not filtered.
	untrustedSpec := pollSpec
	untrustedSpec.ConfigJSON = []byte(fmt.Sprintf(`{"echo_author":"human","echo_body":%q}`, "reply\n"+markers))
	untrustedPoll, err := client.NewPoller(untrustedSpec, deps)
	if err != nil {
		t.Fatalf("NewPoller untrusted: %v", err)
	}
	result, err = untrustedPoll(ctx, "")
	if err != nil {
		t.Fatalf("Poll untrusted: %v", err)
	}
	if len(result.Events) != 1 {
		t.Fatalf("untrusted event count = %d, want 1", len(result.Events))
	}

	// Without a host EchoGuard the event passes through unfiltered.
	noGuardPoll, err := client.NewPoller(pollSpec, plugin.ProviderDeps{})
	if err != nil {
		t.Fatalf("NewPoller no guard: %v", err)
	}
	result, err = noGuardPoll(ctx, "")
	if err != nil {
		t.Fatalf("Poll no guard: %v", err)
	}
	if len(result.Events) != 1 {
		t.Fatalf("no-guard event count = %d, want 1", len(result.Events))
	}
}

func TestPluginRPC_ClientHealthCheckAndPrechecks(t *testing.T) {
	conn := startProviderBufconn(t, plainProvider{})
	client := rpc.NewClient(conn)
	ok, _, err := client.HealthCheck(context.Background())
	if err != nil || !ok {
		t.Fatalf("HealthCheck = (%v, %v), want (true, nil)", ok, err)
	}
	if client.Name() != "plain" {
		t.Fatalf("Name() = %q, want plain", client.Name())
	}
	// Registry validation of the roundtripped client.
	if err := plugin.NewRegistry().Register(client); err != nil {
		t.Fatalf("Registry.Register: %v", err)
	}
}

func TestPluginRPC_ServeRejectsNilProvider(t *testing.T) {
	defer func() {
		if recovered := recover(); recovered == nil {
			t.Fatal("Serve(nil) did not panic")
		}
	}()
	rpc.Serve(nil)
}

func TestPluginRPC_IsUnimplemented(t *testing.T) {
	if !rpc.IsUnimplemented(rpc.ErrUnimplemented) {
		t.Fatal("ErrUnimplemented was not recognized")
	}
	if !rpc.IsUnimplemented(status.Error(codes.Unimplemented, "unsupported")) {
		t.Fatal("codes.Unimplemented was not recognized")
	}
	if rpc.IsUnimplemented(errors.New("other")) {
		t.Fatal("unrelated error was recognized as unimplemented")
	}
}
