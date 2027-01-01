package rpc

import (
	"context"
	"strconv"
	"strings"
	"sync"

	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxCachedPollers  = 128
	maxCachedHandlers = 128
	maxCachedJudges   = 64
	maxCachedTasks    = 128
)

type requestSecretsKey struct{}

func withRequestSecrets(ctx context.Context, resolver *plugin.StaticSecretResolver) context.Context {
	return context.WithValue(ctx, requestSecretsKey{}, resolver)
}

// ctxSecretResolver resolves secrets from the current RPC context. Sharing a
// stateful ActionHandler across RPCs therefore never caches a prior request's
// credentials: each RPC installs its own StaticSecretResolver in ctx.
type ctxSecretResolver struct{}

func (ctxSecretResolver) Resolve(ctx context.Context, ref string) (plugin.SecretValue, error) {
	resolver, ok := ctx.Value(requestSecretsKey{}).(*plugin.StaticSecretResolver)
	if !ok || resolver == nil {
		return plugin.SecretValue{}, plugin.ErrSecretNotFound
	}
	return resolver.Resolve(ctx, ref)
}

// Server adapts a plugin.Provider to the eight-RPC ProviderService.
type Server struct {
	proto.UnimplementedProviderServiceServer

	provider plugin.Provider
	judge    plugin.JudgeProvider
	task     plugin.TaskProvider
	echo     *plugin.EchoGuard

	mu         sync.Mutex
	pollers    map[string]plugin.PollFunc
	pollerOrd  []string
	handlers   map[string]plugin.ActionHandler
	handlerOrd []string
	judges     map[string]plugin.JudgeEvaluator
	judgeOrd   []string
	tasks      map[string]plugin.TaskExecutor
	taskOrd    []string
}

// NewServer wraps p with capability detection and a process-local EchoGuard.
func NewServer(p plugin.Provider) *Server {
	s := &Server{provider: p, echo: &plugin.EchoGuard{}}
	if jp, ok := p.(plugin.JudgeProvider); ok {
		s.judge = jp
	}
	if tp, ok := p.(plugin.TaskProvider); ok {
		s.task = tp
	}
	return s
}

func (s *Server) providerDeps() plugin.ProviderDeps {
	return plugin.ProviderDeps{Secrets: ctxSecretResolver{}, Echo: s.echo}
}

func (s *Server) requestProviderDeps(resolved map[string]string) (plugin.ProviderDeps, error) {
	resolver, err := plugin.NewStaticSecretResolver(resolved)
	if err != nil {
		return plugin.ProviderDeps{}, status.Error(codes.InvalidArgument, err.Error())
	}
	return plugin.ProviderDeps{Secrets: resolver, Echo: s.echo}, nil
}

func (s *Server) scopeContext(ctx context.Context, resolved map[string]string) (context.Context, error) {
	resolver, err := plugin.NewStaticSecretResolver(resolved)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return withRequestSecrets(ctx, resolver), nil
}

func (s *Server) GetMetadata(context.Context, *proto.GetMetadataRequest) (*proto.GetMetadataResponse, error) {
	if s.provider == nil {
		return nil, status.Error(codes.Internal, "rpc: provider is nil")
	}
	schemas := s.provider.Schemas()
	encoded, err := encodeBlockSchemas(schemas)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &proto.GetMetadataResponse{
		Name:             s.provider.Name(),
		ProtocolVersion:  int32(ProtocolVersion),
		Schemas:          encoded,
		SupportsJudge:    s.judge != nil,
		SupportsTask:     s.task != nil,
		ConfigSecretKeys: deriveConfigSecretKeys(schemas),
	}, nil
}

func (s *Server) HealthCheck(context.Context, *proto.HealthCheckRequest) (*proto.HealthCheckResponse, error) {
	if s.provider == nil {
		return &proto.HealthCheckResponse{Ok: false, Message: "provider is nil"}, nil
	}
	return &proto.HealthCheckResponse{Ok: true, Message: "ok"}, nil
}

func (s *Server) Poll(ctx context.Context, req *proto.PollRequest) (*proto.PollResponse, error) {
	if req == nil || req.Spec == nil {
		return nil, status.Error(codes.InvalidArgument, "rpc: poll spec is required")
	}
	scopedCtx, err := s.scopeContext(ctx, req.ResolvedSecrets)
	if err != nil {
		return nil, err
	}
	poll, err := s.poller(decodeCollectorSpec(req.Spec))
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	result, err := poll(scopedCtx, req.Cursor)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	return &proto.PollResponse{
		Events:       encodeEventEnvelopes(result.Events),
		NextCursor:   result.NextCursor,
		RetryAfterNs: int64(result.RetryAfter),
	}, nil
}

func (s *Server) ExecuteAction(ctx context.Context, req *proto.ExecuteActionRequest) (*proto.ExecuteActionResponse, error) {
	if req == nil || req.Request == nil {
		return nil, status.Error(codes.InvalidArgument, "rpc: execute action request is required")
	}
	scopedCtx, err := s.scopeContext(ctx, req.ResolvedSecrets)
	if err != nil {
		return nil, err
	}
	handler, err := s.actionHandler(req.ActionType, req.CfgJson)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	receipt, err := handler.Execute(scopedCtx, decodeActionRequest(req.Request))
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	return &proto.ExecuteActionResponse{Receipt: encodeActionReceipt(receipt)}, nil
}

func (s *Server) ReconcileAction(ctx context.Context, req *proto.ReconcileActionRequest) (*proto.ReconcileActionResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "rpc: reconcile action request is required")
	}
	scopedCtx, err := s.scopeContext(ctx, req.ResolvedSecrets)
	if err != nil {
		return nil, err
	}
	handler, err := s.actionHandler(req.ActionType, req.CfgJson)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	receipt, err := handler.Reconcile(scopedCtx, req.OperationId, req.RemoteRef)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	return &proto.ReconcileActionResponse{Receipt: encodeActionReceipt(receipt)}, nil
}

func (s *Server) PrepareJudge(ctx context.Context, req *proto.PrepareJudgeRequest) (*proto.PrepareJudgeResponse, error) {
	if s.judge == nil {
		return nil, unimplementedError("rpc: judge capability not implemented")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "rpc: prepare judge request is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	deps, err := s.requestProviderDeps(req.ResolvedSecrets)
	if err != nil {
		return nil, err
	}
	evaluator, trust, host, err := s.judge.NewJudgeEvaluator(req.CfgJson, deps)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	kind := ""
	if evaluator != nil {
		kind = evaluator.Kind()
	}
	return &proto.PrepareJudgeResponse{
		EndpointTrust: string(trust),
		EndpointHost:  host,
		JudgeKind:     kind,
	}, nil
}

func (s *Server) EvaluateJudge(ctx context.Context, req *proto.EvaluateJudgeRequest) (*proto.EvaluateJudgeResponse, error) {
	if s.judge == nil {
		return nil, unimplementedError("rpc: judge capability not implemented")
	}
	if req == nil || req.Request == nil {
		return nil, status.Error(codes.InvalidArgument, "rpc: evaluate judge request is required")
	}
	scopedCtx, err := s.scopeContext(ctx, req.ResolvedSecrets)
	if err != nil {
		return nil, err
	}
	evaluator, err := s.judgeEvaluator(req.CfgJson)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	envelope, err := evaluator.Evaluate(scopedCtx, decodeJudgeRequest(req.Request))
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	encoded, err := encodeJudgeResultEnvelope(envelope)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	return &proto.EvaluateJudgeResponse{Envelope: encoded}, nil
}

func (s *Server) RunTask(ctx context.Context, req *proto.RunTaskRequest) (*proto.RunTaskResponse, error) {
	if s.task == nil {
		return nil, unimplementedError("rpc: task capability not implemented")
	}
	if req == nil || req.Request == nil {
		return nil, status.Error(codes.InvalidArgument, "rpc: run task request is required")
	}
	scopedCtx, err := s.scopeContext(ctx, req.ResolvedSecrets)
	if err != nil {
		return nil, err
	}
	executor, err := s.taskExecutor(req.TaskType, req.CfgJson)
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	outcome, err := executor.Run(scopedCtx, decodeTaskInvocation(req.Request))
	if err != nil {
		return nil, toStatusError(err, req.ResolvedSecrets)
	}
	return &proto.RunTaskResponse{Outcome: encodeTaskOutcome(outcome)}, nil
}

func (s *Server) poller(spec plugin.CollectorSpec) (plugin.PollFunc, error) {
	key := pollerKey(spec)
	s.mu.Lock()
	defer s.mu.Unlock()
	if poll, ok := s.pollers[key]; ok {
		return poll, nil
	}
	poll, err := s.provider.NewPoller(spec, s.providerDeps())
	if err != nil {
		return nil, err
	}
	if s.pollers == nil {
		s.pollers = make(map[string]plugin.PollFunc)
	}
	s.pollers[key] = poll
	s.pollerOrd = append(s.pollerOrd, key)
	evictOrder(&s.pollerOrd, func(k string) { delete(s.pollers, k) }, maxCachedPollers)
	return poll, nil
}

func (s *Server) actionHandler(actionType string, cfgJSON []byte) (plugin.ActionHandler, error) {
	key := actionType + "\x00" + string(cfgJSON)
	s.mu.Lock()
	defer s.mu.Unlock()
	if handler, ok := s.handlers[key]; ok {
		return handler, nil
	}
	handler, err := s.provider.NewActionHandler(actionType, cloneBytes(cfgJSON), s.providerDeps())
	if err != nil {
		return nil, err
	}
	if s.handlers == nil {
		s.handlers = make(map[string]plugin.ActionHandler)
	}
	s.handlers[key] = handler
	s.handlerOrd = append(s.handlerOrd, key)
	evictOrder(&s.handlerOrd, func(k string) { delete(s.handlers, k) }, maxCachedHandlers)
	return handler, nil
}

func (s *Server) judgeEvaluator(cfgJSON []byte) (plugin.JudgeEvaluator, error) {
	key := string(cfgJSON)
	s.mu.Lock()
	defer s.mu.Unlock()
	if evaluator, ok := s.judges[key]; ok {
		return evaluator, nil
	}
	evaluator, _, _, err := s.judge.NewJudgeEvaluator(cloneBytes(cfgJSON), s.providerDeps())
	if err != nil {
		return nil, err
	}
	if s.judges == nil {
		s.judges = make(map[string]plugin.JudgeEvaluator)
	}
	s.judges[key] = evaluator
	s.judgeOrd = append(s.judgeOrd, key)
	evictOrder(&s.judgeOrd, func(k string) { delete(s.judges, k) }, maxCachedJudges)
	return evaluator, nil
}

func (s *Server) taskExecutor(taskType string, cfgJSON []byte) (plugin.TaskExecutor, error) {
	key := taskType + "\x00" + string(cfgJSON)
	s.mu.Lock()
	defer s.mu.Unlock()
	if executor, ok := s.tasks[key]; ok {
		return executor, nil
	}
	executor, err := s.task.NewTaskExecutor(taskType, cloneBytes(cfgJSON), s.providerDeps())
	if err != nil {
		return nil, err
	}
	if s.tasks == nil {
		s.tasks = make(map[string]plugin.TaskExecutor)
	}
	s.tasks[key] = executor
	s.taskOrd = append(s.taskOrd, key)
	evictOrder(&s.taskOrd, func(k string) { delete(s.tasks, k) }, maxCachedTasks)
	return executor, nil
}

func pollerKey(spec plugin.CollectorSpec) string {
	return strings.Join([]string{
		spec.SignalType,
		spec.ID,
		string(spec.Execution),
		string(spec.Guarantee),
		strconv.FormatInt(int64(spec.PollInterval), 10),
		string(spec.ConfigJSON),
	}, "\x00")
}

func evictOrder(order *[]string, remove func(string), limit int) {
	for len(*order) > limit {
		oldest := (*order)[0]
		*order = (*order)[1:]
		remove(oldest)
	}
}
