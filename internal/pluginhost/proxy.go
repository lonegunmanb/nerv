package pluginhost

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	goplugin "github.com/hashicorp/go-plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc"
	"github.com/zclconf/go-cty/cty"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const providerPluginName = "provider"

type clientSnapshot struct {
	generation uint64
	gp         *goplugin.Client
	client     *rpc.Client
}

type dialResult struct {
	gp      *goplugin.Client
	client  *rpc.Client
	pid     int
	schemas []plugin.BlockSchema
	name    string
}

type managedProvider struct {
	spec     PluginSpec
	scanRoot string
	cfg      HostConfig

	restartSem chan struct{}

	mu         sync.RWMutex
	generation uint64
	closed     bool
	started    bool
	restarts   int
	gpClient   *goplugin.Client
	rpcClient  *rpc.Client
	pid        int
	name       string
	schemas    []plugin.BlockSchema

	closeCtx       context.Context
	closeCancel    context.CancelFunc
	activeLaunches int
	liveClients    map[*goplugin.Client]struct{}
	shutdownDone   chan struct{}
	shutdownClosed bool
}

var (
	_ plugin.Provider       = (*managedProvider)(nil)
	_ plugin.JudgeProvider  = (*managedProvider)(nil)
	_ plugin.TaskProvider   = (*managedProvider)(nil)
	_ plugin.ActionHandler  = (*managedActionHandler)(nil)
	_ plugin.JudgeEvaluator = (*managedJudgeEvaluator)(nil)
	_ plugin.TaskExecutor   = (*managedTaskExecutor)(nil)
)

func newManagedProvider(spec PluginSpec, scanRoot string, cfg HostConfig) *managedProvider {
	closeCtx, closeCancel := context.WithCancel(context.Background())
	return &managedProvider{
		spec:         spec,
		scanRoot:     scanRoot,
		cfg:          cfg,
		restartSem:   make(chan struct{}, 1),
		closeCtx:     closeCtx,
		closeCancel:  closeCancel,
		liveClients:  make(map[*goplugin.Client]struct{}),
		shutdownDone: make(chan struct{}),
	}
}

func (p *managedProvider) Name() string {
	p.mu.RLock()
	name := p.name
	p.mu.RUnlock()
	if name != "" {
		return name
	}
	return p.spec.Name
}

func (p *managedProvider) Schemas() []plugin.BlockSchema {
	p.mu.RLock()
	schemas := cloneBlockSchemas(p.schemas)
	p.mu.RUnlock()
	return schemas
}

func (p *managedProvider) readyForRegistration() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return ErrHostClosed
	}
	if !p.started {
		return fmt.Errorf("pluginhost: provider %q is not started", p.spec.Name)
	}
	return nil
}

func (p *managedProvider) pidValue() (int, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed || p.pid <= 0 {
		return 0, false
	}
	return p.pid, true
}

func (p *managedProvider) restartCount() (int, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.restarts, true
}

func (p *managedProvider) maybeFinishShutdownLocked() {
	if p.closed && p.activeLaunches == 0 && len(p.liveClients) == 0 && !p.shutdownClosed {
		p.shutdownClosed = true
		close(p.shutdownDone)
	}
}

func (p *managedProvider) beginLaunch() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.activeLaunches++
	return true
}

func (p *managedProvider) endLaunch() {
	p.mu.Lock()
	p.activeLaunches--
	p.maybeFinishShutdownLocked()
	p.mu.Unlock()
}

func (p *managedProvider) addLiveClient(client *goplugin.Client) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.liveClients[client] = struct{}{}
	return true
}

func (p *managedProvider) killClient(client *goplugin.Client) {
	if client == nil {
		return
	}
	client.Kill()
	p.mu.Lock()
	delete(p.liveClients, client)
	p.maybeFinishShutdownLocked()
	p.mu.Unlock()
}

func (p *managedProvider) beginClose() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.started = false
	cancel := p.closeCancel
	clients := make([]*goplugin.Client, 0, len(p.liveClients))
	for client := range p.liveClients {
		clients = append(clients, client)
	}
	p.gpClient = nil
	p.rpcClient = nil
	p.pid = 0
	p.maybeFinishShutdownLocked()
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	for _, client := range clients {
		go p.killClient(client)
	}
}

func (p *managedProvider) waitClosed() {
	<-p.shutdownDone
}

func (p *managedProvider) rollbackStart() {
	p.mu.Lock()
	gp := p.gpClient
	p.gpClient = nil
	p.rpcClient = nil
	p.pid = 0
	p.started = false
	p.name = ""
	p.schemas = nil
	p.mu.Unlock()
	if gp != nil {
		p.killClient(gp)
	}
}

func (p *managedProvider) resolveLaunchPath() (string, error) {
	if p.scanRoot == "" {
		return p.spec.Path, nil
	}
	return resolveScannedPath(p.scanRoot, p.spec.Path)
}

func (p *managedProvider) start(ctx context.Context) error {
	p.mu.RLock()
	closed := p.closed
	started := p.started
	p.mu.RUnlock()
	if closed {
		return ErrHostClosed
	}
	if started {
		return nil
	}

	res, err := p.dial(ctx)
	if err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.killClient(res.gp)
		return ErrHostClosed
	}
	if p.started {
		p.mu.Unlock()
		p.killClient(res.gp)
		return nil
	}
	p.gpClient = res.gp
	p.rpcClient = res.client
	p.pid = res.pid
	p.name = res.name
	p.schemas = res.schemas
	p.started = true
	p.mu.Unlock()
	return nil
}

func (p *managedProvider) dial(ctx context.Context) (dialResult, error) {
	if err := ctx.Err(); err != nil {
		return dialResult{}, err
	}
	if !p.beginLaunch() {
		return dialResult{}, ErrHostClosed
	}
	defer p.endLaunch()

	launchPath, err := p.resolveLaunchPath()
	if err != nil {
		return dialResult{}, err
	}

	deadline := time.Now().Add(p.cfg.StartupTimeout)
	if callerDeadline, ok := ctx.Deadline(); ok && callerDeadline.Before(deadline) {
		deadline = callerDeadline
	}
	dialCtx, cancelDial := context.WithDeadline(ctx, deadline)
	defer cancelDial()
	stopCloseWatch := context.AfterFunc(p.closeCtx, cancelDial)
	defer stopCloseWatch()
	if err := p.dialContextError(ctx, dialCtx, nil); err != nil {
		return dialResult{}, err
	}
	startTimeout := time.Until(deadline)
	if startTimeout <= 0 {
		return dialResult{}, context.DeadlineExceeded
	}

	// The child process outlives the startup context that triggered this dial.
	// abort cancels only an incomplete launch; a successful launch keeps the
	// context alive for the child's lifetime.
	startupCtx := newLaunchContext()
	//nolint:gosec // G204: plugin paths are validated during discovery and arguments are caller-supplied.
	cmd := exec.CommandContext(startupCtx, launchPath, p.spec.Args...)
	cmd.Env = sanitizedEnv(os.Environ(), p.cfg.ExtraAllowedEnv)
	client := goplugin.NewClient(&goplugin.ClientConfig{
		HandshakeConfig:  rpc.HandshakeConfig,
		Plugins:          rpc.PluginMap,
		Cmd:              cmd,
		Managed:          true,
		SkipHostEnv:      true,
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
		StartTimeout:     startTimeout,
		Logger:           hclog.NewNullLogger(),
	})
	if !p.addLiveClient(client) {
		startupCtx.abort()
		client.Kill()
		return dialResult{}, ErrHostClosed
	}

	type attemptResult struct {
		res dialResult
		err error
	}
	resultCh := make(chan attemptResult, 1)
	go func() {
		res, err := p.dialOnce(client, cmd, dialCtx)
		resultCh <- attemptResult{res: res, err: err}
	}()

	select {
	case ar := <-resultCh:
		if ar.err != nil {
			p.killClient(client)
			return dialResult{}, p.dialContextError(ctx, dialCtx, ar.err)
		}
		if ctxErr := p.dialContextError(ctx, dialCtx, nil); ctxErr != nil {
			startupCtx.abort()
			p.killClient(client)
			return dialResult{}, ctxErr
		}
		return ar.res, nil
	case <-dialCtx.Done():
		startupCtx.abort()
		ar := <-resultCh
		p.killClient(client)
		return dialResult{}, p.dialContextError(ctx, dialCtx, ar.err)
	}
}

type launchContext struct {
	context.Context
	cancel context.CancelFunc
}

func newLaunchContext() launchContext {
	ctx, cancel := context.WithCancel(context.Background())
	return launchContext{Context: ctx, cancel: cancel}
}

func (c launchContext) abort() {
	if c.cancel != nil {
		c.cancel()
	}
}

func (p *managedProvider) dialOnce(client *goplugin.Client, cmd *exec.Cmd, dialCtx context.Context) (dialResult, error) {
	protocolClient, err := client.Client()
	if err != nil {
		return dialResult{}, fmt.Errorf("pluginhost: provider %q start: %w", p.spec.Name, err)
	}
	if err := dialCtx.Err(); err != nil {
		return dialResult{}, err
	}
	raw, err := protocolClient.Dispense(providerPluginName)
	if err != nil {
		return dialResult{}, fmt.Errorf("pluginhost: provider %q dispense: %w", p.spec.Name, err)
	}
	rpcClient, ok := raw.(*rpc.Client)
	if !ok || rpcClient == nil {
		return dialResult{}, fmt.Errorf("pluginhost: provider %q returned unexpected client %T", p.spec.Name, raw)
	}
	if err := dialCtx.Err(); err != nil {
		return dialResult{}, err
	}
	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	return dialResult{
		gp:      client,
		client:  rpcClient,
		pid:     pid,
		schemas: rpcClient.Schemas(),
		name:    rpcClient.Name(),
	}, nil
}

func (p *managedProvider) dialContextError(ctx, dialCtx context.Context, fallback error) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return context.DeadlineExceeded
		}
		return err
	}
	if p.closeCtx.Err() != nil {
		return ErrHostClosed
	}
	if err := dialCtx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return context.DeadlineExceeded
		}
		if errors.Is(err, context.Canceled) {
			return context.Canceled
		}
		return err
	}
	return fallback
}

func (p *managedProvider) snapshot() (clientSnapshot, error) {
	p.mu.RLock()
	closed := p.closed
	started := p.started
	snap := clientSnapshot{generation: p.generation, gp: p.gpClient, client: p.rpcClient}
	p.mu.RUnlock()
	if closed {
		return clientSnapshot{}, ErrHostClosed
	}
	if !started || snap.client == nil || snap.gp == nil {
		return clientSnapshot{}, fmt.Errorf("pluginhost: provider %q is not started", p.spec.Name)
	}
	return snap, nil
}

func (p *managedProvider) currentClient(ctx context.Context) (clientSnapshot, error) {
	snap, err := p.snapshot()
	if err != nil {
		return clientSnapshot{}, err
	}
	if snap.gp.Exited() {
		if err := p.restartIfCurrent(ctx, snap.generation); err != nil {
			return clientSnapshot{}, err
		}
		return p.snapshot()
	}
	return snap, nil
}

func (p *managedProvider) restartIfCurrent(ctx context.Context, failedGen uint64) error {
	select {
	case p.restartSem <- struct{}{}:
		defer func() { <-p.restartSem }()
	case <-ctx.Done():
		return ctx.Err()
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return ErrHostClosed
	}
	if p.generation > failedGen {
		p.mu.RUnlock()
		return nil
	}
	restarts := p.restarts
	p.mu.RUnlock()
	if restarts >= p.cfg.MaxRestarts {
		return fmt.Errorf("pluginhost: provider %q: %w", p.spec.Name, ErrPluginRestartExhausted)
	}
	if err := waitBackoff(ctx, p.closeCtx, backoffDelay(p.cfg.InitialBackoff, p.cfg.MaxBackoff, restarts)); err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ErrHostClosed
	}
	if p.generation > failedGen {
		p.mu.Unlock()
		return nil
	}
	if p.restarts >= p.cfg.MaxRestarts {
		p.mu.Unlock()
		return fmt.Errorf("pluginhost: provider %q: %w", p.spec.Name, ErrPluginRestartExhausted)
	}
	p.restarts++
	expectedName := p.name
	p.mu.Unlock()

	res, err := p.dial(ctx)
	if err != nil {
		return err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		p.killClient(res.gp)
		return ErrHostClosed
	}
	if expectedName != "" && res.name != expectedName {
		p.mu.Unlock()
		p.killClient(res.gp)
		return fmt.Errorf("pluginhost: provider %q: replacement advertised %q (want %q): %w", p.spec.Name, res.name, expectedName, ErrPluginIdentityMismatch)
	}
	old := p.gpClient
	p.gpClient = res.gp
	p.rpcClient = res.client
	p.pid = res.pid
	p.name = res.name
	p.schemas = res.schemas
	p.generation++
	p.mu.Unlock()
	if old != nil {
		p.killClient(old)
	}
	return nil
}

func (p *managedProvider) handleCallError(ctx context.Context, snap clientSnapshot, callErr error) error {
	if callErr == nil {
		return nil
	}
	wrapped := fmt.Errorf("pluginhost: provider %q: %w", p.spec.Name, callErr)
	if isHostResolverError(callErr) || !isCrashError(callErr, snap.gp) {
		return wrapped
	}
	if err := p.restartIfCurrent(ctx, snap.generation); err != nil {
		return errors.Join(wrapped, err)
	}
	return wrapped
}

func (p *managedProvider) healthCheck(ctx context.Context, timeout time.Duration) error {
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	snap, err := p.currentClient(checkCtx)
	if err != nil {
		return err
	}
	ok, message, err := snap.client.HealthCheck(checkCtx)
	if err != nil {
		return p.handleCallError(checkCtx, snap, err)
	}
	if !ok {
		if message == "" {
			message = "unhealthy"
		}
		return fmt.Errorf("pluginhost: provider %q health check failed: %s", p.spec.Name, message)
	}
	return nil
}

func (p *managedProvider) preflight(kind plugin.BlockKind, typeName, label string) error {
	p.mu.RLock()
	schemas := p.schemas
	name := p.name
	p.mu.RUnlock()
	if name == "" {
		name = p.spec.Name
	}
	for _, schema := range schemas {
		if schema.Kind == kind && schema.TypeName == typeName {
			return nil
		}
	}
	return fmt.Errorf("pluginhost: provider %q: unsupported %s type %q", name, label, typeName)
}

// NewPoller returns a poll function that always dispatches against the current
// plugin generation. In-flight poll failures trigger handle recovery without
// replaying the failed call.
func (p *managedProvider) NewPoller(spec plugin.CollectorSpec, deps plugin.ProviderDeps) (plugin.PollFunc, error) {
	snap, err := p.snapshot()
	if err != nil {
		return nil, err
	}
	if err := p.preflight(plugin.KindSignal, spec.SignalType, "signal"); err != nil {
		return nil, err
	}
	wrapped := wrapProviderDeps(deps)
	if _, err := snap.client.NewPoller(spec, wrapped); err != nil {
		return nil, err
	}
	cfg := cloneCollectorSpec(spec)
	return func(ctx context.Context, cursor string) (plugin.PollResult, error) {
		current, err := p.currentClient(ctx)
		if err != nil {
			return plugin.PollResult{}, err
		}
		poll, err := current.client.NewPoller(cfg, wrapped)
		if err != nil {
			return plugin.PollResult{}, p.handleCallError(ctx, current, err)
		}
		result, err := poll(ctx, cursor)
		if err != nil {
			return plugin.PollResult{}, p.handleCallError(ctx, current, err)
		}
		return result, nil
	}, nil
}

// NewActionHandler returns an action handler bound to the current plugin
// generation. A crashed in-flight Execute or Reconcile is never replayed.
func (p *managedProvider) NewActionHandler(actionType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.ActionHandler, error) {
	snap, err := p.snapshot()
	if err != nil {
		return nil, err
	}
	if err := p.preflight(plugin.KindReflex, actionType, "action"); err != nil {
		return nil, err
	}
	wrapped := wrapProviderDeps(deps)
	if _, err := snap.client.NewActionHandler(actionType, cfgJSON, wrapped); err != nil {
		return nil, err
	}
	return &managedActionHandler{
		provider:   p,
		actionType: actionType,
		cfgJSON:    slices.Clone(cfgJSON),
		deps:       wrapped,
	}, nil
}

// NewJudgeEvaluator prepares a judge evaluator for cfgJSON and records the
// authorized endpoint binding.
func (p *managedProvider) NewJudgeEvaluator(cfgJSON []byte, deps plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.StartupTimeout)
	defer cancel()
	snap, err := p.currentClient(ctx)
	if err != nil {
		return nil, "", "", err
	}
	wrapped := wrapProviderDeps(deps)
	res, err := p.prepareJudge(ctx, snap, cfgJSON, wrapped)
	if err != nil {
		wrappedErr := fmt.Errorf("pluginhost: provider %q: judge prepare: %w", p.spec.Name, err)
		if !isHostResolverError(err) && isCrashError(err, snap.gp) {
			if rerr := p.restartIfCurrent(ctx, snap.generation); rerr != nil {
				return nil, "", "", errors.Join(wrappedErr, rerr)
			}
		}
		return nil, "", "", wrappedErr
	}
	evaluator := &managedJudgeEvaluator{
		provider:    p,
		cfgJSON:     slices.Clone(cfgJSON),
		deps:        wrapped,
		kind:        res.kind,
		trust:       res.trust,
		host:        res.host,
		preparedGen: snap.generation,
		delegate:    res.delegate,
		prepareSem:  make(chan struct{}, 1),
	}
	return evaluator, res.trust, res.host, nil
}

// NewTaskExecutor returns a task executor bound to the current plugin
// generation. A crashed in-flight Run is never replayed.
func (p *managedProvider) NewTaskExecutor(taskType string, cfgJSON []byte, deps plugin.ProviderDeps) (plugin.TaskExecutor, error) {
	snap, err := p.snapshot()
	if err != nil {
		return nil, err
	}
	cfg := slices.Clone(cfgJSON)
	wrapped := wrapProviderDeps(deps)
	if _, err := snap.client.NewTaskExecutor(taskType, cfg, wrapped); err != nil {
		return nil, err
	}
	return &managedTaskExecutor{provider: p, taskType: taskType, cfgJSON: cfg, deps: wrapped}, nil
}

type judgePrepResult struct {
	delegate plugin.JudgeEvaluator
	trust    plugin.EndpointTrust
	host     string
	kind     string
}

func (p *managedProvider) prepareJudge(ctx context.Context, snap clientSnapshot, cfgJSON []byte, deps plugin.ProviderDeps) (judgePrepResult, error) {
	if err := ctx.Err(); err != nil {
		return judgePrepResult{}, err
	}
	resultCh := make(chan judgePrepResult, 1)
	errCh := make(chan error, 1)
	go func() {
		delegate, trust, host, err := snap.client.NewJudgeEvaluator(cfgJSON, deps)
		if err != nil {
			errCh <- err
			return
		}
		kind := ""
		if delegate != nil {
			kind = delegate.Kind()
		}
		resultCh <- judgePrepResult{delegate: delegate, trust: trust, host: host, kind: kind}
	}()
	select {
	case res := <-resultCh:
		if err := ctx.Err(); err != nil {
			return judgePrepResult{}, err
		}
		return res, nil
	case err := <-errCh:
		return judgePrepResult{}, err
	case <-ctx.Done():
		return judgePrepResult{}, ctx.Err()
	}
}

type managedActionHandler struct {
	provider   *managedProvider
	actionType string
	cfgJSON    []byte
	deps       plugin.ProviderDeps
}

func (h *managedActionHandler) Execute(ctx context.Context, req plugin.ActionRequest) (plugin.ActionReceipt, error) {
	snap, err := h.provider.currentClient(ctx)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	handler, err := snap.client.NewActionHandler(h.actionType, h.cfgJSON, h.deps)
	if err != nil {
		return plugin.ActionReceipt{}, h.provider.handleCallError(ctx, snap, err)
	}
	receipt, err := handler.Execute(ctx, req)
	if err != nil {
		return receipt, h.provider.handleCallError(ctx, snap, err)
	}
	return receipt, nil
}

func (h *managedActionHandler) Reconcile(ctx context.Context, operationID, remoteRef string) (plugin.ActionReceipt, error) {
	snap, err := h.provider.currentClient(ctx)
	if err != nil {
		return plugin.ActionReceipt{}, err
	}
	handler, err := snap.client.NewActionHandler(h.actionType, h.cfgJSON, h.deps)
	if err != nil {
		return plugin.ActionReceipt{}, h.provider.handleCallError(ctx, snap, err)
	}
	receipt, err := handler.Reconcile(ctx, operationID, remoteRef)
	if err != nil {
		return receipt, h.provider.handleCallError(ctx, snap, err)
	}
	return receipt, nil
}

type managedJudgeEvaluator struct {
	provider *managedProvider
	cfgJSON  []byte
	deps     plugin.ProviderDeps
	kind     string
	trust    plugin.EndpointTrust
	host     string

	mu          sync.Mutex
	preparedGen uint64
	delegate    plugin.JudgeEvaluator
	mismatchGen uint64
	mismatchErr error
	prepareSem  chan struct{}
}

func (e *managedJudgeEvaluator) Kind() string { return e.kind }

func (e *managedJudgeEvaluator) Evaluate(ctx context.Context, req plugin.JudgeRequest) (plugin.JudgeResultEnvelope, error) {
	if err := ctx.Err(); err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	snap, err := e.provider.currentClient(ctx)
	if err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	if err := ctx.Err(); err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	delegate, err := e.delegateForGeneration(ctx, snap)
	if err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	if err := ctx.Err(); err != nil {
		return plugin.JudgeResultEnvelope{}, err
	}
	envelope, err := delegate.Evaluate(ctx, req)
	if err != nil {
		return plugin.JudgeResultEnvelope{}, e.provider.handleCallError(ctx, snap, err)
	}
	return envelope, nil
}

func (e *managedJudgeEvaluator) delegateForGeneration(ctx context.Context, snap clientSnapshot) (plugin.JudgeEvaluator, error) {
	e.mu.Lock()
	if e.delegate != nil && e.preparedGen == snap.generation {
		delegate := e.delegate
		e.mu.Unlock()
		return delegate, nil
	}
	if e.mismatchErr != nil && e.mismatchGen == snap.generation {
		err := e.mismatchErr
		e.mu.Unlock()
		return nil, err
	}
	e.mu.Unlock()

	select {
	case e.prepareSem <- struct{}{}:
		defer func() { <-e.prepareSem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	e.mu.Lock()
	if e.delegate != nil && e.preparedGen == snap.generation {
		delegate := e.delegate
		e.mu.Unlock()
		return delegate, nil
	}
	if e.mismatchErr != nil && e.mismatchGen == snap.generation {
		err := e.mismatchErr
		e.mu.Unlock()
		return nil, err
	}
	e.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prepCtx, cancel := context.WithTimeout(ctx, e.provider.cfg.StartupTimeout)
	defer cancel()
	scopedSecrets := &ctxCheckingSecretResolver{ctx: prepCtx, inner: e.deps.Secrets}
	deps := e.deps
	deps.Secrets = scopedSecrets
	res, err := e.provider.prepareJudge(prepCtx, snap, e.cfgJSON, deps)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		prepErr := fmt.Errorf("pluginhost: provider %q: judge prepare: %w", e.provider.spec.Name, err)
		if !isHostResolverError(err) && isCrashError(err, snap.gp) {
			if rerr := e.provider.restartIfCurrent(ctx, snap.generation); rerr != nil {
				return nil, errors.Join(prepErr, rerr)
			}
		}
		return nil, prepErr
	}
	// Preparation is complete. The returned delegate must resolve future
	// per-evaluation credentials from each caller's context rather than the
	// short-lived preparation context.
	scopedSecrets.release()
	if res.trust != e.trust || res.host != e.host || res.kind != e.kind {
		rebindErr := fmt.Errorf(
			"pluginhost: provider %q: judge binding changed (trust %q -> %q, host %q -> %q, kind %q -> %q): %w",
			e.provider.spec.Name, e.trust, res.trust, e.host, res.host, e.kind, res.kind, ErrJudgeRebindRequired,
		)
		e.mu.Lock()
		e.mismatchGen = snap.generation
		e.mismatchErr = rebindErr
		e.mu.Unlock()
		return nil, rebindErr
	}
	e.mu.Lock()
	e.delegate = res.delegate
	e.preparedGen = snap.generation
	e.mismatchGen = 0
	e.mismatchErr = nil
	e.mu.Unlock()
	return res.delegate, nil
}

type managedTaskExecutor struct {
	provider *managedProvider
	taskType string
	cfgJSON  []byte
	deps     plugin.ProviderDeps
}

func (e *managedTaskExecutor) Run(ctx context.Context, req plugin.TaskInvocation) (plugin.TaskOutcome, error) {
	snap, err := e.provider.currentClient(ctx)
	if err != nil {
		return plugin.TaskOutcome{}, err
	}
	executor, err := snap.client.NewTaskExecutor(e.taskType, e.cfgJSON, e.deps)
	if err != nil {
		return plugin.TaskOutcome{}, e.provider.handleCallError(ctx, snap, err)
	}
	outcome, err := executor.Run(ctx, req)
	if err != nil {
		return outcome, e.provider.handleCallError(ctx, snap, err)
	}
	return outcome, nil
}

type trackingSecretResolver struct {
	inner plugin.SecretResolver
}

type hostSecretResolverError struct {
	err error
}

func (e *hostSecretResolverError) Error() string { return e.err.Error() }
func (e *hostSecretResolverError) Unwrap() error { return e.err }

func (r *trackingSecretResolver) Resolve(ctx context.Context, ref string) (plugin.SecretValue, error) {
	if r.inner == nil {
		return plugin.SecretValue{}, &hostSecretResolverError{err: plugin.ErrSecretNotFound}
	}
	value, err := r.inner.Resolve(ctx, ref)
	if err != nil {
		return plugin.SecretValue{}, &hostSecretResolverError{err: err}
	}
	return value, nil
}

func wrapProviderDeps(deps plugin.ProviderDeps) plugin.ProviderDeps {
	if deps.Secrets != nil {
		deps.Secrets = &trackingSecretResolver{inner: deps.Secrets}
	}
	return deps
}

type ctxCheckingSecretResolver struct {
	mu    sync.RWMutex
	ctx   context.Context
	inner plugin.SecretResolver
}

func (r *ctxCheckingSecretResolver) Resolve(callCtx context.Context, ref string) (plugin.SecretValue, error) {
	r.mu.RLock()
	boundCtx := r.ctx
	r.mu.RUnlock()
	if boundCtx != nil {
		if err := boundCtx.Err(); err != nil {
			return plugin.SecretValue{}, err
		}
		callCtx = boundCtx
	}
	if r.inner == nil {
		return plugin.SecretValue{}, plugin.ErrSecretNotFound
	}
	value, err := r.inner.Resolve(callCtx, ref)
	if err != nil {
		return plugin.SecretValue{}, err
	}
	return value, nil
}

func (r *ctxCheckingSecretResolver) release() {
	r.mu.Lock()
	r.ctx = nil
	r.mu.Unlock()
}

func isHostResolverError(err error) bool {
	var target *hostSecretResolverError
	return errors.As(err, &target)
}

func isCrashError(err error, gp *goplugin.Client) bool {
	if err == nil {
		return false
	}
	if isHostResolverError(err) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	code := status.Code(err)
	if code == codes.Unavailable {
		return true
	}
	if code != codes.Unknown && code != codes.Internal {
		return false
	}
	return gp != nil && gp.Exited()
}

func backoffDelay(initial, maxDelay time.Duration, attempt int) time.Duration {
	if initial <= 0 {
		return 0
	}
	if maxDelay <= 0 {
		maxDelay = initial
	}
	delay := initial
	for i := 0; i < attempt; i++ {
		if delay >= maxDelay {
			return maxDelay
		}
		if delay > maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}

func waitBackoff(ctx, closeCtx context.Context, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if closeCtx.Err() != nil {
		return ErrHostClosed
	}
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-closeCtx.Done():
		return ErrHostClosed
	}
}

func cloneBlockSchemas(schemas []plugin.BlockSchema) []plugin.BlockSchema {
	if schemas == nil {
		return nil
	}
	out := make([]plugin.BlockSchema, len(schemas))
	for i, schema := range schemas {
		out[i] = cloneBlockSchema(schema)
	}
	return out
}

func cloneBlockSchema(schema plugin.BlockSchema) plugin.BlockSchema {
	cloned := schema
	if schema.Attributes != nil {
		cloned.Attributes = make(map[string]plugin.AttrSchema, len(schema.Attributes))
		for key, value := range schema.Attributes {
			cloned.Attributes[key] = value
		}
	}
	if schema.Outputs != nil {
		cloned.Outputs = make(map[string]cty.Type, len(schema.Outputs))
		for key, value := range schema.Outputs {
			cloned.Outputs[key] = value
		}
	}
	if schema.OutputAnswers != nil {
		cloned.OutputAnswers = make(map[string]plugin.AnswerKind, len(schema.OutputAnswers))
		for key, value := range schema.OutputAnswers {
			cloned.OutputAnswers[key] = value
		}
	}
	return cloned
}

func cloneCollectorSpec(spec plugin.CollectorSpec) plugin.CollectorSpec {
	cloned := spec
	cloned.ConfigJSON = slices.Clone(spec.ConfigJSON)
	return cloned
}
