package nibadapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	nibclient "github.com/lonegunmanb/sofa/nib/client"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
	"github.com/lonegunmanb/sofa/nib/redact"
	sandboxruntime "github.com/lonegunmanb/sofa/nib/sandbox/runtime"
	"github.com/lonegunmanb/sofa/nib/worker/executor"
)

const (
	defaultMaxLogBytes          = 1 << 20
	maxResultOutputBytes        = 4 << 20
	childFailureDiagnosticLimit = 512
	logTruncationMarker         = "\n...[truncated]"
	sandboxCleanupTimeout       = 5 * time.Second
)

var keepAliveSandboxCommand = []string{
	"/bin/sh", "-c", "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done",
}

// executorReservedEnvKeys are the control-plane and conformance verifier
// secrets stripped from every child environment at the launch boundary.
var executorReservedEnvKeys = []string{
	"NIB_CONFORMANCE_TOKEN",
	"NIB_CONFORMANCE_API_KEY",
	"NIB_CONFORMANCE_SECRET",
	"NERV_API_TOKEN",
}

// ExecutorConfig configures the nerv nib worker executor.
type ExecutorConfig struct {
	// Command is the executable launched for each assigned nerv task.
	Command string
	// Args are fixed arguments prepended to the child launch.
	Args []string
	// BaseEnv supplies the inherited environment. Nil uses os.Environ.
	BaseEnv func() []string
	// Now returns the current time for terminal outcomes.
	Now func() time.Time
	// ExtraStripEnvKeys and ExtraStripEnvPrefixes extend the host sanitizer.
	ExtraStripEnvKeys     []string
	ExtraStripEnvPrefixes []string
	// MaxLogBytes bounds the retained combined child logs. Zero uses a safe default.
	MaxLogBytes int
	// SandboxRuntime optionally selects a nib sandbox runtime. Empty prefers host.
	SandboxRuntime string
	// SandboxImage supplies the image for container sandbox runtimes.
	SandboxImage string
	// InteractionSession optionally supplies a side-channel handler bound while
	// a task is executing and retired at settlement.
	InteractionSession InteractionSession
}

// Executor executes nerv task payloads on a nib worker. It validates the raw
// JSON payload at the boundary, launches a sanitized child process, and exposes
// streaming side-channel interactions for active tasks.
type Executor struct {
	cfg ExecutorConfig

	launches atomic.Int64

	mu           sync.Mutex
	childEnv     []string
	logs         []byte
	interactions map[string]*registeredInteraction
	goroutines   map[string]int
}

// ExecutorOutcome is the zero-nib terminal outcome of one task execution.
type ExecutorOutcome struct {
	Status        string
	OutcomeDigest string
	ErrorMessage  string
	FinishedAt    time.Time
}

// InteractionRequest is the zero-nib view of one real-time side-channel
// interaction addressed to an active task.
type InteractionRequest struct {
	TaskID        string
	Generation    uint64
	Attempt       uint64
	LeaseID       string
	InteractionID string
	Channel       string
	Method        string
	PayloadJSON   []byte
	Stream        bool
}

// InteractionEvent is the zero-nib view of one interaction stream frame.
type InteractionEvent struct {
	InteractionID string
	EventType     string
	PayloadJSON   []byte
	Terminal      bool
	ErrorCode     string
	ErrorMessage  string
}

// InteractionSession is the side-channel handler registered for an active task.
type InteractionSession interface {
	Interact(ctx context.Context, req InteractionRequest, emit func(InteractionEvent) error) error
}

// ExecutorResources reports task-owned resources held by active interactions.
type ExecutorResources struct {
	Goroutines int
	Handles    int
}

type executionRequest struct {
	taskID         string
	generation     uint64
	leaseID        string
	raw            json.RawMessage
	artifacts      executor.ArtifactStore
	sandboxes      executor.SandboxManager
	extraSecrets   []string
	ownerNamespace string
}

type executionResult struct {
	outcome      ExecutorOutcome
	artifactRefs []nibmodel.ArtifactRef
}

type sandboxChildResult struct {
	stdout []byte
	logs   []byte
}

type childExitError struct {
	code int32
}

func (e childExitError) Error() string {
	return fmt.Sprintf("nibadapter: executor child exited with status %d", e.code)
}

type registeredInteraction struct {
	generation uint64
	leaseID    string
	session    InteractionSession
}

// NewExecutor constructs a nerv nib worker executor.
func NewExecutor(cfg ExecutorConfig) (*Executor, error) {
	cfg.Command = strings.TrimSpace(cfg.Command)
	if cfg.Command == "" {
		return nil, errors.New("nibadapter: executor command must not be blank")
	}
	cfg.Args = append([]string(nil), cfg.Args...)
	cfg.ExtraStripEnvKeys = append([]string(nil), cfg.ExtraStripEnvKeys...)
	cfg.ExtraStripEnvPrefixes = append([]string(nil), cfg.ExtraStripEnvPrefixes...)
	cfg.SandboxRuntime = strings.TrimSpace(cfg.SandboxRuntime)
	cfg.SandboxImage = strings.TrimSpace(cfg.SandboxImage)
	if cfg.MaxLogBytes <= 0 {
		cfg.MaxLogBytes = defaultMaxLogBytes
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.BaseEnv == nil {
		cfg.BaseEnv = os.Environ
	}
	return &Executor{
		cfg:          cfg,
		interactions: make(map[string]*registeredInteraction),
		goroutines:   make(map[string]int),
	}, nil
}

// Mount registers this executor as the real "nerv" worker executor in a nib
// worker executor registry (for example executor.NewBuiltinExecutor). The
// registry parameter is intentionally typed as any so no sofa/nib type leaks
// through the exported adapters/nib API; the registry must expose
// Register(string, executor.TaskExecutor) error from sofa/nib.
func (e *Executor) Mount(registry any) error {
	if e == nil {
		return errors.New("nibadapter: executor is nil")
	}
	if isNilInterface(registry) {
		return errors.New("nibadapter: executor registry is nil")
	}
	registrar, ok := registry.(interface {
		Register(string, executor.TaskExecutor) error
	})
	if !ok {
		return errors.New("nibadapter: unsupported executor registry")
	}
	return registrar.Register(nervExecutor, newNibExecutorAdapter(e))
}

// ExecuteTask validates raw payload JSON and executes one task through the
// configured nib sandbox and artifact capabilities. Malformed input fails
// closed with a deterministic error and no child launch. A valid task without
// a mounted worker runtime fails closed because read-only isolation cannot be
// supplied; production workers execute through the nib binding registered by
// Mount.
func (e *Executor) ExecuteTask(ctx context.Context, taskID string, generation uint64, raw json.RawMessage) (ExecutorOutcome, error) {
	result, err := e.executeTask(ctx, executionRequest{
		taskID:     taskID,
		generation: generation,
		raw:        raw,
	})
	return result.outcome, err
}

func (e *Executor) executeTask(ctx context.Context, req executionRequest) (executionResult, error) {
	if e == nil {
		return executionResult{}, errors.New("nibadapter: executor is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return executionResult{}, err
	}
	payload, err := decodeExecutorTaskPayload(req.raw)
	if err != nil {
		return executionResult{}, err
	}
	if err := e.validatePayloadFence(req.taskID, req.generation, payload); err != nil {
		return executionResult{}, err
	}
	remaining := time.UnixMilli(payload.DeadlineUnixMillis).Sub(e.now())
	if remaining <= 0 {
		return e.timeoutResult(req.raw, context.DeadlineExceeded)
	}
	if budget := time.Duration(payload.TimeoutMS) * time.Millisecond; budget > 0 && budget < remaining {
		remaining = budget
	}
	execCtx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	if err := execCtx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return e.timeoutResult(req.raw, err)
		}
		return e.canceledResult(req.raw, err)
	}
	if executor.IsNilCapability(req.sandboxes) {
		return executionResult{}, errors.New("nibadapter: executor read-only sandbox is unavailable")
	}
	env, secrets := e.childEnvironment(req.extraSecrets)
	if session := e.cfg.InteractionSession; !isNilInterface(session) && strings.TrimSpace(req.taskID) != "" {
		e.RegisterInteraction(req.taskID, req.generation, req.leaseID, session)
		defer e.unregisterInteractionIfMatch(req.taskID, req.generation, req.leaseID)
	}
	e.launches.Add(1)
	child, runErr := e.runSandboxChild(execCtx, req, env, secrets)
	e.recordLogs(child.logs)
	if runErr == nil {
		return e.successResult(execCtx, req, child, secrets)
	}
	return e.failedResult(execCtx, req.raw, runErr, child.logs, secrets)
}

func (e *Executor) timeoutResult(raw json.RawMessage, err error) (executionResult, error) {
	outcome := ExecutorOutcome{
		Status:       string(nibmodel.TaskStatusFailed),
		ErrorMessage: "nibadapter: executor task deadline exceeded",
		FinishedAt:   e.now(),
	}
	outcome.OutcomeDigest = executorOutcomeDigest(outcome, raw)
	return executionResult{outcome: outcome}, err
}

func (e *Executor) canceledResult(raw json.RawMessage, err error) (executionResult, error) {
	outcome := ExecutorOutcome{
		Status:       string(nibmodel.TaskStatusCanceled),
		ErrorMessage: "nibadapter: executor canceled",
		FinishedAt:   e.now(),
	}
	outcome.OutcomeDigest = executorOutcomeDigest(outcome, raw)
	return executionResult{outcome: outcome}, err
}

func (e *Executor) failedResult(
	ctx context.Context,
	raw json.RawMessage,
	runErr error,
	logs []byte,
	secrets []string,
) (executionResult, error) {
	ctxErr := ctx.Err()
	if ctxErr == nil && errors.Is(runErr, context.DeadlineExceeded) {
		ctxErr = context.DeadlineExceeded
	}
	if ctxErr == nil && errors.Is(runErr, context.Canceled) {
		ctxErr = context.Canceled
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		return e.timeoutResult(raw, context.DeadlineExceeded)
	}
	if errors.Is(ctxErr, context.Canceled) {
		return e.canceledResult(raw, context.Canceled)
	}
	outcome := ExecutorOutcome{
		Status:     string(nibmodel.TaskStatusFailed),
		FinishedAt: e.now(),
	}
	scrubbedLogs := scrubBytes(logs, secrets)
	outcome.ErrorMessage = scrubString(executorChildFailure(runErr, scrubbedLogs), secrets)
	outcome.OutcomeDigest = executorOutcomeDigest(outcome, raw)
	return executionResult{outcome: outcome}, errors.New(outcome.ErrorMessage)
}

func (e *Executor) successResult(
	ctx context.Context,
	req executionRequest,
	child sandboxChildResult,
	secrets []string,
) (executionResult, error) {
	resultJSON := bytes.TrimSpace(child.stdout)
	if len(resultJSON) == 0 || !json.Valid(resultJSON) {
		return e.failedResult(ctx, req.raw, errors.New("nibadapter: executor result output is not valid JSON"), child.logs, secrets)
	}
	if executor.IsNilCapability(req.artifacts) {
		return e.failedResult(ctx, req.raw, errors.New("nibadapter: executor result artifact store is unavailable"), child.logs, secrets)
	}
	digestHex := sha256Hex(resultJSON)
	key := resultArtifactKey(req.ownerNamespace, digestHex)
	if _, err := req.artifacts.Put(ctx, key, bytes.NewReader(resultJSON), digestHex); err != nil {
		return e.failedResult(ctx, req.raw, fmt.Errorf("nibadapter: publish result artifact: %w", err), child.logs, secrets)
	}
	ref := nibmodel.ArtifactRef{
		Name:      resultArtifactFileName,
		Type:      "application/json",
		RelPath:   resultArtifactFileName,
		BlobKey:   key,
		Digest:    "sha256:" + digestHex,
		SizeBytes: int64(len(resultJSON)),
	}
	outcome := ExecutorOutcome{
		Status:     string(nibmodel.TaskStatusSucceeded),
		FinishedAt: e.now(),
	}
	outcome.OutcomeDigest = executorOutcomeDigest(outcome, req.raw)
	return executionResult{outcome: outcome, artifactRefs: []nibmodel.ArtifactRef{ref}}, nil
}

func resultArtifactKey(ownerNamespace, digestHex string) string {
	namespace := strings.TrimSpace(ownerNamespace)
	if namespace == "" {
		return "blobs/sha256/" + digestHex
	}
	return "ns/" + namespace + "/blobs/sha256/" + digestHex
}

func (e *Executor) validatePayloadFence(taskID string, generation uint64, payload taskTaskPayload) error {
	if taskID != "" && payload.WireTaskID != taskID {
		return fmt.Errorf("nibadapter: executor fence: task_id %q does not match payload wire_task_id %q", taskID, payload.WireTaskID)
	}
	if generation != 0 && generation != taskGeneration {
		return fmt.Errorf("nibadapter: executor fence: generation %d does not match payload generation %d", generation, taskGeneration)
	}
	return nil
}

func (e *Executor) childEnvironment(extraSecrets []string) ([]string, []string) {
	base := e.cfg.BaseEnv()
	if base == nil {
		base = os.Environ()
	}
	extraKeys := append(append([]string(nil), executorReservedEnvKeys...), e.cfg.ExtraStripEnvKeys...)
	env := sandboxruntime.SanitizeHostBaseEnvWithPolicy(base, extraKeys, e.cfg.ExtraStripEnvPrefixes)
	env = stripResolvedSecretEnv(env, extraSecrets)
	secrets := append(removedEnvValues(base, env), extraSecrets...)
	e.mu.Lock()
	e.childEnv = append([]string(nil), env...)
	e.mu.Unlock()
	return env, secrets
}

func stripResolvedSecretEnv(env, extraSecrets []string) []string {
	resolved := make([]string, 0, len(extraSecrets))
	for _, secret := range extraSecrets {
		if secret != "" {
			resolved = append(resolved, secret)
		}
	}
	if len(resolved) == 0 {
		return env
	}
	out := make([]string, 0, len(env))
	for _, entry := range env {
		_, value, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if envValueContainsSecret(value, resolved) {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func envValueContainsSecret(value string, secrets []string) bool {
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if value == secret || strings.Contains(value, secret) {
			return true
		}
	}
	return false
}

func (e *Executor) runSandboxChild(
	ctx context.Context,
	req executionRequest,
	env []string,
	secrets []string,
) (sandboxChildResult, error) {
	runtimeName, sandboxID, err := e.createReadOnlySandbox(ctx, req)
	if err != nil {
		return sandboxChildResult{}, err
	}
	containerID := ""
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), sandboxCleanupTimeout)
		defer cancel()
		if containerID != "" {
			_, _ = req.sandboxes.RemoveContainer(cleanupCtx, containerID)
		}
		if sandboxID != "" {
			_, _ = req.sandboxes.DestroySandbox(cleanupCtx, sandboxID)
		}
	}()
	containerID, err = e.startReadOnlyContainer(ctx, req.sandboxes, runtimeName, sandboxID, env)
	if err != nil {
		return sandboxChildResult{}, err
	}
	return e.execReadOnlyChild(ctx, req.sandboxes, containerID, env, secrets, req.raw)
}

func (e *Executor) createReadOnlySandbox(
	ctx context.Context,
	req executionRequest,
) (string, string, error) {
	runtimeName, err := e.selectSandboxRuntime(req.sandboxes)
	if err != nil {
		return "", "", err
	}
	if runtimeName != "host" && e.cfg.SandboxImage == "" {
		return "", "", fmt.Errorf("nibadapter: sandbox image is required for runtime %q", runtimeName)
	}
	network := "none"
	if runtimeName == "host" {
		network = ""
	}
	handle, err := req.sandboxes.CreateSandbox(ctx, executor.SandboxCreateRequest{
		Runtime: runtimeName,
		Network: network,
		Labels:  map[string]string{"nerv.task": req.taskID},
	})
	if err != nil {
		return "", "", fmt.Errorf("nibadapter: create read-only sandbox: %w", err)
	}
	return runtimeName, handle.SandboxID, nil
}

func (e *Executor) startReadOnlyContainer(
	ctx context.Context,
	sandboxes executor.SandboxManager,
	runtimeName string,
	sandboxID string,
	env []string,
) (string, error) {
	containerReq := executor.ContainerCreateRequest{
		SandboxID:  sandboxID,
		RoleName:   "nerv-task",
		WorkingDir: ".",
		Env:        environmentMap(env),
	}
	if runtimeName != "host" {
		containerReq.Image = e.cfg.SandboxImage
		containerReq.Command = append([]string(nil), keepAliveSandboxCommand...)
	}
	handle, err := sandboxes.CreateContainer(ctx, containerReq)
	if err != nil {
		return "", fmt.Errorf("nibadapter: create read-only container: %w", err)
	}
	if _, err := sandboxes.StartContainer(ctx, handle.ContainerID); err != nil {
		return handle.ContainerID, fmt.Errorf("nibadapter: start read-only container: %w", err)
	}
	return handle.ContainerID, nil
}

func (e *Executor) execReadOnlyChild(
	ctx context.Context,
	sandboxes executor.SandboxManager,
	containerID string,
	env []string,
	secrets []string,
	raw json.RawMessage,
) (sandboxChildResult, error) {
	stdout := newBoundedBuffer(maxResultOutputBytes)
	logs := newRedactingLogSink(e.cfg.MaxLogBytes, secrets)
	command := append([]string{e.cfg.Command}, e.cfg.Args...)
	result, execErr := sandboxes.ExecStream(ctx, executor.ExecStreamRequest{
		ContainerID: containerID,
		WorkingDir:  ".",
		Command:     command,
		Env:         environmentMap(env),
		Stdin:       append([]byte(nil), raw...),
	}, func(chunk executor.ExecStreamChunk) error {
		if len(chunk.Data) == 0 {
			return nil
		}
		if chunk.Stream == "stdout" {
			_, _ = stdout.Write(chunk.Data)
		}
		_, err := logs.Write(chunk.Data)
		return err
	})
	child := sandboxChildResult{stdout: stdout.Bytes(), logs: logs.Bytes()}
	if ctx.Err() != nil {
		return child, ctx.Err()
	}
	if execErr != nil {
		return child, execErr
	}
	if result.ExitCode != 0 {
		return child, childExitError{code: result.ExitCode}
	}
	if stdout.Truncated() {
		return child, fmt.Errorf("nibadapter: executor result output exceeds %d bytes", maxResultOutputBytes)
	}
	return child, nil
}

func (e *Executor) selectSandboxRuntime(sandboxes executor.SandboxManager) (string, error) {
	if executor.IsNilCapability(sandboxes) {
		return "", errors.New("nibadapter: executor read-only sandbox is unavailable")
	}
	capabilities := sandboxes.Capabilities()
	supported := make([]string, 0, len(capabilities.SupportedRuntimes))
	for _, runtimeName := range capabilities.SupportedRuntimes {
		runtimeName = strings.ToLower(strings.TrimSpace(runtimeName))
		if runtimeName != "" {
			supported = append(supported, runtimeName)
		}
	}
	if len(supported) == 0 {
		return "", errors.New("nibadapter: executor read-only sandbox is unavailable")
	}
	if e.cfg.SandboxRuntime != "" {
		requested := strings.ToLower(e.cfg.SandboxRuntime)
		if !containsString(supported, requested) {
			return "", fmt.Errorf("nibadapter: sandbox runtime %q is not supported by the worker", e.cfg.SandboxRuntime)
		}
		return requested, nil
	}
	if containsString(supported, "host") {
		return "host", nil
	}
	return supported[0], nil
}

func environmentMap(env []string) map[string]string {
	out := make(map[string]string, len(env))
	for _, entry := range env {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || key == "" {
			continue
		}
		out[key] = value
	}
	return out
}

type boundedBuffer struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func newBoundedBuffer(limit int) *boundedBuffer {
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit <= 0 {
		b.truncated = true
		return len(p), nil
	}
	if b.truncated {
		return len(p), nil
	}
	marker := []byte(logTruncationMarker)
	if len(marker) >= b.limit {
		marker = marker[:b.limit]
	}
	maxData := b.limit - len(marker)
	if b.buf.Len()+len(p) <= maxData {
		_, _ = b.buf.Write(p)
		return len(p), nil
	}
	if remaining := maxData - b.buf.Len(); remaining > 0 {
		_, _ = b.buf.Write(p[:remaining])
	}
	_, _ = b.buf.Write(marker)
	b.truncated = true
	return len(p), nil
}

func (b *boundedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}

func (b *boundedBuffer) Truncated() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.truncated
}

type redactingLogSink struct {
	mu       sync.Mutex
	redactor *redact.Redactor
	holdback []byte
	buf      *boundedBuffer
}

func newRedactingLogSink(limit int, secrets []string) *redactingLogSink {
	return &redactingLogSink{
		redactor: redact.NewStrict(secrets),
		buf:      newBoundedBuffer(limit),
	}
}

func (s *redactingLogSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw := append(append([]byte(nil), s.holdback...), p...)
	emitted, tail := s.redactor.ScrubStrictStreamChunk(raw, redact.MaxStreamHoldbackBytes)
	s.holdback = append([]byte(nil), tail...)
	if emitted != "" {
		_, _ = s.buf.Write([]byte(emitted))
	}
	return len(p), nil
}

func (s *redactingLogSink) Bytes() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.holdback) > 0 {
		_, _ = s.buf.Write([]byte(s.redactor.ScrubStrict(string(s.holdback))))
		s.holdback = nil
	}
	return s.buf.Bytes()
}

func (e *Executor) recordLogs(logs []byte) {
	e.mu.Lock()
	e.logs = append([]byte(nil), logs...)
	e.mu.Unlock()
}

func (e *Executor) now() time.Time {
	if e == nil || e.cfg.Now == nil {
		return time.Now()
	}
	return e.cfg.Now()
}

// LaunchCount reports the cumulative number of child launches.
func (e *Executor) LaunchCount() int64 {
	if e == nil {
		return 0
	}
	return e.launches.Load()
}

// LastChildEnvironment returns the effective environment of the most recent
// child launch.
func (e *Executor) LastChildEnvironment() []string {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.childEnv...)
}

// Logs returns the scrubbed combined output of the most recent child launch.
func (e *Executor) Logs() []byte {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]byte(nil), e.logs...)
}

// RegisterInteraction attaches a side-channel handler to an active task.
func (e *Executor) RegisterInteraction(taskID string, generation uint64, leaseID string, session InteractionSession) {
	if e == nil || taskID == "" || isNilInterface(session) {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.interactions == nil {
		e.interactions = make(map[string]*registeredInteraction)
	}
	e.interactions[taskID] = &registeredInteraction{
		generation: generation,
		leaseID:    leaseID,
		session:    session,
	}
}

// UnregisterInteraction removes an active task's side-channel handler.
func (e *Executor) UnregisterInteraction(taskID string) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.interactions, taskID)
}

// Resources reports task-owned interaction resources for taskID.
func (e *Executor) Resources(taskID string) ExecutorResources {
	if e == nil {
		return ExecutorResources{}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return ExecutorResources{Goroutines: e.goroutines[taskID]}
}

// Interact streams side-channel events for an active task until the terminal
// frame or context cancellation. Cancellation returns context.Canceled after
// releasing task-owned resources.
func (e *Executor) Interact(
	ctx context.Context,
	req InteractionRequest,
	emit func(InteractionEvent) error,
) error {
	if e == nil {
		return errors.New("nibadapter: executor is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if emit == nil {
		return errors.New("nibadapter: interaction emit callback is required")
	}
	if strings.TrimSpace(req.TaskID) == "" || strings.TrimSpace(req.Method) == "" {
		return errors.New("nibadapter: interaction task_id and method are required")
	}
	reg, err := e.lookupInteraction(req)
	if err != nil {
		return err
	}
	return e.streamInteraction(ctx, req, reg.session, emit)
}

func (e *Executor) lookupInteraction(req InteractionRequest) (*registeredInteraction, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	reg := e.interactions[req.TaskID]
	if reg == nil {
		return nil, executor.ErrUnsupportedCapability
	}
	if reg.generation != 0 && req.Generation != 0 && reg.generation != req.Generation {
		return nil, fmt.Errorf("nibadapter: interaction generation %d does not match active generation %d", req.Generation, reg.generation)
	}
	if reg.leaseID != "" && req.LeaseID != "" && reg.leaseID != req.LeaseID {
		return nil, fmt.Errorf("nibadapter: interaction lease %q does not match active lease %q", req.LeaseID, reg.leaseID)
	}
	return reg, nil
}

func (e *Executor) streamInteraction(
	ctx context.Context,
	req InteractionRequest,
	session InteractionSession,
	emit func(InteractionEvent) error,
) error {
	pumpCtx, cancelPump := context.WithCancel(ctx)
	defer cancelPump()
	events := make(chan InteractionEvent)
	errCh := make(chan error, 1)
	pumpDone := make(chan struct{})
	e.adjustGoroutines(req.TaskID, 1)
	go func() {
		defer close(pumpDone)
		defer e.adjustGoroutines(req.TaskID, -1)
		errCh <- session.Interact(pumpCtx, req, func(ev InteractionEvent) error {
			ev.PayloadJSON = append([]byte(nil), ev.PayloadJSON...)
			select {
			case events <- ev:
				return nil
			case <-pumpCtx.Done():
				return pumpCtx.Err()
			}
		})
		close(events)
	}()
	defer func() {
		cancelPump()
		<-pumpDone
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-events:
			if !ok {
				return <-errCh
			}
			if err := emit(ev); err != nil {
				return err
			}
			if ev.Terminal {
				return nil
			}
		}
	}
}

func (e *Executor) unregisterInteractionIfMatch(taskID string, generation uint64, leaseID string) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	reg := e.interactions[taskID]
	if reg == nil {
		return
	}
	if reg.generation == generation && reg.leaseID == leaseID {
		delete(e.interactions, taskID)
	}
}

func (e *Executor) adjustGoroutines(taskID string, delta int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.goroutines == nil {
		e.goroutines = make(map[string]int)
	}
	next := e.goroutines[taskID] + delta
	if next <= 0 {
		delete(e.goroutines, taskID)
		return
	}
	e.goroutines[taskID] = next
}

func decodeExecutorTaskPayload(raw json.RawMessage) (taskTaskPayload, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return taskTaskPayload{}, errors.New("nibadapter: executor payload: payload is required")
	}
	if !json.Valid(trimmed) {
		return taskTaskPayload{}, errors.New("nibadapter: executor payload: payload is not valid JSON")
	}
	var payload taskTaskPayload
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return taskTaskPayload{}, fmt.Errorf("nibadapter: executor payload: decode task payload: %w", err)
	}
	if err := validateTaskPayload(payload); err != nil {
		return taskTaskPayload{}, err
	}
	return payload, nil
}

func validateTaskPayload(payload taskTaskPayload) error {
	if err := validateTaskPayloadIdentity(payload); err != nil {
		return err
	}
	if payload.Execution != string(spi.ExecutionComplexOffload) {
		return fmt.Errorf("nibadapter: executor payload: execution %q is not %q", payload.Execution, spi.ExecutionComplexOffload)
	}
	if payload.TimeoutMS <= 0 || payload.TimeoutMS > spi.MaxTaskTimeout.Milliseconds() {
		return fmt.Errorf("nibadapter: executor payload: timeout_ms %d is outside (0, %d]", payload.TimeoutMS, spi.MaxTaskTimeout.Milliseconds())
	}
	if payload.DeadlineUnixMillis <= 0 {
		return errors.New("nibadapter: executor payload: deadline_unix_ms is required")
	}
	if err := payload.Causal.Validate(); err != nil {
		return fmt.Errorf("nibadapter: executor payload: causal envelope: %w", err)
	}
	if payload.Causal.OperationID != payload.OperationID {
		return fmt.Errorf("nibadapter: executor payload: operation_id %q does not match causal operation_id %q", payload.OperationID, payload.Causal.OperationID)
	}
	return validateTaskPayloadData(payload)
}

func validateTaskPayloadIdentity(payload taskTaskPayload) error {
	if strings.TrimSpace(payload.OperationID) == "" {
		return errors.New("nibadapter: executor payload: operation_id is required")
	}
	if strings.TrimSpace(payload.Provider) == "" {
		return errors.New("nibadapter: executor payload: provider is required")
	}
	if strings.TrimSpace(payload.TaskType) == "" {
		return errors.New("nibadapter: executor payload: task_type is required")
	}
	if payload.CanonicalTaskID != DeterministicTaskID(kindTask, payload.OperationID) {
		return errors.New("nibadapter: executor payload: canonical_task_id does not match deterministic identity")
	}
	if payload.WireTaskID != NativeTaskID(kindTask, payload.OperationID) {
		return errors.New("nibadapter: executor payload: wire_task_id does not match deterministic identity")
	}
	if payload.SubType != payload.Provider+"."+payload.TaskType {
		return errors.New("nibadapter: executor payload: subtype does not match provider and task_type")
	}
	return nil
}

func validateTaskPayloadData(payload taskTaskPayload) error {
	if len(payload.Payload) > 0 && !json.Valid(payload.Payload) {
		return errors.New("nibadapter: executor payload: payload field is not valid JSON")
	}
	if payload.PayloadBase64 == "" {
		return nil
	}
	decoded, err := base64.StdEncoding.DecodeString(payload.PayloadBase64)
	if err != nil {
		return fmt.Errorf("nibadapter: executor payload: decode payload_base64: %w", err)
	}
	if len(payload.Payload) > 0 && !bytes.Equal(payload.Payload, decoded) {
		return errors.New("nibadapter: executor payload: payload and payload_base64 disagree")
	}
	return nil
}

func removedEnvValues(base, sanitized []string) []string {
	kept := make(map[string]struct{}, len(sanitized))
	for _, entry := range sanitized {
		key, _, ok := strings.Cut(entry, "=")
		if ok {
			kept[strings.ToUpper(key)] = struct{}{}
		}
	}
	var values []string
	for _, entry := range base {
		key, value, ok := strings.Cut(entry, "=")
		if !ok || value == "" {
			continue
		}
		if _, found := kept[strings.ToUpper(key)]; !found {
			values = append(values, value)
		}
	}
	return values
}

func executorChildFailure(err error, logs []byte) string {
	message := fmt.Sprintf("nibadapter: executor child failed: %v", err)
	var exitErr childExitError
	if errors.As(err, &exitErr) {
		message = fmt.Sprintf("nibadapter: executor child exited with status %d", exitErr.code)
	}
	diagnostic := strings.TrimSpace(string(logs))
	if diagnostic != "" {
		if len(diagnostic) > childFailureDiagnosticLimit {
			diagnostic = diagnostic[len(diagnostic)-childFailureDiagnosticLimit:]
		}
		message += ": " + diagnostic
	}
	return message
}

func executorOutcomeDigest(outcome ExecutorOutcome, raw json.RawMessage) string {
	digest := sha256.New()
	_, _ = digest.Write([]byte(outcome.Status))
	_, _ = digest.Write([]byte{0})
	_, _ = digest.Write([]byte(outcome.ErrorMessage))
	_, _ = digest.Write([]byte{0})
	_, _ = digest.Write(raw)
	return "sha256:" + hex.EncodeToString(digest.Sum(nil))
}

func scrubString(value string, secrets []string) string {
	if len(secrets) == 0 {
		return value
	}
	return redact.NewStrict(secrets).ScrubStrict(value)
}

func scrubBytes(raw []byte, secrets []string) []byte {
	if len(secrets) == 0 {
		return append([]byte(nil), raw...)
	}
	return []byte(redact.NewStrict(secrets).ScrubStrict(string(raw)))
}

// InteractTask streams one real-time side-channel interaction for an active
// nib task through the adapter's nib client. When caller is non-nil it supplies
// the ordinary caller transport, but the streaming request outlives
// caller.Timeout while still honoring ctx cancellation.
func (a *Adapter) InteractTask(
	ctx context.Context,
	taskID string,
	req InteractionRequest,
	caller *http.Client,
	emit func(InteractionEvent) error,
) error {
	if a == nil {
		return errors.New("nibadapter: adapter is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if emit == nil {
		return errors.New("nibadapter: interaction emit callback is required")
	}
	taskID = strings.TrimSpace(taskID)
	if taskID == "" || strings.TrimSpace(req.Method) == "" {
		return errors.New("nibadapter: interaction task_id and method are required")
	}
	httpClient := a.cfg.HTTPClient
	if caller != nil {
		httpClient = caller
	}
	client := &nibclient.Client{
		BaseURL:    a.cfg.BaseURL,
		HTTPClient: httpClient,
		Token:      a.cfg.BearerToken,
	}
	wireReq := &nibclient.InteractTaskRequest{
		Generation:    req.Generation,
		InteractionID: req.InteractionID,
		Channel:       req.Channel,
		Method:        req.Method,
		Payload:       append(json.RawMessage(nil), req.PayloadJSON...),
	}
	toEvent := func(ev nibclient.InteractEvent) InteractionEvent {
		return InteractionEvent{
			InteractionID: ev.InteractionID,
			EventType:     ev.EventType,
			PayloadJSON:   append([]byte(nil), ev.Payload...),
			Terminal:      ev.Terminal,
			ErrorCode:     ev.ErrorCode,
			ErrorMessage:  ev.ErrorMessage,
		}
	}
	if req.Stream {
		return client.InteractTaskStream(ctx, taskID, wireReq, func(ev nibclient.InteractEvent) error {
			return emit(toEvent(ev))
		})
	}
	resp, err := client.InteractTask(ctx, taskID, wireReq)
	if err != nil {
		return err
	}
	if resp == nil {
		return errors.New("nibadapter: interact response is nil")
	}
	terminalEmitted := false
	for _, ev := range resp.Events {
		if err := emit(toEvent(ev)); err != nil {
			return err
		}
		if ev.Terminal {
			terminalEmitted = true
		}
	}
	if resp.Terminal != nil && !terminalEmitted {
		return emit(toEvent(*resp.Terminal))
	}
	return nil
}

// nibExecutorAdapter binds Executor to nib's worker executor SPI.
type nibExecutorAdapter struct {
	executor *Executor
}

var (
	_ executor.TaskExecutor        = (*nibExecutorAdapter)(nil)
	_ executor.InteractiveExecutor = (*nibExecutorAdapter)(nil)
)

func newNibExecutorAdapter(exec *Executor) *nibExecutorAdapter {
	return &nibExecutorAdapter{executor: exec}
}

func (a *nibExecutorAdapter) Execute(
	ctx context.Context,
	assigned executor.AssignedTask,
	rt executor.Runtime,
) (executor.Outcome, error) {
	if a == nil || a.executor == nil {
		return executor.Outcome{}, errors.New("nibadapter: executor is nil")
	}
	if err := validateAssignedFence(assigned); err != nil {
		return executor.Outcome{}, err
	}
	result, err := a.executor.executeTask(ctx, executionRequest{
		taskID:         assigned.TaskID,
		generation:     assigned.Generation,
		leaseID:        assigned.LeaseID,
		raw:            assigned.Spec.Payload,
		artifacts:      runtimeArtifacts(rt),
		sandboxes:      runtimeSandboxes(rt),
		extraSecrets:   runtimeSecretValues(rt),
		ownerNamespace: assigned.Spec.Owner.Namespace,
	})
	if result.outcome.Status == "" {
		return executor.Outcome{}, err
	}
	return executor.Outcome{
		Status:        nibmodel.TaskStatus(result.outcome.Status),
		OutcomeDigest: result.outcome.OutcomeDigest,
		ErrorMessage:  result.outcome.ErrorMessage,
		ArtifactRefs:  append([]nibmodel.ArtifactRef(nil), result.artifactRefs...),
		FinishedAt:    result.outcome.FinishedAt,
	}, err
}

func (a *nibExecutorAdapter) Interact(
	ctx context.Context,
	req executor.InteractRequest,
	emit func(executor.InteractEvent) error,
) error {
	if a == nil || a.executor == nil {
		return errors.New("nibadapter: executor is nil")
	}
	return a.executor.Interact(ctx, InteractionRequest{
		TaskID:        req.TaskID,
		LeaseID:       req.LeaseID,
		InteractionID: req.InteractionID,
		Channel:       req.Channel,
		Method:        req.Method,
		PayloadJSON:   append([]byte(nil), req.PayloadJSON...),
	}, func(ev InteractionEvent) error {
		return emit(executor.InteractEvent{
			InteractionID: ev.InteractionID,
			EventType:     ev.EventType,
			PayloadJSON:   append([]byte(nil), ev.PayloadJSON...),
			Terminal:      ev.Terminal,
			ErrorCode:     ev.ErrorCode,
			ErrorMessage:  ev.ErrorMessage,
		})
	})
}

func validateAssignedFence(assigned executor.AssignedTask) error {
	if strings.TrimSpace(assigned.TaskID) == "" {
		return errors.New("nibadapter: executor fence: task_id is required")
	}
	if assigned.Spec.TaskID != "" && assigned.Spec.TaskID != assigned.TaskID {
		return fmt.Errorf("nibadapter: executor fence: spec task_id %q does not match assigned task_id %q", assigned.Spec.TaskID, assigned.TaskID)
	}
	if assigned.Spec.Generation != 0 && assigned.Generation != 0 && assigned.Spec.Generation != assigned.Generation {
		return fmt.Errorf("nibadapter: executor fence: spec generation %d does not match assigned generation %d", assigned.Spec.Generation, assigned.Generation)
	}
	return nil
}

func runtimeSecretValues(rt executor.Runtime) []string {
	if executor.IsNilCapability(rt) {
		return nil
	}
	secretRuntime, ok := rt.(executor.SecretRuntime)
	if !ok || executor.IsNilCapability(secretRuntime) {
		return nil
	}
	access := secretRuntime.Secrets()
	if executor.IsNilCapability(access) {
		return nil
	}
	source, ok := access.(executor.SecretRedactionSource)
	if !ok || executor.IsNilCapability(source) {
		return nil
	}
	return append([]string(nil), source.RedactionValues()...)
}

func runtimeArtifacts(rt executor.Runtime) executor.ArtifactStore {
	if executor.IsNilCapability(rt) {
		return nil
	}
	artifacts := rt.Artifacts()
	if executor.IsNilCapability(artifacts) {
		return nil
	}
	return artifacts
}

func runtimeSandboxes(rt executor.Runtime) executor.SandboxManager {
	if executor.IsNilCapability(rt) {
		return nil
	}
	sandboxes := rt.Sandboxes()
	if executor.IsNilCapability(sandboxes) {
		return nil
	}
	return sandboxes
}
