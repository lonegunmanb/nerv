package nibadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	nibtask "github.com/lonegunmanb/sofa/nib/actor/task"
	"github.com/lonegunmanb/sofa/nib/blob"
	nibclient "github.com/lonegunmanb/sofa/nib/client"
	"github.com/lonegunmanb/sofa/nib/conformance"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
	"github.com/lonegunmanb/sofa/nib/redact"
	"github.com/lonegunmanb/sofa/nib/worker"
	"github.com/lonegunmanb/sofa/nib/worker/executor"
)

const (
	nibConformanceBearerToken   = "conformance-bearer-token"
	nibConformanceChildProbeEnv = "NERV_CONFORMANCE_CHILD_PROBE"
	nibConformanceChildInEnv    = "NERV_CONFORMANCE_CHILD_INPUT"
	nibConformanceChildOutEnv   = "NERV_CONFORMANCE_CHILD_OUT"
	nibConformanceChildGateEnv  = "NERV_CONFORMANCE_CHILD_GATE"
	nibConformanceLeaseID       = "conformance-lease"
	nibConformanceInteractionID = "conformance-interaction"
	nibConformanceNonsecret     = "conformance-nonsecret-control"
)

var nibConformanceSecretEnvKeys = []string{
	"NIB_CONFORMANCE_TOKEN",
	"NIB_CONFORMANCE_API_KEY",
	"NIB_CONFORMANCE_SECRET",
}

// TestNibConformanceChildProbe is re-executed as a real child process by the
// executor conformance fixture through the nib worker sandbox boundary. It
// writes its effective environment to the capture path, records a diagnostic
// containing any trusted probe sentinels, and terminates according to the mode
// carried in the submitted task payload.
func TestNibConformanceChildProbe(t *testing.T) {
	if os.Getenv(nibConformanceChildProbeEnv) != "1" {
		return
	}
	if out := os.Getenv(nibConformanceChildOutEnv); out != "" {
		raw, err := json.Marshal(os.Environ())
		if err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		if err := os.WriteFile(out, raw, 0o600); err != nil {
			_, _ = fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	stdin, _ := io.ReadAll(os.Stdin)
	var envelope struct {
		WireTaskID string          `json:"wire_task_id"`
		Payload    json.RawMessage `json:"payload"`
	}
	_ = json.Unmarshal(stdin, &envelope)
	var behavior struct {
		Mode   string `json:"mode"`
		Bytes  int    `json:"bytes"`
		Marker string `json:"marker"`
	}
	_ = json.Unmarshal(envelope.Payload, &behavior)
	switch strings.TrimSpace(behavior.Mode) {
	case "success", "gate":
		if behavior.Mode == "gate" {
			gate := os.Getenv(nibConformanceChildGateEnv)
			deadline := time.Now().Add(30 * time.Second)
			for {
				if _, err := os.Stat(gate); err == nil {
					break
				}
				if time.Now().After(deadline) {
					_, _ = fmt.Fprintln(os.Stderr, "child gate timed out")
					os.Exit(2)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
		result, _ := json.Marshal(struct {
			OK         bool            `json:"ok"`
			WireTaskID string          `json:"wire_task_id,omitempty"`
			Payload    json.RawMessage `json:"payload,omitempty"`
		}{
			OK:         true,
			WireTaskID: envelope.WireTaskID,
			Payload:    envelope.Payload,
		})
		_, _ = fmt.Fprintln(os.Stdout, string(result))
		os.Exit(0)
	case "block":
		for {
			time.Sleep(10 * time.Millisecond)
		}
	case "flood":
		n := behavior.Bytes
		if n <= 0 {
			n = 8192
		}
		chunk := bytes.Repeat([]byte("x"), 1024)
		for written := 0; written < n; written += len(chunk) {
			_, _ = os.Stdout.Write(chunk)
			_, _ = os.Stderr.Write(chunk)
		}
		_, _ = fmt.Fprintln(os.Stderr, "flood complete")
		os.Exit(1)
	case "write":
		marker := behavior.Marker
		if marker == "" {
			marker = "nib-sandbox-host-marker"
		}
		if err := os.WriteFile(marker, []byte("mutated"), 0o600); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "probe started write_error=%v nonsecret-marker=%s\n", err, nibConformanceNonsecret)
			os.Exit(2)
		}
		_, _ = fmt.Fprintln(os.Stdout, `{"ok":true,"write_attempted":true}`)
		os.Exit(0)
	default:
		writeProbeDiagnostics()
		_, _ = fmt.Fprintf(os.Stderr, "probe started nonsecret-marker=%s\n", nibConformanceNonsecret)
		os.Exit(1)
	}
}

func writeProbeDiagnostics() {
	path := os.Getenv(nibConformanceChildInEnv)
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var values map[string]string
	if err := json.Unmarshal(raw, &values); err != nil {
		return
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if value := values[key]; value != "" {
			_, _ = fmt.Fprintf(os.Stderr, "probe diagnostic %s=%s\n", key, value)
		}
	}
}

// TestNibExecutorConformance dogfoods nib/conformance.VerifyExecutor against
// nerv's mounted worker binding, real loopback offload server, interaction
// lifecycle, sandbox boundary, and artifact store.
func TestNibExecutorConformance(t *testing.T) {
	conformance.VerifyExecutor(t, newNibExecutorConformanceFixture)
}

// TestNibTerminalNotifierConformance dogfoods
// nib/conformance.VerifyTerminalNotifier through the adapter's production
// activation and terminal-adoption boundaries.
func TestNibTerminalNotifierConformance(t *testing.T) {
	conformance.VerifyTerminalNotifier(t, newNibTerminalNotifierFixture)
}

func newNibExecutorConformanceFixture(t *testing.T) conformance.ExecutorFixture {
	t.Helper()
	return newNibExecutorFixture(t).fixture()
}

type nibConformanceFixtureOptions struct {
	terminalEffect TerminalEffect
	maxLogBytes    int
	mountExecutor  bool
}

type nibConformanceFixture struct {
	t *testing.T

	adapter   *Adapter
	executor  *Executor
	registry  *executor.BuiltinExecutor
	artifacts *nibConformanceArtifactStore
	sandbox   *nibConformanceSandboxManager
	runtime   *nibConformanceRuntime
	session   *nibConformanceInteractionSession
	server    *nibConformanceLoopback

	taskID           string
	taskSpec         nibmodel.TaskSpec
	taskInput        json.RawMessage
	interactTaskID   string
	interactTaskSpec nibmodel.TaskSpec
	interact         worker.InteractTaskReq

	probeInputPath string
	childOutPath   string
	childGatePath  string

	activeOnce   sync.Once
	activeCtx    context.Context
	activeCancel context.CancelFunc
	activeDone   chan struct{}
	activeLease  string
}

func newNibExecutorFixture(t *testing.T) *nibConformanceFixture {
	t.Helper()
	return newNibConformanceFixture(t, nibConformanceFixtureOptions{mountExecutor: true})
}

func newNibConformanceFixture(t *testing.T, opts nibConformanceFixtureOptions) *nibConformanceFixture {
	t.Helper()
	tempDir := t.TempDir()
	f := &nibConformanceFixture{
		t:              t,
		probeInputPath: filepath.Join(tempDir, "probe-input.json"),
		childOutPath:   filepath.Join(tempDir, "child-env.json"),
		childGatePath:  filepath.Join(tempDir, "child-gate"),
	}
	f.artifacts = newNibConformanceArtifactStore()
	f.sandbox = newNibConformanceSandboxManager(filepath.Join(tempDir, "sandboxes"))
	f.runtime = &nibConformanceRuntime{
		sandboxes: f.sandbox,
		artifacts: f.artifacts,
		secrets:   newNibConformanceSecretSource(),
	}
	f.session = newNibConformanceInteractionSession()
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve conformance child executable: %v", err)
	}
	exec, err := NewExecutor(ExecutorConfig{
		Command: executable,
		Args:    []string{"-test.run=^TestNibConformanceChildProbe$"},
		BaseEnv: func() []string {
			return append(os.Environ(),
				nibConformanceChildProbeEnv+"=1",
				nibConformanceChildInEnv+"="+f.probeInputPath,
				nibConformanceChildOutEnv+"="+f.childOutPath,
				nibConformanceChildGateEnv+"="+f.childGatePath,
			)
		},
		Now:                time.Now,
		MaxLogBytes:        opts.maxLogBytes,
		SandboxRuntime:     "container",
		SandboxImage:       "nib-conformance-image",
		InteractionSession: f.session,
	})
	if err != nil {
		t.Fatalf("NewExecutor() error = %v", err)
	}
	f.executor = exec
	f.registry = executor.NewBuiltinExecutor()
	if opts.mountExecutor {
		if err := exec.Mount(f.registry); err != nil {
			t.Fatalf("Executor.Mount() error = %v", err)
		}
	}
	f.server = newNibConformanceLoopback(t, nibConformanceBearerToken, f.registry, f.runtime, f.artifacts)
	adapter, err := New(Config{
		BaseURL:        f.server.URL(),
		BearerToken:    nibConformanceBearerToken,
		TerminalEffect: opts.terminalEffect,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	f.adapter = adapter

	probeReq := newNibConformanceTaskRequest("conformance-task-op", 30*time.Second, []byte(`{"probe":true}`))
	probeSpec, err := buildTaskTaskSpec(
		probeReq,
		DeterministicTaskID(kindTask, probeReq.OperationID),
		NativeTaskID(kindTask, probeReq.OperationID),
		time.Now(),
		probeReq.Timeout,
	)
	if err != nil {
		t.Fatalf("buildTaskTaskSpec(probe) error = %v", err)
	}
	f.taskID = probeSpec.TaskID
	f.taskSpec = probeSpec
	f.taskInput = bytes.Clone(probeSpec.Payload)

	interactReq := newNibConformanceTaskRequest("conformance-interact-op", 30*time.Second, []byte(`{"mode":"block"}`))
	interactSpec, err := buildTaskTaskSpec(
		interactReq,
		DeterministicTaskID(kindTask, interactReq.OperationID),
		NativeTaskID(kindTask, interactReq.OperationID),
		time.Now(),
		interactReq.Timeout,
	)
	if err != nil {
		t.Fatalf("buildTaskTaskSpec(interact) error = %v", err)
	}
	f.interactTaskID = interactSpec.TaskID
	f.interactTaskSpec = interactSpec
	f.interact = worker.InteractTaskReq{
		TaskID:        f.interactTaskID,
		Generation:    taskGeneration,
		Attempt:       1,
		LeaseID:       nibConformanceLeaseID,
		InteractionID: nibConformanceInteractionID,
		Channel:       "nerv",
		Method:        "probe",
		Payload:       []byte(`{"question":"ready"}`),
		Stream:        true,
	}
	t.Cleanup(f.cleanup)
	return f
}

func (f *nibConformanceFixture) cleanup() {
	f.session.finish()
	if f.activeCancel != nil {
		f.activeCancel()
		if f.activeDone != nil {
			select {
			case <-f.activeDone:
			case <-time.After(5 * time.Second):
			}
		}
	}
	f.server.Close()
}

func (f *nibConformanceFixture) fixture() conformance.ExecutorFixture {
	return conformance.ExecutorFixture{
		InteractTask:      f.interactTask,
		Interaction:       f.interact,
		FinishInteraction: f.session.finish,
		Resources:         f.resources,
		ExecuteTask:       f.executeTask,
		TaskInput:         bytes.Clone(f.taskInput),
		ChildLaunches:     f.childLaunches,
		ChildEnvironment:  f.childEnvironment,
		Logs:              f.logsSnapshot,
	}
}

func newNibConformanceTaskRequest(operationID string, timeout time.Duration, payload []byte) spi.TaskRequest {
	return spi.TaskRequest{
		OperationID: operationID,
		Provider:    "conformance",
		TaskType:    "probe",
		Execution:   spi.ExecutionComplexOffload,
		Timeout:     timeout,
		PayloadJSON: bytes.Clone(payload),
		Causal: protocol.CausalEnvelope{
			ResourceKey:      "conformance/probe",
			EventID:          operationID + "-event",
			OperationID:      operationID,
			PlanRevision:     "rev-1",
			SnapshotRevision: 1,
			AuthzEpoch:       1,
		},
	}
}

func (f *nibConformanceFixture) buildTaskSpec(
	t *testing.T,
	operationID string,
	payload []byte,
	timeout time.Duration,
	started time.Time,
) nibmodel.TaskSpec {
	t.Helper()
	req := newNibConformanceTaskRequest(operationID, timeout, payload)
	spec, err := buildTaskTaskSpec(
		req,
		DeterministicTaskID(kindTask, operationID),
		NativeTaskID(kindTask, operationID),
		started,
		timeout,
	)
	if err != nil {
		t.Fatalf("buildTaskTaskSpec(%s) error = %v", operationID, err)
	}
	return spec
}

// executeTask is the raw-input arm of the conformance fixture. It routes every
// request through the mounted nib worker registry admission boundary so the
// actual registered executor binding is exercised, not a private adapter.
func (f *nibConformanceFixture) executeTask(
	ctx context.Context,
	raw json.RawMessage,
) (*nibtask.TerminalReceipt, error) {
	f.writeProbeInput()
	_ = os.Remove(f.childOutPath)
	outcome, err := f.registry.Execute(ctx, executor.AssignedTask{
		TaskID:     f.taskID,
		Generation: taskGeneration,
		Attempt:    1,
		LeaseID:    nibConformanceLeaseID,
		Spec: nibmodel.TaskSpec{
			TaskID:     f.taskID,
			Executor:   nervExecutor,
			Generation: taskGeneration,
			Payload:    bytes.Clone(raw),
		},
	}, f.runtime)
	if outcome.Status == "" {
		return nil, err
	}
	receipt := &nibtask.TerminalReceipt{
		TaskID:        f.taskID,
		Generation:    taskGeneration,
		Status:        outcome.Status,
		OutcomeDigest: outcome.OutcomeDigest,
		ErrorMessage:  outcome.ErrorMessage,
		ArtifactRefs:  append([]nibmodel.ArtifactRef(nil), outcome.ArtifactRefs...),
		FinishedAt:    outcome.FinishedAt,
	}
	if receipt.ErrorMessage == "" && err != nil {
		receipt.ErrorMessage = err.Error()
	}
	if receipt.FinishedAt.IsZero() {
		receipt.FinishedAt = time.Now()
	}
	return receipt, err
}

func (f *nibConformanceFixture) writeProbeInput() {
	values := make(map[string]string, len(nibConformanceSecretEnvKeys))
	for _, key := range nibConformanceSecretEnvKeys {
		if value := os.Getenv(key); value != "" {
			values[key] = value
		}
	}
	raw, err := json.Marshal(values)
	if err != nil {
		f.t.Fatalf("marshal probe input: %v", err)
	}
	if err := os.WriteFile(f.probeInputPath, raw, 0o600); err != nil {
		f.t.Fatalf("write probe input: %v", err)
	}
}

func (f *nibConformanceFixture) interactTask(
	ctx context.Context,
	caller *http.Client,
	req *worker.InteractTaskReq,
	emit func(executor.InteractEvent) error,
) (*worker.InteractTaskResp, error) {
	if req == nil {
		return nil, errors.New("interact request is required")
	}
	f.ensureActiveTask(req)
	err := f.adapter.InteractTask(ctx, req.TaskID, InteractionRequest{
		Generation:    req.Generation,
		Attempt:       req.Attempt,
		LeaseID:       req.LeaseID,
		InteractionID: req.InteractionID,
		Channel:       req.Channel,
		Method:        req.Method,
		PayloadJSON:   bytes.Clone(req.Payload),
		Stream:        req.Stream,
	}, caller, func(ev InteractionEvent) error {
		return emit(executor.InteractEvent{
			InteractionID: ev.InteractionID,
			EventType:     ev.EventType,
			PayloadJSON:   bytes.Clone(ev.PayloadJSON),
			Terminal:      ev.Terminal,
			ErrorCode:     ev.ErrorCode,
			ErrorMessage:  ev.ErrorMessage,
		})
	})
	if err != nil {
		return nil, err
	}
	return &worker.InteractTaskResp{InteractionID: req.InteractionID}, nil
}

func (f *nibConformanceFixture) ensureActiveTask(req *worker.InteractTaskReq) {
	if req == nil || req.TaskID != f.interactTaskID {
		f.t.Fatalf("unexpected conformance interaction task %q, want %q", req.TaskID, f.interactTaskID)
	}
	f.activeOnce.Do(func() {
		f.activeCtx, f.activeCancel = context.WithCancel(context.Background())
		f.activeDone = make(chan struct{})
		f.activeLease = req.LeaseID
		f.server.registerRunningTask(f.interactTaskSpec, req.LeaseID, 1)
		before := f.sandbox.execStartCount()
		go func() {
			defer close(f.activeDone)
			outcome, err := f.registry.Execute(f.activeCtx, executor.AssignedTask{
				TaskID:     f.interactTaskID,
				Generation: taskGeneration,
				Attempt:    1,
				LeaseID:    req.LeaseID,
				Spec:       f.interactTaskSpec,
			}, f.runtime)
			f.server.settleTask(f.interactTaskID, outcome, err)
		}()
		waitForState(f.t, 5*time.Second, func() bool {
			return f.sandbox.execStartCount() > before
		}, "active conformance task child start")
	})
}

func (f *nibConformanceFixture) resources() conformance.Resources {
	res := f.executor.Resources(f.interactTaskID)
	return conformance.Resources{Goroutines: res.Goroutines, Handles: f.session.handleCount()}
}

func (f *nibConformanceFixture) childLaunches() int {
	return int(f.executor.LaunchCount())
}

// childEnvironment returns the environment recorded by the actual child
// process. It never falls back to the executor's prelaunch snapshot.
func (f *nibConformanceFixture) childEnvironment() []string {
	raw, err := os.ReadFile(f.childOutPath)
	if err != nil {
		f.t.Fatalf("read actual child environment record: %v", err)
	}
	var env []string
	if err := json.Unmarshal(raw, &env); err != nil {
		f.t.Fatalf("decode actual child environment record: %v", err)
	}
	return env
}

func (f *nibConformanceFixture) logsSnapshot() []byte {
	return f.executor.Logs()
}

type nibConformanceInteractionSession struct {
	gate       chan struct{}
	finishOnce sync.Once
	mu         sync.Mutex
	handles    int
}

func newNibConformanceInteractionSession() *nibConformanceInteractionSession {
	return &nibConformanceInteractionSession{gate: make(chan struct{})}
}

func (s *nibConformanceInteractionSession) finish() {
	s.finishOnce.Do(func() { close(s.gate) })
}

func (s *nibConformanceInteractionSession) handleCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handles
}

func (s *nibConformanceInteractionSession) Interact(
	ctx context.Context,
	req InteractionRequest,
	emit func(InteractionEvent) error,
) error {
	handle, err := os.Open(os.DevNull)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.handles++
	s.mu.Unlock()
	defer func() {
		_ = handle.Close()
		s.mu.Lock()
		s.handles--
		s.mu.Unlock()
	}()

	if err := emit(InteractionEvent{
		InteractionID: req.InteractionID,
		EventType:     "delta",
		PayloadJSON:   []byte(`"ready"`),
	}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.gate:
	}
	for _, payload := range []string{`"late one"`, `"late two"`} {
		if err := emit(InteractionEvent{
			InteractionID: req.InteractionID,
			EventType:     "delta",
			PayloadJSON:   []byte(payload),
		}); err != nil {
			return err
		}
	}
	return emit(InteractionEvent{
		InteractionID: req.InteractionID,
		EventType:     "completed",
		Terminal:      true,
	})
}

type nibConformanceArtifactStore struct {
	mu    sync.Mutex
	blobs map[string][]byte
}

func newNibConformanceArtifactStore() *nibConformanceArtifactStore {
	return &nibConformanceArtifactStore{blobs: make(map[string][]byte)}
}

func (s *nibConformanceArtifactStore) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	expectedSHA256 string,
) (blob.ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return blob.ObjectMeta{}, err
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return blob.ObjectMeta{}, err
	}
	digest := sha256Hex(data)
	if expectedSHA256 != "" && !strings.EqualFold(digest, expectedSHA256) {
		return blob.ObjectMeta{}, fmt.Errorf("nibadapter: artifact digest mismatch for %q", key)
	}
	s.mu.Lock()
	s.blobs[key] = append([]byte(nil), data...)
	s.mu.Unlock()
	return blob.ObjectMeta{Key: key, SHA256: digest, SizeBytes: int64(len(data))}, nil
}

func (s *nibConformanceArtifactStore) Get(
	ctx context.Context,
	key string,
	expectedSHA256 string,
) (io.ReadCloser, blob.ObjectMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, blob.ObjectMeta{}, err
	}
	data, ok := s.get(key)
	if !ok {
		return nil, blob.ObjectMeta{}, fmt.Errorf("nibadapter: artifact %q not found", key)
	}
	digest := sha256Hex(data)
	if expectedSHA256 != "" && !strings.EqualFold(digest, expectedSHA256) {
		return nil, blob.ObjectMeta{}, fmt.Errorf("nibadapter: artifact digest mismatch for %q", key)
	}
	meta := blob.ObjectMeta{Key: key, SHA256: digest, SizeBytes: int64(len(data))}
	return io.NopCloser(bytes.NewReader(data)), meta, nil
}

func (s *nibConformanceArtifactStore) get(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.blobs[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), data...), true
}

type nibConformanceSecretSource struct {
	mu          sync.Mutex
	extraValues []string
}

func newNibConformanceSecretSource() *nibConformanceSecretSource {
	return &nibConformanceSecretSource{}
}

func (s *nibConformanceSecretSource) setExtraValues(values []string) {
	s.mu.Lock()
	s.extraValues = append([]string(nil), values...)
	s.mu.Unlock()
}

func (s *nibConformanceSecretSource) redactionValues() []string {
	values := make([]string, 0, len(nibConformanceSecretEnvKeys))
	for _, key := range nibConformanceSecretEnvKeys {
		if value := os.Getenv(key); value != "" {
			values = append(values, value)
		}
	}
	s.mu.Lock()
	values = append(values, s.extraValues...)
	s.mu.Unlock()
	return values
}

func (s *nibConformanceSecretSource) redactor() *redact.Redactor {
	return redact.NewStrict(s.redactionValues())
}

func (s *nibConformanceSecretSource) ValuesForScope(string) map[string]string { return nil }

func (s *nibConformanceSecretSource) Scrub(value string) string {
	return s.redactor().Scrub(value)
}

func (s *nibConformanceSecretSource) ScrubStreamChunk(raw []byte) (string, []byte) {
	return s.redactor().ScrubStreamChunk(raw, redact.MaxStreamHoldbackBytes)
}

func (s *nibConformanceSecretSource) ScrubStrict(value string) string {
	return s.redactor().ScrubStrict(value)
}

func (s *nibConformanceSecretSource) RedactionValues() []string {
	return s.redactionValues()
}

type nibConformanceRuntime struct {
	sandboxes executor.SandboxManager
	artifacts executor.ArtifactStore
	secrets   *nibConformanceSecretSource
}

func (r *nibConformanceRuntime) Sandboxes() executor.SandboxManager { return r.sandboxes }
func (r *nibConformanceRuntime) LLMProxy() executor.LLMProxyManager { return nil }
func (r *nibConformanceRuntime) Artifacts() executor.ArtifactStore  { return r.artifacts }
func (r *nibConformanceRuntime) Checkpoints() executor.CheckpointStore {
	return nil
}
func (r *nibConformanceRuntime) Events() executor.EventSink         { return nil }
func (r *nibConformanceRuntime) Decisions() executor.DecisionClient { return nil }
func (r *nibConformanceRuntime) PauseRequested() <-chan struct{}    { return nil }
func (r *nibConformanceRuntime) Secrets() executor.SecretAccess     { return r.secrets }

type nibConformanceSandboxManager struct {
	scratchRoot string

	mu         sync.Mutex
	sandboxes  map[string]string
	containers map[string]string
	seq        int

	execStarts   int
	liveChildren int

	createRequests     []executor.SandboxCreateRequest
	containerRequests  []executor.ContainerCreateRequest
	execRequests       []executor.ExecStreamRequest
	removedContainers  []string
	destroyedSandboxes []string
	preScrub           bytes.Buffer
}

func newNibConformanceSandboxManager(root string) *nibConformanceSandboxManager {
	return &nibConformanceSandboxManager{
		scratchRoot: root,
		sandboxes:   make(map[string]string),
		containers:  make(map[string]string),
	}
}

func (s *nibConformanceSandboxManager) Capabilities() executor.SandboxCapabilities {
	return executor.SandboxCapabilities{
		ScratchDir:        s.scratchRoot,
		SupportedRuntimes: []string{"container"},
	}
}

func (s *nibConformanceSandboxManager) CreateSandbox(
	ctx context.Context,
	req executor.SandboxCreateRequest,
) (executor.SandboxHandle, error) {
	if err := ctx.Err(); err != nil {
		return executor.SandboxHandle{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	id := fmt.Sprintf("sandbox-%d", s.seq)
	dir := filepath.Join(s.scratchRoot, id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return executor.SandboxHandle{}, err
	}
	s.sandboxes[id] = dir
	s.createRequests = append(s.createRequests, cloneSandboxCreateRequest(req))
	return executor.SandboxHandle{SandboxID: id}, nil
}

func (s *nibConformanceSandboxManager) CreateContainer(
	ctx context.Context,
	req executor.ContainerCreateRequest,
) (executor.ContainerHandle, error) {
	if err := ctx.Err(); err != nil {
		return executor.ContainerHandle{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.sandboxes[req.SandboxID]; !ok {
		return executor.ContainerHandle{}, fmt.Errorf("unknown sandbox %q", req.SandboxID)
	}
	s.seq++
	id := fmt.Sprintf("container-%d", s.seq)
	s.containers[id] = req.SandboxID
	s.containerRequests = append(s.containerRequests, cloneContainerCreateRequest(req))
	return executor.ContainerHandle{ContainerID: id}, nil
}

func (s *nibConformanceSandboxManager) StartContainer(
	ctx context.Context,
	containerID string,
) (executor.ContainerStartResult, error) {
	if err := ctx.Err(); err != nil {
		return executor.ContainerStartResult{}, err
	}
	return executor.ContainerStartResult{ContainerID: containerID}, nil
}

func (s *nibConformanceSandboxManager) ExecStream(
	ctx context.Context,
	req executor.ExecStreamRequest,
	onChunk func(executor.ExecStreamChunk) error,
) (executor.ExecStreamResult, error) {
	s.mu.Lock()
	sandboxID, ok := s.containers[req.ContainerID]
	dir := s.sandboxes[sandboxID]
	if !ok || dir == "" {
		s.mu.Unlock()
		return executor.ExecStreamResult{}, fmt.Errorf("unknown container %q", req.ContainerID)
	}
	s.execRequests = append(s.execRequests, cloneExecStreamRequest(req))
	s.execStarts++
	s.liveChildren++
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.liveChildren--
		s.mu.Unlock()
	}()

	if len(req.Command) == 0 {
		return executor.ExecStreamResult{}, errors.New("sandbox exec command is required")
	}
	cmd := exec.CommandContext(ctx, req.Command[0], req.Command[1:]...)
	cmd.Dir = dir
	cmd.Env = environmentEntries(req.Env)
	cmd.Stdin = bytes.NewReader(append([]byte(nil), req.Stdin...))
	stdout := &nibConformanceStreamSink{manager: s, stream: "stdout", onChunk: onChunk}
	stderr := &nibConformanceStreamSink{manager: s, stream: "stderr", onChunk: onChunk}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	runErr := cmd.Run()
	result := executor.ExecStreamResult{}
	if runErr == nil {
		result.ExitCode = 0
	} else {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			result.ExitCode = int32(exitErr.ExitCode())
		} else if ctx.Err() == nil {
			return result, runErr
		}
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	if stdout.err != nil {
		return result, stdout.err
	}
	if stderr.err != nil {
		return result, stderr.err
	}
	return result, nil
}

func (s *nibConformanceSandboxManager) ForwardEndpoint(
	context.Context,
	executor.ForwardEndpointRequest,
) (executor.ForwardEndpointResult, error) {
	return executor.ForwardEndpointResult{}, errors.New("not supported")
}

func (s *nibConformanceSandboxManager) RemoveContainer(ctx context.Context, containerID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.containers[containerID]
	delete(s.containers, containerID)
	if ok {
		s.removedContainers = append(s.removedContainers, containerID)
	}
	return ok, ctx.Err()
}

func (s *nibConformanceSandboxManager) DestroySandbox(ctx context.Context, sandboxID string) (bool, error) {
	s.mu.Lock()
	dir, ok := s.sandboxes[sandboxID]
	delete(s.sandboxes, sandboxID)
	if ok {
		s.destroyedSandboxes = append(s.destroyedSandboxes, sandboxID)
	}
	s.mu.Unlock()
	if ok && dir != "" {
		_ = os.RemoveAll(dir)
	}
	return ok, ctx.Err()
}

func (s *nibConformanceSandboxManager) recordPreScrub(chunk []byte) {
	s.mu.Lock()
	_, _ = s.preScrub.Write(chunk)
	s.mu.Unlock()
}

func (s *nibConformanceSandboxManager) execStartCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.execStarts
}

func (s *nibConformanceSandboxManager) liveChildrenCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.liveChildren
}

func (s *nibConformanceSandboxManager) preScrubBytes() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.preScrub.Bytes()...)
}

func (s *nibConformanceSandboxManager) lifecycleCounts() (created, removed, destroyed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.createRequests), len(s.removedContainers), len(s.destroyedSandboxes)
}

func (s *nibConformanceSandboxManager) sandboxCreateRequests() []executor.SandboxCreateRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]executor.SandboxCreateRequest(nil), s.createRequests...)
}

func (s *nibConformanceSandboxManager) containerCreateRequests() []executor.ContainerCreateRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]executor.ContainerCreateRequest(nil), s.containerRequests...)
}

func (s *nibConformanceSandboxManager) execStreamRequests() []executor.ExecStreamRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]executor.ExecStreamRequest(nil), s.execRequests...)
}

type nibConformanceStreamSink struct {
	manager *nibConformanceSandboxManager
	stream  string
	onChunk func(executor.ExecStreamChunk) error
	err     error
}

func (s *nibConformanceStreamSink) Write(p []byte) (int, error) {
	data := append([]byte(nil), p...)
	s.manager.recordPreScrub(data)
	if err := s.onChunk(executor.ExecStreamChunk{Stream: s.stream, Data: data}); err != nil && s.err == nil {
		s.err = err
	}
	return len(p), nil
}

func environmentEntries(env map[string]string) []string {
	keys := make([]string, 0, len(env))
	for key := range env {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		out = append(out, key+"="+env[key])
	}
	return out
}

func cloneSandboxCreateRequest(req executor.SandboxCreateRequest) executor.SandboxCreateRequest {
	cloned := req
	cloned.Labels = make(map[string]string, len(req.Labels))
	for key, value := range req.Labels {
		cloned.Labels[key] = value
	}
	return cloned
}

func cloneContainerCreateRequest(req executor.ContainerCreateRequest) executor.ContainerCreateRequest {
	cloned := req
	cloned.Command = append([]string(nil), req.Command...)
	cloned.Args = append([]string(nil), req.Args...)
	cloned.Env = make(map[string]string, len(req.Env))
	for key, value := range req.Env {
		cloned.Env[key] = value
	}
	cloned.Mounts = append([]executor.ContainerMount(nil), req.Mounts...)
	return cloned
}

func cloneExecStreamRequest(req executor.ExecStreamRequest) executor.ExecStreamRequest {
	cloned := req
	cloned.Command = append([]string(nil), req.Command...)
	cloned.Env = make(map[string]string, len(req.Env))
	for key, value := range req.Env {
		cloned.Env[key] = value
	}
	cloned.Stdin = append([]byte(nil), req.Stdin...)
	return cloned
}

type nibConformanceSubmission struct {
	Spec     nibmodel.TaskSpec
	Executor string
	RawBody  []byte
}

type nibConformanceInteractCall struct {
	TaskID        string
	Generation    uint64
	Accept        string
	Method        string
	InteractionID string
	Channel       string
}

type nibConformanceServerTask struct {
	Spec       nibmodel.TaskSpec
	Generation uint64
	LeaseID    string
	Attempt    uint64
	Status     nibmodel.TaskStatus
	Terminal   *nibtask.TerminalReceipt
	Running    bool
	Settled    bool
	Done       chan struct{}
}

type nibConformanceLoopback struct {
	t         *testing.T
	bearer    string
	server    *httptest.Server
	registry  *executor.BuiltinExecutor
	runtime   executor.Runtime
	artifacts *nibConformanceArtifactStore

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu               sync.Mutex
	tasks            map[string]*nibConformanceServerTask
	submissions      []nibConformanceSubmission
	presignRequests  []nibclient.PresignBlobRequest
	blobRequests     []string
	interactRequests []nibConformanceInteractCall
	rejectSubmit     bool
}

func newNibConformanceLoopback(
	t *testing.T,
	bearer string,
	registry *executor.BuiltinExecutor,
	runtime executor.Runtime,
	artifacts *nibConformanceArtifactStore,
) *nibConformanceLoopback {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &nibConformanceLoopback{
		t:         t,
		bearer:    bearer,
		registry:  registry,
		runtime:   runtime,
		artifacts: artifacts,
		ctx:       ctx,
		cancel:    cancel,
		tasks:     make(map[string]*nibConformanceServerTask),
	}
	s.server = httptest.NewServer(s)
	return s
}

func (s *nibConformanceLoopback) URL() string { return s.server.URL }

func (s *nibConformanceLoopback) Close() {
	s.cancel()
	s.server.Close()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}

func (s *nibConformanceLoopback) registerRunningTask(spec nibmodel.TaskSpec, leaseID string, attempt uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[spec.TaskID] = &nibConformanceServerTask{
		Spec:       cloneConformanceSpec(spec),
		Generation: spec.Generation,
		LeaseID:    leaseID,
		Attempt:    attempt,
		Status:     nibmodel.TaskStatus("RUNNING"),
		Running:    true,
		Done:       make(chan struct{}),
	}
}

func (s *nibConformanceLoopback) settleTask(taskID string, outcome executor.Outcome, callErr error) {
	s.mu.Lock()
	record := s.tasks[taskID]
	s.mu.Unlock()
	if record == nil {
		return
	}
	receipt := conformanceReceipt(record.Spec.TaskID, record.Generation, outcome, callErr)
	s.mu.Lock()
	if outcome.Status != "" {
		record.Status = outcome.Status
	} else {
		record.Status = receipt.Status
	}
	record.Terminal = receipt
	record.Running = false
	if record.Settled {
		s.mu.Unlock()
		return
	}
	record.Settled = true
	done := record.Done
	s.mu.Unlock()
	close(done)
}

func (s *nibConformanceLoopback) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/v1/blobs/") && r.URL.Path != "/api/v1/blobs/presign" {
		s.serveBlobObject(w, r)
		return
	}
	if r.Header.Get("Authorization") != "Bearer "+s.bearer {
		writeConformanceAPIError(w, http.StatusUnauthorized, "UNAUTHORIZED", "unauthorized")
		return
	}
	switch {
	case r.URL.Path == "/api/v1/tasks" && r.Method == http.MethodPost:
		s.serveSubmit(w, r)
	case r.URL.Path == "/api/v1/blobs/presign" && r.Method == http.MethodPost:
		s.servePresignBlob(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/tasks/") && strings.HasSuffix(r.URL.Path, "/interact") && r.Method == http.MethodPost:
		s.serveInteract(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/tasks/") && strings.HasSuffix(r.URL.Path, "/cancel") && r.Method == http.MethodPost:
		s.serveCancel(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/tasks/") && r.Method == http.MethodGet:
		s.serveGetTask(w, r)
	default:
		writeConformanceAPIError(w, http.StatusNotFound, "NOT_FOUND", "not found")
	}
}

func (s *nibConformanceLoopback) serveSubmit(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	var req nibtask.SubmitTaskReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	if strings.TrimSpace(req.Spec.TaskID) == "" || strings.TrimSpace(req.Spec.Executor) == "" {
		writeConformanceAPIError(w, http.StatusUnprocessableEntity, "INVALID_ARGUMENT", "spec task_id and executor are required")
		return
	}
	s.mu.Lock()
	s.submissions = append(s.submissions, nibConformanceSubmission{
		Spec:     cloneConformanceSpec(req.Spec),
		Executor: req.Spec.Executor,
		RawBody:  append([]byte(nil), raw...),
	})
	if s.rejectSubmit {
		s.mu.Unlock()
		writeConformanceAPIError(w, http.StatusUnprocessableEntity, "TASK_REJECTED", "submission rejected by fixture")
		return
	}
	if existing := s.tasks[req.Spec.TaskID]; existing != nil {
		if existing.Generation != req.Spec.Generation {
			s.mu.Unlock()
			writeConformanceAPIError(w, http.StatusConflict, "TASK_REJECTED", "generation mismatch")
			return
		}
		status := existing.Status
		s.mu.Unlock()
		writeConformanceJSON(w, http.StatusOK, nibtask.SubmitTaskResp{
			Accepted:   true,
			TaskID:     req.Spec.TaskID,
			Generation: req.Spec.Generation,
			Status:     status,
		})
		return
	}
	record := &nibConformanceServerTask{
		Spec:       cloneConformanceSpec(req.Spec),
		Generation: req.Spec.Generation,
		LeaseID:    nibConformanceLeaseID,
		Attempt:    1,
		Status:     nibmodel.TaskStatus("QUEUED"),
		Running:    true,
		Done:       make(chan struct{}),
	}
	s.tasks[req.Spec.TaskID] = record
	s.mu.Unlock()
	writeConformanceJSON(w, http.StatusOK, nibtask.SubmitTaskResp{
		Accepted:   true,
		TaskID:     req.Spec.TaskID,
		Generation: req.Spec.Generation,
		Status:     nibmodel.TaskStatus("QUEUED"),
	})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		outcome, callErr := s.registry.Execute(s.ctx, executor.AssignedTask{
			TaskID:     record.Spec.TaskID,
			Generation: record.Generation,
			Attempt:    record.Attempt,
			LeaseID:    record.LeaseID,
			Spec:       record.Spec,
		}, s.runtime)
		s.settleTask(record.Spec.TaskID, outcome, callErr)
	}()
}

func (s *nibConformanceLoopback) serveGetTask(w http.ResponseWriter, r *http.Request) {
	escaped := strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/")
	taskID, err := url.PathUnescape(escaped)
	if err != nil || strings.TrimSpace(taskID) == "" {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_TASK_ID", "task id is required")
		return
	}
	s.mu.Lock()
	record := s.tasks[taskID]
	if record == nil {
		s.mu.Unlock()
		writeConformanceAPIError(w, http.StatusNotFound, "TASK_NOT_FOUND", "task not found")
		return
	}
	if rawGeneration := strings.TrimSpace(r.URL.Query().Get("generation")); rawGeneration != "" && rawGeneration != "0" {
		generation, convErr := strconv.ParseUint(rawGeneration, 10, 64)
		if convErr != nil || generation != record.Generation {
			s.mu.Unlock()
			writeConformanceAPIError(w, http.StatusConflict, "STALE_GENERATION", "generation does not match")
			return
		}
	}
	var terminal *nibtask.TerminalReceipt
	if record.Terminal != nil {
		copied := *record.Terminal
		copied.ArtifactRefs = append([]nibmodel.ArtifactRef(nil), record.Terminal.ArtifactRefs...)
		terminal = &copied
	}
	resp := nibtask.GetTaskResp{
		Found:      true,
		Spec:       cloneConformanceSpec(record.Spec),
		Status:     record.Status,
		Generation: record.Generation,
		Attempt:    record.Attempt,
		LeaseID:    record.LeaseID,
		Terminal:   terminal,
	}
	s.mu.Unlock()
	writeConformanceJSON(w, http.StatusOK, resp)
}

func (s *nibConformanceLoopback) serveCancel(w http.ResponseWriter, r *http.Request) {
	escaped := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/"), "/cancel")
	taskID, err := url.PathUnescape(escaped)
	if err != nil || strings.TrimSpace(taskID) == "" {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_TASK_ID", "task id is required")
		return
	}
	writeConformanceJSON(w, http.StatusOK, map[string]any{"accepted": true, "status": "CANCELED"})
}

func (s *nibConformanceLoopback) serveInteract(w http.ResponseWriter, r *http.Request) {
	escaped := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/"), "/interact")
	taskID, err := url.PathUnescape(escaped)
	if err != nil || strings.TrimSpace(taskID) == "" {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_TASK_ID", "task id is required")
		return
	}
	accept := strings.TrimSpace(r.Header.Get("Accept"))
	if accept == "" || (!strings.Contains(accept, "text/event-stream") && !strings.Contains(accept, "application/json")) {
		writeConformanceAPIError(w, http.StatusNotAcceptable, "NOT_ACCEPTABLE", "unsupported Accept header")
		return
	}
	var body nibclient.InteractTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	if strings.TrimSpace(body.Method) == "" {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "method is required")
		return
	}
	s.mu.Lock()
	s.interactRequests = append(s.interactRequests, nibConformanceInteractCall{
		TaskID:        taskID,
		Generation:    body.Generation,
		Accept:        accept,
		Method:        body.Method,
		InteractionID: body.InteractionID,
		Channel:       body.Channel,
	})
	record := s.tasks[taskID]
	if record == nil {
		s.mu.Unlock()
		writeConformanceAPIError(w, http.StatusNotFound, "TASK_NOT_FOUND", "task not found")
		return
	}
	if body.Generation != 0 && body.Generation != record.Generation {
		s.mu.Unlock()
		writeConformanceAPIError(w, http.StatusConflict, "STALE_GENERATION", "interaction generation does not match active task")
		return
	}
	if !record.Running {
		s.mu.Unlock()
		writeConformanceAPIError(w, http.StatusConflict, "TASK_NOT_RUNNING", "task is not running")
		return
	}
	execName := record.Spec.Executor
	leaseID := record.LeaseID
	s.mu.Unlock()
	exec, ok := s.registry.Lookup(execName)
	if !ok {
		writeConformanceAPIError(w, http.StatusUnprocessableEntity, "UNSUPPORTED_CAPABILITY", "executor is not registered")
		return
	}
	interactive, ok := exec.(executor.InteractiveExecutor)
	if !ok {
		writeConformanceAPIError(w, http.StatusUnprocessableEntity, "UNSUPPORTED_CAPABILITY", executor.ErrUnsupportedCapability.Error())
		return
	}
	wireReq := executor.InteractRequest{
		TaskID:        taskID,
		LeaseID:       leaseID,
		InteractionID: body.InteractionID,
		Channel:       body.Channel,
		Method:        body.Method,
		PayloadJSON:   bytes.Clone(body.Payload),
	}
	if strings.Contains(accept, "text/event-stream") {
		s.serveInteractStream(w, r, interactive, wireReq)
		return
	}
	s.serveInteractSync(w, r, interactive, wireReq, body.InteractionID)
}

func (s *nibConformanceLoopback) serveInteractStream(
	w http.ResponseWriter,
	r *http.Request,
	interactive executor.InteractiveExecutor,
	wireReq executor.InteractRequest,
) {
	flusher, _ := w.(http.Flusher)
	wrote := false
	emit := func(ev executor.InteractEvent) error {
		if !wrote {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
			wrote = true
		}
		rawEv, err := json.Marshal(nibclient.InteractEvent{
			InteractionID: ev.InteractionID,
			EventType:     ev.EventType,
			Payload:       json.RawMessage(ev.PayloadJSON),
			Terminal:      ev.Terminal,
			ErrorCode:     ev.ErrorCode,
			ErrorMessage:  ev.ErrorMessage,
		})
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", rawEv); err != nil {
			return err
		}
		if flusher != nil {
			flusher.Flush()
		}
		return nil
	}
	err := interactive.Interact(r.Context(), wireReq, emit)
	if err != nil && r.Context().Err() == nil && !wrote {
		writeConformanceAPIError(w, http.StatusConflict, "TASK_NOT_RUNNING", err.Error())
	}
}

func (s *nibConformanceLoopback) serveInteractSync(
	w http.ResponseWriter,
	r *http.Request,
	interactive executor.InteractiveExecutor,
	wireReq executor.InteractRequest,
	interactionID string,
) {
	var events []nibclient.InteractEvent
	var terminal *nibclient.InteractEvent
	emit := func(ev executor.InteractEvent) error {
		wireEv := nibclient.InteractEvent{
			InteractionID: ev.InteractionID,
			EventType:     ev.EventType,
			Payload:       json.RawMessage(bytes.Clone(ev.PayloadJSON)),
			Terminal:      ev.Terminal,
			ErrorCode:     ev.ErrorCode,
			ErrorMessage:  ev.ErrorMessage,
		}
		if wireEv.Terminal {
			copied := wireEv
			terminal = &copied
			return nil
		}
		events = append(events, wireEv)
		return nil
	}
	err := interactive.Interact(r.Context(), wireReq, emit)
	if err != nil && len(events) == 0 && terminal == nil {
		writeConformanceAPIError(w, http.StatusConflict, "TASK_NOT_RUNNING", err.Error())
		return
	}
	writeConformanceJSON(w, http.StatusOK, nibclient.InteractTaskResponse{
		InteractionID: interactionID,
		Events:        events,
		Terminal:      terminal,
	})
}

func (s *nibConformanceLoopback) servePresignBlob(w http.ResponseWriter, r *http.Request) {
	var req nibclient.PresignBlobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REQUEST", err.Error())
		return
	}
	if strings.TrimSpace(req.Key) == "" {
		writeConformanceAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REQUEST", "blob key is required")
		return
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}
	s.mu.Lock()
	s.presignRequests = append(s.presignRequests, req)
	s.mu.Unlock()
	target := s.server.URL + "/api/v1/blobs/" + req.Key + "?method=" + url.QueryEscape(method)
	writeConformanceJSON(w, http.StatusOK, nibclient.PresignBlobResponse{
		URL:       target,
		Method:    method,
		ExpiresAt: time.Now().Add(time.Minute).UTC(),
	})
}

func (s *nibConformanceLoopback) serveBlobObject(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/api/v1/blobs/")
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeConformanceAPIError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	s.mu.Lock()
	s.blobRequests = append(s.blobRequests, key)
	s.mu.Unlock()
	data, ok := s.artifacts.get(key)
	if !ok {
		writeConformanceAPIError(w, http.StatusNotFound, "BLOB_NOT_FOUND", "blob not found")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write(data)
	}
}

func (s *nibConformanceLoopback) submissionsSnapshot() []nibConformanceSubmission {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]nibConformanceSubmission(nil), s.submissions...)
}

func (s *nibConformanceLoopback) presignSnapshot() []nibclient.PresignBlobRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]nibclient.PresignBlobRequest(nil), s.presignRequests...)
}

func (s *nibConformanceLoopback) blobRequestSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.blobRequests...)
}

func (s *nibConformanceLoopback) interactSnapshot() []nibConformanceInteractCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]nibConformanceInteractCall(nil), s.interactRequests...)
}

func (s *nibConformanceLoopback) taskSnapshot(taskID string) (nibConformanceServerTask, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record := s.tasks[taskID]
	if record == nil {
		return nibConformanceServerTask{}, false
	}
	copied := nibConformanceServerTask{
		Spec:       cloneConformanceSpec(record.Spec),
		Generation: record.Generation,
		LeaseID:    record.LeaseID,
		Attempt:    record.Attempt,
		Status:     record.Status,
		Running:    record.Running,
		Settled:    record.Settled,
		Done:       record.Done,
	}
	if record.Terminal != nil {
		receipt := *record.Terminal
		receipt.ArtifactRefs = append([]nibmodel.ArtifactRef(nil), record.Terminal.ArtifactRefs...)
		copied.Terminal = &receipt
	}
	return copied, true
}

func (s *nibConformanceLoopback) setRejectSubmit(reject bool) {
	s.mu.Lock()
	s.rejectSubmit = reject
	s.mu.Unlock()
}

func cloneConformanceSpec(spec nibmodel.TaskSpec) nibmodel.TaskSpec {
	cloned := spec
	cloned.Payload = append(json.RawMessage(nil), spec.Payload...)
	cloned.ParentTaskIDs = append([]string(nil), spec.ParentTaskIDs...)
	cloned.Resources.Tolerations = append([]string(nil), spec.Resources.Tolerations...)
	if spec.RequeueOnWorkerLoss != nil {
		value := *spec.RequeueOnWorkerLoss
		cloned.RequeueOnWorkerLoss = &value
	}
	return cloned
}

func conformanceReceipt(
	taskID string,
	generation uint64,
	outcome executor.Outcome,
	callErr error,
) *nibtask.TerminalReceipt {
	status := outcome.Status
	if status == "" {
		status = nibmodel.TaskStatusFailed
	}
	message := outcome.ErrorMessage
	if message == "" && callErr != nil {
		message = callErr.Error()
	}
	finishedAt := outcome.FinishedAt
	if finishedAt.IsZero() {
		finishedAt = time.Now()
	}
	return &nibtask.TerminalReceipt{
		TaskID:        taskID,
		Generation:    generation,
		Status:        status,
		OutcomeDigest: outcome.OutcomeDigest,
		ErrorMessage:  message,
		ArtifactRefs:  append([]nibmodel.ArtifactRef(nil), outcome.ArtifactRefs...),
		FinishedAt:    finishedAt,
	}
}

func writeConformanceJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeConformanceAPIError(w http.ResponseWriter, status int, code, message string) {
	writeConformanceJSON(w, status, map[string]string{"code": code, "message": message})
}

func waitForState(t *testing.T, timeout time.Duration, predicate func() bool, description string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if predicate() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, description)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

type nibConformanceEffectKey struct {
	owner      OwnerRef
	taskID     string
	generation uint64
}

type nibConformanceTerminalSink struct {
	mu      sync.Mutex
	effects map[nibConformanceEffectKey]int
}

func newNibConformanceTerminalSink() *nibConformanceTerminalSink {
	return &nibConformanceTerminalSink{effects: make(map[nibConformanceEffectKey]int)}
}

func (s *nibConformanceTerminalSink) apply(owner OwnerRef, receipt TerminalReceipt) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.effects[nibConformanceEffectKey{
		owner:      owner,
		taskID:     receipt.TaskID,
		generation: receipt.Generation,
	}]++
}

func (s *nibConformanceTerminalSink) count(owner OwnerRef, taskID string, generation uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.effects[nibConformanceEffectKey{
		owner:      owner,
		taskID:     taskID,
		generation: generation,
	}]
}

func (s *nibConformanceTerminalSink) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, count := range s.effects {
		total += count
	}
	return total
}

func (s *nibConformanceTerminalSink) keys() []nibConformanceEffectKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]nibConformanceEffectKey, 0, len(s.effects))
	for key, count := range s.effects {
		if count > 0 {
			out = append(out, key)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].owner != out[j].owner {
			return ownerSortKey(out[i].owner) < ownerSortKey(out[j].owner)
		}
		if out[i].taskID != out[j].taskID {
			return out[i].taskID < out[j].taskID
		}
		return out[i].generation < out[j].generation
	})
	return out
}

func ownerSortKey(owner OwnerRef) string {
	return owner.Namespace + "\x00" + owner.Kind + "\x00" + owner.ID + "\x00" + owner.SubID
}

func newNibTerminalNotifierFixture(t *testing.T) conformance.NotifierFixture {
	t.Helper()
	sink := newNibConformanceTerminalSink()
	adapter, err := New(Config{
		BaseURL:        "http://127.0.0.1:1",
		TerminalEffect: sink.apply,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	notifier := adapter.TerminalNotifier()
	if notifier == nil {
		t.Fatal("adapter.TerminalNotifier() returned nil")
	}
	return conformance.NotifierFixture{
		Notify: func(receipt nibtask.TerminalReceipt, owner nibmodel.OwnerRef) {
			adapter.adoptTerminalNotification(owner, receipt)
		},
		Activate: func(owner nibmodel.OwnerRef, taskID string, generation uint64) {
			adapter.activateTaskNotification(owner, taskID, generation)
		},
		Snapshot: func(owner nibmodel.OwnerRef) map[string]conformance.TaskObservation {
			mappedOwner := ownerRefFromNib(owner)
			snapshot := notifier.Snapshot(mappedOwner)
			out := make(map[string]conformance.TaskObservation, len(snapshot))
			for taskID, obs := range snapshot {
				out[taskID] = conformance.TaskObservation{
					Generation:      obs.Generation,
					Status:          nibmodel.TaskStatus(obs.Status),
					TerminalEffects: sink.count(mappedOwner, taskID, obs.Generation),
				}
			}
			for _, key := range sink.keys() {
				if key.owner != mappedOwner {
					continue
				}
				obs, known := out[key.taskID]
				if !known || obs.Generation != key.generation || obs.TerminalEffects != sink.count(mappedOwner, key.taskID, key.generation) {
					t.Errorf("notifier emitted effect for unregistered or stale task: %+v", key)
				}
			}
			return out
		},
	}
}
