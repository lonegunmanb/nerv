package cli_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/cli"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
	"github.com/lonegunmanb/nerv/internal/store/migrate"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/zclconf/go-cty/cty"
)

func TestStep7CLI_Adversarial(t *testing.T) {
	t.Run("probe1_laya_go_plugin_crash_recovery", func(t *testing.T) {
		t.Parallel()
		step7Probe1LayaPlugin(t)
	})
	t.Run("probe2_nib_fault_injection_and_ingress", func(t *testing.T) {
		step7Probe2NibFaultsAndIngress(t)
	})
	t.Run("probe3_eval_cache_and_fail_closed", func(t *testing.T) {
		t.Parallel()
		step7Probe3EvalCacheAndFailClosed(t)
	})
	t.Run("probe4_db_migrate_bootstrap", func(t *testing.T) {
		t.Parallel()
		step7Probe4DBMigrateBootstrap(t)
	})
	t.Run("probe5_single_binary", func(t *testing.T) {
		root := step7RepoRoot(t)
		entries, err := os.ReadDir(filepath.Join(root, "cmd"))
		if err != nil {
			t.Fatalf("read cmd directory: %v", err)
		}
		if len(entries) != 1 || !entries[0].IsDir() || entries[0].Name() != "nerv" {
			t.Fatalf("cmd entries = %v, want only cmd/nerv", entries)
		}
	})
}

func step7RepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	return root
}

func step7AddUnit(t *testing.T, opts cli.Options, state, id, dir, source string) {
	t.Helper()
	path := filepath.Join(configDir(t, source), "unit.nerv.hcl")
	res := runCLI(t.Context(), opts,
		"watch", "add", path,
		"--id="+id,
		"--dir="+dir,
		"--state-dir="+state,
		"--nib=true",
		"--json",
	)
	res.requireCode(t, cli.ExitOK)
}

type step7NibOwner struct {
	Namespace string `json:"namespace"`
	Kind      string `json:"kind"`
	ID        string `json:"id"`
	SubID     string `json:"sub_id,omitempty"`
}

type step7NibTaskSpec struct {
	TaskID              string            `json:"task_id"`
	Owner               step7NibOwner     `json:"owner"`
	Executor            string            `json:"executor"`
	Generation          uint64            `json:"generation"`
	Priority            int32             `json:"priority,omitempty"`
	Resources           json.RawMessage   `json:"resources,omitempty"`
	Payload             json.RawMessage   `json:"payload"`
	Inputs              []json.RawMessage `json:"inputs,omitempty"`
	RequeueOnWorkerLoss *bool             `json:"requeue_on_worker_loss,omitempty"`
	TaskKind            string            `json:"task_kind,omitempty"`
	SecretRefs          []json.RawMessage `json:"secret_refs,omitempty"`
}

type step7NibArtifactRef struct {
	Name      string `json:"name"`
	RelPath   string `json:"rel_path,omitempty"`
	BlobKey   string `json:"blob_key"`
	Digest    string `json:"digest,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
}

type step7NibTerminal struct {
	TaskID            string                `json:"task_id"`
	Generation        uint64                `json:"generation"`
	Status            string                `json:"status"`
	TerminationReason string                `json:"termination_reason,omitempty"`
	ErrorMessage      string                `json:"error_message,omitempty"`
	ArtifactRefs      []step7NibArtifactRef `json:"artifact_refs,omitempty"`
	FinishedAt        time.Time             `json:"finished_at"`
}

type step7NibTask struct {
	Spec              step7NibTaskSpec
	Status            string
	Generation        uint64
	Terminal          *step7NibTerminal
	PendingDecisionID string          `json:"pending_decision_id,omitempty"`
	DecisionAnswer    json.RawMessage `json:"decision_answer,omitempty"`
	Fault             string
	FaultApplied      bool
}

type step7FakeDecision struct {
	ID         string          `json:"id"`
	TaskID     string          `json:"task_id,omitempty"`
	Generation uint64          `json:"generation,omitempty"`
	Status     string          `json:"status"`
	Prompt     string          `json:"prompt,omitempty"`
	Answer     json.RawMessage `json:"answer,omitempty"`
}

type step7NibSubmission struct {
	Spec step7NibTaskSpec
	Raw  []byte
}

type step7BlobCapability struct {
	method string
	key    string
}

type step7FakeNib struct {
	server *httptest.Server

	mu               sync.Mutex
	submissions      []step7NibSubmission
	tasks            map[string]*step7NibTask
	decisions        map[string]*step7FakeDecision
	decisionCalls    int
	blobs            map[string][]byte
	capabilities     map[string]step7BlobCapability
	nextCapability   int
	actionFaults     []string
	actionFaultIdx   int
	runOutputs       []string
	runOutputIdx     int
	compileArtifacts map[string]string
	rejectedRuns     []string
	requiredExecutor string
	taskGets         []string
}

func newStep7FakeNib(t *testing.T) *step7FakeNib {
	t.Helper()
	s := &step7FakeNib{
		tasks:            make(map[string]*step7NibTask),
		decisions:        make(map[string]*step7FakeDecision),
		blobs:            make(map[string][]byte),
		capabilities:     make(map[string]step7BlobCapability),
		actionFaults:     []string{"worker_lost"},
		runOutputs:       []string{`{"answer":"ok"}`},
		compileArtifacts: make(map[string]string),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.server.Close)
	return s
}

func (s *step7FakeNib) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/tasks":
		s.handleSubmit(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/tasks/") && strings.HasSuffix(r.URL.Path, "/cancel") && r.Method == http.MethodPost:
		s.handleCancel(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/tasks/") && r.Method == http.MethodGet:
		s.handleGetTask(w, r)
	case r.URL.Path == "/api/v1/decisions" && r.Method == http.MethodGet:
		s.handleListDecisions(w, r)
	case r.URL.Path == "/api/v1/blobs/presign" && r.Method == http.MethodPost:
		s.handlePresign(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/blobs/") && r.Method == http.MethodGet:
		s.handleBlobGet(w, r)
	default:
		step7WriteAPIError(w, http.StatusNotFound, "NOT_FOUND", "not found")
	}
}

func (s *step7FakeNib) handleSubmit(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		step7WriteAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	var req struct {
		Spec step7NibTaskSpec `json:"spec"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		step7WriteAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	var payload map[string]any
	_ = json.Unmarshal(req.Spec.Payload, &payload)
	phase := step7String(payload, "phase")

	s.mu.Lock()
	if s.requiredExecutor != "" && req.Spec.Owner.Kind == "nerv.reflex" && req.Spec.Executor != s.requiredExecutor {
		required := s.requiredExecutor
		s.mu.Unlock()
		step7WriteAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "unexpected executor "+req.Spec.Executor+", want "+required)
		return
	}
	s.submissions = append(s.submissions, step7NibSubmission{Spec: req.Spec, Raw: append([]byte(nil), raw...)})
	status := "SUCCEEDED"
	var terminal *step7NibTerminal
	fault := ""
	switch {
	case req.Spec.Owner.Kind == "nerv.reflex" && phase != "compile" && phase != "run":
		status = "RUNNING"
		if len(s.actionFaults) > 0 {
			fault = s.actionFaults[s.actionFaultIdx%len(s.actionFaults)]
			s.actionFaultIdx++
		}
		if fault == "" {
			fault = "worker_lost"
		}
	case phase == "compile":
		lang := step7String(payload, "lang")
		digest := "sha256:" + step7HexDigest("compile:"+lang+":"+step7String(payload, "cache_key"))
		s.compileArtifacts[lang] = digest
		terminal = &step7NibTerminal{
			TaskID:     req.Spec.TaskID,
			Generation: req.Spec.Generation,
			Status:     "SUCCEEDED",
			ArtifactRefs: []step7NibArtifactRef{{
				Name:    "compiled.tar",
				BlobKey: "ns/nerv/blobs/eval/" + req.Spec.TaskID,
				Digest:  digest,
			}},
			FinishedAt: time.Now().UTC(),
		}
	case phase == "run":
		lang := step7String(payload, "lang")
		artifactRef := step7String(payload, "artifact_ref")
		issued := s.compileArtifacts[lang]
		if issued == "" || artifactRef != issued {
			s.rejectedRuns = append(s.rejectedRuns, fmt.Sprintf("lang=%s artifact_ref=%q issued=%q", lang, artifactRef, issued))
			s.mu.Unlock()
			step7WriteAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "run references an unknown compiled artifact")
			return
		}
		outputText := `{"answer":"ok"}`
		if len(s.runOutputs) > 0 {
			outputText = s.runOutputs[s.runOutputIdx%len(s.runOutputs)]
			s.runOutputIdx++
		}
		output := []byte(outputText)
		digest := sha256.Sum256(output)
		hexDigest := hex.EncodeToString(digest[:])
		blobKey := "ns/nerv/blobs/sha256/" + hexDigest
		s.blobs[blobKey] = output
		terminal = &step7NibTerminal{
			TaskID:     req.Spec.TaskID,
			Generation: req.Spec.Generation,
			Status:     "SUCCEEDED",
			ArtifactRefs: []step7NibArtifactRef{{
				Name:      "result.json",
				RelPath:   "result.json",
				BlobKey:   blobKey,
				Digest:    "sha256:" + hexDigest,
				SizeBytes: int64(len(output)),
			}},
			FinishedAt: time.Now().UTC(),
		}
	}
	if terminal == nil && status == "SUCCEEDED" && (phase == "compile" || phase == "run") {
		terminal = &step7NibTerminal{TaskID: req.Spec.TaskID, Generation: req.Spec.Generation, Status: status, FinishedAt: time.Now().UTC()}
	}
	s.tasks[req.Spec.TaskID] = &step7NibTask{
		Spec:       req.Spec,
		Status:     status,
		Generation: req.Spec.Generation,
		Terminal:   terminal,
		Fault:      fault,
	}
	s.mu.Unlock()
	step7WriteJSON(w, http.StatusOK, map[string]any{
		"accepted":   true,
		"task_id":    req.Spec.TaskID,
		"generation": req.Spec.Generation,
		"status":     status,
	})
}

func (s *step7FakeNib) handleGetTask(w http.ResponseWriter, r *http.Request) {
	taskID, err := url.PathUnescape(strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/"))
	if err != nil || strings.TrimSpace(taskID) == "" {
		step7WriteAPIError(w, http.StatusBadRequest, "INVALID_TASK_ID", "task_id is required")
		return
	}
	s.mu.Lock()
	s.taskGets = append(s.taskGets, taskID)
	task := s.tasks[taskID]
	if task == nil {
		s.mu.Unlock()
		step7WriteAPIError(w, http.StatusNotFound, "TASK_NOT_FOUND", "task not found")
		return
	}
	if task.Fault != "" && !task.FaultApplied {
		task.FaultApplied = true
		decisionID := "dec-" + task.Spec.TaskID
		switch task.Fault {
		case "worker_lost":
			task.Status = "FAILED"
			task.Terminal = &step7NibTerminal{
				TaskID:            task.Spec.TaskID,
				Generation:        task.Generation,
				Status:            "FAILED",
				TerminationReason: "WORKER_LOST",
				ErrorMessage:      "nib worker lost",
				FinishedAt:        time.Now().UTC(),
			}
		case "waiting_human":
			task.Status = "WAITING_HUMAN"
			task.PendingDecisionID = decisionID
			s.decisions[decisionID] = &step7FakeDecision{
				ID:         decisionID,
				TaskID:     task.Spec.TaskID,
				Generation: task.Generation,
				Status:     "PENDING",
				Prompt:     "approve retry after worker loss?",
			}
		case "decision_approved":
			answer := json.RawMessage(`{"approved":true}`)
			task.Status = "DECISION_ANSWERED"
			task.PendingDecisionID = decisionID
			task.DecisionAnswer = answer
			s.decisions[decisionID] = &step7FakeDecision{
				ID:         decisionID,
				TaskID:     task.Spec.TaskID,
				Generation: task.Generation,
				Status:     "ANSWERED",
				Prompt:     "approve retry after worker loss?",
				Answer:     answer,
			}
		case "decision_rejected":
			answer := json.RawMessage(`{"approved":false}`)
			task.Status = "DECISION_ANSWERED"
			task.PendingDecisionID = decisionID
			task.DecisionAnswer = answer
			s.decisions[decisionID] = &step7FakeDecision{
				ID:         decisionID,
				TaskID:     task.Spec.TaskID,
				Generation: task.Generation,
				Status:     "ANSWERED",
				Prompt:     "approve retry after worker loss?",
				Answer:     answer,
			}
		case "LOST":
			task.Status = "LOST"
		default:
			task.Status = "FAILED"
			task.Terminal = &step7NibTerminal{
				TaskID:       task.Spec.TaskID,
				Generation:   task.Generation,
				Status:       "FAILED",
				ErrorMessage: "unrecognized fixture fault " + task.Fault,
				FinishedAt:   time.Now().UTC(),
			}
		}
	}
	snapshot := map[string]any{
		"found":      true,
		"spec":       task.Spec,
		"status":     task.Status,
		"generation": task.Generation,
		"terminal":   task.Terminal,
	}
	if task.PendingDecisionID != "" {
		snapshot["pending_decision_id"] = task.PendingDecisionID
	}
	if len(task.DecisionAnswer) > 0 {
		snapshot["decision_answer"] = task.DecisionAnswer
	}
	s.mu.Unlock()
	step7WriteJSON(w, http.StatusOK, snapshot)
}

func (s *step7FakeNib) handleListDecisions(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimSpace(r.URL.Query().Get("task_id"))
	s.mu.Lock()
	s.decisionCalls++
	out := make([]step7FakeDecision, 0, len(s.decisions))
	for _, decision := range s.decisions {
		if taskID != "" && decision.TaskID != taskID {
			continue
		}
		out = append(out, *decision)
	}
	s.mu.Unlock()
	step7WriteJSON(w, http.StatusOK, map[string]any{"decisions": out})
}

func (s *step7FakeNib) handleCancel(w http.ResponseWriter, r *http.Request) {
	taskID, err := url.PathUnescape(strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/"), "/cancel"))
	if err != nil || strings.TrimSpace(taskID) == "" {
		step7WriteAPIError(w, http.StatusBadRequest, "INVALID_TASK_ID", "task_id is required")
		return
	}
	s.mu.Lock()
	if task := s.tasks[taskID]; task != nil {
		task.Status = "CANCELED"
	}
	s.mu.Unlock()
	step7WriteJSON(w, http.StatusOK, map[string]any{"accepted": true, "status": "CANCELED"})
}

func (s *step7FakeNib) handlePresign(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key       string `json:"key"`
		Method    string `json:"method"`
		SHA256    string `json:"sha256,omitempty"`
		SizeBytes int64  `json:"size_bytes,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		step7WriteAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REQUEST", err.Error())
		return
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}
	s.mu.Lock()
	s.nextCapability++
	token := fmt.Sprintf("cap-%d", s.nextCapability)
	s.capabilities[token] = step7BlobCapability{method: method, key: req.Key}
	s.mu.Unlock()
	target := s.server.URL + "/api/v1/blobs/" + req.Key + "?cap=" + url.QueryEscape(token)
	step7WriteJSON(w, http.StatusOK, map[string]any{
		"url":        target,
		"method":     method,
		"expires_at": time.Now().Add(time.Minute).UTC(),
	})
}

func (s *step7FakeNib) handleBlobGet(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/api/v1/blobs/")
	token := r.URL.Query().Get("cap")
	s.mu.Lock()
	capability, ok := s.capabilities[token]
	data, exists := s.blobs[key]
	copied := append([]byte(nil), data...)
	s.mu.Unlock()
	if !ok || capability.method != http.MethodGet || capability.key != key {
		step7WriteAPIError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid blob capability")
		return
	}
	if !exists {
		step7WriteAPIError(w, http.StatusNotFound, "BLOB_NOT_FOUND", "blob not found")
		return
	}
	digest := sha256.Sum256(copied)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(copied)))
	w.Header().Set("X-Nib-Sha256", hex.EncodeToString(digest[:]))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(copied)
}

func (s *step7FakeNib) setActionFaults(faults ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.actionFaults = append([]string(nil), faults...)
	s.actionFaultIdx = 0
}

func (s *step7FakeNib) setRequiredExecutor(executor string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requiredExecutor = executor
}

func (s *step7FakeNib) taskGetsSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.taskGets...)
}

func (s *step7FakeNib) seedActionTask(taskID, ownerID, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[taskID] = &step7NibTask{
		Spec: step7NibTaskSpec{
			TaskID:     taskID,
			Owner:      step7NibOwner{Namespace: "nerv", Kind: "nerv.reflex", ID: ownerID},
			Executor:   "nerv",
			Generation: 1,
			Payload:    json.RawMessage(`{}`),
		},
		Status:     status,
		Generation: 1,
	}
}

func (s *step7FakeNib) setRunOutputs(outputs ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runOutputs = append([]string(nil), outputs...)
	s.runOutputIdx = 0
}

func (s *step7FakeNib) taskSnapshot(taskID string) (step7NibTask, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task := s.tasks[taskID]
	if task == nil {
		return step7NibTask{}, false
	}
	return *task, true
}

func (s *step7FakeNib) decisionsForTask(taskID string) []step7FakeDecision {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]step7FakeDecision, 0, len(s.decisions))
	for _, decision := range s.decisions {
		if decision.TaskID == taskID {
			out = append(out, *decision)
		}
	}
	return out
}

func (s *step7FakeNib) decisionCallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.decisionCalls
}

func (s *step7FakeNib) rejectedRunSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.rejectedRuns...)
}

func (s *step7FakeNib) issuedCompileArtifacts() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.compileArtifacts))
	for lang, digest := range s.compileArtifacts {
		out[lang] = digest
	}
	return out
}

func step7HexDigest(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func (s *step7FakeNib) submissionsSnapshot() []step7NibSubmission {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]step7NibSubmission, len(s.submissions))
	for i := range s.submissions {
		out[i] = step7NibSubmission{Spec: s.submissions[i].Spec, Raw: append([]byte(nil), s.submissions[i].Raw...)}
	}
	return out
}

func step7String(values map[string]any, key string) string {
	value, _ := values[key].(string)
	return strings.TrimSpace(value)
}

func step7WriteJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func step7WriteAPIError(w http.ResponseWriter, status int, code, message string) {
	step7WriteJSON(w, status, map[string]string{"code": code, "message": message})
}

type step7Secrets struct {
	*plugin.StaticSecretResolver

	mu        sync.Mutex
	next      int
	bySource  map[string]string
	lastToken string
	lastSrc   string
}

func newStep7Secrets(t *testing.T, values map[string]string) *step7Secrets {
	t.Helper()
	static, err := plugin.NewStaticSecretResolver(values)
	if err != nil {
		t.Fatalf("new static secret resolver: %v", err)
	}
	return &step7Secrets{StaticSecretResolver: static, bySource: make(map[string]string)}
}

func (s *step7Secrets) StoreIngressSecret(_ context.Context, name, value string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	source := fmt.Sprintf("NERV_%s_%d", strings.ToUpper(name), s.next)
	s.bySource[source] = value
	s.lastToken = value
	s.lastSrc = source
	return source, nil
}

func (s *step7Secrets) DeleteIngressSecret(_ context.Context, source string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.bySource, source)
	return nil
}

func step7EncodeJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("json marshal: %v", err)
	}
	return raw
}

func step7DecodeJSON[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("json unmarshal %q: %v", raw, err)
	}
	return out
}

func step7EventEnvelope(t *testing.T, eventID, signalType, resourceKey string, payload map[string]any) protocol.EventEnvelope {
	t.Helper()
	now := time.Now().UTC()
	raw := step7EncodeJSON(t, payload)
	return protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   now,
		IngestedAt:   now,
		SignalType:   signalType,
		SignalName:   "feed",
		ResourceKey:  resourceKey,
		Payload:      raw,
	}
}

func step7Probe1LayaPlugin(t *testing.T) {
	t.Helper()
	root := step7RepoRoot(t)
	pluginDir := t.TempDir()
	pluginPath := filepath.Join(pluginDir, "nerv-provider-laya")
	if runtime.GOOS == "windows" {
		pluginPath += ".exe"
	}
	pluginModuleDir := filepath.Join(root, "plugins", "nerv-provider-laya")
	modDir := t.TempDir()
	modPath := filepath.Join(modDir, "laya.mod")
	modRaw, err := os.ReadFile(filepath.Join(pluginModuleDir, "go.mod"))
	if err != nil {
		t.Fatalf("read nerv-provider-laya go.mod: %v", err)
	}
	replaceLine := "replace github.com/lonegunmanb/nerv => " + filepath.ToSlash(root)
	modText := string(modRaw)
	if idx := strings.Index(modText, "replace github.com/lonegunmanb/nerv =>"); idx >= 0 {
		lineEnd := strings.IndexByte(modText[idx:], '\n')
		if lineEnd < 0 {
			lineEnd = len(modText) - idx
		}
		modText = modText[:idx] + replaceLine + modText[idx+lineEnd:]
	} else {
		modText = strings.TrimRight(modText, "\n") + "\n\n" + replaceLine + "\n"
	}
	if err := os.WriteFile(modPath, []byte(modText), 0o600); err != nil {
		t.Fatalf("write temporary nerv-provider-laya modfile: %v", err)
	}
	sumRaw, err := os.ReadFile(filepath.Join(pluginModuleDir, "go.sum"))
	if err != nil {
		t.Fatalf("read nerv-provider-laya go.sum: %v", err)
	}
	if err := os.WriteFile(filepath.Join(modDir, "laya.sum"), sumRaw, 0o600); err != nil {
		t.Fatalf("write temporary nerv-provider-laya sumfile: %v", err)
	}
	build := exec.CommandContext(t.Context(), "go", "build", "-modfile="+modPath, "-mod=mod", "-o", pluginPath, ".")
	build.Dir = pluginModuleDir
	build.Env = step7EnvWith(os.Environ(), "CGO_ENABLED", "0")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build nerv-provider-laya: %v\n%s", err, output)
	}

	github := newStep5GitHub(t)
	secrets := newStep7Secrets(t, map[string]string{"gh": "fixture-gh-token"})
	providers := cli.DefaultProviderRegistry()
	extProvider := &step7ExtChoiceProvider{}
	if err := providers.Register(extProvider); err != nil {
		t.Fatalf("register external cloud judge provider: %v", err)
	}
	opts := cli.Options{Secrets: secrets, Providers: providers, HTTPClient: step7HTTPClient(t)}
	state := t.TempDir()
	firstBody := "private issue routed through local laya fixture"
	secondBody := "second issue after laya crash"
	firstChoice := step7LayaExpectedChoice(firstBody)
	secondChoice := step7LayaExpectedChoice(secondBody)
	configDir := configDir(t, step7LayaHCL(github.server.URL, firstChoice, secondChoice))
	step5SeedDirs(t, state)
	step7SeedPrivateStaticUnit(t, state)
	d := step5StartDaemonWithArgs(t, opts, state, "--plugin-dir="+pluginDir, "--config-dir="+configDir)
	step5WaitUnitLoaded(t, d, "static")
	step7AssertStaticUnitPrivate(t, state)

	github.seed(1, firstBody)
	step5Until(t, d.ctx, "first laya private judge reflex", func() bool {
		return github.countPosts(9, "laya-ok") == 1
	})
	st := step5OpenStore(t, state)
	defer func() { _ = st.Close() }()
	step5WaitJudgeOutcome(t, d.ctx, st, "static", "judge.laya_choice.triage", "acme/nerv#1", protocol.JudgeOutcomeAnswered)
	oldPID := step7WaitPluginPID(t, d.ctx, pluginPath, 0)
	proc, err := os.FindProcess(oldPID)
	if err != nil {
		t.Fatalf("find laya process %d: %v", oldPID, err)
	}
	if err := proc.Kill(); err != nil {
		t.Fatalf("kill laya process %d: %v", oldPID, err)
	}

	github.seed(2, secondBody)
	step5Until(t, d.ctx, "laya plugin crash recovery", func() bool {
		return github.countPosts(9, "laya-ok") == 2
	})
	newPID := step7WaitPluginPID(t, d.ctx, pluginPath, oldPID)
	if newPID == oldPID {
		t.Fatalf("laya plugin PID did not change after crash: %d", newPID)
	}
	if got := github.countPosts(9, "laya-ok"); got != 2 {
		t.Fatalf("laya private reflex count = %d, want 2", got)
	}
	step5WaitJudgeOutcome(t, d.ctx, st, "static", "judge.laya_choice.triage", "acme/nerv#2", protocol.JudgeOutcomeAnswered)

	github.seed(10, "external choice must be fenced for private unit")
	step5WaitJudgeAbstain(t, d.ctx, st, "static", "judge.step7ext_choice.choice", "acme/nerv#10", "private_dir_blocks_external_egress")
	if got := extProvider.callCount(); got != 0 {
		t.Fatalf("external judge evaluator called %d times for private unit, want 0", got)
	}
	if got := github.countPosts(10, "ext-should-not-run"); got != 0 {
		t.Fatalf("egress-denied choice judge produced %d success comments, want 0", got)
	}

	d.stop(t)
	step5Until(t, t.Context(), "laya plugin shutdown without zombies", func() bool {
		return step7ProcessGone(oldPID) && step7ProcessGone(newPID) && len(step7PluginPIDs(pluginPath)) == 0
	})
}

func step7Probe2NibFaultsAndIngress(t *testing.T) {
	t.Helper()
	fake := newStep7FakeNib(t)
	fake.setActionFaults("worker_lost", "waiting_human", "decision_approved")
	secretDir := t.TempDir()
	t.Setenv(cli.EnvIngressSecretDir, secretDir)
	staticSecrets, err := plugin.NewStaticSecretResolver(map[string]string{"nib": "fixture-nib-token"})
	if err != nil {
		t.Fatalf("new nib static secret resolver: %v", err)
	}
	providers := cli.DefaultProviderRegistry()
	if err := providers.Register(&step7RemoteSignalProvider{}); err != nil {
		t.Fatalf("register remote signal provider: %v", err)
	}
	opts := cli.Options{
		Providers:  providers,
		Secrets:    staticSecrets,
		HTTPClient: step7HTTPClient(t),
	}
	state := t.TempDir()
	d := step5StartDaemonWithArgs(t, opts, state,
		"--nib-url="+fake.server.URL,
		"--nib-token-ref=secret.nib.ref",
		"--nib-ingress-url=http://127.0.0.1:9/api/v1/nib/ingress",
	)
	step5CreateDirs(t, d)
	step7AddUnit(t, opts, state, "probe2-unit", "/ops/ci", step7NibFaultHCL())
	step5WaitUnitLoaded(t, d, "probe2-unit")

	var collectorID string
	step5Until(t, d.ctx, "remote collector submission", func() bool {
		for _, submission := range fake.submissionsSnapshot() {
			if submission.Spec.Owner.Kind == "nerv.collector" {
				collectorID = submission.Spec.Owner.ID
				return true
			}
		}
		return false
	})
	workerSecrets, err := plugin.NewFileSecretResolver(secretDir)
	if err != nil {
		t.Fatalf("new worker file secret resolver: %v", err)
	}
	token := step7ResolveCollectorToken(t, workerSecrets, fake, collectorID)
	ingressPath := "/api/v1/nib/ingress/" + url.PathEscape(collectorID)
	firstEvent := step7EventEnvelope(t, "probe2-event-1", "step7remote_feed", "probe2-resource-1", map[string]any{"status": "lost"})

	status, body := step7PostJSON(t, d.client, d.ctx, d.base+ingressPath, "wrong-token", map[string]any{"events": []protocol.EventEnvelope{firstEvent}})
	if status != http.StatusUnauthorized {
		t.Fatalf("ingress wrong token status = %d body=%s, want 401", status, body)
	}
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+ingressPath, token, map[string]any{"events": []map[string]any{{"event_id": ""}}})
	if status != http.StatusBadRequest {
		t.Fatalf("ingress malformed batch status = %d body=%s, want 400", status, body)
	}
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+ingressPath, token, map[string]any{"events": []protocol.EventEnvelope{firstEvent}})
	if status != http.StatusOK {
		t.Fatalf("ingress valid batch status = %d body=%s, want 200", status, body)
	}

	step5Until(t, d.ctx, "first nib_run_task submission", func() bool {
		return len(step7NibActionSubmissions(fake)) == 1
	})
	action := step7NibActionSubmissions(fake)[0]
	if action.Spec.RequeueOnWorkerLoss == nil || *action.Spec.RequeueOnWorkerLoss {
		t.Fatalf("nib_run_task requeue_on_worker_loss = %v, want false", action.Spec.RequeueOnWorkerLoss)
	}
	if !bytes.Contains(action.Raw, []byte(`"requeue_on_worker_loss":false`)) {
		t.Fatalf("nib_run_task raw submission missing requeue_on_worker_loss=false: %s", action.Raw)
	}

	firstUnknown := step7WaitUnknownAction(t, d, "probe2-unit", "reflex.nib_run_task.manual", "")
	if !strings.EqualFold(firstUnknown.Phase, "unknown") {
		t.Fatalf("worker-loss action phase = %q, want unknown", firstUnknown.Phase)
	}
	firstSubmission := step7NibActionSubmissions(fake)[0]
	firstTask, ok := fake.taskSnapshot(firstSubmission.Spec.TaskID)
	if !ok {
		t.Fatalf("worker-loss task %q not found in fake nib", firstSubmission.Spec.TaskID)
	}
	if firstTask.Status != "FAILED" || firstTask.Terminal == nil || firstTask.Terminal.TerminationReason != "WORKER_LOST" {
		t.Fatalf("worker-loss wire task = status:%q terminal:%+v, want FAILED/WORKER_LOST", firstTask.Status, firstTask.Terminal)
	}
	time.Sleep(150 * time.Millisecond)
	if got := len(step7NibActionSubmissions(fake)); got != 1 {
		t.Fatalf("WORKER_LOST action was resubmitted: submissions=%d, want 1", got)
	}
	step7AssertFreshActionPhase(t, d, "probe2-unit", "reflex.nib_run_task.manual", firstUnknown.OperationID, "unknown")
	step7ConfirmAction(t, d, firstUnknown, "probe2 manual approval for LOST worker")
	step7AssertFreshActionPhase(t, d, "probe2-unit", "reflex.nib_run_task.manual", firstUnknown.OperationID, "succeeded")

	secondEvent := step7EventEnvelope(t, "probe2-event-2", "step7remote_feed", "probe2-resource-2", map[string]any{"status": "lost"})
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+ingressPath, token, map[string]any{"events": []protocol.EventEnvelope{secondEvent}})
	if status != http.StatusOK {
		t.Fatalf("second ingress valid batch status = %d body=%s, want 200", status, body)
	}
	step5Until(t, d.ctx, "second nib_run_task submission", func() bool {
		return len(step7NibActionSubmissions(fake)) == 2
	})
	secondUnknown := step7WaitUnknownAction(t, d, "probe2-unit", "reflex.nib_run_task.manual", firstUnknown.OperationID)
	secondSubmission := step7NibActionSubmissions(fake)[1]
	secondTask, ok := fake.taskSnapshot(secondSubmission.Spec.TaskID)
	if !ok {
		t.Fatalf("waiting-human task %q not found in fake nib", secondSubmission.Spec.TaskID)
	}
	if secondTask.Status != "WAITING_HUMAN" || secondTask.PendingDecisionID == "" {
		t.Fatalf("waiting-human wire task = status:%q pending_decision=%q, want WAITING_HUMAN with pending decision", secondTask.Status, secondTask.PendingDecisionID)
	}
	decisions := fake.decisionsForTask(secondSubmission.Spec.TaskID)
	if len(decisions) != 1 || decisions[0].Status != "PENDING" {
		t.Fatalf("waiting-human decisions = %+v, want one PENDING decision", decisions)
	}
	time.Sleep(150 * time.Millisecond)
	if got := len(step7NibActionSubmissions(fake)); got != 2 {
		t.Fatalf("WAITING_HUMAN action was resubmitted: submissions=%d, want 2", got)
	}
	step7ConfirmAction(t, d, secondUnknown, "probe2 manual approval for WAITING_HUMAN worker")
	step7AssertFreshActionPhase(t, d, "probe2-unit", "reflex.nib_run_task.manual", secondUnknown.OperationID, "succeeded")
	if got := len(step7NibActionSubmissions(fake)); got != 2 {
		t.Fatalf("manual triage replayed nib_run_task: submissions=%d, want 2", got)
	}

	decisionsBeforeAnswered := fake.decisionCallCount()
	thirdEvent := step7EventEnvelope(t, "probe2-event-3", "step7remote_feed", "probe2-resource-3", map[string]any{"status": "lost"})
	status, body = step7PostJSON(t, d.client, d.ctx, d.base+ingressPath, token, map[string]any{"events": []protocol.EventEnvelope{thirdEvent}})
	if status != http.StatusOK {
		t.Fatalf("third ingress valid batch status = %d body=%s, want 200", status, body)
	}
	step5Until(t, d.ctx, "third nib_run_task submission", func() bool {
		return len(step7NibActionSubmissions(fake)) == 3
	})
	thirdSubmission := step7NibActionSubmissions(fake)[2]
	thirdTask, ok := fake.taskSnapshot(thirdSubmission.Spec.TaskID)
	if !ok {
		t.Fatalf("answered decision task %q not found in fake nib", thirdSubmission.Spec.TaskID)
	}
	if thirdTask.Status != "DECISION_ANSWERED" || len(thirdTask.DecisionAnswer) == 0 {
		t.Fatalf("decision wire task = status:%q answer:%s, want DECISION_ANSWERED with answer", thirdTask.Status, thirdTask.DecisionAnswer)
	}
	step5Until(t, d.ctx, "decision-approved action succeeded", func() bool {
		actions := step7ActionSnapshots(t, d, "probe2-unit")
		for _, action := range actions {
			if action.ReflexAddr == "reflex.nib_run_task.manual" && action.OperationID != firstUnknown.OperationID && action.OperationID != secondUnknown.OperationID && strings.EqualFold(action.Phase, "succeeded") {
				return true
			}
		}
		return false
	})
	if fake.decisionCallCount() <= decisionsBeforeAnswered {
		t.Fatal("decision-approved action never queried the nib decisions endpoint")
	}
	if got := len(step7NibActionSubmissions(fake)); got != 3 {
		t.Fatalf("decision resolution replayed nib_run_task: submissions=%d, want 3", got)
	}
	d.stop(t)
}

func step7Probe3EvalCacheAndFailClosed(t *testing.T) {
	t.Helper()
	fake := newStep7FakeNib(t)
	fake.setRunOutputs(`{"answer":"ok"}`, `{"answer":"skip"}`)
	github := newStep5GitHub(t)
	secrets := newStep7Secrets(t, map[string]string{"gh": "fixture-gh-token", "nib": "fixture-nib-token"})
	opts := cli.Options{Secrets: secrets, HTTPClient: step7HTTPClient(t)}
	state := t.TempDir()
	d := step5StartDaemonWithArgs(t, opts, state,
		"--nib-url="+fake.server.URL,
		"--nib-token-ref=secret.nib.ref",
	)
	step5CreateDirs(t, d)
	step7AddUnit(t, opts, state, "probe3-eval-unit", "/ops/ci", step7RustEvalHCL(github.server.URL))
	step5WaitUnitLoaded(t, d, "probe3-eval-unit")

	github.seed(1, "rust eval trigger one")
	github.seed(2, "rust eval trigger two")
	step5Until(t, d.ctx, "eval compile once and run twice", func() bool {
		compile, run := step7EvalPhaseCounts(fake)
		return compile == 1 && run == 2 && step7TaskResultStatusCount(t, state, "nib_rust_eval", spi.TaskStatusSucceeded) == 2
	})
	time.Sleep(100 * time.Millisecond)
	if got := github.countPosts(9, "eval-ok"); got != 1 {
		t.Fatalf("rust eval result-filtered reflex count = %d, want 1 (only answer=ok)", got)
	}
	compilePayloads, runPayloads := step7EvalPayloads(t, fake)
	if len(compilePayloads) != 1 || len(runPayloads) != 2 {
		t.Fatalf("eval payloads compile=%d run=%d, want 1/2", len(compilePayloads), len(runPayloads))
	}
	if step7String(compilePayloads[0], "network") != "internal_proxy" || step7Bool(compilePayloads[0], "offline") || step7Bool(compilePayloads[0], "frozen") {
		t.Fatalf("compile payload isolation = %+v, want internal_proxy and non-frozen online compile", compilePayloads[0])
	}
	rustArtifact := fake.issuedCompileArtifacts()["rust"]
	if rustArtifact == "" {
		t.Fatal("fake nib did not issue a rust compile artifact")
	}
	if rejected := fake.rejectedRunSnapshot(); len(rejected) != 0 {
		t.Fatalf("fake nib rejected rust runs: %v", rejected)
	}
	for index, payload := range runPayloads {
		if step7String(payload, "network") != "none" || !step7Bool(payload, "offline") || !step7Bool(payload, "frozen") || !step7Bool(payload, "read_only_fs") {
			t.Fatalf("run payload %d isolation = %+v, want network=none offline=true frozen=true read_only_fs=true", index, payload)
		}
		if got := step7String(payload, "artifact_ref"); got != rustArtifact {
			t.Fatalf("run payload %d artifact_ref = %q, want exact issued artifact %q", index, got, rustArtifact)
		}
	}
	d.stop(t)

	goFake := newStep7FakeNib(t)
	goFake.setRunOutputs(`{"answer":"ok"}`, `{"answer":"skip"}`)
	goGitHub := newStep5GitHub(t)
	goSecrets := newStep7Secrets(t, map[string]string{"gh": "fixture-gh-token", "nib": "fixture-nib-token"})
	goOpts := cli.Options{Secrets: goSecrets, HTTPClient: step7HTTPClient(t)}
	goState := t.TempDir()
	goDaemon := step5StartDaemonWithArgs(t, goOpts, goState,
		"--nib-url="+goFake.server.URL,
		"--nib-token-ref=secret.nib.ref",
	)
	step5CreateDirs(t, goDaemon)
	step7AddUnit(t, goOpts, goState, "probe3-go-eval-unit", "/ops/ci", step7GoEvalHCL(goGitHub.server.URL))
	step5WaitUnitLoaded(t, goDaemon, "probe3-go-eval-unit")

	goGitHub.seed(1, "go eval trigger one")
	goGitHub.seed(2, "go eval trigger two")
	step5Until(t, goDaemon.ctx, "go eval compile once and run twice", func() bool {
		compile, run := step7EvalPhaseCounts(goFake)
		return compile == 1 && run == 2 && step7TaskResultStatusCount(t, goState, "nib_go_eval", spi.TaskStatusSucceeded) == 2
	})
	time.Sleep(100 * time.Millisecond)
	if got := goGitHub.countPosts(9, "go-eval-ok"); got != 1 {
		t.Fatalf("go eval result-filtered reflex count = %d, want 1 (only answer=ok)", got)
	}
	goCompilePayloads, goRunPayloads := step7EvalPayloads(t, goFake)
	if len(goCompilePayloads) != 1 || len(goRunPayloads) != 2 {
		t.Fatalf("go eval payloads compile=%d run=%d, want 1/2", len(goCompilePayloads), len(goRunPayloads))
	}
	goArtifact := goFake.issuedCompileArtifacts()["go"]
	if goArtifact == "" {
		t.Fatal("fake nib did not issue a go compile artifact")
	}
	if rejected := goFake.rejectedRunSnapshot(); len(rejected) != 0 {
		t.Fatalf("fake nib rejected go runs: %v", rejected)
	}
	for index, payload := range goRunPayloads {
		if step7String(payload, "network") != "none" || !step7Bool(payload, "offline") || !step7Bool(payload, "frozen") || !step7Bool(payload, "read_only_fs") {
			t.Fatalf("go eval run payload %d isolation = %+v, want network=none offline=true frozen=true read_only_fs=true", index, payload)
		}
		if got := step7String(payload, "artifact_ref"); got != goArtifact {
			t.Fatalf("go eval run payload %d artifact_ref = %q, want exact issued artifact %q", index, got, goArtifact)
		}
	}
	goDaemon.stop(t)

	denyGitHub := newStep5GitHub(t)
	denySecrets := newStep7Secrets(t, map[string]string{"gh": "fixture-gh-token"})
	denyOpts := cli.Options{Secrets: denySecrets, HTTPClient: step7HTTPClient(t)}
	denyState := t.TempDir()
	denyDaemon := step5StartDaemonWithArgs(t, denyOpts, denyState, "--nib")
	step5CreateDirs(t, denyDaemon)
	step7AddUnit(t, denyOpts, denyState, "probe3-deny-unit", "/ops/ci", step7RustEvalHCL(denyGitHub.server.URL))
	step5WaitUnitLoaded(t, denyDaemon, "probe3-deny-unit")
	denyGitHub.seed(1, "no nib fail closed")

	step5Until(t, denyDaemon.ctx, "no-nib task denied telemetry", func() bool {
		return step7HasDeniedEval(t, denyState)
	})
	time.Sleep(150 * time.Millisecond)
	if got := denyGitHub.countPosts(9, "eval-ok"); got != 0 {
		t.Fatalf("no-nib eval task triggered downstream reflex %d times, want 0", got)
	}
	denyDaemon.stop(t)
}

func step7Probe4DBMigrateBootstrap(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	state := t.TempDir()
	initial := requireJSON[migrate.StatusReport](t, runCLI(ctx, cli.Options{},
		"db", "status", "--state-dir", state, "--json"), 0)
	if initial.Initialized || initial.CurrentVersion != 0 || initial.TargetVersion != 2 || initial.PendingCount != 2 {
		t.Fatalf("initial db status = %+v, want uninitialized v0 -> v2 with 2 pending", initial)
	}
	migrated := requireJSON[migrate.MigrateResult](t, runCLI(ctx, cli.Options{},
		"db", "migrate", "--state-dir", state, "--json"), 0)
	if migrated.AppliedCount != 2 || migrated.CurrentVersion != 2 || migrated.TargetVersion != 2 {
		t.Fatalf("db migrate result = %+v, want v0 -> v2 applying 2 migrations", migrated)
	}
	final := requireJSON[migrate.StatusReport](t, runCLI(ctx, cli.Options{},
		"db", "status", "--state-dir", state, "--json"), 0)
	if !final.Initialized || final.CurrentVersion != 2 || final.PendingCount != 0 {
		t.Fatalf("final db status = %+v, want initialized v2 with zero pending", final)
	}

	d := step5StartDaemon(t, cli.Options{}, state)
	for _, path := range []string{"/api/v1/whoami", "/api/v1/overview"} {
		status, body := d.request(t, http.MethodGet, path, nil, false)
		if status != http.StatusOK || !json.Valid(body) {
			t.Fatalf("migrated server health %s status=%d body=%s", path, status, body)
		}
	}
	d.stop(t)
}

const (
	step7LayaModel    = "laya-mmbert-base-v1"
	step7LayaCriteria = "private local laya triage"
)

func step7LayaHCL(githubURL, firstChoice, secondChoice string) string {
	return fmt.Sprintf(`
provider "laya" {
  model = %q
  backend = "fixture"
}
provider "step7ext" {
  model = "fixture-ext-v1"
  endpoint_trust = "external_cloud"
}
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
  poll_interval = "20ms"
}
judge "laya_choice" "triage" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 1 || self.event.issue_number == 2
  text = self.event.body
  criteria = %q
  options = ["approve", "reject"]
  model = %q
}
judge "step7ext_choice" "choice" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 10
  text = self.event.body
  criteria = "external choice must be fenced"
  options = ["approve", "reject"]
}
reflex "github_comment_issue" "reply" {
  on = judge.laya_choice.triage.completed
  when = match_answer(judge.laya_choice.triage.answer, { min_prob = 0.0 }, { approve = "approve", reject = "reject", uncertain = "uncertain" }) == %q || match_answer(judge.laya_choice.triage.answer, { min_prob = 0.0 }, { approve = "approve", reject = "reject", uncertain = "uncertain" }) == %q
  issue_number = 9
  body = "laya-ok"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
reflex "github_comment_issue" "egress_denied" {
  on = judge.step7ext_choice.choice.completed
  when = match_answer(judge.step7ext_choice.choice.answer, { min_prob = 0.0 }, { approve = "approve", reject = "reject", uncertain = "uncertain" }) == "approve"
  issue_number = 10
  body = "ext-should-not-run"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, step7LayaModel, githubURL, step7LayaCriteria, step7LayaModel, firstChoice, secondChoice, githubURL, githubURL)
}

func step7NibFaultHCL() string {
	return `
signal "step7remote_feed" "feed" {
  topic = "probe2"
}
reflex "nib_run_task" "manual" {
  on = signal.step7remote_feed.feed
  when = self.event.status == "lost"
  executor = "nerv"
  payload = "{\"job\":\"probe2\"}"
}
`
}

func step7RustEvalHCL(githubURL string) string {
	code := `fn main() { println!("ok"); }`
	cargoToml := "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"
	return fmt.Sprintf(`
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
  poll_interval = "20ms"
}
task "nib_rust_eval" "eval" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 1 || self.event.issue_number == 2
  code = %q
  toolchain_version = "1.85.0"
  cargo_toml = %q
  timeout = "90s"
}
reflex "github_comment_issue" "after_eval" {
  on = task.nib_rust_eval.eval.succeeded
  when = self.result.answer == "ok"
  issue_number = 9
  body = "eval-ok"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, githubURL, code, cargoToml, githubURL)
}

func step7GoEvalHCL(githubURL string) string {
	code := `package main

import "fmt"

func main() { fmt.Println("ok") }
`
	goMod := "module fixture\n\ngo 1.22\n"
	return fmt.Sprintf(`
signal "github_issue_comment" "incoming" {
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
  poll_interval = "20ms"
}
task "nib_go_eval" "eval" {
  on = signal.github_issue_comment.incoming
  when = self.event.issue_number == 1 || self.event.issue_number == 2
  code = %q
  toolchain_version = "1.22.0"
  go_mod = %q
  timeout = "90s"
}
reflex "github_comment_issue" "after_go_eval" {
  on = task.nib_go_eval.eval.succeeded
  when = self.result.answer == "ok"
  issue_number = 9
  body = "go-eval-ok"
  repo = "acme/nerv"
  base_url = %q
  token_ref = secret.gh.ref
}
`, githubURL, code, goMod, githubURL)
}

func step7SeedPrivateStaticUnit(t *testing.T, state string) {
	t.Helper()
	st := step5OpenStore(t, state)
	defer func() { _ = st.Close() }()
	now := time.Now().UTC().Add(-time.Second).Truncate(time.Microsecond)
	rec := store.UnitRecord{
		UnitID:       "static",
		PlanRevision: "step7-private-seed",
		SourcePath:   "step7-private-seed",
		Status:       store.UnitStatusActive,
		AuthzEpoch:   1,
		CreatedAt:    now,
		UpdatedAt:    now,
		DirPath:      "/sec/private",
		Visibility:   store.VisibilityPrivate,
	}
	if err := rec.Validate(); err != nil {
		t.Fatalf("validate private static unit fixture: %v", err)
	}
	if err := st.UpsertUnit(t.Context(), rec); err != nil {
		t.Fatalf("seed private static unit: %v", err)
	}
}

func step7AssertStaticUnitPrivate(t *testing.T, state string) {
	t.Helper()
	st := step5OpenStore(t, state)
	defer func() { _ = st.Close() }()
	rec, found, err := st.GetUnit(t.Context(), "static")
	if err != nil {
		t.Fatalf("read static unit: %v", err)
	}
	if !found || rec.DirPath != "/sec/private" || rec.Visibility != store.VisibilityPrivate {
		t.Fatalf("static unit = found:%v dir:%q visibility:%q, want /sec/private private", found, rec.DirPath, rec.Visibility)
	}
}

type step7RemoteSignalProvider struct{}

func (*step7RemoteSignalProvider) Name() string { return "step7remote" }

func (*step7RemoteSignalProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:      plugin.KindSignal,
		Provider:  "step7remote",
		TypeName:  "step7remote_feed",
		Execution: plugin.ExecutionComplexOffload,
		Attributes: map[string]plugin.AttrSchema{
			"topic": {Name: "topic", Type: cty.String, Required: true},
		},
		Outputs: map[string]cty.Type{
			"status":  cty.String,
			"task_id": cty.String,
		},
	}}
}

func (*step7RemoteSignalProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return func(context.Context, string) (plugin.PollResult, error) {
		return plugin.PollResult{}, nil
	}, nil
}

func (*step7RemoteSignalProvider) NewActionHandler(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("step7remote: actions are not supported")
}

type step7ExtChoiceProvider struct {
	mu    sync.Mutex
	calls int
}

func (*step7ExtChoiceProvider) Name() string { return "step7ext" }

func (*step7ExtChoiceProvider) Schemas() []plugin.BlockSchema {
	return []plugin.BlockSchema{{
		Kind:      plugin.KindJudge,
		Provider:  "step7ext",
		TypeName:  "step7ext_choice",
		Execution: plugin.ExecutionPureNetworkIO,
		Attributes: map[string]plugin.AttrSchema{
			"text":     {Name: "text", Type: cty.String, Required: true},
			"criteria": {Name: "criteria", Type: cty.String},
			"options":  {Name: "options", Type: cty.List(cty.String)},
			"model":    {Name: "model", Type: cty.String},
		},
		Outputs:       map[string]cty.Type{"answer": cty.String},
		OutputAnswers: map[string]plugin.AnswerKind{"answer": plugin.AnswerClass},
	}}
}

func (*step7ExtChoiceProvider) NewPoller(plugin.CollectorSpec, plugin.ProviderDeps) (plugin.PollFunc, error) {
	return nil, fmt.Errorf("step7ext: collectors are not supported")
}

func (*step7ExtChoiceProvider) NewActionHandler(string, []byte, plugin.ProviderDeps) (plugin.ActionHandler, error) {
	return nil, fmt.Errorf("step7ext: actions are not supported")
}

func (p *step7ExtChoiceProvider) NewJudgeEvaluator([]byte, plugin.ProviderDeps) (plugin.JudgeEvaluator, plugin.EndpointTrust, string, error) {
	return &step7ExtChoiceEvaluator{provider: p}, policy.EndpointExternalCloud, "api.example.com", nil
}

func (p *step7ExtChoiceProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

type step7ExtChoiceEvaluator struct {
	provider *step7ExtChoiceProvider
}

func (*step7ExtChoiceEvaluator) Kind() string { return "step7ext_choice" }

func (e *step7ExtChoiceEvaluator) Evaluate(ctx context.Context, req plugin.JudgeRequest) (plugin.JudgeResultEnvelope, error) {
	e.provider.mu.Lock()
	e.provider.calls++
	e.provider.mu.Unlock()
	return plugin.JudgeResultEnvelope{
		OperationID: req.OperationID,
		Model:       req.Model,
		Outcome:     plugin.JudgeOutcomeAnswered,
		Answer: &plugin.JudgeAnswer{Class: &plugin.ClassAnswer{
			Distribution: map[string]float64{"approve": 0.9, "reject": 0.1},
			TopLabel:     "approve",
		}},
		ObservedAt: time.Now().UTC(),
	}, nil
}

func step7LayaExpectedChoice(text string) string {
	seed := "choice\x00" + step7LayaModel + "\x00" + text + "\x00" + step7LayaCriteria + "\x00"
	options := []string{"approve", "reject"}
	bestLabel := options[0]
	bestLogit := step7FixtureLogit(seed, "option:0:"+options[0])
	for index := 1; index < len(options); index++ {
		logit := step7FixtureLogit(seed, fmt.Sprintf("option:%d:%s", index, options[index]))
		if logit > bestLogit {
			bestLogit = logit
			bestLabel = options[index]
		}
	}
	return bestLabel
}

func step7FixtureLogit(seed, tag string) float64 {
	sum := sha256.Sum256([]byte(seed + "\x00" + tag))
	value := binary.BigEndian.Uint64(sum[:8])
	unit := float64(value>>11) / float64(uint64(1)<<53)
	return unit*4.0 - 2.0
}

func step7HTTPClient(t *testing.T) *http.Client {
	t.Helper()
	transport := &step5LoopbackTransport{base: &http.Transport{Proxy: nil}}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{
		Transport:     transport,
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func step7PostJSON(t *testing.T, client *http.Client, ctx context.Context, target, bearer string, payload any) (int, []byte) {
	t.Helper()
	raw := step7EncodeJSON(t, payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("build ingress request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", target, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read POST %s response: %v", target, err)
	}
	return resp.StatusCode, body
}

func step7NibActionSubmissions(fake *step7FakeNib) []step7NibSubmission {
	out := make([]step7NibSubmission, 0)
	for _, submission := range fake.submissionsSnapshot() {
		if submission.Spec.Owner.Kind != "nerv.reflex" {
			continue
		}
		var payload map[string]any
		if err := json.Unmarshal(submission.Spec.Payload, &payload); err != nil {
			continue
		}
		actionType := step7String(payload, "action_type")
		if actionType == "nib_run_task" || (actionType == "" && submission.Spec.TaskKind == "nerv.reflex") {
			out = append(out, submission)
		}
	}
	return out
}

func step7ActionSnapshots(t *testing.T, d *step5Daemon, unitID string) []engine.ActionSnapshot {
	t.Helper()
	status, body := d.request(t, http.MethodGet, "/api/v1/actions?unit_id="+url.QueryEscape(unitID), nil, false)
	if status != http.StatusOK {
		t.Fatalf("list actions status=%d body=%s, want 200", status, body)
	}
	var actions []engine.ActionSnapshot
	if err := json.Unmarshal(body, &actions); err != nil {
		t.Fatalf("decode action snapshots: %v body=%s", err, body)
	}
	return actions
}

func step7AssertFreshActionPhase(t *testing.T, d *step5Daemon, unitID, reflexAddr, operationID, want string) {
	t.Helper()
	for _, action := range step7ActionSnapshots(t, d, unitID) {
		if action.ReflexAddr == reflexAddr && action.OperationID == operationID {
			if !strings.EqualFold(action.Phase, want) {
				t.Fatalf("fresh action snapshot %q phase = %q, want %q", operationID, action.Phase, want)
			}
			return
		}
	}
	t.Fatalf("fresh action snapshot: operation %q not found for %s", operationID, reflexAddr)
}

func step7ResolveCollectorToken(t *testing.T, resolver *plugin.FileSecretResolver, fake *step7FakeNib, collectorID string) string {
	t.Helper()
	var submission step7NibSubmission
	for _, candidate := range fake.submissionsSnapshot() {
		if candidate.Spec.Owner.Kind == "nerv.collector" && candidate.Spec.Owner.ID == collectorID {
			submission = candidate
			break
		}
	}
	if submission.Spec.TaskID == "" {
		t.Fatalf("collector %q was not submitted to fake nib", collectorID)
	}
	if len(submission.Spec.SecretRefs) == 0 {
		t.Fatalf("collector %q submission has no secret refs", collectorID)
	}
	var ref struct {
		Name   string `json:"name"`
		Source string `json:"source"`
	}
	if err := json.Unmarshal(submission.Spec.SecretRefs[0], &ref); err != nil {
		t.Fatalf("decode collector secret ref: %v raw=%s", err, submission.Spec.SecretRefs[0])
	}
	value, err := resolver.Resolve(t.Context(), ref.Source)
	if err != nil {
		t.Fatalf("worker resolve collector %q secret %q: %v", collectorID, ref.Source, err)
	}
	token := value.Value()
	if strings.TrimSpace(token) == "" {
		t.Fatalf("collector %q resolved an empty ingress token", collectorID)
	}
	if bytes.Contains(submission.Raw, []byte(token)) {
		t.Fatalf("collector %q submission leaked plaintext ingress token", collectorID)
	}
	return token
}

func step7TaskResultStatusCount(t *testing.T, state, taskType string, status spi.TaskStatus) int {
	t.Helper()
	ctx := t.Context()
	st, err := cli.DefaultStoreRegistry().Open(ctx, "sqlite", filepath.Join(state, "nerv.db"))
	if err != nil {
		return 0
	}
	defer func() { _ = st.Close() }()
	ids, err := st.ListActors(ctx, "task_result")
	if err != nil {
		return 0
	}
	count := 0
	for _, id := range ids {
		sm, err := st.StateManager("task_result", id)
		if err != nil {
			continue
		}
		var rec engine.TaskTelemetryRecord
		if err := sm.Get(ctx, engine.KeyTaskResult, &rec); err != nil {
			continue
		}
		if rec.TaskType == taskType && rec.Status == status {
			count++
		}
	}
	return count
}

func step7WaitUnknownAction(t *testing.T, d *step5Daemon, unitID, reflexAddr, excludeOperation string) engine.ActionSnapshot {
	t.Helper()
	var found engine.ActionSnapshot
	step5Until(t, d.ctx, "unknown action "+reflexAddr, func() bool {
		status, body := d.request(t, http.MethodGet, "/api/v1/actions?status=unknown&unit_id="+url.QueryEscape(unitID), nil, false)
		if status != http.StatusOK {
			return false
		}
		var actions []engine.ActionSnapshot
		if err := json.Unmarshal(body, &actions); err != nil {
			return false
		}
		for _, action := range actions {
			if action.ReflexAddr == reflexAddr && action.OperationID != "" && action.OperationID != excludeOperation {
				found = action
				return true
			}
		}
		return false
	})
	return found
}

func step7ConfirmAction(t *testing.T, d *step5Daemon, action engine.ActionSnapshot, reason string) engine.ActionSnapshot {
	t.Helper()
	payload := map[string]string{
		"unit_id":              action.UnitID,
		"reflex_addr":          action.ReflexAddr,
		"resource_key":         action.ResourceKey,
		"operation_id":         action.OperationID,
		"confirm_operation_id": action.OperationID,
		"decision":             "confirm_succeeded",
		"reason":               reason,
	}
	status, body := d.request(t, http.MethodPost, "/api/v1/actions/triage", payload, false)
	if status != http.StatusOK {
		t.Fatalf("triage status=%d body=%s, want 200", status, body)
	}
	confirmed := step7DecodeJSON[engine.ActionSnapshot](t, body)
	if confirmed.OperationID != action.OperationID || !strings.EqualFold(confirmed.Phase, "succeeded") {
		t.Fatalf("triage snapshot = %+v, want operation %q succeeded", confirmed, action.OperationID)
	}
	return confirmed
}

func step7EvalPhaseCounts(fake *step7FakeNib) (compile, run int) {
	compilePayloads, runPayloads := step7EvalPayloadsNoTest(fake)
	return len(compilePayloads), len(runPayloads)
}

func step7EvalPayloads(t *testing.T, fake *step7FakeNib) ([]map[string]any, []map[string]any) {
	t.Helper()
	return step7EvalPayloadsNoTest(fake)
}

func step7EvalPayloadsNoTest(fake *step7FakeNib) (compile, run []map[string]any) {
	for _, submission := range fake.submissionsSnapshot() {
		var payload map[string]any
		if err := json.Unmarshal(submission.Spec.Payload, &payload); err != nil {
			continue
		}
		switch step7String(payload, "phase") {
		case "compile":
			compile = append(compile, payload)
		case "run":
			run = append(run, payload)
		}
	}
	return compile, run
}

func step7Bool(values map[string]any, key string) bool {
	value, _ := values[key].(bool)
	return value
}

func step7HasDeniedEval(t *testing.T, state string) bool {
	t.Helper()
	ctx := t.Context()
	st, err := cli.DefaultStoreRegistry().Open(ctx, "sqlite", filepath.Join(state, "nerv.db"))
	if err != nil {
		return false
	}
	defer func() { _ = st.Close() }()
	ids, err := st.ListActors(ctx, "task_result")
	if err != nil {
		return false
	}
	for _, id := range ids {
		sm, err := st.StateManager("task_result", id)
		if err != nil {
			continue
		}
		var rec engine.TaskTelemetryRecord
		if err := sm.Get(ctx, engine.KeyTaskResult, &rec); err != nil {
			continue
		}
		if rec.TaskType == "nib_rust_eval" && rec.Status == spi.TaskStatusDenied {
			return true
		}
	}
	return false
}

func step7EnvWith(env []string, key, value string) []string {
	prefix := key + "="
	for i := range env {
		if strings.HasPrefix(env[i], prefix) {
			env[i] = prefix + value
			return env
		}
	}
	return append(env, prefix+value)
}

func step7WaitPluginPID(t *testing.T, ctx context.Context, pluginPath string, notPID int) int {
	t.Helper()
	var pid int
	step5Until(t, ctx, "laya plugin process "+pluginPath, func() bool {
		for _, candidate := range step7PluginPIDs(pluginPath) {
			if candidate != notPID {
				pid = candidate
				return true
			}
		}
		return false
	})
	return pid
}
