package nibadapter_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
	"github.com/lonegunmanb/nerv/internal/spi"
)

type fakeOwnerRef struct {
	Namespace string `json:"namespace"`
	Kind      string `json:"kind"`
	ID        string `json:"id"`
	SubID     string `json:"sub_id,omitempty"`
}

type fakeResourceRequest struct {
	Tolerations []string `json:"tolerations,omitempty"`
}

type fakeSecretRef struct {
	Name   string `json:"name"`
	Source string `json:"source"`
	Scope  string `json:"scope"`
}

type fakeArtifactRef struct {
	Name      string `json:"name"`
	RelPath   string `json:"rel_path,omitempty"`
	BlobKey   string `json:"blob_key"`
	Digest    string `json:"digest,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
}

type fakeTaskSpec struct {
	TaskID              string              `json:"task_id"`
	Owner               fakeOwnerRef        `json:"owner"`
	Executor            string              `json:"executor"`
	Generation          uint64              `json:"generation"`
	Priority            int32               `json:"priority,omitempty"`
	Resources           fakeResourceRequest `json:"resources"`
	Payload             json.RawMessage     `json:"payload"`
	Inputs              []fakeArtifactRef   `json:"inputs,omitempty"`
	SecretRefs          []fakeSecretRef     `json:"secret_refs,omitempty"`
	RequeueOnWorkerLoss *bool               `json:"requeue_on_worker_loss,omitempty"`
	TaskKind            string              `json:"task_kind,omitempty"`
	DisplayName         string              `json:"display_name,omitempty"`
	ParentTaskIDs       []string            `json:"parent_task_ids,omitempty"`
}

type fakeTerminalReceipt struct {
	TaskID            string            `json:"task_id"`
	Generation        uint64            `json:"generation"`
	Status            string            `json:"status"`
	TerminationReason string            `json:"termination_reason,omitempty"`
	OutcomeDigest     string            `json:"outcome_digest,omitempty"`
	ErrorMessage      string            `json:"error_message,omitempty"`
	ArtifactRefs      []fakeArtifactRef `json:"artifact_refs,omitempty"`
	FinishedAt        time.Time         `json:"finished_at"`
}

type fakeTaskRecord struct {
	Spec              fakeTaskSpec
	Status            string
	Generation        uint64
	PendingDecisionID string
	DecisionAnswer    json.RawMessage
	Terminal          *fakeTerminalReceipt
	StatusScript      []string
	ScriptIndex       int
	LastAttemptReason string
	Reason            string
}

type fakeDecision struct {
	ID         string          `json:"id"`
	OwnerRef   fakeOwnerRef    `json:"owner_ref"`
	TaskID     string          `json:"task_id,omitempty"`
	Generation uint64          `json:"generation,omitempty"`
	Status     string          `json:"status"`
	Answer     json.RawMessage `json:"answer,omitempty"`
}

type fakeSubmission struct {
	Spec    fakeTaskSpec
	RawBody []byte
}

type fakeCancelCall struct {
	TaskID     string
	Generation uint64
}

type fakeTaskSnapshot struct {
	Found             bool                 `json:"found"`
	Spec              fakeTaskSpec         `json:"spec"`
	Status            string               `json:"status,omitempty"`
	Generation        uint64               `json:"generation,omitempty"`
	PendingDecisionID string               `json:"pending_decision_id,omitempty"`
	DecisionAnswer    json.RawMessage      `json:"decision_answer,omitempty"`
	Terminal          *fakeTerminalReceipt `json:"terminal,omitempty"`
	LastAttemptReason string               `json:"last_attempt_reason,omitempty"`
	Reason            string               `json:"reason,omitempty"`
}

type fakeSubmitConfig struct {
	status   string
	terminal *fakeTerminalReceipt
}

type fakeBlobCapability struct {
	Method    string
	Key       string
	SHA256    string
	SizeBytes int64
}

var errFakeTaskIdentity = errors.New("task_id does not match deterministic identity")

type fakeNibServer struct {
	server *httptest.Server

	mu              sync.Mutex
	tasks           map[string]*fakeTaskRecord
	tombstones      map[string]uint64
	submissions     []fakeSubmission
	cancelCalls     []fakeCancelCall
	decisions       map[string][]fakeDecision
	blobs           map[string][]byte
	blobOverrides   map[string][]byte
	blobGetFailures map[string]int
	capabilities    map[string]fakeBlobCapability
	submitConfigs   map[string]fakeSubmitConfig
	statusScripts   map[string][]string

	getTaskCalls       int
	apiRequests        int
	presignDeleteCalls int
	nextCapabilityID   int

	submitReject         bool
	submitRejectMessage  string
	cancelFailures       int
	submitDropReply      bool
	submitDropAtDeadline time.Duration
	submitGate           chan struct{}
	submitGateAfter      bool
	submitGateObserved   chan struct{}
	submitGateCanceled   chan struct{}
}

func newFakeNibServer(t *testing.T) *fakeNibServer {
	t.Helper()
	srv := &fakeNibServer{
		tasks:           make(map[string]*fakeTaskRecord),
		tombstones:      make(map[string]uint64),
		decisions:       make(map[string][]fakeDecision),
		blobs:           make(map[string][]byte),
		blobOverrides:   make(map[string][]byte),
		blobGetFailures: make(map[string]int),
		capabilities:    make(map[string]fakeBlobCapability),
		submitConfigs:   make(map[string]fakeSubmitConfig),
		statusScripts:   make(map[string][]string),
	}
	srv.server = httptest.NewServer(srv)
	t.Cleanup(srv.server.Close)
	return srv
}

func (s *fakeNibServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.apiRequests++
	s.mu.Unlock()

	if !strings.HasPrefix(r.URL.Path, "/api/v1/") {
		writeFakeAPIError(w, http.StatusNotFound, "NOT_FOUND", "not found")
		return
	}
	if r.URL.Path != "/api/v1/blobs/presign" && !strings.HasPrefix(r.URL.Path, "/api/v1/blobs/") {
		if r.Header.Get("Authorization") != "Bearer "+testBearerToken {
			writeFakeAPIError(w, http.StatusUnauthorized, "UNAUTHORIZED", "unauthorized")
			return
		}
	}

	switch {
	case r.URL.Path == "/api/v1/tasks" && r.Method == http.MethodPost:
		s.handleSubmit(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/tasks/") && strings.HasSuffix(r.URL.Path, "/cancel") && r.Method == http.MethodPost:
		s.handleCancel(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/tasks/") && r.Method == http.MethodGet:
		s.handleGetTask(w, r)
	case r.URL.Path == "/api/v1/decisions" && r.Method == http.MethodGet:
		s.handleListDecisions(w, r)
	case r.URL.Path == "/api/v1/blobs/presign" && r.Method == http.MethodPost:
		s.handlePresignBlob(w, r)
	case strings.HasPrefix(r.URL.Path, "/api/v1/blobs/"):
		s.handleBlobObject(w, r)
	default:
		writeFakeAPIError(w, http.StatusNotFound, "NOT_FOUND", "not found")
	}
}

func (s *fakeNibServer) handleSubmit(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	var req struct {
		Spec           fakeTaskSpec `json:"spec"`
		IssuedAt       time.Time    `json:"issued_at,omitzero"`
		SubmitDeadline time.Time    `json:"submit_deadline,omitzero"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}

	s.mu.Lock()
	reject := s.submitReject
	rejectMessage := s.submitRejectMessage
	gate := s.submitGate
	gateAfterAccept := s.submitGateAfter
	observed := s.submitGateObserved
	canceled := s.submitGateCanceled
	dropReply := s.submitDropReply
	dropDeadline := s.submitDropAtDeadline
	s.mu.Unlock()

	if observed != nil {
		select {
		case observed <- struct{}{}:
		default:
		}
	}
	if reject {
		message := strings.TrimSpace(rejectMessage)
		if message == "" {
			message = "task submission rejected"
		}
		writeFakeAPIError(w, http.StatusConflict, "TASK_REJECTED", message)
		return
	}
	if err := validateFakeTaskSpec(req.Spec); err != nil {
		if errors.Is(err, errFakeTaskIdentity) {
			writeFakeAPIError(w, http.StatusConflict, "TASK_REJECTED", err.Error())
			return
		}
		code := "INVALID_ARGUMENT"
		if strings.Contains(err.Error(), "secret_ref") {
			code = "INVALID_SECRET_REF"
		}
		writeFakeAPIError(w, http.StatusUnprocessableEntity, code, err.Error())
		return
	}

	if gate != nil && !gateAfterAccept {
		if !waitForSubmitGate(r.Context(), gate) {
			notifyCanceled(canceled)
			return
		}
	}

	s.mu.Lock()
	if tombstoneGeneration, exists := s.tombstones[req.Spec.TaskID]; exists && tombstoneGeneration == req.Spec.Generation {
		s.mu.Unlock()
		writeFakeAPIError(w, http.StatusConflict, "TASK_REJECTED", "pre-submit cancel or pause intercepted")
		return
	}
	if existing := s.tasks[req.Spec.TaskID]; existing != nil {
		if existing.Generation != req.Spec.Generation || existing.Spec.TaskID != req.Spec.TaskID {
			s.mu.Unlock()
			writeFakeAPIError(w, http.StatusConflict, "TASK_REJECTED", "a different generation already owns this identity")
			return
		}
		status := existing.Status
		s.submissions = append(s.submissions, fakeSubmission{Spec: cloneFakeTaskSpec(req.Spec), RawBody: append([]byte(nil), rawBody...)})
		s.mu.Unlock()
		writeFakeSubmitResponse(w, req.Spec.TaskID, req.Spec.Generation, status)
		return
	}
	record := s.newTaskRecordLocked(req.Spec)
	s.tasks[req.Spec.TaskID] = record
	s.submissions = append(s.submissions, fakeSubmission{Spec: cloneFakeTaskSpec(req.Spec), RawBody: append([]byte(nil), rawBody...)})
	status := record.Status
	s.mu.Unlock()

	if gate != nil && gateAfterAccept {
		if !waitForSubmitGate(r.Context(), gate) {
			notifyCanceled(canceled)
			return
		}
		s.mu.Lock()
		if current := s.tasks[req.Spec.TaskID]; current != nil {
			status = current.Status
		}
		s.mu.Unlock()
	}
	if dropReply {
		dropFakeConnection(w)
		return
	}
	if dropDeadline > 0 {
		timer := time.NewTimer(dropDeadline)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
		case <-timer.C:
		}
		dropFakeConnection(w)
		return
	}
	writeFakeSubmitResponse(w, req.Spec.TaskID, req.Spec.Generation, status)
}

func (s *fakeNibServer) newTaskRecordLocked(spec fakeTaskSpec) *fakeTaskRecord {
	status := "QUEUED"
	var terminal *fakeTerminalReceipt
	if cfg, exists := s.submitConfigs[spec.TaskID]; exists {
		status = cfg.status
		terminal = cloneFakeTerminal(cfg.terminal)
		if status == "" && terminal != nil {
			status = terminal.Status
		}
	} else if spec.Owner.Kind == "nerv.reflex" {
		status = "SUCCEEDED"
	}
	record := &fakeTaskRecord{
		Spec:       cloneFakeTaskSpec(spec),
		Status:     status,
		Generation: spec.Generation,
		Terminal:   terminal,
	}
	if script, exists := s.statusScripts[spec.TaskID]; exists {
		record.StatusScript = append([]string(nil), script...)
	}
	return record
}

func (s *fakeNibServer) handleGetTask(w http.ResponseWriter, r *http.Request) {
	taskID, err := url.PathUnescape(strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/"))
	if err != nil || strings.TrimSpace(taskID) == "" {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_TASK_ID", "task_id is required")
		return
	}
	s.mu.Lock()
	s.getTaskCalls++
	record := s.tasks[taskID]
	if record == nil {
		s.mu.Unlock()
		writeFakeAPIError(w, http.StatusNotFound, "TASK_NOT_FOUND", "task not found")
		return
	}
	if len(record.StatusScript) > 0 && record.ScriptIndex < len(record.StatusScript) {
		record.Status = record.StatusScript[record.ScriptIndex]
		record.ScriptIndex++
	}
	snapshot := s.snapshotLocked(record)
	s.mu.Unlock()
	writeTestJSON(w, http.StatusOK, snapshot)
}

func (s *fakeNibServer) handleCancel(w http.ResponseWriter, r *http.Request) {
	taskID, err := url.PathUnescape(strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v1/tasks/"), "/cancel"))
	if err != nil || strings.TrimSpace(taskID) == "" {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_TASK_ID", "task_id is required")
		return
	}
	var req struct {
		TaskID     string `json:"task_id"`
		Generation uint64 `json:"generation"`
		Reason     string `json:"reason,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}

	s.mu.Lock()
	s.cancelCalls = append(s.cancelCalls, fakeCancelCall{TaskID: taskID, Generation: req.Generation})
	if s.cancelFailures > 0 {
		s.cancelFailures--
		s.mu.Unlock()
		writeFakeAPIError(w, http.StatusBadGateway, "TASK_SERVICE_ERROR", "injected cancel failure")
		return
	}
	record := s.tasks[taskID]
	if record == nil {
		s.tombstones[taskID] = req.Generation
		s.mu.Unlock()
		writeTestJSON(w, http.StatusOK, map[string]any{"accepted": true, "status": "CANCELED"})
		return
	}
	if req.Generation != 0 && record.Generation != req.Generation {
		status := record.Status
		s.mu.Unlock()
		writeTestJSON(w, http.StatusOK, map[string]any{"accepted": false, "status": status, "reason": "generation mismatch"})
		return
	}
	if isFakeTerminalStatus(record.Status) {
		status := record.Status
		s.mu.Unlock()
		writeTestJSON(w, http.StatusOK, map[string]any{"accepted": false, "status": status, "reason": "task already terminal"})
		return
	}
	record.Status = "CANCELED"
	record.StatusScript = nil
	s.mu.Unlock()
	writeTestJSON(w, http.StatusOK, map[string]any{"accepted": true, "status": "CANCELED"})
}

func (s *fakeNibServer) handleListDecisions(w http.ResponseWriter, r *http.Request) {
	taskID := strings.TrimSpace(r.URL.Query().Get("task_id"))
	status := strings.TrimSpace(r.URL.Query().Get("status"))
	s.mu.Lock()
	result := make([]fakeDecision, 0)
	for key, decisions := range s.decisions {
		if taskID != "" && key != taskID {
			continue
		}
		for _, decision := range decisions {
			if status != "" && !strings.EqualFold(decision.Status, status) {
				continue
			}
			copied := decision
			copied.Answer = append(json.RawMessage(nil), decision.Answer...)
			result = append(result, copied)
		}
	}
	s.mu.Unlock()
	writeTestJSON(w, http.StatusOK, map[string]any{"decisions": result})
}

func (s *fakeNibServer) handlePresignBlob(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key       string `json:"key"`
		Method    string `json:"method"`
		SHA256    string `json:"sha256,omitempty"`
		SizeBytes int64  `json:"size_bytes,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REQUEST", err.Error())
		return
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}
	if method == http.MethodDelete {
		s.mu.Lock()
		s.presignDeleteCalls++
		s.mu.Unlock()
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REQUEST", `unsupported blob method "DELETE"`)
		return
	}
	if method != http.MethodGet && method != http.MethodHead && method != http.MethodPut {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REQUEST", fmt.Sprintf("unsupported blob method %q", method))
		return
	}
	if err := validateFakeBlobKey(req.Key); err != nil {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_KEY", err.Error())
		return
	}
	s.mu.Lock()
	s.nextCapabilityID++
	token := fmt.Sprintf("cap-%d", s.nextCapabilityID)
	s.capabilities[token] = fakeBlobCapability{
		Method:    method,
		Key:       req.Key,
		SHA256:    req.SHA256,
		SizeBytes: req.SizeBytes,
	}
	s.mu.Unlock()
	target := s.server.URL + "/api/v1/blobs/" + req.Key + "?cap=" + url.QueryEscape(token)
	writeTestJSON(w, http.StatusOK, map[string]any{
		"url":        target,
		"method":     method,
		"expires_at": time.Now().Add(time.Minute).UTC(),
	})
}

func (s *fakeNibServer) handleBlobObject(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/api/v1/blobs/")
	if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodPut {
		writeFakeAPIError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
		return
	}
	if err := validateFakeBlobKey(key); err != nil {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_KEY", err.Error())
		return
	}
	token := r.URL.Query().Get("cap")
	s.mu.Lock()
	capability, ok := s.capabilities[token]
	s.mu.Unlock()
	if !ok || capability.Method != r.Method || capability.Key != key {
		writeFakeAPIError(w, http.StatusUnauthorized, "UNAUTHORIZED", "invalid or expired blob capability")
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.serveFakeBlobGet(w, key)
	case http.MethodHead:
		s.serveFakeBlobHead(w, key)
	default:
		s.serveFakeBlobPut(w, r, key, capability)
	}
}

func (s *fakeNibServer) serveFakeBlobGet(w http.ResponseWriter, key string) {
	s.mu.Lock()
	if s.blobGetFailures[key] > 0 {
		s.blobGetFailures[key]--
		s.mu.Unlock()
		writeFakeAPIError(w, http.StatusBadGateway, "BLOB_UNAVAILABLE", "injected blob get failure")
		return
	}
	data, exists := s.blobs[key]
	if exists {
		if override, overridden := s.blobOverrides[key]; overridden {
			data = override
		}
	}
	copied := append([]byte(nil), data...)
	s.mu.Unlock()
	if !exists {
		writeFakeAPIError(w, http.StatusNotFound, "BLOB_NOT_FOUND", "blob not found")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(copied)))
	w.Header().Set("X-Nib-Sha256", sha256Hex(copied))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(copied)
}

func (s *fakeNibServer) serveFakeBlobHead(w http.ResponseWriter, key string) {
	s.mu.Lock()
	data, exists := s.blobs[key]
	copied := append([]byte(nil), data...)
	s.mu.Unlock()
	if !exists {
		writeFakeAPIError(w, http.StatusNotFound, "BLOB_NOT_FOUND", "blob not found")
		return
	}
	// Pinned nib HEAD responses expose length and digest headers only and do
	// not supply Content-Type.
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(copied)))
	w.Header().Set("X-Nib-Sha256", sha256Hex(copied))
	w.WriteHeader(http.StatusOK)
}

func (s *fakeNibServer) serveFakeBlobPut(w http.ResponseWriter, r *http.Request, key string, capability fakeBlobCapability) {
	data, err := io.ReadAll(r.Body)
	if err != nil {
		writeFakeAPIError(w, http.StatusBadRequest, "INVALID_BLOB_REQUEST", err.Error())
		return
	}
	if capability.SizeBytes >= 0 && int64(len(data)) != capability.SizeBytes {
		writeFakeAPIError(w, http.StatusBadRequest, "SIZE_MISMATCH", "content length does not match presigned size")
		return
	}
	if capability.SHA256 != "" && sha256Hex(data) != capability.SHA256 {
		writeFakeAPIError(w, http.StatusBadRequest, "DIGEST_MISMATCH", "stored digest does not match presigned capability")
		return
	}
	s.mu.Lock()
	s.blobs[key] = append([]byte(nil), data...)
	delete(s.blobOverrides, key)
	s.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (s *fakeNibServer) snapshotLocked(record *fakeTaskRecord) fakeTaskSnapshot {
	return fakeTaskSnapshot{
		Found:             true,
		Spec:              cloneFakeTaskSpec(record.Spec),
		Status:            record.Status,
		Generation:        record.Generation,
		PendingDecisionID: record.PendingDecisionID,
		DecisionAnswer:    append(json.RawMessage(nil), record.DecisionAnswer...),
		Terminal:          cloneFakeTerminal(record.Terminal),
		LastAttemptReason: record.LastAttemptReason,
		Reason:            record.Reason,
	}
}

func (s *fakeNibServer) setSubmitStatusFor(taskID, status string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submitConfigs[taskID] = fakeSubmitConfig{status: status}
}

func (s *fakeNibServer) setSubmitTerminalFor(taskID, status string, terminal *fakeTerminalReceipt) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submitConfigs[taskID] = fakeSubmitConfig{status: status, terminal: cloneFakeTerminal(terminal)}
}

func (s *fakeNibServer) setStatusScript(taskID string, script []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := append([]string(nil), script...)
	s.statusScripts[taskID] = copied
	if record := s.tasks[taskID]; record != nil {
		record.StatusScript = append([]string(nil), copied...)
		record.ScriptIndex = 0
	}
}

func (s *fakeNibServer) seedTask(taskID string, record *fakeTaskRecord) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := *record
	copied.Spec = cloneFakeTaskSpec(record.Spec)
	copied.DecisionAnswer = append(json.RawMessage(nil), record.DecisionAnswer...)
	copied.Terminal = cloneFakeTerminal(record.Terminal)
	copied.StatusScript = append([]string(nil), record.StatusScript...)
	s.tasks[taskID] = &copied
}

func (s *fakeNibServer) setDecisions(taskID string, decisions []fakeDecision) {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := make([]fakeDecision, len(decisions))
	for index, decision := range decisions {
		copied[index] = decision
		copied[index].Answer = append(json.RawMessage(nil), decision.Answer...)
	}
	s.decisions[taskID] = copied
}

func (s *fakeNibServer) seedBlob(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blobs[key] = append([]byte(nil), data...)
}

func (s *fakeNibServer) setBlobGetFailure(key string, count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blobGetFailures[key] = count
}

func (s *fakeNibServer) setBlobGetOverride(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.blobOverrides[key] = append([]byte(nil), data...)
}

func (s *fakeNibServer) deleteBlob(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.blobs[key]; !exists {
		return nibadapter.ErrBlobNotFound
	}
	delete(s.blobs, key)
	delete(s.blobOverrides, key)
	return nil
}

func (s *fakeNibServer) setSubmitRejection(reject bool, message string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submitReject = reject
	s.submitRejectMessage = message
}

func (s *fakeNibServer) setCancelFailures(count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelFailures = count
}

func (s *fakeNibServer) setSubmitDropReply(drop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submitDropReply = drop
}

func (s *fakeNibServer) setSubmitDropAtDeadline(delay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submitDropAtDeadline = delay
}

func (s *fakeNibServer) setSubmitGate(gate chan struct{}, afterAccept bool, observed, canceled chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.submitGate = gate
	s.submitGateAfter = afterAccept
	s.submitGateObserved = observed
	s.submitGateCanceled = canceled
}

func (s *fakeNibServer) submissionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.submissions)
}

func (s *fakeNibServer) submissionAt(t *testing.T, index int) fakeSubmission {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < 0 || index >= len(s.submissions) {
		t.Fatalf("submission index %d out of range (have %d)", index, len(s.submissions))
	}
	submission := s.submissions[index]
	return fakeSubmission{
		Spec:    cloneFakeTaskSpec(submission.Spec),
		RawBody: append([]byte(nil), submission.RawBody...),
	}
}

func (s *fakeNibServer) taskCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.tasks)
}

func (s *fakeNibServer) liveTaskCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, record := range s.tasks {
		if !isFakeTerminalStatus(record.Status) {
			count++
		}
	}
	return count
}

func (s *fakeNibServer) taskStatus(taskID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if record := s.tasks[taskID]; record != nil {
		return record.Status
	}
	return ""
}

func (s *fakeNibServer) taskSnapshotBody(t *testing.T, taskID string) []byte {
	t.Helper()
	s.mu.Lock()
	record := s.tasks[taskID]
	if record == nil {
		s.mu.Unlock()
		t.Fatalf("task %q not found", taskID)
		return nil
	}
	snapshot := s.snapshotLocked(record)
	s.mu.Unlock()
	body, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatalf("marshal task snapshot: %v", err)
	}
	return body
}

func (s *fakeNibServer) getTaskCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getTaskCalls
}

func (s *fakeNibServer) apiRequestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.apiRequests
}

func (s *fakeNibServer) cancelCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.cancelCalls)
}

func (s *fakeNibServer) cancelCallsSnapshot() []fakeCancelCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]fakeCancelCall(nil), s.cancelCalls...)
}

func (s *fakeNibServer) decisionCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, decisions := range s.decisions {
		count += len(decisions)
	}
	return count
}

func (s *fakeNibServer) presignDeleteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.presignDeleteCalls
}

func (s *fakeNibServer) rawSubmitStatus(t *testing.T, spec fakeTaskSpec) int {
	t.Helper()
	return s.rawRequestStatus(t, http.MethodPost, "/api/v1/tasks", map[string]any{"spec": spec})
}

func (s *fakeNibServer) rawPresignDeleteStatus(t *testing.T) int {
	t.Helper()
	return s.rawRequestStatus(t, http.MethodPost, "/api/v1/blobs/presign", map[string]any{
		"key":    "ns/nerv/blobs/sha256/" + strings.Repeat("0", 64),
		"method": http.MethodDelete,
	})
}

func (s *fakeNibServer) rawRequestStatus(t *testing.T, method, path string, body any) int {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal raw request: %v", err)
	}
	req, err := http.NewRequest(method, s.server.URL+path, strings.NewReader(string(encoded)))
	if err != nil {
		t.Fatalf("build raw request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+testBearerToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("raw request %s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

type fakeSecretStore struct {
	mu       sync.Mutex
	nextID   int
	bySource map[string]string
}

func newFakeSecretStore() *fakeSecretStore {
	return &fakeSecretStore{bySource: make(map[string]string)}
}

func (s *fakeSecretStore) StoreIngressSecret(_ context.Context, name, value string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bySource == nil {
		s.bySource = make(map[string]string)
	}
	s.nextID++
	normalized := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(name), "-", "_"))
	normalized = strings.Map(func(r rune) rune {
		if (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			return r
		}
		return '_'
	}, normalized)
	source := fmt.Sprintf("NERV_%s_%d", normalized, s.nextID)
	s.bySource[source] = value
	return source, nil
}

func (s *fakeSecretStore) DeleteIngressSecret(_ context.Context, source string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.bySource, source)
	return nil
}

func (s *fakeSecretStore) value(source string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.bySource[source]
	return value, ok
}

type fakeBlobDeleter struct {
	srv *fakeNibServer
}

func (d *fakeBlobDeleter) DeleteBlob(ctx context.Context, key string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return d.srv.deleteBlob(key)
}

type fakeLocalActionRunner struct {
	mu          sync.Mutex
	executeFn   func(context.Context, spi.ActionRequest) (spi.ActionReceipt, error)
	reconcileFn func(context.Context, string, string) (spi.ActionReceipt, error)
	executes    int
	reconciles  int
	lastRef     string
}

func (*fakeLocalActionRunner) Kind() string { return "local-action-fake" }

func (r *fakeLocalActionRunner) Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	r.mu.Lock()
	r.executes++
	executeFn := r.executeFn
	r.mu.Unlock()
	if executeFn == nil {
		return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusSucceeded, ObservedAt: fixedTestNow}, nil
	}
	return executeFn(ctx, req)
}

func (r *fakeLocalActionRunner) Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	r.mu.Lock()
	r.reconciles++
	r.lastRef = remoteRef
	reconcileFn := r.reconcileFn
	r.mu.Unlock()
	if reconcileFn == nil {
		return spi.ActionReceipt{OperationID: operationID, RemoteRef: remoteRef, Status: spi.ActionStatusSucceeded, ObservedAt: fixedTestNow}, nil
	}
	return reconcileFn(ctx, operationID, remoteRef)
}

func (r *fakeLocalActionRunner) executedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.executes
}

func (r *fakeLocalActionRunner) reconcileCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reconciles
}

func (r *fakeLocalActionRunner) lastReconcileRef() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastRef
}

type fakeLocalCollectorHost struct {
	mu     sync.Mutex
	starts int
	stops  int
}

func (*fakeLocalCollectorHost) Kind() string { return "local-collector-fake" }

func (h *fakeLocalCollectorHost) Start(_ context.Context, _ spi.CollectorSpec, _ spi.EventSink) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.starts++
	return nil
}

func (h *fakeLocalCollectorHost) Stop(_ context.Context, _ string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stops++
	return nil
}

func (h *fakeLocalCollectorHost) startCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.starts
}

func validateFakeTaskSpec(spec fakeTaskSpec) error {
	if strings.TrimSpace(spec.TaskID) == "" {
		return errors.New("task_id is required")
	}
	if strings.TrimSpace(spec.Owner.Namespace) == "" || strings.TrimSpace(spec.Owner.Kind) == "" || strings.TrimSpace(spec.Owner.ID) == "" {
		return errors.New("task owner namespace, kind, and id are required")
	}
	if strings.TrimSpace(spec.Executor) == "" {
		return errors.New("executor is required")
	}
	if spec.TaskID != testTaskID(spec.Owner, spec.Generation) {
		return errFakeTaskIdentity
	}
	tolerated := false
	for _, toleration := range spec.Resources.Tolerations {
		if toleration == nibadapter.TolerationDedicatedNerv {
			tolerated = true
			break
		}
	}
	if !tolerated {
		return fmt.Errorf("task resources must tolerate %s", nibadapter.TolerationDedicatedNerv)
	}
	if len(spec.Payload) > 0 && !json.Valid(spec.Payload) {
		return errors.New("task payload must be valid JSON")
	}
	seenSecrets := make(map[string]struct{}, len(spec.SecretRefs))
	for index, ref := range spec.SecretRefs {
		if err := validateFakeSecretRef(ref); err != nil {
			return fmt.Errorf("task secret_ref %d: %w", index, err)
		}
		if _, duplicate := seenSecrets[ref.Name]; duplicate {
			return fmt.Errorf("task secret_ref %d: duplicate secret ref name", index)
		}
		seenSecrets[ref.Name] = struct{}{}
	}
	return nil
}

func validateFakeSecretRef(ref fakeSecretRef) error {
	if strings.TrimSpace(ref.Name) == "" || strings.TrimSpace(ref.Name) != ref.Name {
		return errors.New("secret_ref name must be a logical identifier")
	}
	if len(ref.Source) < 3 || len(ref.Source) > 128 || strings.TrimSpace(ref.Source) != ref.Source {
		return errors.New("secret_ref source must be an uppercase host key name")
	}
	for index := 0; index < len(ref.Source); index++ {
		value := ref.Source[index]
		if (value < 'A' || value > 'Z') && (value < '0' || value > '9') && value != '_' {
			return errors.New("secret_ref source must be an uppercase host key name")
		}
	}
	switch ref.Scope {
	case "llm_proxy", "git_cred_helper", "host_helper", "harness_env", "redact_only":
	default:
		return errors.New("secret_ref scope is not supported")
	}
	return nil
}

func validateFakeBlobKey(key string) error {
	if key == "" || strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") || strings.Contains(key, "//") {
		return errors.New("invalid blob key")
	}
	for _, segment := range strings.Split(key, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return errors.New("invalid blob key")
		}
	}
	return nil
}

func waitForSubmitGate(ctx context.Context, gate chan struct{}) bool {
	select {
	case <-gate:
		return true
	case <-ctx.Done():
		return false
	}
}

func notifyCanceled(canceled chan struct{}) {
	if canceled == nil {
		return
	}
	select {
	case canceled <- struct{}{}:
	default:
	}
}

func dropFakeConnection(w http.ResponseWriter) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		panic("fake nib: response writer does not support hijacking")
	}
	conn, _, err := hijacker.Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

func writeFakeSubmitResponse(w http.ResponseWriter, taskID string, generation uint64, status string) {
	writeTestJSON(w, http.StatusOK, map[string]any{
		"accepted":   true,
		"task_id":    taskID,
		"generation": generation,
		"status":     status,
	})
}

func writeFakeAPIError(w http.ResponseWriter, status int, code, message string) {
	writeTestJSON(w, status, map[string]string{"code": code, "message": message})
}

func isFakeTerminalStatus(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "SUCCEEDED", "FAILED", "CANCELED", "CANCELLED":
		return true
	default:
		return false
	}
}

func cloneFakeTaskSpec(spec fakeTaskSpec) fakeTaskSpec {
	copied := spec
	copied.Payload = append(json.RawMessage(nil), spec.Payload...)
	copied.Resources.Tolerations = append([]string(nil), spec.Resources.Tolerations...)
	copied.Inputs = append([]fakeArtifactRef(nil), spec.Inputs...)
	copied.SecretRefs = append([]fakeSecretRef(nil), spec.SecretRefs...)
	copied.ParentTaskIDs = append([]string(nil), spec.ParentTaskIDs...)
	if spec.RequeueOnWorkerLoss != nil {
		value := *spec.RequeueOnWorkerLoss
		copied.RequeueOnWorkerLoss = &value
	}
	return copied
}

func cloneFakeTerminal(terminal *fakeTerminalReceipt) *fakeTerminalReceipt {
	if terminal == nil {
		return nil
	}
	copied := *terminal
	copied.ArtifactRefs = append([]fakeArtifactRef(nil), terminal.ArtifactRefs...)
	return &copied
}
