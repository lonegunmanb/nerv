package sofa_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/pkg/plugin"
	"github.com/lonegunmanb/nerv/providers/sofa"
	"github.com/zclconf/go-cty/cty"
)

const (
	runsPath    = "/api/v1/runs"
	actionType  = "sofa_new_run"
	signalType  = "sofa_run_event"
	remoteHead  = "sofa.sofa_new_run:"
	opID        = "op-sofa-create"
	derivedID   = "nerv-019662440a6cef15"
	updatedAt   = "2026-07-20T08:01:00.123Z"
	updatedNext = "2026-07-20T08:02:00.123Z"
)

func TestSofaProvider_Adversarial(t *testing.T) {
	// Probe 1: create and replay, conflict lookup statuses, poll transitions, tombstones, and rate limits.
	// Probe 2: run ID validation, response quota, and credential injection and redaction.
	// Probe 3: reconcile priority, in-flight and lost replies, and cold handler status mapping.
	// Probe 4: fail closed before I/O, cursor normalization, and FIFO eviction across poller restarts.
	// Probe 5: register production schemas and compile the §5.2 and §5.6 rule shapes.
	t.Parallel()
	t.Run("create_and_replay", testCreateAndReplay)
	t.Run("create_plan_field_replay", testCreatePlanFieldReplay)
	t.Run("create_statuses", testCreateStatuses)
	t.Run("poll_transitions", testPollTransitions)
	t.Run("poll_deleted", testPollDeleted)
	t.Run("poll_retry", testPollRetry)
	t.Run("rate_limit_truncated_body", testRateLimitTruncatedBody)
	t.Run("list_envelope", testListEnvelope)
	t.Run("list_opaque_run_ids", testListOpaqueRunIDs)
	t.Run("run_id_validation", testRunIDValidation)
	t.Run("client_constructor", testClientConstructor)
	t.Run("response_body_limit", testResponseBodyLimit)
	t.Run("client_create_and_list", testClientCreateAndList)
	t.Run("native_run_metadata", testNativeRunMetadataDefaults)
	t.Run("token_redaction", testTokenRedaction)
	t.Run("transport_error_redaction", testTransportErrorRedaction)
	t.Run("reconcile_priority", testReconcilePriority)
	t.Run("reconcile_in_flight", testReconcileInFlight)
	t.Run("reconcile_cold_statuses", testReconcileColdStatuses)
	t.Run("fail_closed", testFailClosed)
	t.Run("execute_error_receipts", testExecuteErrorReceipts)
	t.Run("upload_bounds", testUploadBoundsAndCancellation)
	t.Run("cursor_fifo", testCursorFIFO)
	t.Run("fifo_in_batch_replay", testFIFOInBatchReplay)
	t.Run("cursor_normalization", testCursorNormalization)
	t.Run("nil_clock_fallback", testNilClockFallback)
	t.Run("compile_provider_rules", testCompileProviderRules)
}

type exchange struct {
	method, path  string
	status        int
	body          string
	retryAfter    string
	contentLength int
	check         func(*http.Request)
}

type script struct {
	server *httptest.Server
	mu     sync.Mutex
	calls  int
	steps  []exchange
}

func newScript(t *testing.T, steps ...exchange) *script {
	t.Helper()
	s := &script{steps: steps}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		i := s.calls
		s.calls++
		s.mu.Unlock()
		if i >= len(steps) {
			t.Errorf("unexpected HTTP request #%d: %s %s", i+1, r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		step := steps[i]
		if r.Method != step.method || r.URL.EscapedPath() != step.path || r.URL.RawQuery != "" {
			t.Errorf("request #%d = %s %s, want %s %s without a query", i+1, r.Method, r.URL, step.method, step.path)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if r.Header.Get("X-Sofa-Test-Client") != "injected" {
			t.Error("provider bypassed the injected HTTP client")
		}
		if r.Method == http.MethodPost && r.URL.Path == runsPath {
			file, _, err := r.FormFile("plan")
			if err != nil {
				t.Errorf("create request missing multipart plan field: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = file.Close()
		}
		if step.check != nil {
			step.check(r)
		}
		w.Header().Set("Content-Type", "application/json")
		if step.retryAfter != "" {
			w.Header().Set("Retry-After", step.retryAfter)
		}
		if step.contentLength > 0 {
			w.Header().Set("Content-Length", strconv.Itoa(step.contentLength))
		}
		w.WriteHeader(step.status)
		_, _ = io.WriteString(w, step.body)
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *script) requireCalls(t *testing.T, want int) {
	t.Helper()
	s.mu.Lock()
	got := s.calls
	s.mu.Unlock()
	if got != want {
		t.Errorf("HTTP request count = %d, want %d", got, want)
	}
}

func (s *script) requireDone(t *testing.T) {
	t.Helper()
	s.requireCalls(t, len(s.steps))
}

type fixtureTransport struct {
	next http.RoundTripper
	host string
}

func (x fixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "http" || r.URL.Host != x.host {
		return nil, errors.New("request left the loopback fixture")
	}
	request := r.Clone(r.Context())
	request.Header.Set("X-Sofa-Test-Client", "injected")
	return x.next.RoundTrip(request)
}

func fixtureNow() time.Time {
	return time.Date(2026, time.July, 20, 10, 5, 0, 0, time.FixedZone("test UTC+2", 2*60*60))
}

func (s *script) deps() plugin.ProviderDeps {
	client := s.server.Client()
	return plugin.ProviderDeps{
		HTTPClient: &http.Client{Timeout: 2 * time.Second, Transport: fixtureTransport{next: client.Transport, host: strings.TrimPrefix(s.server.URL, "http://")}},
		Now:        fixtureNow,
	}
}

func (s *script) config(t *testing.T, runID, tokenRef string) []byte {
	t.Helper()
	return encode(t, map[string]string{"base_url": s.server.URL + "/", "run_id": runID, "token_ref": tokenRef})
}

func (s *script) action(t *testing.T, runID string) plugin.ActionHandler {
	t.Helper()
	h, err := sofa.NewProvider().NewActionHandler(actionType, s.config(t, runID, ""), s.deps())
	if err != nil || h == nil {
		t.Fatalf("construct action handler: %v", err)
	}
	return h
}

func (s *script) poller(t *testing.T, runID string) plugin.PollFunc {
	t.Helper()
	poll, err := sofa.NewProvider().NewPoller(collectorSpec(s.config(t, runID, "")), s.deps())
	if err != nil || poll == nil {
		t.Fatalf("construct poller: %v", err)
	}
	return poll
}

func (s *script) client(t *testing.T, tokenRef string, secrets plugin.SecretResolver) *sofa.Client {
	t.Helper()
	c, err := sofa.NewClient(sofa.ClientConfig{
		BaseURL: s.server.URL + "/", TokenRef: tokenRef, Secrets: secrets, HTTPClient: s.deps().HTTPClient,
	})
	if err != nil || c == nil {
		t.Fatalf("construct client: %v", err)
	}
	return c
}

func collectorSpec(config []byte) spi.CollectorSpec {
	return spi.CollectorSpec{ID: "watch-sofa", Provider: "sofa", SignalType: signalType,
		Execution: spi.ExecutionPureNetworkIO, Guarantee: spi.DeliveryEvent, ConfigJSON: config}
}

func actionRequest(t *testing.T, planFile, runID string, envs map[string]string) spi.ActionRequest {
	t.Helper()
	payload := map[string]any{"plan_file": planFile}
	if runID != "" {
		payload["run_id"] = runID
	}
	if envs != nil {
		payload["envs"] = envs
	}
	req := spi.ActionRequest{
		Provider: "sofa", ActionType: actionType, Execution: spi.ExecutionPureNetworkIO,
		Idempotency: spi.IdempotencyIdempotent, PayloadJSON: encode(t, payload),
		Causal: plugin.CausalEnvelope{OperationID: opID, EventID: "issue-17", ResourceKey: "repo:17", PlanRevision: "rev-1", AuthzEpoch: 1},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("invalid action fixture: %v", err)
	}
	return req
}

func encode(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

const planBytes = "fixture sofaplan bytes\n"

func fixturePlan(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "slice.sofaplan")
	if err := os.WriteFile(path, []byte(planBytes), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func runBody(id, status, updated string) string {
	return fmt.Sprintf(`{"run_id":%q,"status":%q,"updated_at":%q,"plan_file":"plans/slice.sofaplan","pr_number":17}`, id, status, updated)
}

func nativeRunBody(id, status, updated string) string {
	return fmt.Sprintf(`{"run_id":%q,"namespace":"default","status":%q,"plan_blob_key":"runs/%s/plan/plan.sofaplan","plan_sha256":"abc123","created_at":"2026-07-20T08:00:00.123Z","updated_at":%q}`, id, status, id, updated)
}

func getRun(id string, status int) exchange {
	return exchange{method: http.MethodGet, path: runsPath + "/" + id, status: status,
		body: runBody(id, "RUNNING", updatedAt)}
}

func listRuns(body string) exchange {
	return exchange{method: http.MethodGet, path: runsPath, status: http.StatusOK, body: `{"runs":[` + body + `]}`}
}

func createRun(t *testing.T, code int, id, plan string, envs map[string]string) exchange {
	t.Helper()
	return exchange{method: http.MethodPost, path: runsPath, status: code, body: runBody(id, "RUNNING", updatedAt),
		check: func(r *http.Request) { checkCreateRequest(t, r, id, plan, envs) }}
}

func checkCreateRequest(t *testing.T, r *http.Request, id, plan string, envs map[string]string) {
	t.Helper()
	if r.Header.Get("Authorization") != "" {
		t.Error("unauthenticated create sent an Authorization header")
	}
	var got struct {
		RunID    string            `json:"run_id"`
		PlanFile string            `json:"plan_file"`
		Envs     map[string]string `json:"envs"`
	}
	mediaType, _, mediaErr := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mediaErr != nil || mediaType != "multipart/form-data" {
		t.Errorf("create Content-Type = %q, want multipart/form-data", r.Header.Get("Content-Type"))
		return
	}
	got.RunID = r.FormValue("run_id")
	rawEnvs := r.FormValue("envs")
	if envs == nil && strings.TrimSpace(rawEnvs) != "{}" {
		t.Errorf("create envs = %q, want {} when omitted", rawEnvs)
	}
	if err := json.Unmarshal([]byte(rawEnvs), &got.Envs); err != nil {
		t.Errorf("decode multipart envs: %v", err)
	}
	got.PlanFile = checkPlanUpload(t, r, plan)
	wantEnvs := envs
	if wantEnvs == nil {
		wantEnvs = map[string]string{}
	}
	if got.RunID != id || got.PlanFile != plan || got.Envs == nil || !maps.Equal(got.Envs, wantEnvs) {
		t.Errorf("create fields = %+v, want run_id %q, plan_file %q, and envs object %v", got, id, plan, wantEnvs)
	}
}

func checkPlanUpload(t *testing.T, r *http.Request, plan string) string {
	t.Helper()
	if r.MultipartForm == nil {
		t.Error("missing parsed multipart form")
		return ""
	}
	if parts := r.MultipartForm.File["plan_file"]; len(parts) != 0 {
		t.Error("create uploaded the archive under legacy plan_file field")
	}
	file, header, err := r.FormFile("plan")
	if err != nil {
		t.Errorf("read multipart plan field: %v", err)
		return ""
	}
	defer func() { _ = file.Close() }()
	if header.Filename != filepath.Base(plan) {
		t.Errorf("uploaded plan filename = %q, want %q", header.Filename, filepath.Base(plan))
	}
	data, err := io.ReadAll(file)
	if err != nil {
		t.Errorf("read uploaded plan: %v", err)
		return ""
	}
	if string(data) != planBytes {
		t.Error("uploaded plan bytes differ from the fixture")
		return ""
	}
	return plan
}

func requireReceipt(t *testing.T, got spi.ActionReceipt, err error, status spi.ActionStatus, ref string) {
	t.Helper()
	if err != nil {
		t.Fatalf("want action status %s for %q, got error: %v", status, ref, err)
	}
	if got.OperationID != opID || got.Status != status || (ref != "" && got.RemoteRef != ref) ||
		!got.ObservedAt.Equal(fixtureNow()) || got.ObservedAt.Location() != time.UTC {
		t.Errorf("receipt = %+v, want operation %q, status %s, ref %q when set, observed_at %s UTC",
			got, opID, status, ref, fixtureNow().UTC())
	}
}

func testCreateAndReplay(t *testing.T) {
	t.Parallel()
	plan := fixturePlan(t)
	envs := map[string]string{"ISSUE_NUMBER": "17", "REPO_URL": "https://example.invalid/仓库?name=\"nerv\""}
	s := newScript(t, createRun(t, 201, derivedID, plan, envs), createRun(t, 409, derivedID, plan, envs),
		getRun(derivedID, 200), createRun(t, 409, derivedID, plan, envs), getRun(derivedID, 403))
	h := s.action(t, "")
	req := actionRequest(t, plan, "", envs)
	first, err := h.Execute(t.Context(), req)
	_ = []any{first, err}
	// POST carries envs and a deterministic ID; a conflict must be independently verified.
	requireReceipt(t, first, err, spi.ActionStatusSucceeded, remoteHead+derivedID)
	s.requireCalls(t, 1)
	replay, err := h.Execute(t.Context(), req)
	requireReceipt(t, replay, err, spi.ActionStatusSucceeded, remoteHead+derivedID)
	s.requireCalls(t, 3)
	denied, err := h.Execute(t.Context(), req)
	requireReceipt(t, denied, err, spi.ActionStatusUnknown, "")
	s.requireDone(t)
}

func testCreatePlanFieldReplay(t *testing.T) {
	t.Parallel()
	plan := fixturePlan(t)
	s := newScript(t,
		createRun(t, http.StatusCreated, derivedID, plan, nil),
		createRun(t, http.StatusConflict, derivedID, plan, nil),
		getRun(derivedID, http.StatusOK))
	h := s.action(t, "")
	req := actionRequest(t, plan, "", nil)
	first, err := h.Execute(t.Context(), req)
	requireReceipt(t, first, err, spi.ActionStatusSucceeded, remoteHead+derivedID)
	replay, err := h.Execute(t.Context(), req)
	requireReceipt(t, replay, err, spi.ActionStatusSucceeded, remoteHead+derivedID)
	s.requireDone(t)
}

func testCreateStatuses(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		post, lookup int
		status       spi.ActionStatus
	}{
		{post: 200, status: spi.ActionStatusSucceeded},
		{post: 400, status: spi.ActionStatusFailed}, {post: 401, status: spi.ActionStatusFailed},
		{post: 403, status: spi.ActionStatusFailed}, {post: 404, status: spi.ActionStatusFailed},
		{post: 422, status: spi.ActionStatusFailed}, {post: 429}, {post: 502},
		{post: 409, lookup: 401, status: spi.ActionStatusUnknown},
		{post: 409, lookup: 404, status: spi.ActionStatusConflict},
		{post: 409, lookup: 409, status: spi.ActionStatusConflict},
		{post: 409, lookup: 422, status: spi.ActionStatusUnknown},
		{post: 409, lookup: 429}, {post: 409, lookup: 503},
	} {
		t.Run(fmt.Sprintf("post_%d_lookup_%d", tc.post, tc.lookup), func(t *testing.T) {
			t.Parallel()
			const id = "static-run"
			plan := fixturePlan(t)
			steps := []exchange{createRun(t, tc.post, id, plan, nil)}
			if tc.lookup != 0 {
				steps = append(steps, getRun(id, tc.lookup))
			}
			s := newScript(t, steps...)
			got, err := s.action(t, id).Execute(t.Context(), actionRequest(t, plan, "", nil))
			_ = []any{got, err}
			// Nil envs are an object, and status depends on which request failed.
			s.requireDone(t)
			if tc.status == "" {
				if err == nil || got.Status == spi.ActionStatusSucceeded {
					t.Fatalf("transient create failure yielded receipt %+v and error %v", got, err)
				}
				return
			}
			var ref string
			if tc.status == spi.ActionStatusSucceeded {
				ref = remoteHead + id
			}
			requireReceipt(t, got, err, tc.status, ref)
		})
	}
}

type runPayload struct {
	RunID     string    `json:"run_id"`
	Status    string    `json:"status"`
	PlanFile  string    `json:"plan_file"`
	PRNumber  int       `json:"pr_number"`
	UpdatedAt time.Time `json:"updated_at"`
}

func eventPayload(t *testing.T, event plugin.EventEnvelope) runPayload {
	t.Helper()
	if err := event.Validate(); err != nil {
		t.Fatalf("invalid envelope: %v", err)
	}
	if event.SignalType != signalType || !event.ObservedAt.Equal(fixtureNow()) {
		t.Errorf("event type/time = %q/%s, want %q/%s", event.SignalType, event.ObservedAt, signalType, fixtureNow().UTC())
	}
	var payload runPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		t.Fatalf("decode event payload: %v", err)
	}
	return payload
}

func pollCursor(t *testing.T, result plugin.PollResult, err error) string {
	t.Helper()
	if err != nil || result.NextCursor == "" || result.RetryAfter != 0 {
		t.Fatalf("want a new cursor without backoff, got %+v with error %v", result, err)
	}
	return result.NextCursor
}

func checkPollEvents(t *testing.T, result plugin.PollResult, err error, ids ...string) {
	t.Helper()
	if err != nil || len(result.Events) != len(ids) {
		t.Fatalf("poll returned %d events with error %v; want %d", len(result.Events), err, len(ids))
	}
	for i, event := range result.Events {
		if payload := eventPayload(t, event); payload.RunID != ids[i] {
			t.Errorf("event #%d run ID = %q, want %q", i+1, payload.RunID, ids[i])
		}
	}
}

func testPollTransitions(t *testing.T) {
	t.Parallel()
	const id = "run-207"
	first := getRun(id, 200)
	equivalent, terminal, refreshed := first, first, first
	equivalent.body = runBody(id, "RUNNING", "2026-07-20T10:01:00.123+02:00")
	terminal.body = runBody(id, "SUCCEEDED", updatedAt)
	refreshed.body = runBody(id, "SUCCEEDED", updatedNext)
	s := newScript(t, first, equivalent, terminal, refreshed, refreshed)
	poll := s.poller(t, id)
	initial, err := poll(t.Context(), "")
	_ = []any{initial, err}
	// Both components of the signature independently determine transitions across restarts.
	checkPollEvents(t, initial, err, id)
	cursor := pollCursor(t, initial, err)
	restarted := s.poller(t, id)
	duplicate, err := restarted(t.Context(), cursor)
	checkPollEvents(t, duplicate, err)
	if duplicate.NextCursor != "" && duplicate.NextCursor != cursor {
		t.Error("equivalent timestamp changed the cursor")
	}
	seen := map[string]bool{}
	for _, step := range []struct {
		result  plugin.PollResult
		status  string
		updated string
	}{{initial, "RUNNING", updatedAt}, {plugin.PollResult{}, "SUCCEEDED", updatedAt}, {plugin.PollResult{}, "SUCCEEDED", updatedNext}} {
		result := step.result
		if len(result.Events) == 0 {
			result, err = restarted(t.Context(), cursor)
			checkPollEvents(t, result, err, id)
			cursor = pollCursor(t, result, err)
		}
		ev := result.Events[0]
		p := eventPayload(t, ev)
		if p.Status != step.status || p.UpdatedAt.UTC().Format(time.RFC3339Nano) != step.updated ||
			p.PlanFile != "plans/slice.sofaplan" || p.PRNumber != 17 || seen[ev.EventID] {
			t.Errorf("unexpected or repeated transition %q: %+v; want %s at %s with plan and PR", ev.EventID, p, step.status, step.updated)
		}
		seen[ev.EventID] = true
	}
	duplicate, err = restarted(t.Context(), cursor)
	checkPollEvents(t, duplicate, err)
	s.requireDone(t)
}

func testPollDeleted(t *testing.T) {
	t.Parallel()
	const id = "missing-run"
	missing, live := getRun(id, 404), getRun(id, 200)
	s := newScript(t, missing, missing, live, missing, missing)
	initial, err := s.poller(t, id)(t.Context(), "")
	_ = []any{initial, err}
	// First-ever 404 is one tombstone; a live state resets deletion deduplication.
	cursor := assertDeleted(t, initial, err, id)
	poll := s.poller(t, id)
	duplicate, err := poll(t.Context(), cursor)
	checkPollEvents(t, duplicate, err)
	found, err := poll(t.Context(), cursor)
	checkPollEvents(t, found, err, id)
	if got := eventPayload(t, found.Events[0]).Status; got != "RUNNING" {
		t.Errorf("resurrected run qualified as %q, want RUNNING", got)
	}
	deleted, err := poll(t.Context(), pollCursor(t, found, err))
	cursor = assertDeleted(t, deleted, err, id)
	duplicate, err = poll(t.Context(), cursor)
	checkPollEvents(t, duplicate, err)
	s.requireDone(t)
}

func assertDeleted(t *testing.T, result plugin.PollResult, err error, id string) string {
	t.Helper()
	checkPollEvents(t, result, err, id)
	ev := result.Events[0]
	if ev.EventID != "sofa:run:"+id+":DELETED" || eventPayload(t, ev).Status != "DELETED" {
		t.Errorf("404 event = %+v, want the DELETED event for %q", ev, id)
	}
	cursor := pollCursor(t, result, err)
	decoded := decodeCursor(t, cursor)
	if decoded.Seen[id] != "DELETED" || !slices.Equal(decoded.Order, []string{id}) {
		t.Fatalf("404 cursor = %+v, want one DELETED signature for %q", decoded, id)
	}
	return cursor
}

func testPollRetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, header string
		code         int
		wait         time.Duration
	}{
		{"seconds", "7", 429, 7 * time.Second},
		{"min_seconds", "0", 429, time.Second},
		{"past_date", time.Unix(0, 0).UTC().Format(http.TimeFormat), 429, time.Second},
		{"future_date", time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat), 429, 24 * time.Hour},
		{"server_error", "", 503, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const id = "retry-run"
			step, retry := getRun(id, 200), getRun(id, tc.code)
			retry.retryAfter = tc.header
			s := newScript(t, retry, step)
			cursor := string(encode(t, wireCursor{Seen: map[string]string{id: "RUNNING|" + updatedAt}, Order: []string{id}}))
			got, err := s.poller(t, id)(t.Context(), cursor)
			_ = []any{got, err}
			// A fault returns an error and retry metadata without events or cursor advancement.
			if err == nil || got.NextCursor != "" || len(got.Events) != 0 {
				t.Fatalf("poll fault = %+v, %v; want no progress", got, err)
			}
			if tc.name == "future_date" {
				if got.RetryAfter <= time.Second {
					t.Fatalf("future HTTP-date RetryAfter = %s, want > 1s", got.RetryAfter)
				}
			} else if got.RetryAfter != tc.wait {
				t.Fatalf("RetryAfter = %s, want %s", got.RetryAfter, tc.wait)
			}
			if tc.code == 429 {
				var rl *sofa.RateLimitError
				if !errors.As(err, &rl) || rl.StatusCode != 429 || rl.RetryAfter != got.RetryAfter {
					t.Fatalf("want typed 429 with RetryAfter %s, got %v", got.RetryAfter, err)
				}
			}
			recovered, err := s.poller(t, id)(t.Context(), cursor)
			checkPollEvents(t, recovered, err)
			s.requireDone(t)
		})
	}
}

func testRateLimitTruncatedBody(t *testing.T) {
	t.Parallel()
	const id = "rate-limited"
	step := getRun(id, http.StatusTooManyRequests)
	step.retryAfter = "120"
	step.body = `{"error":"slow down"}`
	step.contentLength = len(step.body) + 64
	s := newScript(t, step)
	cursor := string(encode(t, wireCursor{Seen: map[string]string{id: "RUNNING|" + updatedAt}, Order: []string{id}}))
	got, err := s.poller(t, id)(t.Context(), cursor)
	if len(got.Events) != 0 || got.NextCursor != "" {
		t.Fatalf("429 poll progressed: %+v", got)
	}
	if got.RetryAfter != 120*time.Second {
		t.Fatalf("RetryAfter = %s, want 120s", got.RetryAfter)
	}
	var rl *sofa.RateLimitError
	if !errors.As(err, &rl) || rl.StatusCode != http.StatusTooManyRequests || rl.RetryAfter != got.RetryAfter {
		t.Fatalf("want typed 429 with RetryAfter %s, got %v", got.RetryAfter, err)
	}
	s.requireDone(t)
}

func testListEnvelope(t *testing.T) {
	t.Parallel()
	t.Run("empty", func(t *testing.T) {
		t.Parallel()
		s := newScript(t, exchange{method: http.MethodGet, path: runsPath, status: http.StatusOK, body: `{"runs":[]}`})
		got, err := s.poller(t, "")(t.Context(), "")
		checkPollEvents(t, got, err)
		state := decodeCursor(t, pollCursor(t, got, err))
		if len(state.Seen) != 0 || len(state.Order) != 0 {
			t.Fatalf("empty list cursor = %+v, want no entries", state)
		}
		s.requireDone(t)
	})
	t.Run("sorted_and_replayed", func(t *testing.T) {
		t.Parallel()
		body := runBody("z", "RUNNING", updatedAt) + "," + runBody("a", "RUNNING", updatedAt)
		s := newScript(t, listRuns(body), listRuns(body))
		first, err := s.poller(t, "")(t.Context(), "")
		checkPollEvents(t, first, err, "a", "z")
		cursor := pollCursor(t, first, err)
		second, err := s.poller(t, "")(t.Context(), cursor)
		checkPollEvents(t, second, err)
		state := decodeCursor(t, second.NextCursor)
		if state.Seen["a"] == "" || state.Seen["z"] == "" {
			t.Fatalf("replayed cursor lost entries: %+v", state)
		}
		s.requireDone(t)
	})
}

func testListOpaqueRunIDs(t *testing.T) {
	t.Parallel()
	body := nativeRunBody("run-1", "RUNNING", updatedAt) + "," + nativeRunBody("_legacy", "RUNNING", updatedAt)
	s := newScript(t, listRuns(body))
	got, err := s.poller(t, "")(t.Context(), "")
	checkPollEvents(t, got, err, "_legacy", "run-1")
	for _, event := range got.Events {
		payload := eventPayload(t, event)
		if payload.PlanFile != "" || payload.PRNumber != 0 {
			t.Errorf("native list metadata = %+v, want empty plan_file and zero pr_number", payload)
		}
	}
	s.requireDone(t)
	t.Run("get_rejects_legacy_before_http", func(t *testing.T) {
		t.Parallel()
		s := newScript(t)
		if _, err := s.client(t, "", nil).GetRun(t.Context(), "_legacy"); err == nil {
			t.Fatal("GetRun accepted a server-only list ID")
		}
		s.requireDone(t)
	})
}

func testRunIDValidation(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"../admin", "a/b", "", "a..b", "_leading", "a%2Fb", "a?b", "é", strings.Repeat("a", 129)} {
		t.Run(fmt.Sprintf("invalid_%q", id), func(t *testing.T) {
			t.Parallel()
			s := newScript(t)
			validation := sofa.ValidateRunID(id)
			_, err := s.client(t, "", nil).GetRun(t.Context(), id)
			_ = []any{validation, err}
			// Invalid IDs are rejected in the validator and at the HTTP entry point.
			if validation == nil || err == nil {
				t.Errorf("invalid run ID %q accepted: validation=%v GET=%v", id, validation, err)
			}
			s.requireDone(t)
		})
	}
	t.Run("valid_and_derived", func(t *testing.T) {
		t.Parallel()
		last := "A" + strings.Repeat("b", 124) + "._-"
		s := newScript(t, getRun(last, 200))
		got, err := s.client(t, "", nil).GetRun(t.Context(), last)
		_ = []any{got, err}
		// Valid IDs reach the server; operation IDs use the specified stable derivation.
		if err != nil || got.RunID != last || sofa.ValidateRunID(last) != nil {
			t.Fatalf("valid length-128 ID rejected: run=%+v err=%v", got, err)
		}
		if id := sofa.DeriveRunID(opID); id != derivedID || sofa.ValidateRunID(id) != nil || sofa.DeriveRunID("other-op") == id {
			t.Errorf("DeriveRunID(%q) = %q, want %q and a distinct ID for other-op", opID, id, derivedID)
		}
		s.requireDone(t)
	})
}

func testClientConstructor(t *testing.T) {
	t.Parallel()
	t.Run("reject_unsupported_scheme", func(t *testing.T) {
		_, err := sofa.NewClient(sofa.ClientConfig{BaseURL: "ftp://localhost/"})
		_ = err
		if err == nil {
			t.Fatal("ftp base URL was accepted")
		}
	})
	t.Run("normalize_http_and_https", func(t *testing.T) {
		for _, base := range []string{"http://sofa.example/", "https://sofa.example/"} {
			parsed, err := url.Parse(base)
			if err != nil {
				t.Fatal(err)
			}
			transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.URL.Scheme != parsed.Scheme || r.URL.Host != parsed.Host || r.URL.Path != runsPath+"/probe" {
					t.Errorf("normalized request URL = %s, want %s://%s%s/probe", r.URL, parsed.Scheme, parsed.Host, runsPath)
				}
				return jsonResponse(http.StatusOK, runBody("probe", "RUNNING", updatedAt)), nil
			})
			c, err := sofa.NewClient(sofa.ClientConfig{BaseURL: base, HTTPClient: &http.Client{Transport: transport}})
			if err == nil {
				_, err = c.GetRun(t.Context(), "probe")
			}
			_ = err
			if err != nil {
				t.Fatalf("accepted %s base URL failed: %v", parsed.Scheme, err)
			}
		}
	})
	t.Run("empty_uses_default_and_nil_client_works", func(t *testing.T) {
		transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.String() != sofa.DefaultBaseURL+"/api/v1/runs/probe" {
				t.Errorf("default request URL = %s", r.URL)
			}
			return jsonResponse(http.StatusOK, runBody("probe", "RUNNING", updatedAt)), nil
		})
		c, err := sofa.NewClient(sofa.ClientConfig{HTTPClient: &http.Client{Transport: transport}})
		if err == nil {
			_, err = c.GetRun(t.Context(), "probe")
		}
		_ = err
		if err != nil {
			t.Fatalf("empty base URL did not use default: %v", err)
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != runsPath+"/probe" {
				t.Errorf("nil-client request = %s %s", r.Method, r.URL.Path)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, runBody("probe", "RUNNING", updatedAt))
		}))
		defer server.Close()
		c, err = sofa.NewClient(sofa.ClientConfig{BaseURL: server.URL})
		if err == nil {
			_, err = c.GetRun(t.Context(), "probe")
		}
		if err != nil {
			t.Fatalf("nil HTTPClient request failed: %v", err)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}},
		Body: io.NopCloser(strings.NewReader(body)), Request: &http.Request{}}
}

func testClientCreateAndList(t *testing.T) {
	t.Parallel()
	plan := fixturePlan(t)
	s := newScript(t, createRun(t, http.StatusCreated, derivedID, plan, nil),
		listRuns(runBody(derivedID, "RUNNING", updatedAt)))
	c := s.client(t, "", nil)
	created, createErr := c.CreateRun(t.Context(), sofa.CreateRunRequest{RunID: derivedID, PlanFile: plan})
	listed, listErr := c.ListRuns(t.Context())
	_ = []any{created, createErr, listed, listErr}
	if createErr != nil || created.RunID != derivedID || listErr != nil || len(listed) != 1 || listed[0].RunID != derivedID {
		t.Fatalf("client create/list = %+v, %v / %+v, %v", created, createErr, listed, listErr)
	}
	s.requireDone(t)
}

func testNativeRunMetadataDefaults(t *testing.T) {
	t.Parallel()
	const id = "native-run"
	s := newScript(t, exchange{method: http.MethodGet, path: runsPath + "/" + id,
		status: http.StatusOK, body: nativeRunBody(id, "RUNNING", updatedAt)})
	info, err := s.client(t, "", nil).GetRun(t.Context(), id)
	if err != nil {
		t.Fatalf("native GetRun failed: %v", err)
	}
	wantUpdated, parseErr := time.Parse(time.RFC3339Nano, updatedAt)
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	if info.RunID != id || info.Status != "RUNNING" || !info.UpdatedAt.Equal(wantUpdated) ||
		info.PlanFile != "" || info.PRNumber != 0 {
		t.Fatalf("native RunInfo = %+v, want empty plan_file and zero pr_number", info)
	}
	s.requireDone(t)
}

func testResponseBodyLimit(t *testing.T) {
	t.Parallel()
	const limit = 4 << 20
	const id = "body-limit"
	atLimit := getRun(id, 200)
	atLimit.body += strings.Repeat(" ", limit-len(atLimit.body))
	overLimit := atLimit
	overLimit.body += " "
	s := newScript(t, atLimit, overLimit)
	c := s.client(t, "", nil)
	good, err := c.GetRun(t.Context(), id)
	_ = []any{good, err}
	// A valid response is accepted at the exact byte limit and rejected one byte over.
	if err != nil || good.RunID != id {
		t.Fatalf("response at 4 MiB failed: run=%+v err=%v", good, err)
	}
	if _, err := c.GetRun(t.Context(), id); err == nil {
		t.Error("response beyond 4 MiB was accepted")
	}
	s.requireDone(t)
}

func testTokenRedaction(t *testing.T) {
	t.Parallel()
	const token = "fixture-token-7fe6c19c"
	resolver, err := plugin.NewStaticSecretResolver(map[string]string{"sofa-token": token})
	if err != nil {
		t.Fatal(err)
	}
	for _, code := range []int{401, 500} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			t.Parallel()
			step := getRun("private-run", code)
			step.check = func(r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+token {
					t.Error("expected the injected bearer token in Authorization")
				}
			}
			step.body = `{"error":"upstream echoed ` + token + `"}`
			s := newScript(t, step)
			_, err := s.client(t, "secret.sofa-token.ref", resolver).GetRun(t.Context(), "private-run")
			_ = err
			// Upstream errors may echo the credential, but local errors must redact it.
			requireRedactedError(t, err, token)
			s.requireDone(t)
		})
	}
}

func requireRedactedError(t *testing.T, err error, secret string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected an error")
	}
	requireRedactedText(t, fmt.Sprintf("%s %v %+v %#v", err, err, err, err), secret)
}

func requireRedactedText(t *testing.T, text, secret string) {
	t.Helper()
	if strings.Contains(text, secret) {
		t.Fatal("error exposed the raw credential")
	}
}

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }

func testTransportErrorRedaction(t *testing.T) {
	t.Parallel()
	const token = "fixture-token-transport-91c2"
	resolver, err := plugin.NewStaticSecretResolver(map[string]string{"sofa-token": token})
	if err != nil {
		t.Fatal(err)
	}
	diagnostic := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		auth := r.Header.Get("Authorization")
		return nil, fmt.Errorf("diagnostic transport failure with header %s", auth)
	})
	t.Run("get_run", func(t *testing.T) {
		t.Parallel()
		c, clientErr := sofa.NewClient(sofa.ClientConfig{
			BaseURL: "http://sofa.invalid", TokenRef: "secret.sofa-token.ref", Secrets: resolver,
			HTTPClient: &http.Client{Transport: diagnostic},
		})
		if clientErr != nil {
			t.Fatal(clientErr)
		}
		_, getErr := c.GetRun(t.Context(), "run-1")
		requireRedactedError(t, getErr, token)
	})
	t.Run("execute", func(t *testing.T) {
		t.Parallel()
		plan := fixturePlan(t)
		cfg := encode(t, map[string]string{"base_url": "http://sofa.invalid", "token_ref": "secret.sofa-token.ref"})
		deps := plugin.ProviderDeps{HTTPClient: &http.Client{Transport: diagnostic}, Now: fixtureNow, Secrets: resolver}
		h, handlerErr := sofa.NewProvider().NewActionHandler(actionType, cfg, deps)
		if handlerErr != nil {
			t.Fatal(handlerErr)
		}
		receipt, execErr := h.Execute(t.Context(), actionRequest(t, plan, "", nil))
		requireRedactedError(t, execErr, token)
		if receipt.ErrorMessage == "" {
			t.Error("execute receipt omitted the error message")
		}
		requireRedactedText(t, receipt.ErrorMessage, token)
		requireErrorReceiptIdentity(t, receipt)
	})
	t.Run("body_reader", func(t *testing.T) {
		t.Parallel()
		bodyTransport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{},
				Body:       io.NopCloser(errorReader{err: fmt.Errorf("body diagnostic with %s", r.Header.Get("Authorization"))}),
				Request:    r,
			}, nil
		})
		c, clientErr := sofa.NewClient(sofa.ClientConfig{
			BaseURL: "http://sofa.invalid", TokenRef: "secret.sofa-token.ref", Secrets: resolver,
			HTTPClient: &http.Client{Transport: bodyTransport},
		})
		if clientErr != nil {
			t.Fatal(clientErr)
		}
		_, getErr := c.GetRun(t.Context(), "run-1")
		requireRedactedError(t, getErr, token)
	})
}

func testReconcilePriority(t *testing.T) {
	t.Parallel()
	const dynamic, static, explicit = "custom-1", "static-1", "explicit-1"
	plan := fixturePlan(t)
	s := newScript(t, createRun(t, 502, dynamic, plan, nil), getRun(explicit, 200), getRun(dynamic, 200),
		getRun(static, 200), getRun(derivedID, 200))
	h := s.action(t, static)
	lost, err := h.Execute(t.Context(), actionRequest(t, plan, dynamic, nil))
	_ = []any{lost, err}
	// After OutcomeLost, remoteRef outranks the in-process ID, which outranks static and derived IDs.
	if err == nil || lost.Status == spi.ActionStatusSucceeded {
		t.Fatalf("502 yielded a settled action: %+v with error %v", lost, err)
	}
	s.requireCalls(t, 1)
	for _, bad := range []string{"sofa.sofa_new_run:../bad", "wrong:1", remoteHead, " "} {
		got, err := h.Reconcile(t.Context(), opID, bad)
		requireReceipt(t, got, err, spi.ActionStatusUnknown, "")
		s.requireCalls(t, 1)
	}
	got, err := h.Reconcile(t.Context(), opID, remoteHead+explicit)
	requireReceipt(t, got, err, spi.ActionStatusSucceeded, remoteHead+explicit)
	got, err = h.Reconcile(t.Context(), opID, "")
	requireReceipt(t, got, err, spi.ActionStatusSucceeded, remoteHead+dynamic)
	got, err = s.action(t, static).Reconcile(t.Context(), opID, "")
	requireReceipt(t, got, err, spi.ActionStatusSucceeded, remoteHead+static)
	got, err = s.action(t, "").Reconcile(t.Context(), opID, "")
	requireReceipt(t, got, err, spi.ActionStatusSucceeded, remoteHead+derivedID)
	s.requireDone(t)
}

func testReconcileInFlight(t *testing.T) {
	t.Parallel()
	const id = "in-flight"
	entered, release, getEntered := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var postOnce, releaseOnce, getOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	plan := fixturePlan(t)
	post := createRun(t, 502, id, plan, nil)
	check := post.check
	post.check = func(r *http.Request) {
		check(r)
		postOnce.Do(func() { close(entered) })
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}
	get := getRun(id, 200)
	get.check = func(*http.Request) { getOnce.Do(func() { close(getEntered) }) }
	s := newScript(t, post, get)
	h := s.action(t, "static-in-flight")
	req := actionRequest(t, plan, id, nil)
	done := make(chan error, 1)
	go func() {
		_, err := h.Execute(t.Context(), req)
		done <- err
	}()
	select {
	case <-entered:
	case earlyErr := <-done:
		if earlyErr == nil {
			t.Fatal("Execute returned without error before the POST entered the server")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("POST did not enter handler")
	}
	reconcileCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	reconciled := make(chan struct {
		receipt spi.ActionReceipt
		err     error
	}, 1)
	go func() {
		receipt, err := h.Reconcile(reconcileCtx, opID, "")
		reconciled <- struct {
			receipt spi.ActionReceipt
			err     error
		}{receipt, err}
	}()
	select {
	case <-getEntered:
		// The GET reached the fixture while POST remains held at release.
	case <-reconcileCtx.Done():
		unblock()
		t.Fatalf("Reconcile did not reach GET while POST was blocked: %v", reconcileCtx.Err())
	}
	unblock()
	out := <-reconciled
	requireReceipt(t, out.receipt, out.err, spi.ActionStatusSucceeded, remoteHead+id)
	if err := <-done; err == nil {
		t.Error("POST 502 should report OutcomeLost after concurrent reconciliation")
	}
	s.requireDone(t)
}

func testReconcileColdStatuses(t *testing.T) {
	t.Parallel()
	for _, source := range []struct{ name, runID, cfgID, ref string }{
		{"remote", "from-ref", "from-config", remoteHead + "from-ref"},
		{"static", "from-config", "from-config", ""},
		{"derived", derivedID, "", ""},
	} {
		for _, tc := range []struct {
			code   int
			status spi.ActionStatus
		}{
			{200, spi.ActionStatusSucceeded}, {404, spi.ActionStatusFailed},
			{401, spi.ActionStatusUnknown}, {403, spi.ActionStatusUnknown}, {429, ""}, {503, ""},
		} {
			t.Run(fmt.Sprintf("%s_%d", source.name, tc.code), func(t *testing.T) {
				t.Parallel()
				s := newScript(t, getRun(source.runID, tc.code))
				got, err := s.action(t, source.cfgID).Reconcile(t.Context(), opID, source.ref)
				_ = []any{got, err}
				// A fresh handler uses exactly one read at the selected ID and maps the status.
				s.requireDone(t)
				if tc.status == "" {
					if err == nil || got.Status == spi.ActionStatusSucceeded {
						t.Fatalf("transient reconcile failure yielded receipt %+v and error %v", got, err)
					}
					return
				}
				var ref string
				if tc.status == spi.ActionStatusSucceeded {
					ref = remoteHead + source.runID
				}
				requireReceipt(t, got, err, tc.status, ref)
			})
		}
	}
}

func testFailClosed(t *testing.T) {
	t.Parallel()
	t.Run("complex_offload", func(t *testing.T) {
		t.Parallel()
		s := newScript(t)
		req := actionRequest(t, "slice.sofaplan", "", nil)
		req.Execution = spi.ExecutionComplexOffload
		got, err := s.action(t, "").Execute(t.Context(), req)
		requireErrorReceiptIdentity(t, got)
		// Complex work fails closed before any HTTP I/O.
		if !errors.Is(err, spi.ErrNibRequired) {
			t.Errorf("complex execution error = %v, want ErrNibRequired", err)
		}
		s.requireDone(t)
	})
	t.Run("invalid_action_payload", func(t *testing.T) {
		t.Parallel()
		for _, payload := range []string{`{"run_id":"valid"}`, `{"plan_file":"slice.sofaplan","run_id":"../bad"}`, `{`} {
			t.Run(payload, func(t *testing.T) {
				t.Parallel()
				s := newScript(t)
				req := actionRequest(t, "slice.sofaplan", "", nil)
				req.PayloadJSON = []byte(payload)
				got, err := s.action(t, "static-fallback").Execute(t.Context(), req)
				requireErrorReceiptIdentity(t, got)
				// Invalid payload is rejected before posting or falling back to the configured ID.
				if err == nil {
					t.Error("invalid action payload was accepted")
				}
				s.requireDone(t)
			})
		}
	})
	t.Run("invalid_token_config", testBadTokenConfig)
	t.Run("invalid_static_run_id", func(t *testing.T) {
		t.Parallel()
		s := newScript(t)
		p, cfg, deps := sofa.NewProvider(), s.config(t, "../bad", ""), s.deps()
		_, actionErr := p.NewActionHandler(actionType, cfg, deps)
		_, pollErr := p.NewPoller(collectorSpec(cfg), deps)
		_ = []any{actionErr, pollErr}
		// Both provider constructors validate a specified run ID.
		if actionErr == nil || pollErr == nil {
			t.Errorf("invalid run_id constructor errors: action=%v, poller=%v", actionErr, pollErr)
		}
		s.requireDone(t)
	})
	t.Run("invalid_cursor", func(t *testing.T) {
		t.Parallel()
		s := newScript(t)
		got, err := s.poller(t, "run-207")(t.Context(), `{"seen":`)
		_ = []any{got, err}
		// Malformed JSON must never be accepted as an empty cursor.
		if err == nil || len(got.Events) != 0 || got.NextCursor != "" {
			t.Errorf("bad cursor yielded %+v, %v", got, err)
		}
		s.requireDone(t)
	})
}

func requireErrorReceiptIdentity(t *testing.T, got spi.ActionReceipt) {
	t.Helper()
	if got.OperationID != opID || !got.ObservedAt.Equal(fixtureNow()) || got.ObservedAt.Location() != time.UTC {
		t.Errorf("error receipt identity = %+v, want operation %q observed_at %s UTC", got, opID, fixtureNow().UTC())
	}
}

func testExecuteErrorReceipts(t *testing.T) {
	t.Parallel()
	s := newScript(t)
	got, err := s.action(t, "").Execute(t.Context(), actionRequest(t, "", "", nil))
	if err == nil {
		t.Fatal("blank plan_file was accepted")
	}
	requireErrorReceiptIdentity(t, got)
	if got.Status == "" || got.Status == spi.ActionStatusSucceeded {
		t.Errorf("blank plan_file receipt status = %q, want a non-succeeded status", got.Status)
	}
	s.requireDone(t)
}

func testUploadBoundsAndCancellation(t *testing.T) {
	t.Parallel()
	t.Run("canceled_before_file_access", func(t *testing.T) {
		t.Parallel()
		s := newScript(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := s.client(t, "", nil).CreateRun(ctx, sofa.CreateRunRequest{
			RunID: "run-canceled", PlanFile: filepath.Join(t.TempDir(), "missing.sofaplan"),
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CreateRun error = %v, want context.Canceled", err)
		}
		s.requireDone(t)
	})
	t.Run("oversized_sparse_file_rejected", func(t *testing.T) {
		t.Parallel()
		s := newScript(t)
		path := filepath.Join(t.TempDir(), "oversized.sofaplan")
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := file.Truncate(sofa.MaxPlanUploadBytes + 1); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		_, err = s.client(t, "", nil).CreateRun(t.Context(), sofa.CreateRunRequest{
			RunID: "run-oversized", PlanFile: path,
		})
		if err == nil {
			t.Fatal("oversized sparse plan was accepted")
		}
		s.requireDone(t)
	})
}

func testBadTokenConfig(t *testing.T) {
	t.Parallel()
	const token = "fixture-token-367b13"
	resolver, err := plugin.NewStaticSecretResolver(map[string]string{"sofa-token": token})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, ref string
		resolver  plugin.SecretResolver
	}{
		{"malformed_ref", "secret." + token + ".not-ref", resolver},
		{"missing_resolver", "secret.sofa-token.ref", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newScript(t)
			p, cfg, deps := sofa.NewProvider(), s.config(t, "", tc.ref), s.deps()
			deps.Secrets = tc.resolver
			_, clientErr := sofa.NewClient(sofa.ClientConfig{
				BaseURL: s.server.URL, TokenRef: tc.ref, Secrets: tc.resolver, HTTPClient: deps.HTTPClient,
			})
			_, actionErr := p.NewActionHandler(actionType, cfg, deps)
			_, pollErr := p.NewPoller(collectorSpec(cfg), deps)
			_ = []any{clientErr, actionErr, pollErr}
			// Reject token config at construction without HTTP I/O or disclosure.
			for _, err := range []error{clientErr, actionErr, pollErr} {
				requireRedactedError(t, err, token)
			}
			s.requireDone(t)
		})
	}
}

type wireCursor struct {
	Seen  map[string]string `json:"seen"`
	Order []string          `json:"order"`
}

func decodeCursor(t *testing.T, raw string) wireCursor {
	t.Helper()
	var cursor wireCursor
	if err := json.Unmarshal([]byte(raw), &cursor); err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	unique := make(map[string]bool, len(cursor.Order))
	for _, id := range cursor.Order {
		if _, ok := cursor.Seen[id]; !ok || unique[id] {
			t.Fatalf("cursor order has a missing or duplicate run ID %q", id)
		}
		unique[id] = true
	}
	if len(cursor.Order) != len(cursor.Seen) {
		t.Fatalf("cursor has %d ordered IDs for %d signatures", len(cursor.Order), len(cursor.Seen))
	}
	return cursor
}

func testCursorFIFO(t *testing.T) {
	t.Parallel()
	const capacity = 4096
	const runningSig = "RUNNING|" + updatedAt
	const successSig = "SUCCEEDED|" + updatedAt
	initial := wireCursor{Seen: map[string]string{"run-1": runningSig}, Order: []string{"run-1"}}
	// Leave one free slot at production capacity. Prefill via the persisted cursor instead of thousands of requests.
	for i := range capacity - 2 {
		id := fmt.Sprintf("filler-%04d", i)
		initial.Seen[id] = runningSig
		initial.Order = append(initial.Order, id)
	}
	s := newScript(t, listRuns(runBody("run-1", "SUCCEEDED", updatedAt)),
		listRuns(runBody("run-2", "RUNNING", updatedAt)), listRuns(runBody("run-3", "RUNNING", updatedAt)),
		listRuns(runBody("run-2", "RUNNING", updatedAt)))
	cursor := string(encode(t, initial))
	changed, err := s.poller(t, "")(t.Context(), cursor)
	_ = []any{changed, err}
	// Changing a signature cannot consume a new slot or move the FIFO head.
	checkPollEvents(t, changed, err, "run-1")
	cursor = pollCursor(t, changed, err)
	state := decodeCursor(t, cursor)
	if !slices.Equal(state.Order, initial.Order) || state.Seen["run-1"] != successSig {
		t.Fatal("updated run moved or duplicated its FIFO entry, or its signature was not updated")
	}
	filled, err := s.poller(t, "")(t.Context(), cursor)
	checkPollEvents(t, filled, err, "run-2")
	cursor = pollCursor(t, filled, err)
	state = decodeCursor(t, cursor)
	wantFilled := append(slices.Clone(initial.Order), "run-2")
	if !slices.Equal(state.Order, wantFilled) || state.Seen["run-1"] != successSig || state.Seen["run-2"] != runningSig {
		t.Fatal("adding a run into the last free slot evicted or clobbered an existing run")
	}
	added, err := s.poller(t, "")(t.Context(), cursor)
	checkPollEvents(t, added, err, "run-3")
	cursor = pollCursor(t, added, err)
	state = decodeCursor(t, cursor)
	if !slices.Equal(state.Order, append(wantFilled[1:], "run-3")) || state.Seen["run-2"] != runningSig || state.Seen["run-3"] != runningSig {
		t.Fatal("overflow did not evict only the FIFO head while retaining run-2 and run-3")
	}
	again, err := s.poller(t, "")(t.Context(), cursor)
	checkPollEvents(t, again, err)
	s.requireDone(t)
}

func testFIFOInBatchReplay(t *testing.T) {
	t.Parallel()
	const capacity = 4096
	const runningSig = "RUNNING|" + updatedAt
	initial := wireCursor{Seen: map[string]string{"b": runningSig, "z": runningSig}, Order: []string{"b"}}
	rows := make([]string, 0, capacity)
	rows = append(rows, runBody("b", "RUNNING", updatedAt))
	for i := 1; i <= capacity-2; i++ {
		id := fmt.Sprintf("c%04d", i)
		initial.Seen[id] = runningSig
		initial.Order = append(initial.Order, id)
		rows = append(rows, runBody(id, "RUNNING", updatedAt))
	}
	initial.Order = append(initial.Order, "z")
	if len(initial.Order) != capacity || len(initial.Seen) != capacity {
		t.Fatalf("prefill cursor has %d order/%d seen, want %d", len(initial.Order), len(initial.Seen), capacity)
	}
	body := runBody("a", "RUNNING", updatedAt) + "," + strings.Join(rows, ",")
	s := newScript(t, listRuns(body))
	got, err := s.poller(t, "")(t.Context(), string(encode(t, initial)))
	checkPollEvents(t, got, err, "a")
	state := decodeCursor(t, pollCursor(t, got, err))
	if len(state.Order) != capacity || len(state.Seen) != capacity {
		t.Fatalf("cursor size = %d order/%d seen, want %d", len(state.Order), len(state.Seen), capacity)
	}
	if _, ok := state.Seen["b"]; ok {
		t.Error("original FIFO head b was not evicted")
	}
	if state.Seen["z"] != runningSig || state.Seen["a"] != runningSig {
		t.Fatalf("cursor lost retained/new entries: z=%q a=%q", state.Seen["z"], state.Seen["a"])
	}
	wantOrder := make([]string, 0, capacity)
	for i := 1; i <= capacity-2; i++ {
		wantOrder = append(wantOrder, fmt.Sprintf("c%04d", i))
	}
	wantOrder = append(wantOrder, "z", "a")
	if !slices.Equal(state.Order, wantOrder) {
		t.Fatalf("FIFO order after in-batch eviction differs from expected retained order")
	}
	s.requireDone(t)
}

func testCursorNormalization(t *testing.T) {
	t.Parallel()
	const first = "run-1"
	initial := wireCursor{Seen: map[string]string{first: "RUNNING|" + updatedAt}, Order: []string{"ghost", first, first}}
	body := runBody("run-3", "RUNNING", updatedAt) + "," + runBody(first, "RUNNING", updatedAt) + "," + runBody("run-2", "RUNNING", updatedAt)
	s := newScript(t, listRuns(body), listRuns(body), listRuns(runBody(first, "RUNNING", updatedAt)))
	result, err := s.poller(t, "")(t.Context(), string(encode(t, initial)))
	normalized, normalizedErr := s.poller(t, "")(t.Context(), pollCursor(t, result, err))
	emptyResult, emptyErr := s.poller(t, "")(t.Context(), `{}`)
	_ = []any{result, err, normalized, normalizedErr, emptyResult, emptyErr}
	// Loaded order is normalized without replay and new runs are observed in ID order.
	checkPollEvents(t, result, err, "run-2", "run-3")
	state := decodeCursor(t, pollCursor(t, result, err))
	want := []string{first, "run-2", "run-3"}
	if !slices.Equal(state.Order, want) {
		t.Errorf("normalized order = %v, want %v", state.Order, want)
	}
	checkPollEvents(t, normalized, normalizedErr)
	checkPollEvents(t, emptyResult, emptyErr, first)
	emptyState := decodeCursor(t, pollCursor(t, emptyResult, emptyErr))
	if emptyState.Seen[first] == "" || len(emptyState.Order) != len(emptyState.Seen) {
		t.Fatalf("empty cursor did not reload run-1 consistently: %+v", emptyState)
	}
	s.requireDone(t)
}

const watchSLA = `
signal "sofa_run_event" "run_status" {}

reflex "sofa_new_run" "dispatch_to_sofa" {
  on        = signal.sofa_run_event.run_status
  when      = self.event.status == "SUCCEEDED"
  plan_file = "./plans/slice.sofaplan"
  envs      = { UPSTREAM_RUN_ID = self.event.run_id }
}

gate "sofa_run_sla" {
  key_by = string
  on "started" {
    from = reflex.sofa_new_run.dispatch_to_sofa.succeeded
    key  = self.event.run_id
  }
  on "terminal" {
    from = signal.sofa_run_event.run_status
    key  = self.event.run_id
    when = contains(["SUCCEEDED", "FAILED", "CANCELED", "DELETED"], self.event.status)
  }
  merge {
    terminal_at = max_time(on.terminal.updated_at)
  }
  derived {
    in_progress = terminal_at == null
  }
}

timeout "sofa_delivery_overdue" {
  while = gate.sofa_run_sla.in_progress
  after = "2h"
}
`

const watchChain = `
nerv {
  retire "chained_ok" {
    on = reflex.sofa_new_run.start_slice_208.succeeded
  }
  retire "upstream_aborted" {
    on   = signal.sofa_run_event.watch_207
    when = contains(["FAILED", "CANCELED", "DELETED"], self.event.status)
  }
}

signal "sofa_run_event" "watch_207" {
  run_id = "run-207"
}

reflex "sofa_new_run" "start_slice_208" {
  on        = signal.sofa_run_event.watch_207
  when      = self.event.status == "SUCCEEDED"
  plan_file = "./plans/slice-208.sofaplan"
  envs      = { UPSTREAM_RUN_ID = self.event.run_id }
}
`

func testCompileProviderRules(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, source, signalName, actionName string
		retireRules, timeouts                int
	}{
		{"section_5_2_sla", watchSLA, "run_status", "dispatch_to_sofa", 0, 1},
		{"section_5_6_chain", watchChain, "watch_207", "start_slice_208", 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			loaded, parseDiags, err := lang.LoadSourceBytes(tc.name+".nerv.hcl", []byte(tc.source))
			if err != nil || parseDiags.HasErrors() {
				t.Fatalf("invalid HCL fixture: %v; %v", err, parseDiags)
			}
			p, registry, schemas := sofa.NewProvider(), plugin.NewRegistry(), lang.NewSchemaRegistry()
			if p.Name() != "sofa" {
				t.Fatalf("provider name = %q, want sofa", p.Name())
			}
			registerErr := registry.Register(p)
			schemaErr := registry.RegisterSchemas(schemas)
			plan, diags, err := lang.CompileModule(loaded, schemas, lang.ValidateOptions{})
			_ = []any{registerErr, schemaErr, plan, diags, err}
			// The registered production schemas compile the SLA and once-only retire rules.
			if registerErr != nil || schemaErr != nil || err != nil || diags.HasErrors() || plan == nil {
				t.Fatalf("register and compile: provider=%v schemas=%v compile=%v diagnostics=%v", registerErr, schemaErr, err, diags)
			}
			assertSchemas(t, p, schemas)
			if plan.NibRequired || len(plan.Signals) != 1 || len(plan.Reflexes) != 1 ||
				len(plan.RetireRules) != tc.retireRules || len(plan.Timeouts) != tc.timeouts {
				t.Fatalf("wrong compiled rule shape: %+v", plan)
			}
			if plan.Signals[0].Address != "signal."+signalType+"."+tc.signalName ||
				plan.Reflexes[0].Address != "reflex."+actionType+"."+tc.actionName ||
				plan.Reflexes[0].Idempotency != spi.IdempotencyIdempotent {
				t.Errorf("wrong signal/reflex nodes: %+v / %+v", plan.Signals[0], plan.Reflexes[0])
			}
		})
	}
}

func assertSchemas(t *testing.T, p plugin.Provider, schemas *lang.SchemaRegistry) {
	t.Helper()
	if len(p.Schemas()) != 2 {
		t.Errorf("provider exports %d schemas, want 2", len(p.Schemas()))
	}
	for _, tc := range []struct {
		kind    lang.BlockKind
		name    string
		attrs   map[string]cty.Type
		outputs map[string]cty.Type
	}{
		{lang.KindSignal, signalType,
			map[string]cty.Type{"run_id": cty.String, "base_url": cty.String, "token_ref": cty.String},
			map[string]cty.Type{"run_id": cty.String, "status": cty.String, "plan_file": cty.String, "pr_number": cty.Number, "updated_at": cty.String}},
		{lang.KindReflex, actionType,
			map[string]cty.Type{"plan_file": cty.String, "envs": cty.Map(cty.String), "run_id": cty.String, "base_url": cty.String, "token_ref": cty.String},
			map[string]cty.Type{"run_id": cty.String}},
	} {
		schema, ok := schemas.Lookup(tc.kind, tc.name)
		if !ok || schema.Validate() != nil || schema.Provider != "sofa" || schema.Execution != spi.ExecutionPureNetworkIO {
			t.Fatalf("missing or invalid registered schema for %s/%s: %+v", tc.kind, tc.name, schema)
		}
		for name, typ := range tc.attrs {
			attr := schema.Attributes[name]
			if !attr.Type.Equals(typ) || attr.Required != (name == "plan_file") || attr.SecretRef != (name == "token_ref") {
				t.Errorf("%s attribute %q = %+v; want type %s and matching required/secret flags", tc.name, name, attr, typ.FriendlyName())
			}
		}
		for name, typ := range tc.outputs {
			if !schema.Outputs[name].Equals(typ) {
				t.Errorf("%s output %q missing or wrong type; want %s", tc.name, name, typ.FriendlyName())
			}
		}
	}
}

func testNilClockFallback(t *testing.T) {
	t.Parallel()
	const id = "nil-clock"
	s := newScript(t, getRun(id, 200))
	deps := s.deps()
	deps.Now = nil
	poll, err := sofa.NewProvider().NewPoller(collectorSpec(s.config(t, id, "")), deps)
	if err != nil {
		t.Fatalf("construct nil-clock poller: %v", err)
	}
	result, pollErr := poll(t.Context(), "")
	_ = []any{result, pollErr}
	if pollErr != nil || len(result.Events) != 1 || result.Events[0].ObservedAt.IsZero() {
		t.Fatalf("nil-clock poll = %+v, %v; want one event with non-zero ObservedAt", result, pollErr)
	}
	if err := result.Events[0].Validate(); err != nil {
		t.Fatalf("nil-clock event invalid: %v", err)
	}
	s.requireDone(t)
}
