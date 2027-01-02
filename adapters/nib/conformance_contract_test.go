package nibadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	nibtask "github.com/lonegunmanb/sofa/nib/actor/task"
	nibclient "github.com/lonegunmanb/sofa/nib/client"
	nibmodel "github.com/lonegunmanb/sofa/nib/model"
	"github.com/lonegunmanb/sofa/nib/worker/executor"
)

func TestNibExecutorConformanceFencing(t *testing.T) {
	f := newNibExecutorFixture(t)
	before := f.childLaunches()
	cases := []struct {
		name     string
		assigned func() executor.AssignedTask
	}{
		{
			name: "spec_task_id_mismatch",
			assigned: func() executor.AssignedTask {
				return executor.AssignedTask{
					TaskID:     f.taskID,
					Generation: taskGeneration,
					LeaseID:    nibConformanceLeaseID,
					Spec: nibmodel.TaskSpec{
						TaskID:     "mismatched-spec-task",
						Executor:   nervExecutor,
						Generation: taskGeneration,
						Payload:    bytes.Clone(f.taskInput),
					},
				}
			},
		},
		{
			name: "payload_task_id_mismatch",
			assigned: func() executor.AssignedTask {
				return executor.AssignedTask{
					TaskID:     "mismatched-payload-task",
					Generation: taskGeneration,
					LeaseID:    nibConformanceLeaseID,
					Spec: nibmodel.TaskSpec{
						TaskID:     "mismatched-payload-task",
						Executor:   nervExecutor,
						Generation: taskGeneration,
						Payload:    bytes.Clone(f.taskInput),
					},
				}
			},
		},
		{
			name: "generation_mismatch",
			assigned: func() executor.AssignedTask {
				return executor.AssignedTask{
					TaskID:     f.taskID,
					Generation: taskGeneration + 1,
					LeaseID:    nibConformanceLeaseID,
					Spec: nibmodel.TaskSpec{
						TaskID:     f.taskID,
						Executor:   nervExecutor,
						Generation: taskGeneration + 1,
						Payload:    bytes.Clone(f.taskInput),
					},
				}
			},
		},
		{
			name: "malformed_payload",
			assigned: func() executor.AssignedTask {
				return executor.AssignedTask{
					TaskID:     f.taskID,
					Generation: taskGeneration,
					LeaseID:    nibConformanceLeaseID,
					Spec: nibmodel.TaskSpec{
						TaskID:     f.taskID,
						Executor:   nervExecutor,
						Generation: taskGeneration,
						Payload:    json.RawMessage(`{"task_id":`),
					},
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			outcome, err := f.registry.Execute(t.Context(), tc.assigned(), f.runtime)
			if err == nil || outcome.Status != "" {
				t.Fatalf("Execute() = outcome %+v err %v, want rejected without outcome", outcome, err)
			}
			if got := f.childLaunches(); got != before {
				t.Fatalf("rejected task launched %d child(ren)", got-before)
			}
		})
	}
}

func TestNibExecutorInteractionFencing(t *testing.T) {
	f := newNibExecutorFixture(t)
	f.executor.RegisterInteraction(f.interactTaskID, taskGeneration, nibConformanceLeaseID, f.session)
	defer f.executor.UnregisterInteraction(f.interactTaskID)
	base := InteractionRequest{
		TaskID:        f.interactTaskID,
		Generation:    taskGeneration,
		LeaseID:       nibConformanceLeaseID,
		InteractionID: nibConformanceInteractionID,
		Channel:       "nerv",
		Method:        "probe",
		PayloadJSON:   []byte(`{"question":"ready"}`),
	}
	emit := func(InteractionEvent) error { return nil }
	for _, tc := range []struct {
		name string
		edit func(*InteractionRequest)
	}{
		{name: "wrong_generation", edit: func(req *InteractionRequest) { req.Generation++ }},
		{name: "wrong_lease", edit: func(req *InteractionRequest) { req.LeaseID = "other-lease" }},
		{name: "unknown_task", edit: func(req *InteractionRequest) { req.TaskID = "unknown-task" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := base
			tc.edit(&req)
			if err := f.executor.Interact(t.Context(), req, emit); err == nil {
				t.Fatal("Interact() accepted a fenced request")
			}
			if res := f.executor.Resources(f.interactTaskID); res.Goroutines != 0 {
				t.Fatalf("fenced interaction left %d goroutine(s)", res.Goroutines)
			}
		})
	}
}

func TestAdapterInteractTaskSynchronousEnvelope(t *testing.T) {
	var requests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/tasks/sync-task/interact" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(nibclient.InteractTaskResponse{
			InteractionID: "sync-1",
			Events: []nibclient.InteractEvent{{
				InteractionID: "sync-1",
				EventType:     "delta",
				Payload:       json.RawMessage(`"one"`),
			}},
			Terminal: &nibclient.InteractEvent{
				InteractionID: "sync-1",
				EventType:     "completed",
				Terminal:      true,
			},
		})
	}))
	defer srv.Close()
	adapter, err := New(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	var events []InteractionEvent
	err = adapter.InteractTask(t.Context(), "sync-task", InteractionRequest{
		InteractionID: "sync-1",
		Method:        "probe",
	}, nil, func(ev InteractionEvent) error {
		events = append(events, ev)
		return nil
	})
	if err != nil {
		t.Fatalf("InteractTask() error = %v", err)
	}
	if requests != 1 || len(events) != 2 || !events[1].Terminal {
		t.Fatalf("requests=%d events=%+v, want one request with delta and terminal", requests, events)
	}
	if err := adapter.InteractTask(t.Context(), "sync-task", InteractionRequest{Method: " "}, nil, func(InteractionEvent) error { return nil }); err == nil {
		t.Fatal("InteractTask() accepted a blank method")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := adapter.InteractTask(canceled, "sync-task", InteractionRequest{Method: "probe"}, nil, func(InteractionEvent) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled InteractTask() error = %v, want context.Canceled", err)
	}
	if requests != 1 {
		t.Fatalf("invalid requests reached server: %d", requests)
	}
}

// QC-001 + QC-006: an ordinary task submitted through Adapter.TaskRunner is
// named for the registered "nerv" executor, its exact submitted payload reaches
// execution, and its successful JSON result is published and fetched back as a
// verified result.json artifact.
func TestNibExecutorOffloadSubmissionAndResultArtifact(t *testing.T) {
	f := newNibExecutorFixture(t)
	payload := []byte(`{"mode":"success","nonce":"exact-payload-123"}`)
	req := newNibConformanceTaskRequest("offload-success-op", 10*time.Second, payload)
	result, err := f.adapter.TaskRunner().RunTask(t.Context(), req)
	if err != nil {
		t.Fatalf("RunTask() error = %v", err)
	}
	if result.Status != spi.TaskStatusSucceeded {
		t.Fatalf("RunTask() status = %s message=%q, want succeeded", result.Status, result.ErrorMessage)
	}
	submissions := f.server.submissionsSnapshot()
	if len(submissions) != 1 {
		t.Fatalf("HTTP submissions = %d, want exactly 1", len(submissions))
	}
	submission := submissions[0]
	if submission.Executor != nervExecutor {
		t.Fatalf("HTTP submission executor = %q, want %q", submission.Executor, nervExecutor)
	}
	expectedTaskID := NativeTaskID(kindTask, req.OperationID)
	if submission.Spec.TaskID != expectedTaskID {
		t.Fatalf("HTTP submission task_id = %q, want %q", submission.Spec.TaskID, expectedTaskID)
	}
	if !bytes.Contains(submission.Spec.Payload, payload) {
		t.Fatalf("HTTP submission payload %s does not contain exact payload %s", submission.Spec.Payload, payload)
	}
	execRequests := f.sandbox.execStreamRequests()
	if len(execRequests) != 1 {
		t.Fatalf("worker executions = %d, want 1", len(execRequests))
	}
	if !bytes.Equal(execRequests[0].Stdin, submission.Spec.Payload) {
		t.Fatalf("executor received different wire payload than submitted")
	}
	if got := f.executor.LaunchCount(); got != 1 {
		t.Fatalf("child launches = %d, want 1", got)
	}
	if len(f.server.presignSnapshot()) == 0 || len(f.server.blobRequestSnapshot()) == 0 {
		t.Fatalf("result artifact was not fetched through the presigned blob store")
	}
	var decoded map[string]any
	if err := json.Unmarshal(result.OutputJSON, &decoded); err != nil {
		t.Fatalf("result output is not valid JSON: %v (%s)", err, result.OutputJSON)
	}
	if decoded["ok"] != true {
		t.Fatalf("result output ok = %v, want true", decoded["ok"])
	}
	if !bytes.Contains(result.OutputJSON, []byte(`"nonce":"exact-payload-123"`)) {
		t.Fatalf("result output did not echo the exact submitted payload: %s", result.OutputJSON)
	}
}

func TestNibExecutorOffloadRequiresRegisteredBinding(t *testing.T) {
	f := newNibConformanceFixture(t, nibConformanceFixtureOptions{})
	req := newNibConformanceTaskRequest("unregistered-op", 5*time.Second, []byte(`{"mode":"success"}`))
	result, err := f.adapter.TaskRunner().RunTask(t.Context(), req)
	if err != nil {
		t.Fatalf("RunTask() returned transport error: %v", err)
	}
	if result.Status != spi.TaskStatusFailed {
		t.Fatalf("RunTask() status = %s, want failed without a registered executor", result.Status)
	}
	if !strings.Contains(result.ErrorMessage, "unknown executor") {
		t.Fatalf("RunTask() error = %q, want unknown executor", result.ErrorMessage)
	}
	if got := f.executor.LaunchCount(); got != 0 {
		t.Fatalf("unregistered executor launched %d child(ren)", got)
	}
	submissions := f.server.submissionsSnapshot()
	if len(submissions) != 1 || submissions[0].Executor != nervExecutor {
		t.Fatalf("HTTP submissions = %+v, want one nerv submission", submissions)
	}
}

func TestNibExecutorOffloadRejectsBrokenSubmission(t *testing.T) {
	f := newNibExecutorFixture(t)
	f.server.setRejectSubmit(true)
	req := newNibConformanceTaskRequest("rejected-op", 5*time.Second, []byte(`{"mode":"success"}`))
	_, err := f.adapter.TaskRunner().RunTask(t.Context(), req)
	if err == nil {
		t.Fatal("RunTask() accepted a rejected submission")
	}
	if got := f.executor.LaunchCount(); got != 0 {
		t.Fatalf("rejected submission launched %d child(ren)", got)
	}
}

// QC-003: the trusted probe injects the conformance sentinels into real
// pre-scrub child diagnostics independently of child env inheritance, and the
// public logs, receipt, and error omit them while preserving nonsecret markers.
func TestNibExecutorSecretProbeRedaction(t *testing.T) {
	f := newNibExecutorFixture(t)
	sentinels := map[string]string{
		"NIB_CONFORMANCE_TOKEN":   "conformance-synthetic-value-0",
		"NIB_CONFORMANCE_API_KEY": "conformance-synthetic-value-1",
		"NIB_CONFORMANCE_SECRET":  "conformance-synthetic-value-2",
	}
	for key, value := range sentinels {
		t.Setenv(key, value)
	}
	t.Setenv("NIB_CONFORMANCE_PLAIN", "preserved")
	receipt, err := f.executeTask(t.Context(), f.taskInput)
	if err == nil || receipt == nil || receipt.Status != nibmodel.TaskStatusFailed {
		t.Fatalf("valid probe receipt=%+v err=%v, want failed receipt and error", receipt, err)
	}
	preScrub := string(f.sandbox.preScrubBytes())
	if !strings.Contains(preScrub, nibConformanceNonsecret) {
		t.Fatalf("pre-scrub diagnostics missing nonsecret marker: %q", preScrub)
	}
	for key, sentinel := range sentinels {
		if !strings.Contains(preScrub, sentinel) {
			t.Fatalf("pre-scrub diagnostics missing %s sentinel %q", key, sentinel)
		}
	}
	env := f.childEnvironment()
	if !containsEnvEntry(env, "NIB_CONFORMANCE_PLAIN=preserved") {
		t.Fatalf("actual child env missing plain control: %v", env)
	}
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		if _, secret := sentinels[name]; secret {
			t.Errorf("actual child env inherited secret key %q", name)
		}
		for key, sentinel := range sentinels {
			if strings.Contains(value, sentinel) {
				t.Errorf("actual child env leaked %s sentinel in %q", key, name)
			}
		}
	}
	logs := string(f.executor.Logs())
	if !strings.Contains(logs, "probe started") || !strings.Contains(logs, nibConformanceNonsecret) {
		t.Fatalf("public logs missing nonsecret diagnostics: %q", logs)
	}
	receiptJSON, marshalErr := json.Marshal(receipt)
	if marshalErr != nil {
		t.Fatalf("marshal receipt: %v", marshalErr)
	}
	if !strings.Contains(err.Error(), nibConformanceNonsecret) {
		t.Fatalf("public error missing nonsecret diagnostic: %q", err.Error())
	}
	for key, sentinel := range sentinels {
		if strings.Contains(logs, sentinel) {
			t.Errorf("public logs leaked %s sentinel", key)
		}
		if strings.Contains(string(receiptJSON), sentinel) {
			t.Errorf("public receipt leaked %s sentinel", key)
		}
		if strings.Contains(err.Error(), sentinel) {
			t.Errorf("public error leaked %s sentinel", key)
		}
	}
}

func containsEnvEntry(env []string, want string) bool {
	for _, entry := range env {
		if entry == want {
			return true
		}
	}
	return false
}

// QC-004: replaying the activation of an older generation must not reopen it
// as the owner's current task.
func TestNibTerminalNotifierStaleActivationReplay(t *testing.T) {
	sink := newNibConformanceTerminalSink()
	notifier := NewTerminalNotifierWithEffect(sink.apply)
	owner := OwnerRef{Namespace: "conformance", Kind: "fixture", ID: "owner"}
	nibOwner := nibmodel.OwnerRef{Namespace: owner.Namespace, Kind: owner.Kind, ID: owner.ID}
	oldID := nibmodel.TaskID(nibOwner, 1)
	currentID := nibmodel.TaskID(nibOwner, 2)
	notifier.Activate(owner, oldID, 1)
	notifier.Activate(owner, currentID, 2)
	notifier.Activate(owner, oldID, 1)
	notifier.Notify(owner, TerminalReceipt{
		TaskID: oldID, Generation: 1, Status: string(nibmodel.TaskStatusSucceeded),
	})
	notifier.Notify(owner, TerminalReceipt{
		TaskID: currentID, Generation: 2, Status: string(nibmodel.TaskStatusSucceeded),
	})
	if got := sink.count(owner, oldID, 1); got != 0 {
		t.Fatalf("stale generation fired %d effect(s), want 0", got)
	}
	if got := sink.count(owner, currentID, 2); got != 1 {
		t.Fatalf("current generation fired %d effect(s), want 1", got)
	}
	snapshot := notifier.Snapshot(owner)
	if got := snapshot[oldID]; got.Status != string(nibmodel.TaskStatusRunning) || got.TerminalEffects != 0 {
		t.Fatalf("stale generation observation = %+v, want running with zero effects", got)
	}
	if got := snapshot[currentID]; got.Status != string(nibmodel.TaskStatusSucceeded) || got.TerminalEffects != 1 {
		t.Fatalf("current generation observation = %+v, want succeeded with one effect", got)
	}
}

// QC-010: the independent effect sink observes every emitted key, including
// unknown tasks and wrong generations, while production state stays unchanged.
func TestNibTerminalNotifierIndependentSinkSeesForbiddenEffects(t *testing.T) {
	sink := newNibConformanceTerminalSink()
	adapter, err := New(Config{BaseURL: "http://127.0.0.1:1", TerminalEffect: sink.apply})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	notifier := adapter.TerminalNotifier()
	owner := nibmodel.OwnerRef{Namespace: "conformance", Kind: "fixture", ID: "owner"}
	sibling := nibmodel.OwnerRef{Namespace: "conformance", Kind: "fixture", ID: "sibling"}
	currentID := nibmodel.TaskID(owner, 2)
	unknownID := nibmodel.TaskID(owner, 3)
	siblingID := nibmodel.TaskID(sibling, 1)
	adapter.activateTaskNotification(owner, currentID, 2)
	adapter.activateTaskNotification(sibling, siblingID, 1)
	before := notifier.Snapshot(ownerRefFromNib(owner))
	siblingBefore := notifier.Snapshot(ownerRefFromNib(sibling))
	adapter.adoptTerminalNotification(owner, nibtask.TerminalReceipt{
		TaskID: unknownID, Generation: 3, Status: nibmodel.TaskStatusSucceeded,
	})
	adapter.adoptTerminalNotification(owner, nibtask.TerminalReceipt{
		TaskID: currentID, Generation: 1, Status: nibmodel.TaskStatusSucceeded,
	})
	if got := sink.total(); got != 0 {
		t.Fatalf("forbidden terminal delivery emitted %d effect(s): %+v", got, sink.keys())
	}
	if keys := sink.keys(); len(keys) != 0 {
		t.Fatalf("independent sink recorded forbidden keys: %+v", keys)
	}
	if got := notifier.Snapshot(ownerRefFromNib(owner)); !maps.Equal(got, before) {
		t.Fatalf("forbidden terminal delivery mutated owner state: got %+v, want %+v", got, before)
	}
	if got := notifier.Snapshot(ownerRefFromNib(sibling)); !maps.Equal(got, siblingBefore) {
		t.Fatalf("forbidden terminal delivery mutated sibling state: got %+v, want %+v", got, siblingBefore)
	}
}

// QC-002: terminal effects are fed by the real submission and authenticated
// terminal-poll boundaries, and replayed terminal receipts remain idempotent.
func TestNibTerminalNotifierProductionTaskLifecycle(t *testing.T) {
	sink := newNibConformanceTerminalSink()
	f := newNibConformanceFixture(t, nibConformanceFixtureOptions{
		terminalEffect: sink.apply,
		mountExecutor:  true,
	})
	req := newNibConformanceTaskRequest("notifier-lifecycle-op", 10*time.Second, []byte(`{"mode":"success"}`))
	result, err := f.adapter.TaskRunner().RunTask(t.Context(), req)
	if err != nil {
		t.Fatalf("RunTask() error = %v", err)
	}
	if result.Status != spi.TaskStatusSucceeded {
		t.Fatalf("RunTask() status = %s message=%q, want succeeded", result.Status, result.ErrorMessage)
	}
	owner := ownerRefFromNib(taskOwner(req.OperationID))
	taskID := NativeTaskID(kindTask, req.OperationID)
	if got := sink.count(owner, taskID, taskGeneration); got != 1 {
		t.Fatalf("terminal effects after accepted task = %d, want 1 (sink=%+v)", got, sink.keys())
	}
	record, ok := f.server.taskSnapshot(taskID)
	if !ok || record.Terminal == nil {
		t.Fatalf("loopback terminal receipt missing for %q", taskID)
	}
	f.adapter.adoptTerminalNotification(taskOwner(req.OperationID), *record.Terminal)
	f.adapter.adoptTerminalNotification(taskOwner(req.OperationID), *record.Terminal)
	if got := sink.count(owner, taskID, taskGeneration); got != 1 {
		t.Fatalf("replayed terminal receipt fired %d effect(s), want 1", got)
	}
}

func TestNibTerminalNotifierEffectAndFencing(t *testing.T) {
	sink := newNibConformanceTerminalSink()
	adapter, err := New(Config{
		BaseURL:        "http://127.0.0.1:1",
		TerminalEffect: sink.apply,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	notifier := adapter.TerminalNotifier()
	owner := OwnerRef{Namespace: "nerv", Kind: "nerv.task", ID: "op-1"}
	finished := time.Unix(100, 0).UTC()
	notifier.Activate(owner, "task-1", 1)
	notifier.Activate(owner, "task-2", 2)
	notifier.Notify(owner, TerminalReceipt{TaskID: "task-1", Generation: 1, Status: string(nibmodel.TaskStatusSucceeded)})
	notifier.Notify(owner, TerminalReceipt{TaskID: "task-2", Generation: 1, Status: string(nibmodel.TaskStatusSucceeded)})
	if got := sink.count(owner, "task-1", 1) + sink.count(owner, "task-2", 1); got != 0 {
		t.Fatalf("fenced receipts invoked %d effect(s)", got)
	}
	notifier.Notify(owner, TerminalReceipt{
		TaskID: "task-2", Generation: 2, Status: string(nibmodel.TaskStatusSucceeded), FinishedAt: finished,
	})
	notifier.Notify(owner, TerminalReceipt{
		TaskID: "task-2", Generation: 2, Status: string(nibmodel.TaskStatusSucceeded), FinishedAt: finished,
	})
	notifier.Activate(owner, "task-2", 2)
	notifier.Activate(owner, "task-1", 1)
	snapshot := notifier.Snapshot(owner)
	settled := snapshot["task-2"]
	if sink.count(owner, "task-2", 2) != 1 || settled.TerminalEffects != 1 ||
		settled.Status != string(nibmodel.TaskStatusSucceeded) || !settled.FinishedAt.Equal(finished) {
		t.Fatalf("settled task-2 = %+v sink=%d", settled, sink.count(owner, "task-2", 2))
	}
	if snapshot["task-1"].Status != string(nibmodel.TaskStatusRunning) {
		t.Fatalf("stale activation changed task-1 = %+v", snapshot["task-1"])
	}
	snapshot["task-2"] = TaskObservation{Status: "MUTATED"}
	if notifier.Snapshot(owner)["task-2"].Status != string(nibmodel.TaskStatusSucceeded) {
		t.Fatal("Snapshot() returned a mutable alias")
	}
}

func TestNibTerminalNotifierConcurrentEffectExactlyOnce(t *testing.T) {
	sink := newNibConformanceTerminalSink()
	notifier := NewTerminalNotifierWithEffect(sink.apply)
	owner := OwnerRef{Namespace: "nerv", Kind: "nerv.task", ID: "op-concurrent"}
	notifier.Activate(owner, "task-1", 1)
	receipt := TerminalReceipt{TaskID: "task-1", Generation: 1, Status: string(nibmodel.TaskStatusFailed)}
	start := make(chan struct{})
	done := make(chan struct{}, 2)
	for range 2 {
		go func() {
			<-start
			notifier.Notify(owner, receipt)
			done <- struct{}{}
		}()
	}
	close(start)
	<-done
	<-done
	if got := sink.count(owner, "task-1", 1); got != 1 {
		t.Fatalf("concurrent duplicate invoked %d effect(s), want 1", got)
	}
	if got := notifier.Snapshot(owner)["task-1"]; got.Status != string(nibmodel.TaskStatusFailed) || got.TerminalEffects != 1 {
		t.Fatalf("snapshot = %+v, want failed with one effect", got)
	}
}

// QC-005: expired assignments fail before launch and live assignments stop at
// the earliest of the absolute deadline and timeout budget.
func TestNibExecutorEnforcesTaskDeadline(t *testing.T) {
	t.Run("expired_before_launch", func(t *testing.T) {
		f := newNibExecutorFixture(t)
		spec := f.buildTaskSpec(t, "deadline-expired-op", []byte(`{"mode":"success"}`), 5*time.Second, time.Now().Add(-10*time.Second))
		before := f.executor.LaunchCount()
		outcome, err := f.registry.Execute(t.Context(), executor.AssignedTask{
			TaskID: spec.TaskID, Generation: taskGeneration, Attempt: 1, LeaseID: nibConformanceLeaseID, Spec: spec,
		}, f.runtime)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expired task error = %v, want context.DeadlineExceeded", err)
		}
		if outcome.Status != nibmodel.TaskStatusFailed {
			t.Fatalf("expired task outcome = %+v, want failed", outcome)
		}
		if got := f.executor.LaunchCount(); got != before {
			t.Fatalf("expired task launched %d child(ren)", got-before)
		}
		if got := f.sandbox.liveChildrenCount(); got != 0 {
			t.Fatalf("expired task left %d child(ren)", got)
		}
	})
	t.Run("absolute_deadline_bounds_running_probe", func(t *testing.T) {
		f := newNibExecutorFixture(t)
		timeout := 5 * time.Second
		remaining := 250 * time.Millisecond
		spec := f.buildTaskSpec(
			t,
			"deadline-running-op",
			[]byte(`{"mode":"block"}`),
			timeout,
			time.Now().Add(remaining-timeout),
		)
		before := f.executor.LaunchCount()
		started := time.Now()
		outcome, err := f.registry.Execute(context.Background(), executor.AssignedTask{
			TaskID: spec.TaskID, Generation: taskGeneration, Attempt: 1, LeaseID: nibConformanceLeaseID, Spec: spec,
		}, f.runtime)
		elapsed := time.Since(started)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("short-deadline task error = %v, want context.DeadlineExceeded", err)
		}
		if outcome.Status != nibmodel.TaskStatusFailed {
			t.Fatalf("short-deadline outcome = %+v, want failed", outcome)
		}
		if got := f.executor.LaunchCount(); got != before+1 {
			t.Fatalf("short-deadline task launches = %d, want 1", got-before)
		}
		if got := f.sandbox.execStartCount(); got != 1 {
			t.Fatalf("short-deadline exec starts = %d, want 1", got)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("short-deadline task took %s, want prompt stop near deadline", elapsed)
		}
		if got := f.sandbox.liveChildrenCount(); got != 0 {
			t.Fatalf("short-deadline task left %d child(ren)", got)
		}
	})
}

type blockingAfterEmitSession struct {
	released chan struct{}
	once     sync.Once
}

func (s *blockingAfterEmitSession) Interact(
	ctx context.Context,
	req InteractionRequest,
	emit func(InteractionEvent) error,
) error {
	defer s.once.Do(func() { close(s.released) })
	if err := emit(InteractionEvent{
		InteractionID: req.InteractionID,
		EventType:     "delta",
		PayloadJSON:   []byte(`"one"`),
	}); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

// QC-007: a downstream emit failure cancels the pump context before waiting
// for the session and never cancels the caller's parent context.
func TestNibExecutorInteractionEmitErrorCancelsSession(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve executable: %v", err)
	}
	exec, err := NewExecutor(ExecutorConfig{Command: executable})
	if err != nil {
		t.Fatalf("NewExecutor() error = %v", err)
	}
	session := &blockingAfterEmitSession{released: make(chan struct{})}
	exec.RegisterInteraction("emit-error-task", 1, "lease-1", session)
	parent, parentCancel := context.WithCancel(context.Background())
	defer parentCancel()
	done := make(chan error, 1)
	go func() {
		done <- exec.Interact(parent, InteractionRequest{
			TaskID: "emit-error-task", Generation: 1, LeaseID: "lease-1", InteractionID: "i-1", Method: "probe",
		}, func(InteractionEvent) error {
			return io.ErrClosedPipe
		})
	}()
	select {
	case got := <-done:
		if !errors.Is(got, io.ErrClosedPipe) {
			t.Fatalf("Interact() error = %v, want io.ErrClosedPipe", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Interact() did not return after downstream emit failure")
	}
	select {
	case <-session.released:
	case <-time.After(2 * time.Second):
		t.Fatal("interaction session was not released after emit failure")
	}
	if parent.Err() != nil {
		t.Fatalf("parent context was canceled: %v", parent.Err())
	}
	if res := exec.Resources("emit-error-task"); res.Goroutines != 0 {
		t.Fatalf("emit failure left %d goroutine(s)", res.Goroutines)
	}
}

// QC-008: resolved runtime secrets never reach the child environment, even
// when resolved from a custom nonreserved host source key.
func TestNibExecutorRuntimeSecretExcludedFromChildEnv(t *testing.T) {
	f := newNibExecutorFixture(t)
	const (
		secretKey   = "NERV_TASK_CREDENTIAL"
		secretValue = "synthetic-runtime-secret-42"
		controlKey  = "NERV_PLAIN_CONTROL"
		controlVal  = "plain-control-value"
	)
	t.Setenv(secretKey, secretValue)
	t.Setenv(controlKey, controlVal)
	f.runtime.secrets.setExtraValues([]string{secretValue})
	receipt, err := f.executeTask(t.Context(), f.taskInput)
	if err == nil || receipt == nil {
		t.Fatalf("worker execution receipt=%+v err=%v, want failed probe", receipt, err)
	}
	env := f.childEnvironment()
	foundControl := false
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		if name == secretKey || strings.Contains(value, secretValue) {
			t.Errorf("actual child env leaked resolved runtime secret: %q", entry)
		}
		if entry == controlKey+"="+controlVal {
			foundControl = true
		}
	}
	if !foundControl {
		t.Fatalf("actual child env missing plain control %q: %v", controlKey, env)
	}
}

// QC-009: read-only execution runs through the nib sandbox boundary, preserves
// host state, and fails closed when sandbox capability is absent.
func TestNibExecutorReadOnlySandboxBoundary(t *testing.T) {
	t.Run("executes_through_sandbox_and_preserves_host", func(t *testing.T) {
		f := newNibExecutorFixture(t)
		marker := fmt.Sprintf("nib-sandbox-host-marker-%d", time.Now().UnixNano())
		hostDir, err := os.Getwd()
		if err != nil {
			t.Fatalf("os.Getwd() error = %v", err)
		}
		hostMarker := filepath.Join(hostDir, marker)
		defer func() { _ = os.Remove(hostMarker) }()
		payload, err := json.Marshal(map[string]any{"mode": "write", "marker": marker})
		if err != nil {
			t.Fatalf("marshal payload: %v", err)
		}
		spec := f.buildTaskSpec(t, "sandbox-write-op", payload, 10*time.Second, time.Now())
		outcome, err := f.registry.Execute(t.Context(), executor.AssignedTask{
			TaskID: spec.TaskID, Generation: taskGeneration, Attempt: 1, LeaseID: nibConformanceLeaseID, Spec: spec,
		}, f.runtime)
		if err != nil || outcome.Status != nibmodel.TaskStatusSucceeded {
			t.Fatalf("sandboxed execution outcome=%+v err=%v, want succeeded", outcome, err)
		}
		if _, statErr := os.Stat(hostMarker); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("read-only task mutated host workspace marker %q: %v", hostMarker, statErr)
		}
		creates := f.sandbox.sandboxCreateRequests()
		if len(creates) != 1 {
			t.Fatalf("sandbox create requests = %d, want 1", len(creates))
		}
		if creates[0].Runtime != "container" || creates[0].Network != "none" || creates[0].Labels["nerv.task"] != spec.TaskID {
			t.Fatalf("sandbox create request = %+v, want container read-only isolation", creates[0])
		}
		containers := f.sandbox.containerCreateRequests()
		if len(containers) != 1 || containers[0].Image != "nib-conformance-image" {
			t.Fatalf("container create requests = %+v, want one sandbox image container", containers)
		}
		created, removed, destroyed := f.sandbox.lifecycleCounts()
		if created != 1 || removed != 1 || destroyed != 1 {
			t.Fatalf("sandbox lifecycle created=%d removed=%d destroyed=%d, want 1/1/1", created, removed, destroyed)
		}
		if _, statErr := os.Stat(filepath.Join(f.sandbox.scratchRoot, "sandbox-1")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("sandbox scratch directory survived teardown: %v", statErr)
		}
	})
	t.Run("fails_closed_without_sandbox_capability", func(t *testing.T) {
		f := newNibExecutorFixture(t)
		spec := f.buildTaskSpec(t, "sandbox-missing-op", []byte(`{"mode":"success"}`), 10*time.Second, time.Now())
		before := f.executor.LaunchCount()
		runtimeWithoutSandbox := &nibConformanceRuntime{
			artifacts: f.artifacts,
			secrets:   newNibConformanceSecretSource(),
		}
		outcome, err := f.registry.Execute(t.Context(), executor.AssignedTask{
			TaskID: spec.TaskID, Generation: taskGeneration, Attempt: 1, LeaseID: nibConformanceLeaseID, Spec: spec,
		}, runtimeWithoutSandbox)
		if err == nil || !strings.Contains(err.Error(), "sandbox") {
			t.Fatalf("missing sandbox error = %v, want read-only sandbox failure", err)
		}
		if outcome.Status != "" {
			t.Fatalf("missing sandbox outcome = %+v, want zero outcome", outcome)
		}
		if got := f.executor.LaunchCount(); got != before {
			t.Fatalf("missing sandbox launched %d child(ren)", got-before)
		}
	})
}

// QC-011: child diagnostics drain into a bounded redacting sink instead of an
// unbounded buffer, and truncation is observable.
func TestNibExecutorBoundsChildDiagnostics(t *testing.T) {
	const limit = 256
	f := newNibConformanceFixture(t, nibConformanceFixtureOptions{mountExecutor: true, maxLogBytes: limit})
	spec := f.buildTaskSpec(t, "log-flood-op", []byte(`{"mode":"flood","bytes":16384}`), 10*time.Second, time.Now())
	outcome, err := f.registry.Execute(t.Context(), executor.AssignedTask{
		TaskID: spec.TaskID, Generation: taskGeneration, Attempt: 1, LeaseID: nibConformanceLeaseID, Spec: spec,
	}, f.runtime)
	if err == nil || outcome.Status != nibmodel.TaskStatusFailed {
		t.Fatalf("flood outcome=%+v err=%v, want failed child", outcome, err)
	}
	logs := f.executor.Logs()
	if len(logs) > limit {
		t.Fatalf("retained logs = %d bytes, want <= %d", len(logs), limit)
	}
	if !bytes.Contains(logs, []byte("truncated")) {
		t.Fatalf("retained logs missing truncation indicator: %q", logs)
	}
	if raw := f.sandbox.preScrubBytes(); len(raw) < 16384 {
		t.Fatalf("pre-scrub diagnostics = %d bytes, want flood > cap", len(raw))
	}
	if got := f.sandbox.liveChildrenCount(); got != 0 {
		t.Fatalf("flood child still live: %d", got)
	}
}

// QC-015: the production execution boundary binds the interaction session and
// retires it at settlement; no manual RegisterInteraction is involved.
func TestNibExecutorInteractionSessionLifecycle(t *testing.T) {
	f := newNibExecutorFixture(t)
	spec := f.buildTaskSpec(t, "lifecycle-gate-op", []byte(`{"mode":"gate"}`), 30*time.Second, time.Now())
	f.server.registerRunningTask(spec, nibConformanceLeaseID, 1)
	taskCtx, taskCancel := context.WithCancel(context.Background())
	defer taskCancel()
	outcomeCh := make(chan executor.Outcome, 1)
	execErrCh := make(chan error, 1)
	before := f.sandbox.execStartCount()
	go func() {
		outcome, err := f.registry.Execute(taskCtx, executor.AssignedTask{
			TaskID: spec.TaskID, Generation: taskGeneration, Attempt: 1, LeaseID: nibConformanceLeaseID, Spec: spec,
		}, f.runtime)
		f.server.settleTask(spec.TaskID, outcome, err)
		outcomeCh <- outcome
		execErrCh <- err
	}()
	waitForState(t, 5*time.Second, func() bool {
		return f.sandbox.execStartCount() > before
	}, "gate task child start")
	firstEvent := make(chan InteractionEvent, 1)
	streamDone := make(chan error, 1)
	go func() {
		streamDone <- f.adapter.InteractTask(t.Context(), spec.TaskID, InteractionRequest{
			Generation:    taskGeneration,
			Attempt:       1,
			LeaseID:       nibConformanceLeaseID,
			InteractionID: "lifecycle-1",
			Channel:       "nerv",
			Method:        "probe",
			PayloadJSON:   []byte(`{"question":"ready"}`),
			Stream:        true,
		}, nil, func(ev InteractionEvent) error {
			select {
			case firstEvent <- ev:
			default:
			}
			return nil
		})
	}()
	select {
	case first := <-firstEvent:
		if first.EventType != "delta" || first.Terminal || first.InteractionID != "lifecycle-1" {
			t.Fatalf("first event = %+v, want nonterminal delta for lifecycle-1", first)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("interaction did not emit an event while the task was active")
	}
	calls := f.server.interactSnapshot()
	if len(calls) != 1 {
		t.Fatalf("interaction requests = %d, want 1", len(calls))
	}
	if calls[0].TaskID != spec.TaskID || calls[0].Generation != taskGeneration || calls[0].InteractionID != "lifecycle-1" {
		t.Fatalf("interaction request = %+v, want task=%q generation=%d interaction=lifecycle-1", calls[0], spec.TaskID, taskGeneration)
	}
	if !strings.Contains(calls[0].Accept, "text/event-stream") {
		t.Fatalf("streaming InteractTask Accept = %q, want text/event-stream", calls[0].Accept)
	}
	f.session.finish()
	select {
	case err := <-streamDone:
		if err != nil {
			t.Fatalf("interaction stream error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("interaction stream did not finish")
	}
	if err := os.WriteFile(f.childGatePath, []byte("release"), 0o600); err != nil {
		t.Fatalf("release task gate: %v", err)
	}
	select {
	case outcome := <-outcomeCh:
		if outcome.Status != nibmodel.TaskStatusSucceeded {
			t.Fatalf("settled outcome = %+v, want succeeded", outcome)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("task did not settle after releasing gate")
	}
	if err := <-execErrCh; err != nil {
		t.Fatalf("production execution error = %v", err)
	}
	err := f.adapter.InteractTask(t.Context(), spec.TaskID, InteractionRequest{
		Generation:    taskGeneration,
		LeaseID:       nibConformanceLeaseID,
		InteractionID: "lifecycle-2",
		Method:        "probe",
		Stream:        true,
	}, nil, func(InteractionEvent) error { return nil })
	if err == nil {
		t.Fatal("interaction succeeded after task settlement")
	}
	err = f.executor.Interact(t.Context(), InteractionRequest{
		TaskID: spec.TaskID, LeaseID: nibConformanceLeaseID, Method: "probe",
	}, func(InteractionEvent) error { return nil })
	if !errors.Is(err, executor.ErrUnsupportedCapability) {
		t.Fatalf("settled task interaction error = %v, want ErrUnsupportedCapability", err)
	}
}

type reusableBufferSession struct {
	payload     []byte
	overwrite   []byte
	overwritten chan struct{}
}

func (s *reusableBufferSession) Interact(
	ctx context.Context,
	req InteractionRequest,
	emit func(InteractionEvent) error,
) error {
	copy(s.payload, `"frame-one-01"`)
	if err := emit(InteractionEvent{
		InteractionID: req.InteractionID,
		EventType:     "delta",
		PayloadJSON:   s.payload,
	}); err != nil {
		return err
	}
	copy(s.payload, s.overwrite)
	close(s.overwritten)
	return emit(InteractionEvent{
		InteractionID: req.InteractionID,
		EventType:     "completed",
		Terminal:      true,
	})
}

// QC-016: an interaction event owns detached payload bytes before the session
// is allowed to reuse its buffer.
func TestNibExecutorInteractionPayloadOwnership(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve executable: %v", err)
	}
	exec, err := NewExecutor(ExecutorConfig{Command: executable})
	if err != nil {
		t.Fatalf("NewExecutor() error = %v", err)
	}
	session := &reusableBufferSession{
		payload:     make([]byte, len(`"frame-one-01"`)),
		overwrite:   []byte(`"frame-two-02"`),
		overwritten: make(chan struct{}),
	}
	exec.RegisterInteraction("payload-owner-task", 1, "lease-1", session)
	adapter := newNibExecutorAdapter(exec)
	observed := make(chan []byte, 1)
	terminal := false
	err = adapter.Interact(t.Context(), executor.InteractRequest{
		TaskID:        "payload-owner-task",
		LeaseID:       "lease-1",
		InteractionID: "reuse-1",
		Method:        "probe",
	}, func(ev executor.InteractEvent) error {
		if ev.Terminal {
			terminal = true
			return nil
		}
		<-session.overwritten
		observed <- append([]byte(nil), ev.PayloadJSON...)
		return nil
	})
	if err != nil {
		t.Fatalf("Interact() error = %v", err)
	}
	if !terminal {
		t.Fatal("interaction did not deliver a terminal event")
	}
	got := <-observed
	if string(got) != `"frame-one-01"` {
		t.Fatalf("event payload aliased session buffer: got %q, want %q", got, `"frame-one-01"`)
	}
	if res := exec.Resources("payload-owner-task"); res.Goroutines != 0 {
		t.Fatalf("interaction left %d goroutine(s)", res.Goroutines)
	}
}

// QC-013: caller-owned executor configuration slices are copied at construction.
func TestNibExecutorCopiesConfigSlices(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatalf("resolve executable: %v", err)
	}
	args := []string{"-test.run=^TestNibConformanceChildProbe$"}
	keys := []string{"EXTRA_SECRET_KEY"}
	prefixes := []string{"EXTRA_PREFIX_"}
	exec, err := NewExecutor(ExecutorConfig{
		Command:               executable,
		Args:                  args,
		ExtraStripEnvKeys:     keys,
		ExtraStripEnvPrefixes: prefixes,
	})
	if err != nil {
		t.Fatalf("NewExecutor() error = %v", err)
	}
	args[0] = "mutated"
	keys[0] = "MUTATED_KEY"
	prefixes[0] = "MUTATED_PREFIX_"
	if exec.cfg.Args[0] != "-test.run=^TestNibConformanceChildProbe$" {
		t.Fatalf("Args alias mutated: %v", exec.cfg.Args)
	}
	if exec.cfg.ExtraStripEnvKeys[0] != "EXTRA_SECRET_KEY" {
		t.Fatalf("ExtraStripEnvKeys alias mutated: %v", exec.cfg.ExtraStripEnvKeys)
	}
	if exec.cfg.ExtraStripEnvPrefixes[0] != "EXTRA_PREFIX_" {
		t.Fatalf("ExtraStripEnvPrefixes alias mutated: %v", exec.cfg.ExtraStripEnvPrefixes)
	}
}
