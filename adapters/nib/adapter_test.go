package nibadapter_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/token"
	"go/types"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/tools/go/packages"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

const (
	testBearerToken = "nib-test-token"
	testIngressURL  = "http://nerv.invalid/api/v1/nib/ingress"
)

var fixedTestNow = time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)

// TestNibAdapter_Adversarial maps the five required probes:
//  1. deterministic identity, dedicated:nerv, requeue policy, and local routing/reconcile;
//  2. real worker-loss receipts, PAUSING requeue, and human-decision convergence;
//  3. collector secret delivery, retryable stop, ingress auth, and batch revocation;
//  4. execution deadlines, remote task cancellation, strict result artifacts, and blob lifecycle;
//  5. recursive exported-API zero-nib-leak verification.
func TestNibAdapter_Adversarial(t *testing.T) {
	t.Parallel()
	t.Run("probe1_wire_identity_tolerations_routing_and_local_reconcile", testProbe1)
	t.Run("probe2_worker_loss_pausing_and_human_decisions", testProbe2)
	t.Run("probe3_collector_secrets_ingress_and_revocation", testProbe3)
	t.Run("probe4_deadlines_task_cleanup_results_and_blobs", testProbe4)
	t.Run("probe5_recursive_zero_nib_type_leak", testProbe5)
}

func testProbe1(t *testing.T) {
	t.Parallel()
	testWireIdentityAndSubmissions(t)
	testLocalReconcileRouting(t)
}

func testProbe2(t *testing.T) {
	t.Parallel()
	testWorkerLossAndPausing(t)
	testHumanDecisionConvergence(t)
}

func testProbe3(t *testing.T) {
	t.Parallel()
	testCollectorSecretDeliveryAndIngress(t)
	testCollectorStopRetryAndInterleave(t)
	testIngressBatchRevocation(t)
}

func testProbe4(t *testing.T) {
	t.Parallel()
	testExecutionDeadlinesIncludeSubmit(t)
	testTaskDeadlineCancelsRemote(t)
	testTaskResultArtifactStrict(t)
	testBlobStoreAndDeleteCapability(t)
}

func testProbe5(t *testing.T) {
	t.Parallel()
	testExportedAPIHasNoNibTypes(t)
}

func testWireIdentityAndSubmissions(t *testing.T) {
	t.Helper()
	srv := newFakeNibServer(t)
	secrets := newFakeSecretStore()
	adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) {
		cfg.IngressSecrets = secrets
	})
	ctx := context.Background()

	const spacedOperation = "op spaced / 001"
	actionWireID := nibadapter.NativeTaskID("nerv.reflex", spacedOperation)
	srv.setSubmitStatusFor(actionWireID, "SUCCEEDED")

	first, err := adapter.ActionRunner().Execute(ctx, actionRequest(spacedOperation, spi.IdempotencyNonReplayable, spi.ExecutionComplexOffload))
	if err != nil {
		t.Fatalf("Execute(non-replayable) error = %v", err)
	}
	if first.Status != spi.ActionStatusSucceeded || first.RemoteRef != actionWireID {
		t.Fatalf("Execute(non-replayable) receipt = %+v, want succeeded ref %q", first, actionWireID)
	}
	assertSubmission(t, srv.submissionAt(t, 0), actionWireID, false, "github.close", "nerv.reflex", spacedOperation)

	second, err := adapter.ActionRunner().Execute(ctx, actionRequest(spacedOperation, spi.IdempotencyNonReplayable, spi.ExecutionComplexOffload))
	if err != nil {
		t.Fatalf("second Execute(non-replayable) error = %v", err)
	}
	if second.RemoteRef != actionWireID {
		t.Fatalf("second Execute RemoteRef = %q, want %q", second.RemoteRef, actionWireID)
	}
	submissionsAfterExecutes := srv.submissionCount()
	if submissionsAfterExecutes != 2 {
		t.Fatalf("submission count = %d, want 2 (same action executed twice)", submissionsAfterExecutes)
	}
	if got := srv.taskCount(); got != 1 {
		t.Fatalf("remote task count = %d, want 1 idempotent task", got)
	}

	fresh := newTestAdapter(t, srv, nil)
	reconciled, err := fresh.ActionRunner().Reconcile(ctx, spacedOperation, "")
	if err != nil {
		t.Fatalf("fresh Reconcile(empty ref) error = %v", err)
	}
	if reconciled.Status != spi.ActionStatusSucceeded || reconciled.RemoteRef != actionWireID {
		t.Fatalf("fresh Reconcile receipt = %+v, want succeeded ref %q", reconciled, actionWireID)
	}
	if srv.submissionCount() != submissionsAfterExecutes {
		t.Fatalf("Reconcile issued a POST: submissions = %d, want %d", srv.submissionCount(), submissionsAfterExecutes)
	}
	if srv.cancelCount() != 0 {
		t.Fatalf("Reconcile issued %d cancellations, want 0", srv.cancelCount())
	}

	_, err = adapter.ActionRunner().Execute(ctx, actionRequest("op-idem", spi.IdempotencyIdempotent, spi.ExecutionComplexOffload))
	if err != nil {
		t.Fatalf("Execute(idempotent) error = %v", err)
	}
	assertSubmission(t, srv.submissionAt(t, 2), nibadapter.NativeTaskID("nerv.reflex", "op-idem"), true, "github.close", "nerv.reflex", "op-idem")
	_, err = adapter.ActionRunner().Execute(ctx, actionRequest("op-reconcile", spi.IdempotencyReconcilable, spi.ExecutionComplexOffload))
	if err != nil {
		t.Fatalf("Execute(reconcilable) error = %v", err)
	}
	assertSubmission(t, srv.submissionAt(t, 3), nibadapter.NativeTaskID("nerv.reflex", "op-reconcile"), true, "github.close", "nerv.reflex", "op-reconcile")

	resultJSON := []byte(`{"echo":true}`)
	resultKey := "ns/nerv/blobs/sha256/" + sha256Hex(resultJSON)
	srv.seedBlob(resultKey, resultJSON)
	taskWireID := nibadapter.NativeTaskID("nerv.task", "op-task-1")
	srv.setSubmitTerminalFor(taskWireID, "SUCCEEDED", &fakeTerminalReceipt{
		TaskID:     taskWireID,
		Generation: 1,
		Status:     "SUCCEEDED",
		ArtifactRefs: []fakeArtifactRef{{
			Name:      "result.json",
			RelPath:   "result.json",
			BlobKey:   resultKey,
			Digest:    "sha256:" + sha256Hex(resultJSON),
			SizeBytes: int64(len(resultJSON)),
		}},
		FinishedAt: fixedTestNow,
	})
	taskResult, err := adapter.TaskRunner().RunTask(ctx, taskRequest("op-task-1", time.Second))
	if err != nil {
		t.Fatalf("RunTask error = %v", err)
	}
	if taskResult.Status != spi.TaskStatusSucceeded || !bytes.Equal(taskResult.OutputJSON, resultJSON) {
		t.Fatalf("RunTask result = %+v, want succeeded with %q", taskResult, resultJSON)
	}
	taskSubmission := srv.submissionAt(t, 4)
	assertSubmission(t, taskSubmission, taskWireID, true, "github.echo", "nerv.task", "op-task-1")
	var taskPayload map[string]any
	if err := json.Unmarshal(taskSubmission.Spec.Payload, &taskPayload); err != nil {
		t.Fatalf("decode task payload: %v", err)
	}
	if taskPayload["canonical_task_id"] != nibadapter.DeterministicTaskID("nerv.task", "op-task-1") {
		t.Fatalf("canonical task id metadata = %v", taskPayload["canonical_task_id"])
	}
	if taskPayload["deadline_unix_ms"] == nil || taskPayload["timeout_ms"] == nil {
		t.Fatalf("task payload missing deadline contract: %s", taskSubmission.Spec.Payload)
	}

	collectorID := "collector-identity"
	if err := adapter.CollectorHost().Start(ctx, collectorSpec(collectorID, spi.ExecutionComplexOffload), func(context.Context, protocol.EventEnvelope) error { return nil }); err != nil {
		t.Fatalf("Start(remote collector) error = %v", err)
	}
	collectorSubmission := srv.submissionAt(t, 5)
	if collectorSubmission.Spec.Owner.Kind != "nerv.collector" || collectorSubmission.Spec.Owner.ID != collectorID || collectorSubmission.Spec.Owner.SubID == "" {
		t.Fatalf("collector owner = %+v, want kind/ID and unique SubID", collectorSubmission.Spec.Owner)
	}
	if collectorSubmission.Spec.TaskID != testTaskID(collectorSubmission.Spec.Owner, collectorSubmission.Spec.Generation) {
		t.Fatalf("collector task ID = %q, want pinned identity %q", collectorSubmission.Spec.TaskID, testTaskID(collectorSubmission.Spec.Owner, collectorSubmission.Spec.Generation))
	}
	assertTolerations(t, collectorSubmission.Spec)
	if err := adapter.CollectorHost().Stop(ctx, collectorID); err != nil {
		t.Fatalf("Stop(remote collector) error = %v", err)
	}

	localActions := &fakeLocalActionRunner{executeFn: func(_ context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
		return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusSucceeded, RemoteRef: "local-action", ObservedAt: fixedTestNow}, nil
	}}
	localCollectors := &fakeLocalCollectorHost{}
	localAdapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) {
		cfg.LocalActions = localActions
		cfg.LocalCollectors = localCollectors
	})
	beforeSubmissions := srv.submissionCount()
	localReceipt, err := localAdapter.ActionRunner().Execute(ctx, actionRequest("op-local", spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO))
	if err != nil || localReceipt.RemoteRef != "local-action" || localActions.executedCount() != 1 {
		t.Fatalf("local action receipt = %+v, err = %v, calls = %d", localReceipt, err, localActions.executedCount())
	}
	if err := localAdapter.CollectorHost().Start(ctx, collectorSpec("local-collector", spi.ExecutionPureNetworkIO), func(context.Context, protocol.EventEnvelope) error { return nil }); err != nil {
		t.Fatalf("Start(local collector) error = %v", err)
	}
	if localCollectors.startCount() != 1 || srv.submissionCount() != beforeSubmissions {
		t.Fatalf("local routing leaked to nib: starts = %d, submissions = %d (before %d)", localCollectors.startCount(), srv.submissionCount(), beforeSubmissions)
	}

	badSpec := fakeTaskSpec{
		TaskID:     "wrong-id",
		Owner:      fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: "bad"},
		Executor:   "nerv",
		Generation: 1,
		Resources:  fakeResourceRequest{Tolerations: []string{nibadapter.TolerationDedicatedNerv}},
		Payload:    json.RawMessage(`{}`),
	}
	if status := srv.rawSubmitStatus(t, badSpec); status != http.StatusConflict {
		t.Fatalf("fake nib accepted mismatched TaskID with status %d, want 409", status)
	}

	srv.setSubmitRejection(true, "rejected by fake")
	beforeGets := srv.getTaskCount()
	rejected, err := adapter.ActionRunner().Execute(ctx, actionRequest("op-rejected", spi.IdempotencyIdempotent, spi.ExecutionComplexOffload))
	if err == nil || !strings.Contains(err.Error(), "rejected") {
		t.Fatalf("Execute(rejected) err = %v, want rejection", err)
	}
	if rejected.Status != spi.ActionStatusUnknown || rejected.RemoteRef != "" || srv.getTaskCount() != beforeGets {
		t.Fatalf("rejected receipt = %+v, getTask calls = %d (before %d)", rejected, srv.getTaskCount(), beforeGets)
	}
}

func testLocalReconcileRouting(t *testing.T) {
	t.Helper()
	srv := newFakeNibServer(t)
	ctx := context.Background()

	local := &fakeLocalActionRunner{
		executeFn: func(_ context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
			if req.Causal.OperationID == "local-unknown-empty-ref" {
				return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusUnknown, RemoteRef: "", ObservedAt: fixedTestNow}, nil
			}
			return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusPending, RemoteRef: "github:comment:42", ObservedAt: fixedTestNow}, nil
		},
		reconcileFn: func(_ context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
			return spi.ActionReceipt{OperationID: operationID, Status: spi.ActionStatusSucceeded, RemoteRef: remoteRef, ObservedAt: fixedTestNow}, nil
		},
	}
	adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.LocalActions = local })

	_, err := adapter.ActionRunner().Execute(ctx, actionRequest("local-unknown-empty-ref", spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO))
	if err != nil {
		t.Fatalf("local Execute(unknown/empty ref) error = %v", err)
	}
	receipt, err := adapter.ActionRunner().Reconcile(ctx, "local-unknown-empty-ref", "")
	if err != nil || receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "" {
		t.Fatalf("local Reconcile(unknown/empty ref) = %+v, err = %v", receipt, err)
	}
	if local.reconcileCount() != 1 || srv.apiRequestCount() != 0 {
		t.Fatalf("local empty-ref reconcile calls = %d, nib requests = %d", local.reconcileCount(), srv.apiRequestCount())
	}

	_, err = adapter.ActionRunner().Execute(ctx, actionRequest("local-pending-provider-ref", spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO))
	if err != nil {
		t.Fatalf("local Execute(pending/provider ref) error = %v", err)
	}
	receipt, err = adapter.ActionRunner().Reconcile(ctx, "local-pending-provider-ref", "github:comment:42")
	if err != nil || receipt.Status != spi.ActionStatusSucceeded || receipt.RemoteRef != "github:comment:42" {
		t.Fatalf("local Reconcile(provider ref) = %+v, err = %v", receipt, err)
	}
	if local.lastReconcileRef() != "github:comment:42" {
		t.Fatalf("local Reconcile lost provider ref: got %q", local.lastReconcileRef())
	}
	if srv.apiRequestCount() != 0 {
		t.Fatalf("local provider-ref reconcile touched nib: requests = %d", srv.apiRequestCount())
	}

	const remoteOp = "remote-cold-reconcile"
	remoteWireID := nibadapter.NativeTaskID("nerv.reflex", remoteOp)
	remoteAdapter := newTestAdapter(t, srv, nil)
	srv.setSubmitStatusFor(remoteWireID, "SUCCEEDED")
	if _, err := remoteAdapter.ActionRunner().Execute(ctx, actionRequest(remoteOp, spi.IdempotencyIdempotent, spi.ExecutionComplexOffload)); err != nil {
		t.Fatalf("remote Execute error = %v", err)
	}
	postsBefore := srv.submissionCount()
	fresh := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.LocalActions = local })
	reconciled, err := fresh.ActionRunner().Reconcile(ctx, remoteOp, "")
	if err != nil || reconciled.Status != spi.ActionStatusSucceeded || reconciled.RemoteRef != remoteWireID {
		t.Fatalf("fresh remote Reconcile = %+v, err = %v", reconciled, err)
	}
	if srv.submissionCount() != postsBefore || local.reconcileCount() != 2 {
		t.Fatalf("fresh remote reconcile posted=%d (before %d), local calls=%d", srv.submissionCount(), postsBefore, local.reconcileCount())
	}
}

func testWorkerLossAndPausing(t *testing.T) {
	t.Helper()
	srv := newFakeNibServer(t)
	adapter := newTestAdapter(t, srv, nil)
	ctx := context.Background()

	const lostOp = "op-worker-lost"
	lostWireID := nibadapter.NativeTaskID("nerv.reflex", lostOp)
	srv.setSubmitTerminalFor(lostWireID, "FAILED", &fakeTerminalReceipt{
		TaskID:            lostWireID,
		Generation:        1,
		Status:            "FAILED",
		TerminationReason: "WORKER_LOST",
		ErrorMessage:      "worker died before recording outcome",
		FinishedAt:        fixedTestNow,
	})
	receipt, err := adapter.ActionRunner().Execute(ctx, actionRequest(lostOp, spi.IdempotencyNonReplayable, spi.ExecutionComplexOffload))
	if err != nil {
		t.Fatalf("Execute(WORKER_LOST) error = %v", err)
	}
	if receipt.Status != spi.ActionStatusUnknown || receipt.RemoteRef != lostWireID {
		t.Fatalf("Execute(WORKER_LOST) receipt = %+v, want Unknown with ref %q", receipt, lostWireID)
	}
	if srv.submissionCount() != 1 {
		t.Fatalf("WORKER_LOST triggered %d POSTs, want 1", srv.submissionCount())
	}
	reconciled, err := adapter.ActionRunner().Reconcile(ctx, lostOp, "")
	if err != nil || reconciled.Status != spi.ActionStatusUnknown || reconciled.RemoteRef != lostWireID {
		t.Fatalf("Reconcile(WORKER_LOST) = %+v, err = %v", reconciled, err)
	}
	if srv.submissionCount() != 1 || srv.cancelCount() != 0 {
		t.Fatalf("WORKER_LOST reconcile mutated remote state: posts=%d cancels=%d", srv.submissionCount(), srv.cancelCount())
	}

	const ordinaryFailOp = "op-ordinary-failed"
	ordinaryWireID := nibadapter.NativeTaskID("nerv.reflex", ordinaryFailOp)
	srv.setSubmitTerminalFor(ordinaryWireID, "FAILED", &fakeTerminalReceipt{
		TaskID:       ordinaryWireID,
		Generation:   1,
		Status:       "FAILED",
		ErrorMessage: "ordinary failure",
		FinishedAt:   fixedTestNow,
	})
	failed, err := adapter.ActionRunner().Execute(ctx, actionRequest(ordinaryFailOp, spi.IdempotencyIdempotent, spi.ExecutionComplexOffload))
	if err != nil || failed.Status != spi.ActionStatusFailed {
		t.Fatalf("Execute(ordinary FAILED) = %+v, err = %v, want Failed", failed, err)
	}

	const requeueOp = "op-requeue-pausing"
	requeueWireID := nibadapter.NativeTaskID("nerv.reflex", requeueOp)
	srv.setSubmitStatusFor(requeueWireID, "RUNNING")
	srv.setStatusScript(requeueWireID, []string{"PAUSING", "QUEUED", "SUCCEEDED"})
	beforeGets := srv.getTaskCount()
	requeued, err := adapter.ActionRunner().Execute(ctx, actionRequest(requeueOp, spi.IdempotencyReconcilable, spi.ExecutionComplexOffload))
	if err != nil || requeued.Status != spi.ActionStatusSucceeded {
		t.Fatalf("Execute(PAUSING->QUEUED->SUCCEEDED) = %+v, err = %v", requeued, err)
	}
	if srv.getTaskCount()-beforeGets < 3 {
		t.Fatalf("PAUSING requeue polled %d times, want at least 3", srv.getTaskCount()-beforeGets)
	}
}

func testHumanDecisionConvergence(t *testing.T) {
	t.Helper()
	srv := newFakeNibServer(t)
	ctx := context.Background()
	adapter := newTestAdapter(t, srv, nil)

	seedDecisionTask := func(op, status, pendingID string, snapshotAnswer json.RawMessage, decisions ...fakeDecision) string {
		wireID := nibadapter.NativeTaskID("nerv.reflex", op)
		srv.seedTask(wireID, &fakeTaskRecord{
			Spec: fakeTaskSpec{
				TaskID:     wireID,
				Owner:      fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: op},
				Executor:   "nerv",
				Generation: 1,
				Resources:  fakeResourceRequest{Tolerations: []string{nibadapter.TolerationDedicatedNerv}},
				Payload:    json.RawMessage(`{}`),
			},
			Status:            status,
			Generation:        1,
			PendingDecisionID: pendingID,
			DecisionAnswer:    snapshotAnswer,
		})
		srv.setDecisions(wireID, decisions)
		return wireID
	}

	approvedWireID := seedDecisionTask("op-approved", "DECISION_ANSWERED", "d-approved", json.RawMessage(`{"approved":true}`), fakeDecision{
		ID: "d-approved", OwnerRef: fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: "op-approved"}, TaskID: nibadapter.NativeTaskID("nerv.reflex", "op-approved"), Generation: 1, Status: "ANSWERED", Answer: json.RawMessage(`{"approved":true}`),
	})
	beforePosts, beforeCancels := srv.submissionCount(), srv.cancelCount()
	approved, err := adapter.ActionRunner().Reconcile(ctx, "op-approved", "")
	if err != nil || approved.Status != spi.ActionStatusSucceeded || approved.RemoteRef != approvedWireID {
		t.Fatalf("Reconcile(approved) = %+v, err = %v", approved, err)
	}
	if srv.submissionCount() != beforePosts || srv.cancelCount() != beforeCancels || srv.decisionCount() == 0 {
		t.Fatalf("Reconcile(approved) mutated state: posts=%d cancels=%d decisions=%d", srv.submissionCount(), srv.cancelCount(), srv.decisionCount())
	}

	rejectedWireID := seedDecisionTask("op-rejected", "DECISION_ANSWERED", "d-rejected", json.RawMessage(`{"approved":false}`), fakeDecision{
		ID: "d-rejected", OwnerRef: fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: "op-rejected"}, TaskID: nibadapter.NativeTaskID("nerv.reflex", "op-rejected"), Generation: 1, Status: "ANSWERED", Answer: json.RawMessage(`{"approved":false}`),
	})
	rejected, err := adapter.ActionRunner().Reconcile(ctx, "op-rejected", "")
	if err != nil || rejected.Status != spi.ActionStatusFailed || rejected.RemoteRef != rejectedWireID {
		t.Fatalf("Reconcile(rejected) = %+v, err = %v", rejected, err)
	}

	seedDecisionTask("op-waiting-d2", "WAITING_HUMAN", "d2", json.RawMessage(`{"approved":true}`), fakeDecision{
		ID: "d1", OwnerRef: fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: "op-waiting-d2"}, TaskID: nibadapter.NativeTaskID("nerv.reflex", "op-waiting-d2"), Generation: 1, Status: "ANSWERED", Answer: json.RawMessage(`{"approved":true}`),
	}, fakeDecision{
		ID: "d2", OwnerRef: fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: "op-waiting-d2"}, TaskID: nibadapter.NativeTaskID("nerv.reflex", "op-waiting-d2"), Generation: 1, Status: "PENDING",
	})
	waiting, err := adapter.ActionRunner().Reconcile(ctx, "op-waiting-d2", "")
	if err != nil || waiting.Status != spi.ActionStatusUnknown {
		t.Fatalf("Reconcile(WAITING_HUMAN with stale answer) = %+v, err = %v, want Unknown", waiting, err)
	}

	ambiguousAnswers := []struct {
		name   string
		answer json.RawMessage
	}{
		{name: "null", answer: json.RawMessage(`null`)},
		{name: "text", answer: json.RawMessage(`"approve"`)},
		{name: "non-bool", answer: json.RawMessage(`{"approved":"yes"}`)},
		{name: "unknown-field", answer: json.RawMessage(`{"approved":true,"reason":"ok"}`)},
		{name: "missing-approved", answer: json.RawMessage(`{"decision":"approve"}`)},
	}
	for index, tc := range ambiguousAnswers {
		op := fmt.Sprintf("op-ambiguous-%d", index)
		wireID := nibadapter.NativeTaskID("nerv.reflex", op)
		seedDecisionTask(op, "DECISION_ANSWERED", "d-amb", tc.answer, fakeDecision{
			ID: "d-amb", OwnerRef: fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: op}, TaskID: wireID, Generation: 1, Status: "ANSWERED", Answer: tc.answer,
		})
		receipt, err := adapter.ActionRunner().Reconcile(ctx, op, "")
		if err != nil || receipt.Status != spi.ActionStatusUnknown {
			t.Fatalf("Reconcile(%s) = %+v, err = %v, want Unknown", tc.name, receipt, err)
		}
	}

	seedDecisionTask("op-stale-decision", "DECISION_ANSWERED", "d2", nil, fakeDecision{
		ID: "d1", OwnerRef: fakeOwnerRef{Namespace: "nerv", Kind: "nerv.reflex", ID: "op-stale-decision"}, TaskID: nibadapter.NativeTaskID("nerv.reflex", "op-stale-decision"), Generation: 1, Status: "ANSWERED", Answer: json.RawMessage(`{"approved":true}`),
	})
	stale, err := adapter.ActionRunner().Reconcile(ctx, "op-stale-decision", "")
	if err != nil || stale.Status != spi.ActionStatusUnknown {
		t.Fatalf("Reconcile(stale decision) = %+v, err = %v, want Unknown", stale, err)
	}
}

func testCollectorSecretDeliveryAndIngress(t *testing.T) {
	t.Helper()
	srv := newFakeNibServer(t)
	secrets := newFakeSecretStore()
	adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.IngressSecrets = secrets })
	ctx := context.Background()

	var delivered []protocol.EventEnvelope
	sink := func(_ context.Context, ev protocol.EventEnvelope) error {
		delivered = append(delivered, ev)
		return nil
	}
	if err := adapter.CollectorHost().Start(ctx, collectorSpec("collector-secret", spi.ExecutionComplexOffload), sink); err != nil {
		t.Fatalf("Start(remote collector) error = %v", err)
	}
	submission := srv.submissionAt(t, 0)
	if len(submission.Spec.SecretRefs) != 1 {
		t.Fatalf("collector secret_refs = %+v, want one worker-only ref", submission.Spec.SecretRefs)
	}
	ref := submission.Spec.SecretRefs[0]
	if ref.Name != "ingress_token" || ref.Scope != "harness_env" || ref.Source == "" {
		t.Fatalf("collector secret ref = %+v", ref)
	}
	token, ok := secrets.value(ref.Source)
	if !ok || token == "" {
		t.Fatalf("worker secret source %q not resolvable", ref.Source)
	}
	if bytes.Contains(submission.RawBody, []byte(token)) {
		t.Fatalf("live ingress token leaked into collector POST body")
	}
	if bytes.Contains(submission.Spec.Payload, []byte(token)) {
		t.Fatalf("live ingress token leaked into collector payload")
	}
	snapshotBody := srv.taskSnapshotBody(t, submission.Spec.TaskID)
	if bytes.Contains(snapshotBody, []byte(token)) {
		t.Fatalf("live ingress token leaked into pinned-shaped readonly task snapshot")
	}

	event := validEvent("evt-1")
	if err := adapter.HandleIngressBatch(ctx, "collector-secret", token, []protocol.EventEnvelope{event}); err != nil {
		t.Fatalf("HandleIngressBatch(valid) error = %v", err)
	}
	if len(delivered) != 1 || delivered[0].IngestedAt.IsZero() {
		t.Fatalf("delivered events = %+v, want one stamped event", delivered)
	}
	if err := adapter.HandleIngressBatch(ctx, "collector-secret", "wrong-token", []protocol.EventEnvelope{event}); !errors.Is(err, nibadapter.ErrIngressUnauthorized) {
		t.Fatalf("HandleIngressBatch(wrong token) err = %v, want ErrIngressUnauthorized", err)
	}
	invalid := event
	invalid.EventID = ""
	if err := adapter.HandleIngressBatch(ctx, "collector-secret", token, []protocol.EventEnvelope{invalid}); !errors.Is(err, nibadapter.ErrIngressInvalid) {
		t.Fatalf("HandleIngressBatch(invalid event) err = %v, want ErrIngressInvalid", err)
	}
	failingAdapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.IngressSecrets = secrets })
	if err := failingAdapter.CollectorHost().Start(ctx, collectorSpec("collector-sink-fail", spi.ExecutionComplexOffload), func(context.Context, protocol.EventEnvelope) error {
		return errors.New("durable sink failed")
	}); err != nil {
		t.Fatalf("Start(sink-fail collector) error = %v", err)
	}
	failSub := srv.submissionAt(t, 1)
	failToken, _ := secrets.value(failSub.Spec.SecretRefs[0].Source)
	if err := failingAdapter.HandleIngressBatch(ctx, "collector-sink-fail", failToken, []protocol.EventEnvelope{event}); err == nil {
		t.Fatalf("HandleIngressBatch(sink failure) returned nil, want error so cursor does not advance")
	}

	if err := adapter.CollectorHost().Stop(ctx, "collector-secret"); err != nil {
		t.Fatalf("Stop(collector-secret) error = %v", err)
	}
	if err := adapter.HandleIngressBatch(ctx, "collector-secret", token, []protocol.EventEnvelope{event}); !errors.Is(err, nibadapter.ErrIngressUnauthorized) {
		t.Fatalf("HandleIngressBatch(after Stop) err = %v, want ErrIngressUnauthorized", err)
	}
	if _, stillPresent := secrets.value(ref.Source); stillPresent {
		t.Fatalf("Stop did not revoke worker secret source %q", ref.Source)
	}
}

func testCollectorStopRetryAndInterleave(t *testing.T) {
	t.Helper()
	ctx := context.Background()

	t.Run("cancel_502_then_success_retains_state", func(t *testing.T) {
		srv := newFakeNibServer(t)
		secrets := newFakeSecretStore()
		adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.IngressSecrets = secrets })
		if err := adapter.CollectorHost().Start(ctx, collectorSpec("collector-retry", spi.ExecutionComplexOffload), func(context.Context, protocol.EventEnvelope) error { return nil }); err != nil {
			t.Fatalf("Start error = %v", err)
		}
		sub := srv.submissionAt(t, 0)
		token, _ := secrets.value(sub.Spec.SecretRefs[0].Source)
		srv.setCancelFailures(1)
		if err := adapter.CollectorHost().Stop(ctx, "collector-retry"); err == nil {
			t.Fatalf("first Stop returned nil despite 502 cancel")
		}
		if err := adapter.HandleIngressBatch(ctx, "collector-retry", token, []protocol.EventEnvelope{validEvent("evt-after-revoke")}); !errors.Is(err, nibadapter.ErrIngressUnauthorized) {
			t.Fatalf("token still accepted after failed Stop: %v", err)
		}
		if err := adapter.CollectorHost().Stop(ctx, "collector-retry"); err != nil {
			t.Fatalf("second Stop error = %v", err)
		}
		cancels := srv.cancelCallsSnapshot()
		if len(cancels) != 2 {
			t.Fatalf("cancel calls = %d, want 2", len(cancels))
		}
		for index, call := range cancels {
			if call.TaskID != sub.Spec.TaskID || call.Generation != 1 {
				t.Fatalf("cancel[%d] = %+v, want task %q generation 1", index, call, sub.Spec.TaskID)
			}
		}
		if err := adapter.CollectorHost().Stop(ctx, "collector-retry"); !errors.Is(err, nibadapter.ErrCollectorNotFound) {
			t.Fatalf("third Stop err = %v, want ErrCollectorNotFound after confirmed cleanup", err)
		}
	})

	t.Run("interleaved_submit_and_stop_before_accept", func(t *testing.T) {
		srv := newFakeNibServer(t)
		secrets := newFakeSecretStore()
		adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.IngressSecrets = secrets })
		gate := make(chan struct{})
		observed := make(chan struct{}, 1)
		srv.setSubmitGate(gate, false, observed, nil)
		startErr := make(chan error, 1)
		go func() {
			startErr <- adapter.CollectorHost().Start(ctx, collectorSpec("collector-race-before", spi.ExecutionComplexOffload), func(context.Context, protocol.EventEnvelope) error { return nil })
		}()
		select {
		case <-observed:
		case <-time.After(2 * time.Second):
			t.Fatal("submit gate was not reached")
		}
		if err := adapter.CollectorHost().Stop(ctx, "collector-race-before"); err != nil {
			t.Fatalf("Stop during blocked submit error = %v", err)
		}
		close(gate)
		if err := <-startErr; err == nil {
			t.Fatalf("Start returned success after concurrent Stop")
		}
		if srv.liveTaskCount() != 0 {
			t.Fatalf("live tasks after interleaved Stop = %d, want 0", srv.liveTaskCount())
		}
	})

	t.Run("interleaved_submit_and_stop_after_accept", func(t *testing.T) {
		srv := newFakeNibServer(t)
		secrets := newFakeSecretStore()
		adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.IngressSecrets = secrets })
		gate := make(chan struct{})
		observed := make(chan struct{}, 1)
		srv.setSubmitGate(gate, true, observed, nil)
		startErr := make(chan error, 1)
		go func() {
			startErr <- adapter.CollectorHost().Start(ctx, collectorSpec("collector-race-after", spi.ExecutionComplexOffload), func(context.Context, protocol.EventEnvelope) error { return nil })
		}()
		select {
		case <-observed:
		case <-time.After(2 * time.Second):
			t.Fatal("after-accept submit gate was not reached")
		}
		if err := adapter.CollectorHost().Stop(ctx, "collector-race-after"); err != nil {
			t.Fatalf("Stop during accepted-but-unreturned submit error = %v", err)
		}
		close(gate)
		if err := <-startErr; err == nil {
			t.Fatalf("Start returned success after concurrent Stop")
		}
		if srv.liveTaskCount() != 0 {
			t.Fatalf("live tasks after accepted/Stop race = %d, want 0", srv.liveTaskCount())
		}
	})

	t.Run("ambiguous_submit_error_cleans_known_identity", func(t *testing.T) {
		srv := newFakeNibServer(t)
		secrets := newFakeSecretStore()
		adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.IngressSecrets = secrets })
		srv.setSubmitDropReply(true)
		if err := adapter.CollectorHost().Start(ctx, collectorSpec("collector-lost-reply", spi.ExecutionComplexOffload), func(context.Context, protocol.EventEnvelope) error { return nil }); err == nil {
			t.Fatalf("Start with lost submit reply returned nil")
		}
		sub := srv.submissionAt(t, 0)
		cancels := srv.cancelCallsSnapshot()
		if len(cancels) == 0 || cancels[0].TaskID != sub.Spec.TaskID || cancels[0].Generation != 1 {
			t.Fatalf("ambiguous submit cleanup cancels = %+v, want task %q generation 1", cancels, sub.Spec.TaskID)
		}
		if srv.liveTaskCount() != 0 {
			t.Fatalf("live tasks after ambiguous submit cleanup = %d, want 0", srv.liveTaskCount())
		}
	})
}

func testIngressBatchRevocation(t *testing.T) {
	t.Helper()
	srv := newFakeNibServer(t)
	secrets := newFakeSecretStore()
	adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.IngressSecrets = secrets })
	ctx := context.Background()

	e1Started := make(chan struct{})
	releaseE1 := make(chan struct{})
	var oldMu sync.Mutex
	oldDelivered := make([]string, 0, 2)
	oldSink := func(_ context.Context, ev protocol.EventEnvelope) error {
		oldMu.Lock()
		oldDelivered = append(oldDelivered, ev.EventID)
		oldMu.Unlock()
		if ev.EventID == "evt-1" {
			close(e1Started)
			<-releaseE1
		}
		return nil
	}
	if err := adapter.CollectorHost().Start(ctx, collectorSpec("collector-batch", spi.ExecutionComplexOffload), oldSink); err != nil {
		t.Fatalf("Start(old collector) error = %v", err)
	}
	sub := srv.submissionAt(t, 0)
	oldToken, _ := secrets.value(sub.Spec.SecretRefs[0].Source)

	batchErr := make(chan error, 1)
	go func() {
		batchErr <- adapter.HandleIngressBatch(ctx, "collector-batch", oldToken, []protocol.EventEnvelope{
			validEvent("evt-1"), validEvent("evt-2"),
		})
	}()
	select {
	case <-e1Started:
	case <-time.After(2 * time.Second):
		t.Fatal("first ingress event was not admitted")
	}

	if err := adapter.CollectorHost().Stop(ctx, "collector-batch"); err != nil {
		t.Fatalf("Stop during ingress batch error = %v", err)
	}
	var newMu sync.Mutex
	newDelivered := make([]string, 0, 1)
	if err := adapter.CollectorHost().Start(ctx, collectorSpec("collector-batch", spi.ExecutionComplexOffload), func(_ context.Context, ev protocol.EventEnvelope) error {
		newMu.Lock()
		newDelivered = append(newDelivered, ev.EventID)
		newMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("Start(restarted same ID) error = %v", err)
	}
	close(releaseE1)
	err := <-batchErr
	if !errors.Is(err, nibadapter.ErrIngressUnauthorized) {
		t.Fatalf("old batch err = %v, want ErrIngressUnauthorized", err)
	}
	oldMu.Lock()
	oldCopy := append([]string(nil), oldDelivered...)
	oldMu.Unlock()
	newMu.Lock()
	newCopy := append([]string(nil), newDelivered...)
	newMu.Unlock()
	if len(oldCopy) != 1 || oldCopy[0] != "evt-1" {
		t.Fatalf("old sink deliveries = %v, want only already-admitted evt-1", oldCopy)
	}
	if len(newCopy) != 0 {
		t.Fatalf("restarted collector received old batch events: %v", newCopy)
	}
}

func testExecutionDeadlinesIncludeSubmit(t *testing.T) {
	t.Helper()
	ctx := context.Background()

	t.Run("action_slow_submit_uses_execution_deadline", func(t *testing.T) {
		srv := newFakeNibServer(t)
		adapter := newTestAdapter(t, srv, nil)
		gate := make(chan struct{})
		observed := make(chan struct{}, 1)
		canceled := make(chan struct{}, 1)
		srv.setSubmitGate(gate, false, observed, canceled)
		const op = "op-slow-action-submit"
		receipt, err := adapter.ActionRunner().Execute(ctx, actionRequestWithTimeout(op, 40*time.Millisecond))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Execute slow submit err = %v, want DeadlineExceeded", err)
		}
		if receipt.RemoteRef != nibadapter.NativeTaskID("nerv.reflex", op) || receipt.Status != spi.ActionStatusPending {
			t.Fatalf("Execute slow submit receipt = %+v, want Pending with task ref", receipt)
		}
		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatal("slow POST did not observe request cancellation")
		}
		if srv.getTaskCount() != 0 {
			t.Fatalf("Execute polled %d times after expired submit", srv.getTaskCount())
		}
	})

	t.Run("task_slow_submit_returns_timeout", func(t *testing.T) {
		srv := newFakeNibServer(t)
		adapter := newTestAdapter(t, srv, nil)
		gate := make(chan struct{})
		observed := make(chan struct{}, 1)
		canceled := make(chan struct{}, 1)
		srv.setSubmitGate(gate, false, observed, canceled)
		result, err := adapter.TaskRunner().RunTask(ctx, taskRequest("op-slow-task-submit", 40*time.Millisecond))
		if result.Status != spi.TaskStatusTimeout || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunTask slow submit = %+v, err = %v, want Timeout/DeadlineExceeded", result, err)
		}
		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatal("slow task POST did not observe request cancellation")
		}
		if srv.getTaskCount() != 0 {
			t.Fatalf("RunTask polled %d times after expired submit", srv.getTaskCount())
		}
	})

	t.Run("shorter_parent_deadline_is_respected", func(t *testing.T) {
		srv := newFakeNibServer(t)
		adapter := newTestAdapter(t, srv, nil)
		parent, cancelParent := context.WithTimeout(ctx, 25*time.Millisecond)
		defer cancelParent()
		gate := make(chan struct{})
		observed := make(chan struct{}, 1)
		srv.setSubmitGate(gate, false, observed, nil)
		receipt, err := adapter.ActionRunner().Execute(parent, actionRequestWithTimeout("op-parent-deadline", 2*time.Second))
		if !errors.Is(err, context.DeadlineExceeded) || receipt.RemoteRef == "" {
			t.Fatalf("Execute(parent deadline) = %+v, err = %v", receipt, err)
		}
		parentTask, cancelTask := context.WithTimeout(ctx, 25*time.Millisecond)
		defer cancelTask()
		result, err := adapter.TaskRunner().RunTask(parentTask, taskRequest("op-parent-task-deadline", 2*time.Second))
		if result.Status != spi.TaskStatusTimeout || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("RunTask(parent deadline) = %+v, err = %v", result, err)
		}
	})
}

func testTaskDeadlineCancelsRemote(t *testing.T) {
	t.Helper()
	ctx := context.Background()

	for _, initial := range []string{"QUEUED", "RUNNING"} {
		initial := initial
		t.Run("expires_"+strings.ToLower(initial), func(t *testing.T) {
			srv := newFakeNibServer(t)
			adapter := newTestAdapter(t, srv, nil)
			op := "op-task-expire-" + strings.ToLower(initial)
			wireID := nibadapter.NativeTaskID("nerv.task", op)
			srv.setSubmitStatusFor(wireID, initial)
			result, err := adapter.TaskRunner().RunTask(ctx, taskRequest(op, 40*time.Millisecond))
			if result.Status != spi.TaskStatusTimeout || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("RunTask(%s) = %+v, err = %v, want Timeout", initial, result, err)
			}
			cancels := srv.cancelCallsSnapshot()
			if len(cancels) == 0 || cancels[0].TaskID != wireID || cancels[0].Generation != 1 {
				t.Fatalf("cancels = %+v, want exact task %q generation 1", cancels, wireID)
			}
			if status := srv.taskStatus(wireID); status != "CANCELED" {
				t.Fatalf("remote task status = %q, want CANCELED so it cannot launch later", status)
			}
		})
	}

	t.Run("lost_post_reply_cancels_exact_generation", func(t *testing.T) {
		srv := newFakeNibServer(t)
		adapter := newTestAdapter(t, srv, nil)
		const op = "op-task-lost-post"
		wireID := nibadapter.NativeTaskID("nerv.task", op)
		srv.setSubmitDropAtDeadline(200 * time.Millisecond)
		result, err := adapter.TaskRunner().RunTask(ctx, taskRequest(op, 40*time.Millisecond))
		if result.Status != spi.TaskStatusTimeout || err == nil {
			t.Fatalf("RunTask(lost POST) = %+v, err = %v, want Timeout error", result, err)
		}
		cancels := srv.cancelCallsSnapshot()
		if len(cancels) == 0 || cancels[0].TaskID != wireID || cancels[0].Generation != 1 {
			t.Fatalf("lost-POST cancels = %+v, want exact task %q generation 1", cancels, wireID)
		}
		if status := srv.taskStatus(wireID); status != "CANCELED" {
			t.Fatalf("lost-POST remote status = %q, want CANCELED", status)
		}
	})
}

func testTaskResultArtifactStrict(t *testing.T) {
	t.Helper()
	ctx := context.Background()

	runWithArtifacts := func(t *testing.T, op string, resultData []byte, resultDigestOverride string, configure func(*fakeNibServer, string)) (spi.TaskResult, error) {
		t.Helper()
		srv := newFakeNibServer(t)
		adapter := newTestAdapter(t, srv, nil)
		resultKey := "ns/nerv/blobs/sha256/" + sha256Hex(resultData)
		logData := []byte("unrelated log line")
		logKey := "ns/nerv/blobs/sha256/" + sha256Hex(logData)
		srv.seedBlob(resultKey, resultData)
		srv.seedBlob(logKey, logData)
		resultDigest := "sha256:" + sha256Hex(resultData)
		if resultDigestOverride != "" {
			resultDigest = resultDigestOverride
		}
		aggregate := aggregateOutcomeDigest([]fakeArtifactRef{
			{Name: "result.json", RelPath: "result.json", BlobKey: resultKey, Digest: resultDigest},
			{Name: "debug.log", RelPath: "debug.log", BlobKey: logKey, Digest: "sha256:" + sha256Hex(logData)},
		})
		wireID := nibadapter.NativeTaskID("nerv.task", op)
		terminal := &fakeTerminalReceipt{
			TaskID:        wireID,
			Generation:    1,
			Status:        "SUCCEEDED",
			OutcomeDigest: aggregate,
			ArtifactRefs: []fakeArtifactRef{
				{Name: "result.json", RelPath: "result.json", BlobKey: resultKey, Digest: resultDigest, SizeBytes: int64(len(resultData))},
				{Name: "debug.log", RelPath: "debug.log", BlobKey: logKey, Digest: "sha256:" + sha256Hex(logData), SizeBytes: int64(len(logData))},
			},
			FinishedAt: fixedTestNow,
		}
		srv.setSubmitTerminalFor(wireID, "SUCCEEDED", terminal)
		if configure != nil {
			configure(srv, resultKey)
		}
		return adapter.TaskRunner().RunTask(ctx, taskRequest(op, time.Second))
	}

	validJSON := []byte(`{"answer":42}`)
	result, err := runWithArtifacts(t, "op-result-ok", validJSON, "", nil)
	if err != nil || result.Status != spi.TaskStatusSucceeded || !bytes.Equal(result.OutputJSON, validJSON) {
		t.Fatalf("RunTask(result.json) = %+v, err = %v, want %q", result, err, validJSON)
	}

	result, err = runWithArtifacts(t, "op-result-502", validJSON, "", func(srv *fakeNibServer, key string) {
		srv.setBlobGetFailure(key, 1)
	})
	if err == nil || result.Status == spi.TaskStatusSucceeded {
		t.Fatalf("RunTask(result GET 502) = %+v, err = %v, must not succeed", result, err)
	}

	result, err = runWithArtifacts(t, "op-result-checksum", validJSON, "", func(srv *fakeNibServer, key string) {
		srv.setBlobGetOverride(key, []byte("tampered bytes"))
	})
	if err == nil || result.Status == spi.TaskStatusSucceeded {
		t.Fatalf("RunTask(checksum mismatch) = %+v, err = %v, must not succeed", result, err)
	}

	invalidJSON := []byte(`not-json`)
	result, err = runWithArtifacts(t, "op-result-invalid-json", invalidJSON, "", nil)
	if err == nil || result.Status == spi.TaskStatusSucceeded {
		t.Fatalf("RunTask(invalid JSON) = %+v, err = %v, must not succeed", result, err)
	}
}

func testBlobStoreAndDeleteCapability(t *testing.T) {
	t.Helper()
	srv := newFakeNibServer(t)
	ctx := context.Background()
	payload := []byte("claim-check payload")
	deleter := &fakeBlobDeleter{srv: srv}
	adapter := newTestAdapter(t, srv, func(cfg *nibadapter.Config) { cfg.BlobDeleter = deleter })

	ref, err := adapter.BlobStore().Put(ctx, payload, "application/json")
	if err != nil {
		t.Fatalf("BlobStore.Put error = %v", err)
	}
	if ref.Digest != "sha256:"+sha256Hex(payload) || ref.SizeBytes != int64(len(payload)) {
		t.Fatalf("Put ref = %+v", ref)
	}
	got, err := adapter.BlobStore().Get(ctx, ref.Digest)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("BlobStore.Get = %q, err = %v", got, err)
	}
	stat, err := adapter.BlobStore().Stat(ctx, ref.Digest)
	if err != nil {
		t.Fatalf("BlobStore.Stat error = %v", err)
	}
	if stat.Digest != ref.Digest || stat.SizeBytes != int64(len(payload)) {
		t.Fatalf("Stat = %+v", stat)
	}
	if stat.ContentType != "" {
		t.Fatalf("Stat ContentType = %q, want empty for pinned HEAD without Content-Type", stat.ContentType)
	}
	if err := adapter.BlobStore().Delete(ctx, ref.Digest); err != nil {
		t.Fatalf("BlobStore.Delete error = %v", err)
	}
	if _, err := adapter.BlobStore().Get(ctx, ref.Digest); !errors.Is(err, nibadapter.ErrBlobNotFound) {
		t.Fatalf("Get after Delete err = %v, want ErrBlobNotFound", err)
	}
	if _, err := adapter.BlobStore().Stat(ctx, ref.Digest); !errors.Is(err, nibadapter.ErrBlobNotFound) {
		t.Fatalf("Stat after Delete err = %v, want ErrBlobNotFound", err)
	}
	if err := adapter.BlobStore().Delete(ctx, ref.Digest); err != nil {
		t.Fatalf("second Delete should be idempotent, got %v", err)
	}

	stock := newTestAdapter(t, srv, nil)
	stockRef, err := stock.BlobStore().Put(ctx, payload, "application/json")
	if err != nil {
		t.Fatalf("stock Put error = %v", err)
	}
	beforePresignDeletes := srv.presignDeleteCount()
	if err := stock.BlobStore().Delete(ctx, stockRef.Digest); !errors.Is(err, nibadapter.ErrBlobDeleteUnsupported) {
		t.Fatalf("stock Delete err = %v, want ErrBlobDeleteUnsupported", err)
	}
	if srv.presignDeleteCount() != beforePresignDeletes {
		t.Fatalf("stock Delete invented a presigned DELETE capability")
	}
	if _, err := stock.BlobStore().Get(ctx, stockRef.Digest); err != nil {
		t.Fatalf("stock Delete removed blob despite unsupported result: %v", err)
	}
	if status := srv.rawPresignDeleteStatus(t); status != http.StatusBadRequest {
		t.Fatalf("fake nib presign DELETE status = %d, want 400", status)
	}

	srv.setBlobGetOverride("ns/nerv/blobs/sha256/"+sha256Hex(payload), []byte("corrupt"))
	if _, err := stock.BlobStore().Get(ctx, stockRef.Digest); !errors.Is(err, nibadapter.ErrBlobDigestMismatch) {
		t.Fatalf("tampered Get err = %v, want ErrBlobDigestMismatch", err)
	}
}

func testExportedAPIHasNoNibTypes(t *testing.T) {
	t.Helper()
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedTypes | packages.NeedSyntax,
		Dir:  ".",
	}
	loaded, err := packages.Load(cfg, ".")
	if err != nil {
		t.Fatalf("packages.Load error = %v", err)
	}
	if len(loaded) != 1 || loaded[0].Types == nil {
		t.Fatalf("packages.Load returned %d packages without types", len(loaded))
	}
	scope := loaded[0].Types.Scope()
	seen := make(map[types.Type]bool)
	for _, name := range scope.Names() {
		if !token.IsExported(name) {
			continue
		}
		object := scope.Lookup(name)
		switch typed := object.(type) {
		case *types.TypeName:
			inspectExportedType(t, name, typed.Type(), seen)
		case *types.Func:
			if signature, ok := typed.Type().(*types.Signature); ok {
				inspectExportedSignature(t, name, signature, seen)
			}
		case *types.Var:
			inspectExportedType(t, name, typed.Type(), seen)
		}
	}
}

func inspectExportedType(t *testing.T, label string, typ types.Type, seen map[types.Type]bool) {
	t.Helper()
	if typ == nil {
		return
	}
	typ = types.Unalias(typ)
	if seen[typ] {
		return
	}
	seen[typ] = true
	switch typed := typ.(type) {
	case *types.Named:
		if obj := typed.Obj(); obj != nil && obj.Pkg() != nil && isForbiddenNibPackage(obj.Pkg().Path()) {
			t.Errorf("%s exposes forbidden nib type %s.%s", label, obj.Pkg().Path(), obj.Name())
		}
		for index := 0; index < typed.TypeArgs().Len(); index++ {
			inspectExportedType(t, label, typed.TypeArgs().At(index), seen)
		}
		for index := 0; index < typed.NumMethods(); index++ {
			method := typed.Method(index)
			if !method.Exported() {
				continue
			}
			if signature, ok := method.Type().(*types.Signature); ok {
				inspectExportedSignature(t, label+"."+method.Name(), signature, seen)
			}
		}
		inspectExportedType(t, label, typed.Underlying(), seen)
	case *types.Pointer:
		inspectExportedType(t, label, typed.Elem(), seen)
	case *types.Slice:
		inspectExportedType(t, label, typed.Elem(), seen)
	case *types.Array:
		inspectExportedType(t, label, typed.Elem(), seen)
	case *types.Map:
		inspectExportedType(t, label, typed.Key(), seen)
		inspectExportedType(t, label, typed.Elem(), seen)
	case *types.Chan:
		inspectExportedType(t, label, typed.Elem(), seen)
	case *types.Signature:
		inspectExportedSignature(t, label, typed, seen)
	case *types.Struct:
		for index := 0; index < typed.NumFields(); index++ {
			field := typed.Field(index)
			if !field.Exported() {
				continue
			}
			inspectExportedType(t, label+"."+field.Name(), field.Type(), seen)
		}
	case *types.Interface:
		for index := 0; index < typed.NumMethods(); index++ {
			method := typed.Method(index)
			if !method.Exported() {
				continue
			}
			if signature, ok := method.Type().(*types.Signature); ok {
				inspectExportedSignature(t, label+"."+method.Name(), signature, seen)
			}
		}
		for index := 0; index < typed.NumEmbeddeds(); index++ {
			inspectExportedType(t, label, typed.EmbeddedType(index), seen)
		}
	case *types.Tuple:
		for index := 0; index < typed.Len(); index++ {
			inspectExportedType(t, label, typed.At(index).Type(), seen)
		}
	case *types.TypeParam:
		inspectExportedType(t, label, typed.Constraint(), seen)
	}
}

func inspectExportedSignature(t *testing.T, label string, signature *types.Signature, seen map[types.Type]bool) {
	t.Helper()
	if signature == nil {
		return
	}
	if signature.Recv() != nil {
		inspectExportedType(t, label+".recv", signature.Recv().Type(), seen)
	}
	for index := 0; index < signature.Params().Len(); index++ {
		inspectExportedType(t, label+".param", signature.Params().At(index).Type(), seen)
	}
	for index := 0; index < signature.Results().Len(); index++ {
		inspectExportedType(t, label+".result", signature.Results().At(index).Type(), seen)
	}
}

func isForbiddenNibPackage(path string) bool {
	return path == "github.com/lonegunmanb/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/nib/") ||
		path == "github.com/lonegunmanb/sofa/nib" ||
		strings.HasPrefix(path, "github.com/lonegunmanb/sofa/nib/")
}

func actionRequest(operationID string, idempotency spi.IdempotencyClass, execution spi.ExecutionClass) spi.ActionRequest {
	return spi.ActionRequest{
		Causal: causalEnvelope(operationID), Provider: "github", ActionType: "close",
		Idempotency: idempotency, Execution: execution, Timeout: 2 * time.Second, PayloadJSON: []byte(`{"value":1}`),
	}
}

func actionRequestWithTimeout(operationID string, timeout time.Duration) spi.ActionRequest {
	request := actionRequest(operationID, spi.IdempotencyIdempotent, spi.ExecutionComplexOffload)
	request.Timeout = timeout
	return request
}

func taskRequest(operationID string, timeout time.Duration) spi.TaskRequest {
	return spi.TaskRequest{
		OperationID: operationID, Provider: "github", TaskType: "echo",
		Execution: spi.ExecutionComplexOffload, Timeout: timeout, PayloadJSON: []byte(`{"input":1}`),
		Causal: causalEnvelope(operationID),
	}
}

func causalEnvelope(operationID string) protocol.CausalEnvelope {
	return protocol.CausalEnvelope{
		ResourceKey: "repo/a", EventID: "event-" + operationID, OperationID: operationID,
		PlanRevision: "rev-1", SnapshotRevision: 1, AuthzEpoch: 1,
	}
}

func collectorSpec(collectorID string, execution spi.ExecutionClass) spi.CollectorSpec {
	return spi.CollectorSpec{
		ID: collectorID, Provider: "github", SignalType: "issue", Execution: execution,
		Guarantee: spi.DeliveryEvent, PollInterval: time.Second, ConfigJSON: []byte(`{"repo":"a/b"}`),
	}
}

func validEvent(eventID string) protocol.EventEnvelope {
	return protocol.EventEnvelope{
		EventID: eventID, RootEventIDs: []string{eventID}, ObservedAt: fixedTestNow.Add(-time.Second),
		SignalType: "github_issue", SignalName: "opened", ResourceKey: "repo/a", Payload: []byte(`{"ok":true}`),
	}
}

func newTestAdapter(t *testing.T, srv *fakeNibServer, mutate func(*nibadapter.Config)) *nibadapter.Adapter {
	t.Helper()
	cfg := nibadapter.Config{
		BaseURL: srv.server.URL, BearerToken: testBearerToken, IngressURL: testIngressURL,
		HTTPClient: &http.Client{Timeout: 5 * time.Second}, PollInterval: time.Millisecond,
		CleanupTimeout: 2 * time.Second,
		Now:            func() time.Time { return fixedTestNow },
	}
	if mutate != nil {
		mutate(&cfg)
	}
	adapter, err := nibadapter.New(cfg)
	if err != nil {
		t.Fatalf("nibadapter.New() error = %v", err)
	}
	return adapter
}

func expectedCanonicalTaskID(kind, operationID string) string {
	canonical, err := json.Marshal(struct {
		Namespace string `json:"namespace"`
		Kind      string `json:"kind"`
		ID        string `json:"id"`
	}{Namespace: "nerv", Kind: kind, ID: operationID})
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(canonical)
	return "nerv-" + hex.EncodeToString(sum[:])
}

func testTaskID(owner fakeOwnerRef, generation uint64) string {
	digest := sha256.New()
	for _, field := range []string{owner.Namespace, owner.Kind, owner.ID, owner.SubID} {
		_, _ = fmt.Fprintf(digest, "%d:%s;", len(field), field)
	}
	generationText := strconv.FormatUint(generation, 10)
	_, _ = fmt.Fprintf(digest, "%d:%s;", len(generationText), generationText)
	return hex.EncodeToString(digest.Sum(nil))
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func aggregateOutcomeDigest(refs []fakeArtifactRef) string {
	builder := strings.Builder{}
	for _, ref := range refs {
		builder.WriteString(ref.Name)
		builder.WriteByte(0)
		builder.WriteString(ref.RelPath)
		builder.WriteByte(0)
		builder.WriteString(ref.Digest)
		builder.WriteByte('\n')
	}
	return sha256Hex([]byte(builder.String()))
}

func assertSubmission(t *testing.T, submission fakeSubmission, wantID string, wantRequeue bool, wantSubID, wantKind, wantOperationID string) {
	t.Helper()
	if submission.Spec.TaskID != wantID {
		t.Fatalf("task ID = %q, want %q", submission.Spec.TaskID, wantID)
	}
	if pinned := testTaskID(submission.Spec.Owner, submission.Spec.Generation); submission.Spec.TaskID != pinned {
		t.Fatalf("task ID = %q, pinned identity = %q", submission.Spec.TaskID, pinned)
	}
	if submission.Spec.Owner.SubID != "" {
		t.Fatalf("action/task owner SubID = %q, want empty identity metadata", submission.Spec.Owner.SubID)
	}
	if submission.Spec.Owner.Kind != wantKind || submission.Spec.Owner.ID != wantOperationID {
		t.Fatalf("owner = %+v, want kind %q id %q", submission.Spec.Owner, wantKind, wantOperationID)
	}
	if submission.Spec.RequeueOnWorkerLoss == nil || *submission.Spec.RequeueOnWorkerLoss != wantRequeue {
		t.Fatalf("requeue_on_worker_loss = %v, want %v", submission.Spec.RequeueOnWorkerLoss, wantRequeue)
	}
	assertTolerations(t, submission.Spec)
	var payload map[string]any
	if err := json.Unmarshal(submission.Spec.Payload, &payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if payload["canonical_task_id"] != expectedCanonicalTaskID(wantKind, wantOperationID) {
		t.Fatalf("canonical_task_id = %v, want %q", payload["canonical_task_id"], expectedCanonicalTaskID(wantKind, wantOperationID))
	}
	if payload["subtype"] != wantSubID {
		t.Fatalf("payload subtype = %v, want %q", payload["subtype"], wantSubID)
	}
}

func assertTolerations(t *testing.T, spec fakeTaskSpec) {
	t.Helper()
	if len(spec.Resources.Tolerations) != 1 || spec.Resources.Tolerations[0] != nibadapter.TolerationDedicatedNerv {
		t.Fatalf("tolerations = %v, want [%s]", spec.Resources.Tolerations, nibadapter.TolerationDedicatedNerv)
	}
}

func writeTestJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
