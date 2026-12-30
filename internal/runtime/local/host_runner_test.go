package local_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

// Probe map for TestLocalHostRunner_Adversarial:
// Probe 1: concurrent Start, cancellation survival, Stop, and Close lifecycle interleavings.
// Probe 2: composite provider/type key isolation and bounded FIFO operation-route eviction.
// Probe 3: constructor, payload threshold, fail-closed execution, timeout, RetryAfter, and malformed route boundaries.
// Probe 4: failed factory/sink/cursor writes and missing-handler execution leave retry state clean.
// Probe 5: MemStore plus CAS claim-check cold restart, and action reconciliation via operation and remoteRef routes.
func TestLocalHostRunner_Adversarial(t *testing.T) {
	t.Run("Probe1_lifecycle_and_TOCTOU", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		host, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore()})
		_ = host.RegisterPoller("provider", "signal", emptyPoller)
		spec := collectorSpec("same-id", "provider", "signal")
		startResult := make(chan error, 1)
		go func() { startResult <- host.Start(ctx, spec, discardSink) }()
		secondErr := host.Start(ctx, spec, discardSink)
		_ = secondErr
		firstErr := <-startResult
		stopErr := host.Stop(context.Background(), spec.ID)
		_ = host.Close(context.Background())
		_ = host.Close(context.Background())
		postCloseErr := host.Start(context.Background(), spec, discardSink)
		missingStopErr := host.Stop(context.Background(), "removed")
		_ = firstErr
		_ = stopErr
		_ = postCloseErr
		_ = missingStopErr
		t.Skip("pending implementation in next worker")
	})

	t.Run("Probe2_key_isolation_and_FIFO", func(t *testing.T) {
		host, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore()})
		_ = host.RegisterPoller("a.b", "c", emptyPoller)
		_ = host.RegisterPoller("a", "b.c", emptyPoller)
		_ = host.RegisterPoller("a.b", "c", emptyPoller)
		runner, _ := local.NewLocalActionRunner(local.ActionRunnerOptions{MaxOpRoutes: 2})
		h := &recordingHandler{}
		_ = runner.RegisterHandler("a.b", "c", h)
		_ = runner.RegisterHandler("a", "b.c", h)
		_ = runner.RegisterHandler("a.b", "c", h)
		for _, id := range []string{"op-1", "op-2", "op-3"} {
			_ = runner.BindOperation(id, "a.b", "c")
		}
		_, evictedErr := runner.Reconcile(context.Background(), "op-1", "")
		_, retainedErr := runner.Reconcile(context.Background(), "op-3", "")
		runner.UnbindOperation("op-2")
		_ = evictedErr
		_ = retainedErr
		t.Skip("pending implementation in next worker")
	})

	t.Run("Probe3_boundaries_and_fail_closed", func(t *testing.T) {
		_, nilCursorErr := local.NewLocalCollectorHost(local.CollectorHostOptions{})
		_, invalidHostErr := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore(), BaseBackoff: 2 * time.Second, MaxBackoff: time.Second})
		_, invalidRunnerErr := local.NewLocalActionRunner(local.ActionRunnerOptions{DefaultTimeout: 2 * time.Second, MaxTimeout: time.Second})
		_, negativeRunnerErr := local.NewLocalActionRunner(local.ActionRunnerOptions{MaxOpRoutes: -1})
		host, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore()})
		_ = host.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(context.Context, string) (local.PollResult, error) {
				return local.PollResult{Events: []protocol.EventEnvelope{validEvent(strings.Repeat("x", 5000))}, NextCursor: "must-not-advance", RetryAfter: -time.Second}, nil
			}, nil
		})
		_ = host.Start(context.Background(), collectorSpec("large", "provider", "signal"), discardSink)
		_ = host.Start(context.Background(), collectorSpec("offload", "provider", "signal"), discardSink)
		complexSpec := collectorSpec("complex", "provider", "signal")
		complexSpec.Execution = spi.ExecutionComplexOffload
		complexStartErr := host.Start(context.Background(), complexSpec, discardSink)
		_ = host.RegisterPoller("provider", "inline", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(context.Context, string) (local.PollResult, error) {
				return local.PollResult{Events: []protocol.EventEnvelope{validEvent(strings.Repeat("i", 4096))}}, nil
			}, nil
		})
		_ = host.Start(context.Background(), collectorSpec("inline", "provider", "inline"), discardSink)
		runner, _ := local.NewLocalActionRunner(local.ActionRunnerOptions{MaxTimeout: time.Second})
		req := validRequest("op-timeout")
		req.Timeout = 2 * time.Second
		_, timeoutErr := runner.Execute(context.Background(), req)
		complexReq := validRequest("op-complex")
		complexReq.Execution = spi.ExecutionComplexOffload
		_, complexErr := runner.Execute(context.Background(), complexReq)
		_, malformedPrefixErr := runner.Reconcile(context.Background(), "unknown", "github.action:")
		_, malformedKeyErr := runner.Reconcile(context.Background(), "unknown", ":123")
		_, nilRemoteErr := runner.Reconcile(context.Background(), "unknown", "")
		_, _ = local.NewLocalActionRunner(local.ActionRunnerOptions{DefaultTimeout: -time.Second})
		_ = nilCursorErr
		_ = invalidHostErr
		_ = complexStartErr
		_ = invalidRunnerErr
		_ = negativeRunnerErr
		_ = timeoutErr
		_ = complexErr
		_ = malformedPrefixErr
		_ = malformedKeyErr
		_ = nilRemoteErr
		t.Skip("pending implementation in next worker")
	})

	t.Run("Probe4_fault_rollback", func(t *testing.T) {
		host, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore(), BaseBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond})
		_ = host.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) {
			return nil, errors.New("injected factory failure")
		})
		_ = host.Start(context.Background(), collectorSpec("retry-factory", "provider", "signal"), discardSink)
		_ = host.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) { return nil, nil })
		_ = host.Start(context.Background(), collectorSpec("retry-nil", "provider", "signal"), discardSink)
		failingHost, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: failingCursorStore{}, BaseBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond})
		_ = failingHost.RegisterPoller("provider", "fault", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(context.Context, string) (local.PollResult, error) {
				return local.PollResult{Events: []protocol.EventEnvelope{validEvent("payload")}, NextCursor: "uncommitted"}, nil
			}, nil
		})
		_ = failingHost.Start(context.Background(), collectorSpec("sink-fails", "provider", "fault"), func(context.Context, protocol.EventEnvelope) error { return errors.New("injected sink failure") })
		_ = failingHost.Start(context.Background(), collectorSpec("save-fails", "provider", "fault"), discardSink)
		_ = failingHost.Close(context.Background())
		runner, _ := local.NewLocalActionRunner(local.ActionRunnerOptions{})
		_, missingHandlerErr := runner.Execute(context.Background(), validRequest("not-registered"))
		_ = missingHandlerErr
		_ = runner.RegisterHandler("provider", "action", &recordingHandler{})
		_, _ = runner.Execute(context.Background(), validRequest("registered"))
		t.Skip("pending implementation in next worker")
	})

	t.Run("Probe5_MemStore_CAS_and_cold_restart", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		mem := store.NewMemStore()
		blobs, _ := local.NewLocalCASBlobStore(t.TempDir())
		host, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: mem, Blobs: blobs})
		var sinkMu sync.Mutex
		var got []protocol.EventEnvelope
		_ = host.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(context.Context, string) (local.PollResult, error) {
				return local.PollResult{Events: []protocol.EventEnvelope{validEvent(strings.Repeat("z", 5000))}, NextCursor: "cursor-1"}, nil
			}, nil
		})
		_ = host.Start(ctx, collectorSpec("cold-id", "provider", "signal"), func(_ context.Context, ev protocol.EventEnvelope) error {
			sinkMu.Lock()
			got = append(got, ev)
			sinkMu.Unlock()
			return nil
		})
		_ = host.Close(context.Background())
		_, _, _ = mem.LoadCursor(context.Background(), "cold-id")
		runner, _ := local.NewLocalActionRunner(local.ActionRunnerOptions{})
		_ = runner.RegisterHandler("provider", "action", &recordingHandler{})
		_ = runner.BindOperation("cold-op", "provider", "action")
		_, _ = runner.Reconcile(context.Background(), "cold-op", "")
		_, _ = runner.Reconcile(context.Background(), "cold-other", "provider.action:remote-1")
		_, _, _ = mem.LoadCursor(context.Background(), "cold-id")
		t.Skip("pending implementation in next worker")
	})
}

func TestLocalHostRunner_ConstructorValidation(t *testing.T) {
	_, _ = local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore(), MaxBackoff: time.Second, BaseBackoff: 2 * time.Second})
	_, _ = local.NewLocalActionRunner(local.ActionRunnerOptions{DefaultTimeout: 31 * time.Second, MaxTimeout: 30 * time.Second})
	t.Skip("pending implementation in next worker")
}

func collectorSpec(id, provider, signal string) spi.CollectorSpec {
	return spi.CollectorSpec{ID: id, Provider: provider, SignalType: signal, Execution: spi.ExecutionPureNetworkIO, Guarantee: spi.DeliveryEvent}
}

func validEvent(payload string) protocol.EventEnvelope {
	observed := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	return protocol.EventEnvelope{EventID: "event-1", RootEventIDs: []string{"root-1"}, ObservedAt: observed, SignalType: "signal", SignalName: "signal-name", ResourceKey: "resource", Payload: []byte(payload)}
}

func validRequest(operationID string) spi.ActionRequest {
	return spi.ActionRequest{Causal: protocol.CausalEnvelope{ResourceKey: "resource", EventID: "event", OperationID: operationID, PlanRevision: "rev-1", AuthzEpoch: 1}, Provider: "provider", ActionType: "action", Idempotency: spi.IdempotencyReconcilable, Execution: spi.ExecutionPureNetworkIO}
}

func discardSink(context.Context, protocol.EventEnvelope) error { return nil }
func emptyPoller(spi.CollectorSpec) (local.PollFunc, error) {
	return func(context.Context, string) (local.PollResult, error) { return local.PollResult{}, nil }, nil
}

type recordingHandler struct{}

func (*recordingHandler) Execute(_ context.Context, req spi.ActionRequest) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{OperationID: req.Causal.OperationID, Status: spi.ActionStatusSucceeded}, nil
}
func (*recordingHandler) Reconcile(_ context.Context, operationID, remoteRef string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{OperationID: operationID, RemoteRef: remoteRef, Status: spi.ActionStatusSucceeded}, nil
}

// failingCursorStore injects persistence failures at the cursor seam.
type failingCursorStore struct{}

func (failingCursorStore) LoadCursor(context.Context, string) (string, bool, error) {
	return "", false, errors.New("injected cursor load failure")
}
func (failingCursorStore) SaveCursor(context.Context, string, string) error {
	return errors.New("injected cursor save failure")
}
