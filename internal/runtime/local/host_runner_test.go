package local_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

// Probe map for TestLocalHostRunner_Adversarial:
// Probe 1: concurrent Start, caller-context cancellation survival via a post-cancel poll, Stop, and Close lifecycle interleavings.
// Probe 2: composite provider/type key isolation and bounded FIFO operation-route eviction.
// Probe 3: constructor, payload threshold, fail-closed execution, timeout, RetryAfter, and malformed route boundaries.
// Probe 4: failed factory retry, sink/cursor writes, and missing-handler execution leave retry state clean.
// Probe 5: MemStore plus CAS claim-check cold restart of host and runner, and action reconciliation via operation and remoteRef routes.
func TestLocalHostRunner_Adversarial(t *testing.T) {
	t.Run("Probe1_lifecycle_and_TOCTOU", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		host, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore(), DefaultInterval: time.Millisecond})
		if host.Kind() != "local" {
			t.Errorf("collector host Kind = %q, want local", host.Kind())
		}
		factoryEntered := make(chan struct{})
		releaseFactory := make(chan struct{})
		firstPollEntered := make(chan struct{})
		releaseFirstPoll := make(chan struct{})
		secondPollObserved := make(chan struct{}, 1)
		pollCtxCanceledEarly := make(chan struct{}, 1)
		pollCalls := 0
		_ = host.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) {
			close(factoryEntered)
			<-releaseFactory
			return func(pollCtx context.Context, _ string) (local.PollResult, error) {
				pollCalls++
				if pollCalls == 1 {
					close(firstPollEntered)
					select {
					case <-releaseFirstPoll:
						if pollCtx.Err() != nil {
							select {
							case pollCtxCanceledEarly <- struct{}{}:
							default:
							}
						}
						return local.PollResult{}, nil
					case <-pollCtx.Done():
						select {
						case pollCtxCanceledEarly <- struct{}{}:
						default:
						}
						return local.PollResult{}, pollCtx.Err()
					}
				}
				if pollCtx.Err() != nil {
					select {
					case pollCtxCanceledEarly <- struct{}{}:
					default:
					}
				}
				select {
				case secondPollObserved <- struct{}{}:
				default:
				}
				<-pollCtx.Done()
				return local.PollResult{}, pollCtx.Err()
			}, nil
		})
		spec := collectorSpec("same-id", "provider", "signal")
		startResult := make(chan error, 1)
		go func() { startResult <- host.Start(ctx, spec, discardSink) }()
		select {
		case <-factoryEntered:
		case <-time.After(time.Second):
			t.Fatal("Start did not enter the blocked factory within timeout")
		}
		secondErr := host.Start(context.Background(), spec, discardSink)
		close(releaseFactory)
		firstErr := <-startResult
		select {
		case <-firstPollEntered:
		case <-time.After(time.Second):
			t.Fatal("collector did not enter PollFunc within timeout")
		}
		cancel()
		close(releaseFirstPoll)
		var pollSurvived bool
		select {
		case <-secondPollObserved:
			pollSurvived = true
		case <-time.After(time.Second):
		}
		var pollCanceledEarly bool
		select {
		case <-pollCtxCanceledEarly:
			pollCanceledEarly = true
		default:
		}
		stopErr := host.Stop(context.Background(), spec.ID)
		closeErr := host.Close(context.Background())
		repeatCloseErr := host.Close(context.Background())
		postCloseErr := host.Start(context.Background(), spec, discardSink)
		missingStopErr := host.Stop(context.Background(), "removed")
		if !errors.Is(secondErr, local.ErrCollectorAlreadyRunning) {
			t.Errorf("second Start error = %v, want ErrCollectorAlreadyRunning", secondErr)
		}
		if firstErr != nil {
			t.Errorf("first Start error = %v", firstErr)
		}
		if !pollSurvived {
			t.Error("collector stopped when caller context was canceled")
		}
		if pollCanceledEarly {
			t.Error("PollFunc context was canceled by caller context cancellation")
		}
		if stopErr != nil {
			t.Errorf("Stop error = %v", stopErr)
		}
		if closeErr != nil || repeatCloseErr != nil {
			t.Errorf("Close errors = %v, %v", closeErr, repeatCloseErr)
		}
		if !errors.Is(postCloseErr, local.ErrHostClosed) {
			t.Errorf("Start after Close error = %v, want ErrHostClosed", postCloseErr)
		}
		if !errors.Is(missingStopErr, local.ErrCollectorNotFound) {
			t.Errorf("Stop missing collector error = %v", missingStopErr)
		}
	})

	t.Run("Probe2_key_isolation_and_FIFO", func(t *testing.T) {
		host, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore()})
		firstPollerErr := host.RegisterPoller("a.b", "c", emptyPoller)
		secondPollerErr := host.RegisterPoller("a", "b.c", emptyPoller)
		duplicatePollerErr := host.RegisterPoller("a.b", "c", emptyPoller)
		runner, _ := local.NewLocalActionRunner(local.ActionRunnerOptions{MaxOpRoutes: 2})
		if runner.Kind() != "local" {
			t.Errorf("action runner Kind = %q, want local", runner.Kind())
		}
		h := &recordingHandler{}
		firstHandlerErr := runner.RegisterHandler("a.b", "c", h)
		secondHandlerErr := runner.RegisterHandler("a", "b.c", h)
		duplicateHandlerErr := runner.RegisterHandler("a.b", "c", h)
		for _, id := range []string{"op-1", "op-2", "op-3"} {
			_ = runner.BindOperation(id, "a.b", "c")
		}
		_, evictedErr := runner.Reconcile(context.Background(), "op-1", "")
		_, retainedErr := runner.Reconcile(context.Background(), "op-3", "")
		runner.UnbindOperation("op-2")
		runner.UnbindOperation("op-3")
		_, unboundErr := runner.Reconcile(context.Background(), "op-3", "")
		if firstPollerErr != nil || secondPollerErr != nil {
			t.Errorf("distinct poller registrations: %v, %v", firstPollerErr, secondPollerErr)
		}
		if !errors.Is(duplicatePollerErr, local.ErrAlreadyRegistered) {
			t.Errorf("duplicate poller error = %v", duplicatePollerErr)
		}
		if firstHandlerErr != nil || secondHandlerErr != nil {
			t.Errorf("distinct handler registrations: %v, %v", firstHandlerErr, secondHandlerErr)
		}
		if !errors.Is(duplicateHandlerErr, local.ErrAlreadyRegistered) {
			t.Errorf("duplicate handler error = %v", duplicateHandlerErr)
		}
		if !errors.Is(evictedErr, local.ErrHandlerNotRegistered) {
			t.Errorf("evicted route error = %v", evictedErr)
		}
		if retainedErr != nil {
			t.Errorf("retained route error = %v", retainedErr)
		}
		if !errors.Is(unboundErr, local.ErrHandlerNotRegistered) {
			t.Errorf("unbound route error = %v", unboundErr)
		}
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
		_, negativeTimeoutErr := local.NewLocalActionRunner(local.ActionRunnerOptions{DefaultTimeout: -time.Second})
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

		inlineStore := newObservedCursorStore("inline-start")
		inlineHost, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: inlineStore, DefaultInterval: time.Millisecond})
		inlineDelivered := make(chan protocol.EventEnvelope, 1)
		inlineSecondPoll := make(chan string, 1)
		inlineCalls := 0
		_ = inlineHost.RegisterPoller("provider", "inline-boundary", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(_ context.Context, cursor string) (local.PollResult, error) {
				inlineCalls++
				if inlineCalls == 1 {
					return local.PollResult{Events: []protocol.EventEnvelope{validEvent(strings.Repeat("i", 4096))}, NextCursor: "inline-committed"}, nil
				}
				select {
				case inlineSecondPoll <- cursor:
				default:
				}
				return local.PollResult{}, nil
			}, nil
		})
		_ = inlineHost.Start(context.Background(), collectorSpec("inline-boundary", "provider", "inline-boundary"), func(_ context.Context, ev protocol.EventEnvelope) error { inlineDelivered <- ev; return nil })
		var inlineEvent protocol.EventEnvelope
		select {
		case inlineEvent = <-inlineDelivered:
		case <-time.After(time.Second):
			t.Fatal("inline collector did not deliver event")
		}
		select {
		case inlineCursorAfterSave := <-inlineSecondPoll:
			if inlineCursorAfterSave != "inline-committed" {
				t.Errorf("inline second poll cursor = %q, want inline-committed", inlineCursorAfterSave)
			}
		case <-time.After(time.Second):
			t.Fatal("inline collector did not persist cursor before next poll")
		}
		inlineCursor, _, _ := inlineStore.LoadCursor(context.Background(), "inline-boundary")
		_ = inlineHost.Close(context.Background())

		overStore := newObservedCursorStore("over-start")
		overHost, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: overStore, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond})
		overPolled := make(chan struct{}, 2)
		overDelivered := make(chan protocol.EventEnvelope, 1)
		_ = overHost.RegisterPoller("provider", "over-boundary", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(context.Context, string) (local.PollResult, error) {
				select {
				case overPolled <- struct{}{}:
				default:
				}
				return local.PollResult{Events: []protocol.EventEnvelope{validEvent(strings.Repeat("o", 4097))}, NextCursor: "over-must-not-commit"}, nil
			}, nil
		})
		_ = overHost.Start(context.Background(), collectorSpec("over-boundary", "provider", "over-boundary"), func(_ context.Context, ev protocol.EventEnvelope) error { overDelivered <- ev; return nil })
		for i := 0; i < 2; i++ {
			select {
			case <-overPolled:
			case <-time.After(time.Second):
				t.Fatal("oversized collector did not retry after fail-closed offload")
			}
		}
		_ = overHost.Close(context.Background())
		overCursor, _, _ := overStore.LoadCursor(context.Background(), "over-boundary")
		_ = host.Close(context.Background())
		overSinkCalled := false
		select {
		case <-overDelivered:
			overSinkCalled = true
		default:
		}
		if overSinkCalled {
			t.Error("4097-byte payload reached sink without blob store")
		}
		if string(inlineEvent.Payload) != strings.Repeat("i", 4096) {
			t.Errorf("inline payload length = %d, want 4096", len(inlineEvent.Payload))
		}
		if inlineCursor != "inline-committed" {
			t.Errorf("inline cursor = %q, want inline-committed", inlineCursor)
		}
		if overCursor != "over-start" {
			t.Errorf("oversized cursor = %q, want unchanged initial cursor", overCursor)
		}
		if nilCursorErr == nil || invalidHostErr == nil || invalidRunnerErr == nil || negativeRunnerErr == nil || negativeTimeoutErr == nil {
			t.Error("constructors accepted invalid options")
		}
		if !errors.Is(complexStartErr, spi.ErrNibRequired) || !errors.Is(complexErr, spi.ErrNibRequired) {
			t.Errorf("complex execution errors = %v, %v", complexStartErr, complexErr)
		}
		if !errors.Is(timeoutErr, local.ErrTimeoutExceeded) {
			t.Errorf("timeout error = %v", timeoutErr)
		}
		if !errors.Is(malformedPrefixErr, local.ErrHandlerNotRegistered) || !errors.Is(malformedKeyErr, local.ErrHandlerNotRegistered) || !errors.Is(nilRemoteErr, local.ErrHandlerNotRegistered) {
			t.Errorf("malformed/empty route errors = %v, %v, %v", malformedPrefixErr, malformedKeyErr, nilRemoteErr)
		}
	})

	t.Run("Probe4_fault_rollback", func(t *testing.T) {
		retryHost, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore(), BaseBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond})
		injectedFactoryErr := errors.New("injected factory failure")
		factoryAttempts := 0
		_ = retryHost.RegisterPoller("provider", "retry-error", func(spec spi.CollectorSpec) (local.PollFunc, error) {
			factoryAttempts++
			if factoryAttempts == 1 {
				return nil, injectedFactoryErr
			}
			return emptyPoller(spec)
		})
		firstFactoryErr := retryHost.Start(context.Background(), collectorSpec("retry-factory", "provider", "retry-error"), discardSink)
		secondFactoryErr := retryHost.Start(context.Background(), collectorSpec("retry-factory", "provider", "retry-error"), discardSink)
		stopFactoryErr := retryHost.Stop(context.Background(), "retry-factory")
		nilFactoryAttempts := 0
		_ = retryHost.RegisterPoller("provider", "retry-nil", func(spec spi.CollectorSpec) (local.PollFunc, error) {
			nilFactoryAttempts++
			if nilFactoryAttempts == 1 {
				return nil, nil
			}
			return emptyPoller(spec)
		})
		firstNilErr := retryHost.Start(context.Background(), collectorSpec("retry-nil", "provider", "retry-nil"), discardSink)
		secondNilErr := retryHost.Start(context.Background(), collectorSpec("retry-nil", "provider", "retry-nil"), discardSink)
		stopNilErr := retryHost.Stop(context.Background(), "retry-nil")
		_ = retryHost.Close(context.Background())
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

		saveStore := newSaveFailCursorStore("committed-before")
		saveHost, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: saveStore, DefaultInterval: time.Millisecond})
		saveDelivered := make(chan protocol.EventEnvelope, 1)
		_ = saveHost.RegisterPoller("provider", "save-only-fails", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(context.Context, string) (local.PollResult, error) {
				return local.PollResult{Events: []protocol.EventEnvelope{validEvent("delivered-before-save")}, NextCursor: "uncommitted"}, nil
			}, nil
		})
		_ = saveHost.Start(context.Background(), collectorSpec("save-only", "provider", "save-only-fails"), func(_ context.Context, ev protocol.EventEnvelope) error { saveDelivered <- ev; return nil })
		var deliveredEvent protocol.EventEnvelope
		select {
		case deliveredEvent = <-saveDelivered:
		case <-time.After(time.Second):
		}
		for i := 0; i < 2; i++ {
			select {
			case <-saveStore.saveAttempted:
			case <-time.After(time.Second):
				i = 2
			}
		}
		committedCursor, _, _ := saveStore.LoadCursor(context.Background(), "save-only")
		attemptedCursor, saveAttempts := saveStore.attemptedValue()
		_ = saveHost.Close(context.Background())
		if string(deliveredEvent.Payload) != "delivered-before-save" {
			t.Errorf("sink payload = %q", deliveredEvent.Payload)
		}
		if attemptedCursor != "uncommitted" {
			t.Errorf("SaveCursor attempted %q, want uncommitted", attemptedCursor)
		}
		if committedCursor != "committed-before" {
			t.Errorf("committed cursor = %q, want unchanged", committedCursor)
		}
		if saveAttempts < 2 {
			t.Errorf("SaveCursor attempts = %d, want retry after first failure", saveAttempts)
		}
		if !errors.Is(missingHandlerErr, local.ErrHandlerNotRegistered) {
			t.Errorf("missing handler error = %v", missingHandlerErr)
		}
		if !errors.Is(firstFactoryErr, injectedFactoryErr) {
			t.Errorf("first factory Start error = %v, want injected factory failure", firstFactoryErr)
		}
		if secondFactoryErr != nil || stopFactoryErr != nil || factoryAttempts != 2 {
			t.Errorf("factory retry = (%v, %v), attempts=%d, want retry success/Stop", secondFactoryErr, stopFactoryErr, factoryAttempts)
		}
		if firstNilErr == nil || errors.Is(firstNilErr, local.ErrCollectorAlreadyRunning) || !strings.Contains(firstNilErr.Error(), "nil PollFunc") {
			t.Errorf("first nil-factory Start error = %v, want nil PollFunc error", firstNilErr)
		}
		if secondNilErr != nil || stopNilErr != nil || nilFactoryAttempts != 2 {
			t.Errorf("nil-factory retry = (%v, %v), attempts=%d, want retry success/Stop", secondNilErr, stopNilErr, nilFactoryAttempts)
		}
	})

	t.Run("Probe5_MemStore_CAS_and_cold_restart", func(t *testing.T) {
		mem := store.NewMemStore()
		blobs, blobErr := local.NewLocalCASBlobStore(t.TempDir())
		if blobErr != nil {
			t.Fatalf("NewLocalCASBlobStore: %v", blobErr)
		}
		host1, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: mem, Blobs: blobs, DefaultInterval: time.Millisecond})
		pollAttempts := 0
		firstPollDone := make(chan string, 1)
		_ = host1.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(_ context.Context, cursor string) (local.PollResult, error) {
				pollAttempts++
				if pollAttempts == 1 {
					return local.PollResult{Events: []protocol.EventEnvelope{validEvent(strings.Repeat("z", 5000))}, NextCursor: "cursor-1"}, nil
				}
				select {
				case firstPollDone <- cursor:
				default:
				}
				return local.PollResult{}, nil
			}, nil
		})
		delivered := make(chan protocol.EventEnvelope, 2)
		startErr := host1.Start(context.Background(), collectorSpec("cold-id", "provider", "signal"), func(_ context.Context, ev protocol.EventEnvelope) error {
			select {
			case delivered <- ev:
			default:
			}
			return nil
		})
		var firstEvent protocol.EventEnvelope
		select {
		case firstEvent = <-delivered:
		case <-time.After(time.Second):
			t.Fatal("host #1 did not deliver the claim-checked event")
		}
		select {
		case firstCursor := <-firstPollDone:
			if firstCursor != "cursor-1" {
				t.Errorf("host #1 second poll cursor = %q, want cursor-1", firstCursor)
			}
		case <-time.After(time.Second):
			t.Fatal("host #1 did not complete cursor persistence before restart")
		}
		closeErr := host1.Close(context.Background())
		select {
		case extra := <-delivered:
			t.Errorf("unexpected extra claim-check delivery: %#v", extra)
		default:
		}
		cursorAfterClose, cursorFound, cursorErr := mem.LoadCursor(context.Background(), "cold-id")

		host2, _ := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: mem, Blobs: blobs})
		restartedCursor := make(chan string, 1)
		_ = host2.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) {
			return func(_ context.Context, cursor string) (local.PollResult, error) {
				select {
				case restartedCursor <- cursor:
				default:
				}
				return local.PollResult{}, nil
			}, nil
		})
		restartStartErr := host2.Start(context.Background(), collectorSpec("cold-id", "provider", "signal"), discardSink)
		var host2Cursor string
		select {
		case host2Cursor = <-restartedCursor:
		case <-time.After(time.Second):
			t.Fatal("cold-restarted host #2 did not poll")
		}
		restartCloseErr := host2.Close(context.Background())

		runner1, _ := local.NewLocalActionRunner(local.ActionRunnerOptions{})
		_ = runner1.RegisterHandler("provider", "action", &recordingHandler{})
		_ = runner1.BindOperation("cold-op", "provider", "action")
		_, firstBoundErr := runner1.Reconcile(context.Background(), "cold-op", "")

		runner2, _ := local.NewLocalActionRunner(local.ActionRunnerOptions{})
		_ = runner2.BindOperation("cold-op", "provider", "action")
		_ = runner2.RegisterHandler("provider", "action", &recordingHandler{})
		boundReceipt, boundErr := runner2.Reconcile(context.Background(), "cold-op", "")
		remoteReceipt, remoteErr := runner2.Reconcile(context.Background(), "cold-other", "provider.action:remote-1")

		resolvedPayload, resolveErr := local.ResolvePayload(context.Background(), blobs, firstEvent)
		if startErr != nil || closeErr != nil || restartStartErr != nil || restartCloseErr != nil {
			t.Errorf("host lifecycle errors = %v, %v, %v, %v", startErr, closeErr, restartStartErr, restartCloseErr)
		}
		if cursorErr != nil || !cursorFound || cursorAfterClose != "cursor-1" {
			t.Errorf("cold cursor = %q, found=%v, err=%v", cursorAfterClose, cursorFound, cursorErr)
		}
		if host2Cursor != "cursor-1" {
			t.Errorf("cold-restarted host cursor = %q, want cursor-1", host2Cursor)
		}
		if resolveErr != nil || string(resolvedPayload) != strings.Repeat("z", 5000) {
			t.Errorf("claim-check payload round-trip = len %d, err=%v, want 5000 bytes", len(resolvedPayload), resolveErr)
		}
		if firstBoundErr != nil {
			t.Errorf("runner #1 bound Reconcile error = %v", firstBoundErr)
		}
		if boundErr != nil || boundReceipt.OperationID != "cold-op" {
			t.Errorf("cold-restarted bound Reconcile receipt = %#v, err=%v", boundReceipt, boundErr)
		}
		if remoteErr != nil || remoteReceipt.RemoteRef != "provider.action:remote-1" {
			t.Errorf("cold-restarted remoteRef Reconcile receipt = %#v, err=%v", remoteReceipt, remoteErr)
		}
	})
}

func TestLocalCollectorHost_StartReturnsBeforeBlockingPoll(t *testing.T) {
	host, err := local.NewLocalCollectorHost(local.CollectorHostOptions{
		Cursors:         store.NewMemStore(),
		DefaultInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewLocalCollectorHost: %v", err)
	}
	pollEntered := make(chan struct{}, 1)
	pollCanceled := make(chan struct{}, 1)
	registerErr := host.RegisterPoller("provider", "streaming", func(spi.CollectorSpec) (local.PollFunc, error) {
		return func(ctx context.Context, _ string) (local.PollResult, error) {
			select {
			case pollEntered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			select {
			case pollCanceled <- struct{}{}:
			default:
			}
			return local.PollResult{}, ctx.Err()
		}, nil
	})
	if registerErr != nil {
		t.Fatalf("RegisterPoller: %v", registerErr)
	}
	spec := collectorSpec("streaming-id", "provider", "streaming")
	startDone := make(chan error, 1)
	go func() {
		startDone <- host.Start(context.Background(), spec, discardSink)
	}()
	select {
	case startErr := <-startDone:
		if startErr != nil {
			t.Fatalf("Start error = %v", startErr)
		}
	case <-time.After(time.Second):
		_ = host.Close(context.Background())
		t.Fatal("Start blocked waiting for the first PollFunc call to return")
	}
	select {
	case <-pollEntered:
	case <-time.After(time.Second):
		t.Fatal("collector did not enter PollFunc after Start returned")
	}
	select {
	case <-pollCanceled:
		t.Fatal("PollFunc context was canceled before Stop")
	default:
	}
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- host.Stop(context.Background(), spec.ID)
	}()
	select {
	case stopErr := <-stopDone:
		if stopErr != nil {
			t.Fatalf("Stop error = %v", stopErr)
		}
	case <-time.After(time.Second):
		t.Fatal("Stop did not complete after canceling the blocking PollFunc")
	}
	select {
	case <-pollCanceled:
	case <-time.After(time.Second):
		t.Fatal("Stop did not cancel the blocking PollFunc context")
	}
}

func TestLocalActionRunner_RejectsTypedNilHandler(t *testing.T) {
	runner, err := local.NewLocalActionRunner(local.ActionRunnerOptions{})
	if err != nil {
		t.Fatalf("NewLocalActionRunner: %v", err)
	}
	var typedNil *typedNilHandler
	if registerErr := runner.RegisterHandler("provider", "typed-nil", typedNil); registerErr == nil {
		t.Fatal("RegisterHandler accepted typed-nil handler")
	}
	req := validRequest("typed-nil-op")
	req.ActionType = "typed-nil"
	if _, execErr := runner.Execute(context.Background(), req); !errors.Is(execErr, local.ErrHandlerNotRegistered) {
		t.Errorf("Execute after rejected typed-nil handler error = %v, want ErrHandlerNotRegistered", execErr)
	}
}

func TestLocalCollectorHost_RejectsTypedNilCursorStore(t *testing.T) {
	var typedNil *typedNilCursorStore
	if _, err := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: typedNil}); err == nil {
		t.Error("NewLocalCollectorHost accepted typed-nil cursor store")
	}
}

func TestLocalCollectorHost_TypedNilOptionalBlobStoreFailsClosed(t *testing.T) {
	mem := store.NewMemStore()
	var typedNil *typedNilBlobStore
	host, err := local.NewLocalCollectorHost(local.CollectorHostOptions{
		Cursors:     mem,
		Blobs:       typedNil,
		BaseBackoff: time.Millisecond,
		MaxBackoff:  time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewLocalCollectorHost: %v", err)
	}
	polled := make(chan struct{}, 2)
	_ = host.RegisterPoller("provider", "signal", func(spi.CollectorSpec) (local.PollFunc, error) {
		return func(context.Context, string) (local.PollResult, error) {
			select {
			case polled <- struct{}{}:
			default:
			}
			return local.PollResult{Events: []protocol.EventEnvelope{validEvent(strings.Repeat("x", 4097))}, NextCursor: "must-not-advance"}, nil
		}, nil
	})
	typedNilBlobPutCalls.Store(0)
	_ = host.Start(context.Background(), collectorSpec("typed-nil-blobs", "provider", "signal"), discardSink)
	for i := 0; i < 2; i++ {
		select {
		case <-polled:
		case <-time.After(time.Second):
			t.Fatal("collector did not poll after oversized payload failure")
		}
	}
	_ = host.Close(context.Background())
	cursor, found, cursorErr := mem.LoadCursor(context.Background(), "typed-nil-blobs")
	if cursorErr != nil || found || cursor != "" {
		t.Errorf("cursor after typed-nil blob offload = %q, found=%v, err=%v, want unset", cursor, found, cursorErr)
	}
	if calls := typedNilBlobPutCalls.Load(); calls != 0 {
		t.Errorf("typed-nil blob store Put calls = %d, want 0", calls)
	}
}

func TestLocalHostRunner_ConstructorValidation(t *testing.T) {
	_, hostErr := local.NewLocalCollectorHost(local.CollectorHostOptions{Cursors: store.NewMemStore(), MaxBackoff: time.Second, BaseBackoff: 2 * time.Second})
	_, runnerErr := local.NewLocalActionRunner(local.ActionRunnerOptions{DefaultTimeout: 31 * time.Second, MaxTimeout: 30 * time.Second})
	if hostErr == nil {
		t.Error("collector host accepted BaseBackoff greater than MaxBackoff")
	}
	if runnerErr == nil {
		t.Error("action runner accepted DefaultTimeout greater than MaxTimeout")
	}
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

type observedCursorStore struct {
	mu      sync.Mutex
	cursors map[string]string
}

func newObservedCursorStore(initial string) *observedCursorStore {
	return &observedCursorStore{cursors: map[string]string{"inline-boundary": initial, "over-boundary": initial}}
}
func (s *observedCursorStore) LoadCursor(_ context.Context, id string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cursor, ok := s.cursors[id]
	return cursor, ok, nil
}
func (s *observedCursorStore) SaveCursor(_ context.Context, id, cursor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cursors[id] = cursor
	return nil
}

type saveFailCursorStore struct {
	mu            sync.Mutex
	cursors       map[string]string
	attempted     string
	attempts      int
	saveAttempted chan struct{}
}

func newSaveFailCursorStore(initial string) *saveFailCursorStore {
	return &saveFailCursorStore{cursors: map[string]string{"save-only": initial}, saveAttempted: make(chan struct{}, 2)}
}
func (s *saveFailCursorStore) LoadCursor(_ context.Context, id string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cursor, ok := s.cursors[id]
	return cursor, ok, nil
}
func (s *saveFailCursorStore) SaveCursor(_ context.Context, _ string, cursor string) error {
	s.mu.Lock()
	s.attempted = cursor
	s.attempts++
	s.mu.Unlock()
	select {
	case s.saveAttempted <- struct{}{}:
	default:
	}
	return errors.New("injected SaveCursor-only failure")
}
func (s *saveFailCursorStore) attemptedValue() (string, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempted, s.attempts
}

// failingCursorStore injects persistence failures at the cursor seam.
type failingCursorStore struct{}

func (failingCursorStore) LoadCursor(context.Context, string) (string, bool, error) {
	return "", false, errors.New("injected cursor load failure")
}
func (failingCursorStore) SaveCursor(context.Context, string, string) error {
	return errors.New("injected cursor save failure")
}

type typedNilHandler struct{}

func (*typedNilHandler) Execute(context.Context, spi.ActionRequest) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{}, nil
}
func (*typedNilHandler) Reconcile(context.Context, string, string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{}, nil
}

type typedNilCursorStore struct{}

func (*typedNilCursorStore) LoadCursor(context.Context, string) (string, bool, error) {
	return "", false, nil
}
func (*typedNilCursorStore) SaveCursor(context.Context, string, string) error { return nil }

var typedNilBlobPutCalls atomic.Int32

type typedNilBlobStore struct{}

func (*typedNilBlobStore) Put(context.Context, []byte, string) (spi.BlobRef, error) {
	typedNilBlobPutCalls.Add(1)
	return spi.BlobRef{}, errors.New("typed-nil blob store must not be called")
}
func (*typedNilBlobStore) Get(context.Context, string) ([]byte, error) {
	return nil, errors.New("typed-nil blob store must not be called")
}
func (*typedNilBlobStore) Stat(context.Context, string) (spi.BlobRef, error) {
	return spi.BlobRef{}, errors.New("typed-nil blob store must not be called")
}
func (*typedNilBlobStore) Delete(context.Context, string) error {
	return errors.New("typed-nil blob store must not be called")
}
