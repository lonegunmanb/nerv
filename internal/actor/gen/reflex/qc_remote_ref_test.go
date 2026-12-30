package reflex_test

import (
	"path/filepath"
	"testing"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/spi"
)

func TestQCReconcileRemoteRef(t *testing.T) {
	path := filepath.Join(t.TempDir(), "remote-ref.sqlite")
	store := openReflexStore(t, path)
	sm, err := store.StateManager("reflex", reflexID)
	mustReflex(t, err)

	io := &reflexIO{}
	runner := &runnerSpy{
		execute:   []runnerResult{{status: spi.ActionStatusPending, ref: "job/42"}},
		reconcile: []runnerResult{{status: spi.ActionStatusPending}, {status: spi.ActionStatusSucceeded, ref: "job/42"}},
	}
	actor := newReflex(sm, io, runner)
	req := dispatchRequest(spi.IdempotencyReconcilable)
	afterDispatch(t, actor, req)
	_, err = actor.Invoke(t.Context(), io.dispatchWake(t).TargetMethod, nil)
	mustReflex(t, err)
	_, state := assertPhase(t, sm, actors.ReflexReconciling, false)
	if state.State.RemoteRef != "job/42" {
		t.Fatalf("persisted RemoteRef = %q; want job/42", state.State.RemoteRef)
	}
	mustReflex(t, store.Close())

	reopened := openReflexStore(t, path)
	fresh, err := reopened.StateManager("reflex", reflexID)
	mustReflex(t, err)
	restarted := newReflex(fresh, io, runner)
	mustReflex(t, restarted.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
	_, pendingState := assertPhase(t, fresh, actors.ReflexReconciling, false)
	if pendingState.State.RemoteRef != "job/42" {
		t.Fatalf("pending reconcile cleared RemoteRef: %q", pendingState.State.RemoteRef)
	}
	mustReflex(t, restarted.DispatchReminder(t.Context(), actors.ReflexRetryReminder))
	env, final := assertPhase(t, fresh, actors.ReflexSucceeded, false)
	if final.State.RemoteRef != "job/42" {
		t.Fatalf("confirmed RemoteRef = %q; want job/42", final.State.RemoteRef)
	}
	if len(env.Outbox) != 1 {
		t.Fatalf("success outbox = %+v; want exactly one emitted event", env.Outbox)
	}
	runner.assertCalls(t, 1, 2)
	runner.mu.Lock()
	reconcileCalls := append([][2]string(nil), runner.reconcileCalls...)
	runner.mu.Unlock()
	for _, call := range reconcileCalls {
		if call != [2]string{req.ActionSpec.Causal.OperationID, "job/42"} {
			t.Fatalf("Reconcile(operation, ref) = %q; want [%q job/42]", call, req.ActionSpec.Causal.OperationID)
		}
	}
	io.assertPublicationCount(t, 1)
}
