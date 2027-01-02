package engine

import "context"

// SetJudgeCompletionHookForTest installs a callback invoked after a judge
// completion is enqueued for downstream draining.
func (e *Engine) SetJudgeCompletionHookForTest(fn func(judgeAddr string, seq uint64)) {
	if fn == nil {
		e.internalHook = nil
		return
	}
	e.internalHook = func(internal engineInternalEvent) {
		if internal.isJudge {
			fn(internal.ev.SignalName, internal.judgeSeq)
		}
	}
}

// SetJudgeWriteBlockedHookForTest installs a callback invoked when a judge
// telemetry writer must wait for an earlier same-key writer to finish.
func (e *Engine) SetJudgeWriteBlockedHookForTest(fn func()) {
	if fn == nil {
		e.judgeWriteBlocked = nil
		return
	}
	e.judgeWriteBlocked = func(judgeStateKey) { fn() }
}

// SetInternalEventHookForTest installs a callback invoked after any internal
// event is enqueued for draining.
func (e *Engine) SetInternalEventHookForTest(fn func(signalType, signalName string, isJudge bool)) {
	if fn == nil {
		e.internalHook = nil
		return
	}
	e.internalHook = func(internal engineInternalEvent) {
		fn(internal.ev.SignalType, internal.ev.SignalName, internal.isJudge)
	}
}

// SetEventWaitHookForTest installs a callback invoked when a unit event lease
// must wait for an exclusive lifecycle transition to finish.
func (e *Engine) SetEventWaitHookForTest(fn func(unitID string)) {
	e.eventGateMu.Lock()
	defer e.eventGateMu.Unlock()
	e.eventWaitHook = fn
}

// SetTaskWriteWaitHookForTest installs a callback invoked when a task
// telemetry writer must wait for an earlier same-actor writer to finish.
func (e *Engine) SetTaskWriteWaitHookForTest(fn func(key string)) {
	e.taskMu.Lock()
	defer e.taskMu.Unlock()
	e.taskWriteWaitHook = fn
}

// TaskWriteCoordinatorCountForTest reports how many idle or active task write
// coordinators remain retained by the engine.
func (e *Engine) TaskWriteCoordinatorCountForTest() int {
	e.taskMu.Lock()
	defer e.taskMu.Unlock()
	return len(e.taskWriteLocks)
}

// AcquireTaskWriteForTest acquires the engine's per-actor task write coordinator.
func (e *Engine) AcquireTaskWriteForTest(ctx context.Context, key string) (func(), error) {
	return e.acquireTaskWrite(ctx, key)
}
