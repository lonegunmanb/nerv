package engine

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
