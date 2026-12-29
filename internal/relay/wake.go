package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

type wakeKey string

type wakeState struct {
	latest  protocol.WakeEnvelope
	pending bool
}

type WakeCoalescer struct {
	invoker         ActorInvoker
	stepTimeout     time.Duration
	wakeDelay       time.Duration
	disableWakeWait bool

	baseCtx    context.Context
	baseCancel context.CancelFunc
	closeCh    chan struct{}

	closeOnce sync.Once
	mu        sync.Mutex
	closed    bool
	states    map[wakeKey]*wakeState
	wg        sync.WaitGroup
}

func NewWakeCoalescer(invoker ActorInvoker, opts BusOptions) *WakeCoalescer {
	normalized := normalizeBusOptions(opts)
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &WakeCoalescer{
		invoker:         invoker,
		stepTimeout:     normalized.StepRPCTimeout,
		wakeDelay:       normalized.WakeDelay,
		disableWakeWait: normalized.DisableWakeWait,
		baseCtx:         baseCtx,
		baseCancel:      baseCancel,
		closeCh:         make(chan struct{}),
		states:          make(map[wakeKey]*wakeState),
	}
}

func wakeCoalesceKey(actorType, actorID, method string) wakeKey {
	return wakeKey(fmt.Sprintf("%d:%s|%d:%s|%d:%s", len(actorType), actorType, len(actorID), actorID, len(method), method))
}

func (w *WakeCoalescer) Trigger(ctx context.Context, env protocol.WakeEnvelope) error {
	if w.invoker == nil {
		return ErrNilInvoker
	}
	if err := env.Validate(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	key := wakeCoalesceKey(env.TargetActorType, env.TargetActorID, env.TargetMethod)
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrBusClosed
	}
	if st, ok := w.states[key]; ok {
		st.pending = true
		st.latest = env
		w.mu.Unlock()
		return nil
	}
	st := &wakeState{latest: env}
	w.states[key] = st
	w.wg.Add(1)
	w.mu.Unlock()
	go w.runWakeWorker(key, st, env)
	return nil
}

func (w *WakeCoalescer) runWakeWorker(key wakeKey, st *wakeState, cur protocol.WakeEnvelope) {
	defer w.wg.Done()
	for {
		if w.waitBeforeWake() {
			w.dropWakeState(key, st)
			return
		}
		w.invokeOnce(cur)
		w.mu.Lock()
		if w.closed || !st.pending {
			if w.states[key] == st {
				delete(w.states, key)
			}
			w.mu.Unlock()
			return
		}
		cur = st.latest
		st.pending = false
		w.mu.Unlock()
	}
}

func (w *WakeCoalescer) dropWakeState(key wakeKey, st *wakeState) {
	w.mu.Lock()
	if w.states[key] == st {
		delete(w.states, key)
	}
	w.mu.Unlock()
}

func (w *WakeCoalescer) waitBeforeWake() bool {
	if w.disableWakeWait || w.wakeDelay <= 0 {
		return false
	}
	timer := time.NewTimer(w.wakeDelay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return false
	case <-w.closeCh:
		return true
	}
}

func (w *WakeCoalescer) invokeOnce(env protocol.WakeEnvelope) {
	wakePayload, _ := json.Marshal(env)
	callCtx, cancel := context.WithTimeout(w.baseCtx, w.stepTimeout)
	defer cancel()
	_, _ = w.invoker.InvokeActor(callCtx, env.TargetActorType, env.TargetActorID, env.TargetMethod, wakePayload)
}

func (w *WakeCoalescer) Close() {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closed = true
		close(w.closeCh)
		w.mu.Unlock()
		w.baseCancel()
		w.wg.Wait()
	})
}
