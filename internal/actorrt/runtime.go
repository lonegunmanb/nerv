package actorrt

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const defaultAckRetryTTL = 5 * time.Second

type StateManager interface {
	Get(ctx context.Context, key string, out any) error
	Set(ctx context.Context, key string, val any) error
	Contains(ctx context.Context, key string) (bool, error)
	Save(ctx context.Context) error
	Flush(ctx context.Context) error
	Remove(ctx context.Context, key string) error
}

type ReminderScheduler interface {
	Schedule(ctx context.Context, actorType, actorID, name string, ttl time.Duration) error
	Cancel(ctx context.Context, actorType, actorID, name string) error
}

type FallbackHandler func(ctx context.Context, env protocol.OutboxEnvelope) error

type Config[TCtrl, TDom any] struct {
	ActorType         string
	ActorID           string
	State             StateManager
	Publisher         protocol.Publisher
	Fallback          FallbackHandler
	Reminders         ReminderScheduler
	OnDeadLetter      func(ctx context.Context, env protocol.OutboxEnvelope)
	AckReminderName   string
	AckRetryTTL       time.Duration
	InitEnvelope      func() PersistedEnvelope[TCtrl, TDom]
	SkipUnchangedSave bool
}

// Runtime exposes the actor turn operations used by generated actors.
type Runtime[TCtrl, TDom any] struct {
	cfg             Config[TCtrl, TDom]
	mu              sync.Mutex
	hasBaseline     bool
	baselineBytes   []byte
	pendingRollback bool
}

func NewRuntime[TCtrl, TDom any](cfg Config[TCtrl, TDom]) *Runtime[TCtrl, TDom] {
	if cfg.AckReminderName == "" {
		cfg.AckReminderName = DefaultAckReminderName
	}
	if cfg.AckRetryTTL <= 0 {
		cfg.AckRetryTTL = defaultAckRetryTTL
	}
	return &Runtime[TCtrl, TDom]{cfg: cfg}
}

func (r *Runtime[TCtrl, TDom]) Load(ctx context.Context) (PersistedEnvelope[TCtrl, TDom], bool, error) {
	var zero PersistedEnvelope[TCtrl, TDom]
	if r.cfg.State == nil {
		return zero, false, fmt.Errorf("%w: state manager not configured", ErrPreconditionFailed)
	}
	if r.pendingRollbackNeeded() {
		if err := r.cfg.State.Flush(ctx); err != nil {
			return zero, false, err
		}
		r.setPendingRollback(false)
	}
	exists, err := r.cfg.State.Contains(ctx, KeyActorEnvelope)
	if err != nil {
		return zero, false, err
	}
	if !exists {
		r.clearBaseline()
		return r.initEnvelope(), false, nil
	}
	var env PersistedEnvelope[TCtrl, TDom]
	if err := r.cfg.State.Get(ctx, KeyActorEnvelope, &env); err != nil {
		return zero, false, err
	}
	raw, err := marshalNormalized(env)
	if err != nil {
		return zero, false, err
	}
	r.storeBaseline(raw)
	return env, true, nil
}

func (r *Runtime[TCtrl, TDom]) SaveAtomic(ctx context.Context, env PersistedEnvelope[TCtrl, TDom]) error {
	if r.cfg.State == nil {
		return fmt.Errorf("%w: state manager not configured", ErrPreconditionFailed)
	}
	raw, err := marshalNormalized(env)
	if err != nil {
		return err
	}
	if r.cfg.SkipUnchangedSave && r.canSkipBaseline(raw) {
		return nil
	}
	normalized := env
	if normalized.Outbox == nil {
		normalized.Outbox = []protocol.OutboxEnvelope{}
	}
	if err := r.cfg.State.Set(ctx, KeyActorEnvelope, normalized); err != nil {
		return r.rollbackFailedWrite(ctx, err)
	}
	if err := r.cfg.State.Save(ctx); err != nil {
		return r.rollbackFailedWrite(ctx, err)
	}
	r.storeBaseline(raw)
	return nil
}

func (r *Runtime[TCtrl, TDom]) EnqueueOutbox(env *PersistedEnvelope[TCtrl, TDom], msg protocol.OutboxEnvelope) error {
	if env == nil {
		return fmt.Errorf("%w: envelope is nil", ErrPreconditionFailed)
	}
	candidate := msg
	candidate.Seq = env.NextOutboxSeq + 1
	candidate.Payload = bytes.Clone(msg.Payload)
	if err := candidate.Validate(); err != nil {
		return err
	}
	env.NextOutboxSeq = candidate.Seq
	env.Outbox = append(env.Outbox, candidate)
	return nil
}

func (r *Runtime[TCtrl, TDom]) FlushHeadOutbox(ctx context.Context, env PersistedEnvelope[TCtrl, TDom]) error {
	if len(env.Outbox) == 0 {
		return nil
	}
	if r.cfg.Reminders != nil {
		if err := r.cfg.Reminders.Schedule(ctx, r.cfg.ActorType, r.cfg.ActorID, r.cfg.AckReminderName, r.cfg.AckRetryTTL); err != nil {
			return err
		}
	}
	head := env.Outbox[0]
	if r.cfg.Publisher != nil {
		return r.cfg.Publisher.PublishOutbox(ctx, head)
	}
	if r.cfg.Fallback != nil {
		return r.cfg.Fallback(ctx, head)
	}
	return fmt.Errorf("%w: no outbox transport configured", ErrPreconditionFailed)
}

func (r *Runtime[TCtrl, TDom]) AckOutbox(ctx context.Context, seq uint64, verdict protocol.AckVerdict) (bool, error) {
	env, _, err := r.Load(ctx)
	if err != nil {
		return false, err
	}
	if len(env.Outbox) == 0 || env.Outbox[0].Seq != seq {
		return false, nil
	}
	_, directive := protocol.LookupOutboxTransition(protocol.OutboxDispatched, verdict)
	switch directive {
	case protocol.DirectiveRetry:
		if r.cfg.Reminders != nil {
			if err := r.cfg.Reminders.Schedule(ctx, r.cfg.ActorType, r.cfg.ActorID, r.cfg.AckReminderName, r.cfg.AckRetryTTL); err != nil {
				return false, err
			}
		}
		return false, nil
	case protocol.DirectiveAdvance, protocol.DirectiveDropStale, protocol.DirectiveDeadLetter:
		return r.advanceOutbox(ctx, env, directive)
	default:
		return false, fmt.Errorf("%w: invalid outbox ack verdict %d", ErrPreconditionFailed, verdict)
	}
}

func (r *Runtime[TCtrl, TDom]) advanceOutbox(ctx context.Context, env PersistedEnvelope[TCtrl, TDom], directive protocol.OutboxDirective) (bool, error) {
	popped := env.Outbox[0]
	env.Outbox = env.Outbox[1:]
	if err := r.SaveAtomic(ctx, env); err != nil {
		return false, err
	}
	if directive == protocol.DirectiveDeadLetter && r.cfg.OnDeadLetter != nil {
		r.cfg.OnDeadLetter(ctx, popped)
	}
	if len(env.Outbox) == 0 {
		if r.cfg.Reminders != nil {
			if err := r.cfg.Reminders.Cancel(ctx, r.cfg.ActorType, r.cfg.ActorID, r.cfg.AckReminderName); err != nil {
				return true, err
			}
		}
		return true, nil
	}
	if err := r.FlushHeadOutbox(ctx, env); err != nil {
		return true, err
	}
	return true, nil
}

func (r *Runtime[TCtrl, TDom]) rollbackFailedWrite(ctx context.Context, writeErr error) error {
	if flushErr := r.cfg.State.Flush(context.WithoutCancel(ctx)); flushErr != nil {
		r.mu.Lock()
		r.hasBaseline = false
		r.baselineBytes = nil
		r.pendingRollback = true
		r.mu.Unlock()
		return writeErr
	}
	r.setPendingRollback(false)
	return writeErr
}

func (r *Runtime[TCtrl, TDom]) initEnvelope() PersistedEnvelope[TCtrl, TDom] {
	if r.cfg.InitEnvelope == nil {
		return PersistedEnvelope[TCtrl, TDom]{}
	}
	return r.cfg.InitEnvelope()
}

func (r *Runtime[TCtrl, TDom]) canSkipBaseline(raw []byte) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.pendingRollback && r.hasBaseline && bytes.Equal(raw, r.baselineBytes)
}

func (r *Runtime[TCtrl, TDom]) pendingRollbackNeeded() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pendingRollback
}

func (r *Runtime[TCtrl, TDom]) setPendingRollback(pending bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pendingRollback = pending
}

func (r *Runtime[TCtrl, TDom]) storeBaseline(raw []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hasBaseline = true
	r.baselineBytes = bytes.Clone(raw)
	r.pendingRollback = false
}

func (r *Runtime[TCtrl, TDom]) clearBaseline() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hasBaseline = false
	r.baselineBytes = nil
}

func marshalNormalized[TCtrl, TDom any](env PersistedEnvelope[TCtrl, TDom]) ([]byte, error) {
	if env.Outbox == nil {
		env.Outbox = []protocol.OutboxEnvelope{}
	}
	return json.Marshal(env)
}
