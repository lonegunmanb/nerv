package actorrt

import (
	"context"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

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
type Runtime[TCtrl, TDom any] struct{}

func NewRuntime[TCtrl, TDom any](cfg Config[TCtrl, TDom]) *Runtime[TCtrl, TDom] {
	return &Runtime[TCtrl, TDom]{}
}

func (r *Runtime[TCtrl, TDom]) Load(ctx context.Context) (PersistedEnvelope[TCtrl, TDom], bool, error) {
	return PersistedEnvelope[TCtrl, TDom]{}, false, errPendingImplementation
}

func (r *Runtime[TCtrl, TDom]) SaveAtomic(ctx context.Context, env PersistedEnvelope[TCtrl, TDom]) error {
	return errPendingImplementation
}

func (r *Runtime[TCtrl, TDom]) EnqueueOutbox(env *PersistedEnvelope[TCtrl, TDom], msg protocol.OutboxEnvelope) error {
	return errPendingImplementation
}

func (r *Runtime[TCtrl, TDom]) FlushHeadOutbox(ctx context.Context, env PersistedEnvelope[TCtrl, TDom]) error {
	return errPendingImplementation
}

func (r *Runtime[TCtrl, TDom]) AckOutbox(ctx context.Context, seq uint64, verdict protocol.AckVerdict) (bool, error) {
	return false, errPendingImplementation
}
