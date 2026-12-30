// Package engine defines the database independent runtime orchestration API.
package engine

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

var (
	ErrUnitArchived          = errors.New("engine: unit archived")
	ErrEngineAlreadyRunning  = errors.New("engine: already running")
	ErrMaxDrainStepsExceeded = errors.New("engine: max drain steps exceeded")
	errPendingImplementation = errors.New("engine: pending implementation")
)

// OperationBinder restores an action runner's routing for an operation after restart.
type OperationBinder interface {
	BindOperation(operationID, provider, actionType string) error
}

type EngineConfig struct {
	Store                store.Store
	Blobs                spi.BlobStore
	Collectors           spi.CollectorHost
	Runner               spi.ActionRunner
	ReminderPollInterval time.Duration
	MaxDrainSteps        int
	Now                  func() time.Time
	OnUnitRetired        func(ctx context.Context, unitID, reason string) error
}

// Engine is the Slice 027 test-author stub.
type Engine struct{}

func NewEngine(EngineConfig) (*Engine, error) { return &Engine{}, nil }

func (*Engine) LoadUnit(context.Context, string, string, *lang.CompiledPlan) error {
	return errPendingImplementation
}

func (*Engine) UnloadUnit(context.Context, string, string) error { return errPendingImplementation }

func (*Engine) Recover(context.Context) error { return errPendingImplementation }

func (*Engine) IngestEvent(context.Context, string, protocol.EventEnvelope) error {
	return errPendingImplementation
}

func (*Engine) Start(context.Context) error   { return errPendingImplementation }
func (*Engine) Stop(context.Context) error    { return errPendingImplementation }
func (*Engine) TickNow(context.Context) error { return errPendingImplementation }
