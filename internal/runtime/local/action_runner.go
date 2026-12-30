package local

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
)

var (
	ErrHandlerNotRegistered = errors.New("local: action handler not registered")
	ErrTimeoutExceeded      = errors.New("local: action timeout exceeds maximum")
)

type ActionHandler interface {
	Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error)
	Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error)
}

type ActionRunnerOptions struct {
	DefaultTimeout time.Duration
	MaxTimeout     time.Duration
	MaxOpRoutes    int
}

type LocalActionRunner struct{}

var _ spi.ActionRunner = (*LocalActionRunner)(nil)

func NewLocalActionRunner(ActionRunnerOptions) (*LocalActionRunner, error) {
	return &LocalActionRunner{}, nil
}

func (*LocalActionRunner) Kind() string                                        { return "local" }
func (*LocalActionRunner) RegisterHandler(string, string, ActionHandler) error { return nil }
func (*LocalActionRunner) BindOperation(string, string, string) error          { return nil }
func (*LocalActionRunner) UnbindOperation(string)                              {}
func (*LocalActionRunner) Execute(context.Context, spi.ActionRequest) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{}, errors.New("local: action runner implementation pending")
}
func (*LocalActionRunner) Reconcile(context.Context, string, string) (spi.ActionReceipt, error) {
	return spi.ActionReceipt{}, errors.New("local: action runner implementation pending")
}
