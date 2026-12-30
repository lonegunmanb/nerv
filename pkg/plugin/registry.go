package plugin

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

var (
	ErrProviderAlreadyRegistered = errors.New("plugin: provider already registered")
	ErrProviderNotFound          = errors.New("plugin: provider not found")
)

type PollResult struct {
	Events     []protocol.EventEnvelope
	NextCursor string
	RetryAfter time.Duration
}

type PollFunc func(ctx context.Context, cursor string) (PollResult, error)

type ActionHandler interface {
	Execute(ctx context.Context, req spi.ActionRequest) (spi.ActionReceipt, error)
	Reconcile(ctx context.Context, operationID, remoteRef string) (spi.ActionReceipt, error)
}

type ProviderDeps struct {
	Secrets    SecretResolver
	Echo       *EchoGuard
	HTTPClient *http.Client
	Now        func() time.Time
}

type Provider interface {
	Name() string
	Schemas() []lang.BlockSchema
	NewPoller(spec spi.CollectorSpec, deps ProviderDeps) (PollFunc, error)
	NewActionHandler(actionType string, cfgJSON []byte, deps ProviderDeps) (ActionHandler, error)
}

type Registry struct{}

func NewRegistry() *Registry                                 { return &Registry{} }
func (*Registry) Register(Provider) error                    { return errSDKPending }
func (*Registry) Get(string) (Provider, bool)                { return nil, false }
func (*Registry) Names() []string                            { return nil }
func (*Registry) RegisterSchemas(*lang.SchemaRegistry) error { return errSDKPending }
