package plugin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/lonegunmanb/nerv/internal/policy"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

var (
	ErrProviderAlreadyRegistered = errors.New("plugin: provider already registered")
	ErrProviderNotFound          = errors.New("plugin: provider not found")
)

// Public SDK types. These aliases let external provider modules implement the
// Provider and ActionHandler contracts without importing nerv's internal
// packages.
type (
	BlockKind         = lang.BlockKind
	AnswerKind        = lang.AnswerKind
	AttrSchema        = lang.AttrSchema
	BlockSchema       = lang.BlockSchema
	SchemaRegistry    = lang.SchemaRegistry
	ExecutionClass    = spi.ExecutionClass
	IdempotencyClass  = spi.IdempotencyClass
	DeliveryGuarantee = spi.DeliveryGuarantee
	ActionStatus      = spi.ActionStatus
	CollectorSpec     = spi.CollectorSpec
	ActionRequest     = spi.ActionRequest
	ActionReceipt     = spi.ActionReceipt
	CausalEnvelope    = protocol.CausalEnvelope
	EventEnvelope     = protocol.EventEnvelope
	EndpointTrust     = policy.EndpointTrust
	JudgeKind         = spi.JudgeKind
	JudgeRequest      = spi.JudgeRequest
	JudgeEvaluator    = spi.JudgeEvaluator

	JudgeResultEnvelope = protocol.JudgeResultEnvelope
	JudgeOutcome        = protocol.JudgeOutcome
	JudgeAnswer         = protocol.JudgeAnswer
	ProbAnswer          = protocol.ProbAnswer
	ClassAnswer         = protocol.ClassAnswer
	ScoreAnswer         = protocol.ScoreAnswer
	ScoreKind           = protocol.ScoreKind
)

// Public SDK constants mirroring the schema, execution, and action contracts.
const (
	KindSignal = lang.KindSignal
	KindJudge  = lang.KindJudge
	KindTask   = lang.KindTask
	KindReflex = lang.KindReflex

	AnswerNone  = lang.AnswerNone
	AnswerProb  = lang.AnswerProb
	AnswerClass = lang.AnswerClass
	AnswerScore = lang.AnswerScore

	ExecutionPureNetworkIO  = spi.ExecutionPureNetworkIO
	ExecutionComplexOffload = spi.ExecutionComplexOffload

	IdempotencyIdempotent    = spi.IdempotencyIdempotent
	IdempotencyReconcilable  = spi.IdempotencyReconcilable
	IdempotencyNonReplayable = spi.IdempotencyNonReplayable

	DeliveryEvent         = spi.DeliveryEvent
	DeliveryStateSnapshot = spi.DeliveryStateSnapshot
	DeliverySample        = spi.DeliverySample

	ActionStatusSucceeded = spi.ActionStatusSucceeded
	ActionStatusFailed    = spi.ActionStatusFailed
	ActionStatusPending   = spi.ActionStatusPending
	ActionStatusUnknown   = spi.ActionStatusUnknown
	ActionStatusConflict  = spi.ActionStatusConflict

	EndpointLocal          = policy.EndpointLocal
	EndpointTrustedPrivate = policy.EndpointTrustedPrivate
	EndpointExternalCloud  = policy.EndpointExternalCloud

	JudgeKindNoul   = spi.JudgeKindNoul
	JudgeKindChoice = spi.JudgeKindChoice
	JudgeKindScore  = spi.JudgeKindScore

	JudgeOutcomeAnswered = protocol.JudgeOutcomeAnswered
	JudgeOutcomeAbstain  = protocol.JudgeOutcomeAbstain
	JudgeOutcomeTimeout  = protocol.JudgeOutcomeTimeout
	JudgeOutcomeError    = protocol.JudgeOutcomeError
	JudgeOutcomeStale    = protocol.JudgeOutcomeStale

	ScoreKindOrdinal = protocol.ScoreKindOrdinal
	ScoreKindScalar  = protocol.ScoreKindScalar
)

type PollResult struct {
	Events     []EventEnvelope
	NextCursor string
	RetryAfter time.Duration
}

type PollFunc func(ctx context.Context, cursor string) (PollResult, error)

type ActionHandler interface {
	Execute(ctx context.Context, req ActionRequest) (ActionReceipt, error)
	Reconcile(ctx context.Context, operationID, remoteRef string) (ActionReceipt, error)
}

type ProviderDeps struct {
	Secrets    SecretResolver
	Echo       *EchoGuard
	HTTPClient *http.Client
	Now        func() time.Time
}

type Provider interface {
	Name() string
	Schemas() []BlockSchema
	NewPoller(spec CollectorSpec, deps ProviderDeps) (PollFunc, error)
	NewActionHandler(actionType string, cfgJSON []byte, deps ProviderDeps) (ActionHandler, error)
}

// TaskInvocation is the lightweight task execution contract shared with
// external provider plugins. It mirrors internal/spi TaskRequest without
// introducing a dependency cycle.
type TaskInvocation struct {
	OperationID string
	Provider    string
	TaskType    string
	Execution   ExecutionClass
	Timeout     time.Duration
	PayloadJSON []byte
	Causal      CausalEnvelope
}

// TaskOutcome is the result of executing one task invocation.
type TaskOutcome struct {
	OperationID  string
	Status       ActionStatus
	OutputJSON   []byte
	ErrorMessage string
	ObservedAt   time.Time
}

// TaskExecutor runs a single Speed 2 task invocation.
type TaskExecutor interface {
	Run(ctx context.Context, req TaskInvocation) (TaskOutcome, error)
}

// JudgeProvider is an optional extension implemented by providers that expose
// Speed 1 judges to external plugin hosts.
type JudgeProvider interface {
	NewJudgeEvaluator(cfgJSON []byte, deps ProviderDeps) (JudgeEvaluator, EndpointTrust, string, error)
}

// TaskProvider is an optional extension implemented by providers that expose
// Speed 2 tasks to external plugin hosts.
type TaskProvider interface {
	NewTaskExecutor(taskType string, cfgJSON []byte, deps ProviderDeps) (TaskExecutor, error)
}

type schemaKey struct {
	kind     BlockKind
	typeName string
}

type Registry struct {
	mu        sync.RWMutex
	providers map[string]Provider
}

func NewRegistry() *Registry {
	return &Registry{providers: make(map[string]Provider)}
}

func isNilProvider(p Provider) bool {
	if p == nil {
		return true
	}
	value := reflect.ValueOf(p)
	switch value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	default:
		return false
	}
}

func (r *Registry) Register(p Provider) error {
	if isNilProvider(p) {
		return errors.New("plugin: provider must not be nil")
	}
	name := p.Name()
	if name == "" || name != strings.TrimSpace(name) {
		return fmt.Errorf("plugin: invalid provider name %q", name)
	}
	schemas := p.Schemas()
	seen := make(map[schemaKey]struct{}, len(schemas))
	for _, schema := range schemas {
		if err := validateProviderSchema(name, schema); err != nil {
			return err
		}
		key := schemaKey{kind: schema.Kind, typeName: schema.TypeName}
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("plugin: provider %q declared duplicate schema %s %q", name, schema.Kind, schema.TypeName)
		}
		seen[key] = struct{}{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.providers[name]; exists {
		return ErrProviderAlreadyRegistered
	}
	if r.providers == nil {
		r.providers = make(map[string]Provider)
	}
	r.providers[name] = p
	return nil
}

func validateProviderSchema(provider string, schema BlockSchema) error {
	if err := schema.Validate(); err != nil {
		return fmt.Errorf("plugin: provider %q schema %q: %w", provider, schema.TypeName, err)
	}
	if schema.Provider != provider {
		return fmt.Errorf("plugin: provider %q declared schema for provider %q", provider, schema.Provider)
	}
	return nil
}

func (r *Registry) Get(name string) (Provider, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	provider, ok := r.providers[name]
	return provider, ok
}

func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.providers))
	for name := range r.providers {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// RegisterSchemas preflights all provider schemas before writing to reg, so a
// detected conflict leaves reg unchanged. Callers must serialize destination
// mutations (for example, with a single assembly lock): reg only locks
// individual Lookup and Register calls, so a concurrent writer can otherwise
// install a conflicting schema between preflight and commit.
func (r *Registry) RegisterSchemas(reg *SchemaRegistry) error {
	if reg == nil {
		return errors.New("plugin: schema registry must not be nil")
	}
	seen := make(map[schemaKey]struct{})
	pending := make([]BlockSchema, 0)
	for _, name := range r.Names() {
		provider, ok := r.Get(name)
		if !ok {
			continue
		}
		for _, schema := range provider.Schemas() {
			if err := validateProviderSchema(name, schema); err != nil {
				return err
			}
			key := schemaKey{kind: schema.Kind, typeName: schema.TypeName}
			if _, conflict := seen[key]; conflict {
				return fmt.Errorf("plugin: schema %s %q conflicts across providers", schema.Kind, schema.TypeName)
			}
			if _, exists := reg.Lookup(schema.Kind, schema.TypeName); exists {
				return fmt.Errorf("plugin: schema %s %q already registered", schema.Kind, schema.TypeName)
			}
			seen[key] = struct{}{}
			pending = append(pending, schema)
		}
	}
	for _, schema := range pending {
		if err := reg.Register(schema); err != nil {
			return fmt.Errorf("plugin: register schema %s %q: %w", schema.Kind, schema.TypeName, err)
		}
	}
	return nil
}
