package lang

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

type BlockKind string

const (
	KindSignal BlockKind = "signal"
	KindJudge  BlockKind = "judge"
	KindTask   BlockKind = "task"
	KindReflex BlockKind = "reflex"
)

type AnswerKind string

const (
	AnswerNone  AnswerKind = ""
	AnswerProb  AnswerKind = "PROB"
	AnswerClass AnswerKind = "CLASS"
	AnswerScore AnswerKind = "SCORE"
)

var ErrDuplicateSchema = errors.New("lang: duplicate block schema")

const maxTaskTimeout = 120 * time.Second

type AttrSchema struct {
	Name      string
	Type      cty.Type
	Required  bool
	SecretRef bool
}

type BlockSchema struct {
	Kind              BlockKind
	Provider          string
	TypeName          string
	Execution         spi.ExecutionClass
	Idempotency       spi.IdempotencyClass
	MaxTimeout        time.Duration
	Attributes        map[string]AttrSchema
	Outputs           map[string]cty.Type
	OutputAnswers     map[string]AnswerKind
	DynamicAnswerAttr string
	DynamicAnswerKind AnswerKind
}

func (s BlockSchema) Validate() error {
	if err := s.validateIdentity(); err != nil {
		return err
	}
	if err := s.validateExecution(); err != nil {
		return err
	}
	if err := s.validateAttributes(); err != nil {
		return err
	}
	if err := s.validateOutputs(); err != nil {
		return err
	}
	return s.validateAnswerMetadata()
}

func (s BlockSchema) validateIdentity() error {
	if !isValidBlockKind(s.Kind) {
		return fmt.Errorf("lang: invalid block kind %q", s.Kind)
	}
	if strings.TrimSpace(s.Provider) == "" {
		return errors.New("lang: block schema provider must not be blank")
	}
	if strings.TrimSpace(s.TypeName) == "" {
		return errors.New("lang: block schema type name must not be blank")
	}
	if _, err := ProviderFromType(s.TypeName); err != nil {
		return err
	}
	rawPrefix, _, _ := strings.Cut(s.TypeName, "_")
	if rawPrefix != s.Provider {
		return fmt.Errorf("lang: block schema provider %q does not match type prefix %q", s.Provider, rawPrefix)
	}
	return nil
}

func (s BlockSchema) validateExecution() error {
	if !isValidExecutionClass(s.Execution) {
		return fmt.Errorf("lang: invalid execution class %q", s.Execution)
	}
	if s.MaxTimeout < 0 {
		return fmt.Errorf("lang: max timeout %s must not be negative", s.MaxTimeout)
	}
	if s.Kind == KindReflex && !isValidIdempotencyClass(s.Idempotency) {
		return fmt.Errorf("lang: reflex schema requires a valid idempotency class, got %q", s.Idempotency)
	}
	if s.Kind != KindTask {
		return nil
	}
	if s.Execution != spi.ExecutionComplexOffload {
		return fmt.Errorf("lang: task schema requires execution class %q, got %q", spi.ExecutionComplexOffload, s.Execution)
	}
	if s.MaxTimeout > maxTaskTimeout {
		return fmt.Errorf("lang: task schema max timeout %s exceeds %s", s.MaxTimeout, maxTaskTimeout)
	}
	return nil
}

func (s BlockSchema) validateAttributes() error {
	for _, name := range sortedAttrSchemaKeys(s.Attributes) {
		attr := s.Attributes[name]
		if strings.TrimSpace(name) == "" {
			return errors.New("lang: attribute schema key must not be blank")
		}
		if attr.Name != name || strings.TrimSpace(attr.Name) == "" {
			return fmt.Errorf("lang: attribute schema %q has mismatched name %q", name, attr.Name)
		}
		if attr.Type.Equals(cty.NilType) {
			return fmt.Errorf("lang: attribute schema %q has nil type", name)
		}
	}
	return nil
}

func (s BlockSchema) validateOutputs() error {
	for _, name := range sortedCtyTypeKeys(s.Outputs) {
		if strings.TrimSpace(name) == "" {
			return errors.New("lang: output schema key must not be blank")
		}
		if s.Outputs[name].Equals(cty.NilType) {
			return fmt.Errorf("lang: output schema %q has nil type", name)
		}
	}
	return nil
}

func (s BlockSchema) validateAnswerMetadata() error {
	if s.Kind != KindJudge {
		if len(s.OutputAnswers) != 0 {
			return errors.New("lang: output answer metadata is only valid for judge schemas")
		}
		if s.DynamicAnswerAttr != "" || s.DynamicAnswerKind != AnswerNone {
			return errors.New("lang: dynamic answer metadata is only valid for judge schemas")
		}
		return nil
	}
	for _, name := range sortedAnswerKindKeys(s.OutputAnswers) {
		if strings.TrimSpace(name) == "" {
			return errors.New("lang: output answer key must not be blank")
		}
		if !isValidAnswerKind(s.OutputAnswers[name]) {
			return fmt.Errorf("lang: output answer %q has invalid answer kind %q", name, s.OutputAnswers[name])
		}
	}
	if s.DynamicAnswerAttr != "" {
		if _, ok := s.Attributes[s.DynamicAnswerAttr]; !ok {
			return fmt.Errorf("lang: dynamic answer attribute %q is not declared in attributes", s.DynamicAnswerAttr)
		}
		if s.DynamicAnswerKind == AnswerNone || !isValidAnswerKind(s.DynamicAnswerKind) {
			return fmt.Errorf("lang: dynamic answer attribute %q requires a valid answer kind, got %q", s.DynamicAnswerAttr, s.DynamicAnswerKind)
		}
		return nil
	}
	if s.DynamicAnswerKind != AnswerNone && !isValidAnswerKind(s.DynamicAnswerKind) {
		return fmt.Errorf("lang: dynamic answer kind %q is invalid", s.DynamicAnswerKind)
	}
	return nil
}

type schemaKey struct {
	kind     BlockKind
	typeName string
}

type SchemaRegistry struct {
	mu      sync.RWMutex
	schemas map[schemaKey]BlockSchema
}

func NewSchemaRegistry() *SchemaRegistry {
	return &SchemaRegistry{schemas: make(map[schemaKey]BlockSchema)}
}

func (r *SchemaRegistry) Register(schema BlockSchema) error {
	if err := schema.Validate(); err != nil {
		return err
	}
	key := schemaKey{kind: schema.Kind, typeName: schema.TypeName}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.schemas == nil {
		r.schemas = make(map[schemaKey]BlockSchema)
	}
	if _, exists := r.schemas[key]; exists {
		return ErrDuplicateSchema
	}
	r.schemas[key] = cloneBlockSchema(schema)
	return nil
}

func (r *SchemaRegistry) Lookup(kind BlockKind, typeName string) (BlockSchema, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	schema, ok := r.schemas[schemaKey{kind: kind, typeName: typeName}]
	if !ok {
		return BlockSchema{}, false
	}
	return cloneBlockSchema(schema), true
}

func (r *SchemaRegistry) Clone() *SchemaRegistry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	clone := &SchemaRegistry{schemas: make(map[schemaKey]BlockSchema, len(r.schemas))}
	for key, schema := range r.schemas {
		clone.schemas[key] = cloneBlockSchema(schema)
	}
	return clone
}

func ProviderFromType(typeName string) (string, error) {
	idx := strings.Index(typeName, "_")
	if idx < 0 {
		return "", fmt.Errorf("lang: type %q must be of the form <provider>_<type>", typeName)
	}
	provider := strings.TrimSpace(typeName[:idx])
	typ := strings.TrimSpace(typeName[idx+1:])
	if provider == "" || typ == "" {
		return "", fmt.Errorf("lang: type %q must have non-blank provider and type segments", typeName)
	}
	return provider, nil
}

func cloneBlockSchema(schema BlockSchema) BlockSchema {
	schema.Attributes = maps.Clone(schema.Attributes)
	schema.Outputs = maps.Clone(schema.Outputs)
	schema.OutputAnswers = maps.Clone(schema.OutputAnswers)
	return schema
}

func sortedAttrSchemaKeys(m map[string]AttrSchema) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func sortedCtyTypeKeys(m map[string]cty.Type) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func sortedAnswerKindKeys(m map[string]AnswerKind) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func isValidBlockKind(kind BlockKind) bool {
	switch kind {
	case KindSignal, KindJudge, KindTask, KindReflex:
		return true
	default:
		return false
	}
}

func isValidAnswerKind(kind AnswerKind) bool {
	switch kind {
	case AnswerProb, AnswerClass, AnswerScore:
		return true
	default:
		return false
	}
}

func isValidExecutionClass(exec spi.ExecutionClass) bool {
	switch exec {
	case spi.ExecutionPureNetworkIO, spi.ExecutionComplexOffload:
		return true
	default:
		return false
	}
}

func isValidIdempotencyClass(class spi.IdempotencyClass) bool {
	switch class {
	case spi.IdempotencyIdempotent, spi.IdempotencyReconcilable, spi.IdempotencyNonReplayable:
		return true
	default:
		return false
	}
}
