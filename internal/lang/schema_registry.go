package lang

import (
	"errors"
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

func (BlockSchema) Validate() error { return errPendingImplementation }

type SchemaRegistry struct{}

func NewSchemaRegistry() *SchemaRegistry { return &SchemaRegistry{} }

func (*SchemaRegistry) Register(_ BlockSchema) error { return errPendingImplementation }

func (*SchemaRegistry) Lookup(_ BlockKind, _ string) (BlockSchema, bool) { return BlockSchema{}, false }

func (*SchemaRegistry) Clone() *SchemaRegistry { return &SchemaRegistry{} }

func ProviderFromType(_ string) (string, error) { return "", errPendingImplementation }
