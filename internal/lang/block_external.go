package lang

import (
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/golden"
)

// RequireSpec holds the expressions a reflex rechecks before committing.
type RequireSpec struct {
	Condition hcl.Expression
	Unchanged []hcl.Expression
	Range     hcl.Range
}

// ExternalBlock is a decoded signal, judge, task, or reflex.
type ExternalBlock struct {
	Kind         BlockKind
	TypeName     string
	Name         string
	Provider     string
	OnExpr       hcl.Expression
	WhenExpr     hcl.Expression
	Model        string
	ModelRange   hcl.Range
	Timeout      time.Duration
	TimeoutSet   bool
	TimeoutRange hcl.Range
	Require      *RequireSpec
	Attrs        map[string]hcl.Expression
	Schema       BlockSchema
	Range        hcl.Range
}

// Address returns the canonical kind.type.name address.
func (b ExternalBlock) Address() string {
	return ""
}

// ExternalBlocks groups decoded plugin blocks by kind.
type ExternalBlocks struct {
	Signals  []ExternalBlock
	Judges   []ExternalBlock
	Tasks    []ExternalBlock
	Reflexes []ExternalBlock
}

// DecodeExternalBlocks decodes plugin blocks against the supplied schemas and provider bindings.
func DecodeExternalBlocks(blocks []*golden.HclBlock, providers []ProviderBlock, reg *SchemaRegistry) (ExternalBlocks, hcl.Diagnostics) {
	return ExternalBlocks{}, nil
}
