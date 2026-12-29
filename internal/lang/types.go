package lang

import (
	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/golden"
	"github.com/zclconf/go-cty/cty"
)

// LifecycleKind is the static lifecycle of an HCL expression.
type LifecycleKind string

const (
	LifecycleScalar LifecycleKind = "SCALAR"
	LifecycleEvent  LifecycleKind = "EVENT"
	LifecycleState  LifecycleKind = "STATE"
	LifecycleResult LifecycleKind = "RESULT"
)

// StaticType records the inferred type and its sorted, unique signal dependencies.
type StaticType struct {
	Lifecycle     LifecycleKind
	Answer        AnswerKind
	CtyType       cty.Type
	SourceSignals []string
}

// EvalScope identifies the trigger or the gate section supplying contextual bindings.
// Its zero value has no contextual bindings. Gate is the block name; Section is
// "merge", "derived", or "gc.when" when evaluating that section's expressions.
type EvalScope struct {
	On      hcl.Expression
	Gate    string
	Section string
}

// SymbolTable is the module's static symbol index.
type SymbolTable struct{}

// DecodeLocals extracts module locals from raw or Golden-normalized blocks.
func DecodeLocals(_ []*golden.HclBlock) (map[string]hcl.Expression, hcl.Diagnostics) {
	return nil, nil // Pending implementation.
}

// BuildSymbolTable registers module symbols and resolves their dependencies.
func BuildSymbolTable(_ ExternalBlocks, _ KernelBlocks, _ map[string]hcl.Expression) (*SymbolTable, hcl.Diagnostics) {
	return &SymbolTable{}, nil // Pending implementation.
}

// InferExpr infers an expression's type and signal dependencies in scope.
func InferExpr(_ *SymbolTable, _ EvalScope, _ hcl.Expression) (StaticType, hcl.Diagnostics) {
	return StaticType{}, nil // Pending implementation.
}
