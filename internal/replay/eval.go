// Package replay evaluates compiled plans for deterministic offline replay.
package replay

import (
	"errors"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/lang"
)

// GateSnapshot exposes the facts, pins, and edges of a gate instance.
type GateSnapshot struct {
	Slots    map[string]gatedomain.SlotState
	Pins     map[string]gatedomain.TriBool
	Conflict bool
	Rising   map[string]bool
	Falling  map[string]bool
	Changed  map[string]bool
}

// EvalContext provides caller-owned inputs for one evaluation.
type EvalContext struct {
	SelfKey    string
	BoundGate  string
	SelfEvent  map[string]any
	SelfResult map[string]any
	OnSlot     map[string]map[string]any
	Gates      map[string]map[string]GateSnapshot
	EdgeMatch  map[string]bool
}

// ExprEvaluator is the expression evaluator for a compiled plan.
type ExprEvaluator struct{}

var errPendingImplementation = errors.New("replay: pending expression evaluator implementation")

// NewExprEvaluator constructs an evaluator from a compiled plan.
func NewExprEvaluator(_ *lang.CompiledPlan) (*ExprEvaluator, error) {
	return &ExprEvaluator{}, nil
}

// EvalTriBool evaluates an expression in Kleene three-valued logic.
func EvalTriBool(_ hclsyntax.Expression, _ *hcl.EvalContext, _ EvalContext) (gatedomain.TriBool, error) {
	return gatedomain.TriUnknown, errPendingImplementation
}

func (*ExprEvaluator) EvalSlotKey(_ string, _ string, _ EvalContext) (string, error) {
	return "", errPendingImplementation
}

func (*ExprEvaluator) EvalSlotWhen(_ string, _ string, _ EvalContext) (bool, error) {
	return false, errPendingImplementation
}

func (*ExprEvaluator) EvalGateObservations(_ string, _ EvalContext) ([]gatedomain.SlotObservation, error) {
	return nil, errPendingImplementation
}

func (*ExprEvaluator) BuildGateDerivedFunc(_ string, _ EvalContext, _ func(error)) gatedomain.DerivedFunc {
	return func(map[string]gatedomain.SlotState) gatedomain.DerivedResult {
		return gatedomain.DerivedResult{GCWhen: gatedomain.TriUnknown}
	}
}

func (*ExprEvaluator) EvalTimeoutWhile(_ string, _ EvalContext) (bool, error) {
	return false, errPendingImplementation
}

func (*ExprEvaluator) EvalReflexWhen(_ string, _ EvalContext) (bool, error) {
	return false, errPendingImplementation
}

func (*ExprEvaluator) EvalReflexRequire(_ string, _ EvalContext) (bool, map[string]string, error) {
	return false, nil, errPendingImplementation
}

func (*ExprEvaluator) EvalReflexAttrs(_ string, _ EvalContext) (map[string]any, error) {
	return nil, errPendingImplementation
}

func (*ExprEvaluator) EvalRetireWhen(_ int, _ EvalContext) (bool, error) {
	return false, errPendingImplementation
}
