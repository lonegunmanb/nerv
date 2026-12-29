package lang

import (
	"context"

	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/nerv/internal/spi"
)

const PlanFormatVersion = 1

type PlanRequiredProvider struct {
	Name    string `json:"name"`
	Source  string `json:"source"`
	Version string `json:"version"`
}

type PlanProvider struct {
	Address    string            `json:"address"`
	Name       string            `json:"name"`
	Alias      string            `json:"alias,omitempty"`
	Model      string            `json:"model,omitempty"`
	Transport  string            `json:"transport,omitempty"`
	Attributes map[string]string `json:"attributes"`
}

type PlanRetireRule struct {
	Reason   string `json:"reason"`
	OnExpr   string `json:"on_expr"`
	WhenExpr string `json:"when_expr,omitempty"`
}

type PlanRequireSpec struct {
	Condition string   `json:"condition,omitempty"`
	Unchanged []string `json:"unchanged"`
}

type PlanExternalNode struct {
	Address     string               `json:"address"`
	Kind        BlockKind            `json:"kind"`
	TypeName    string               `json:"type_name"`
	Name        string               `json:"name"`
	Provider    string               `json:"provider"`
	Execution   spi.ExecutionClass   `json:"execution"`
	Idempotency spi.IdempotencyClass `json:"idempotency,omitempty"`
	OnExpr      string               `json:"on_expr,omitempty"`
	WhenExpr    string               `json:"when_expr,omitempty"`
	Model       string               `json:"model,omitempty"`
	TimeoutNS   int64                `json:"timeout_ns,omitempty"`
	Require     *PlanRequireSpec     `json:"require,omitempty"`
	Attrs       map[string]string    `json:"attrs"`
}

type PlanGateOnSlot struct {
	Name     string `json:"name"`
	FromExpr string `json:"from_expr"`
	KeyExpr  string `json:"key_expr"`
	WhenExpr string `json:"when_expr,omitempty"`
}

type PlanGateGC struct {
	WhenExpr  string `json:"when_expr"`
	IdleForNS int64  `json:"idle_for_ns"`
}

type PlanGateNode struct {
	Address string            `json:"address"`
	Name    string            `json:"name"`
	KeyBy   KeyType           `json:"key_by"`
	OnSlots []PlanGateOnSlot  `json:"on_slots"`
	Merge   map[string]string `json:"merge"`
	Derived map[string]string `json:"derived"`
	GC      *PlanGateGC       `json:"gc,omitempty"`
}

type PlanTimeoutNode struct {
	Address       string `json:"address"`
	Name          string `json:"name"`
	WhileExpr     string `json:"while_expr"`
	AfterNS       int64  `json:"after_ns"`
	RepeatEveryNS int64  `json:"repeat_every_ns,omitempty"`
}

type PlanNeuronInput struct {
	Name            string `json:"name"`
	FromExpr        string `json:"from_expr"`
	KeyExpr         string `json:"key_expr"`
	ScoreExpr       string `json:"score_expr"`
	WhenExpr        string `json:"when_expr,omitempty"`
	EvidenceKeyExpr string `json:"evidence_key_expr,omitempty"`
}

type PlanNeuronEmit struct {
	Name  string            `json:"name"`
	Attrs map[string]string `json:"attrs"`
}

type PlanNeuronNode struct {
	Address           string            `json:"address"`
	Name              string            `json:"name"`
	KeyBy             KeyType           `json:"key_by"`
	Threshold         float64           `json:"threshold"`
	DecayNS           int64             `json:"decay_ns"`
	CooldownMuteForNS int64             `json:"cooldown_mute_for_ns,omitempty"`
	Inputs            []PlanNeuronInput `json:"inputs"`
	Emits             []PlanNeuronEmit  `json:"emits"`
}

type PlanEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	Kind string `json:"kind"`
}

type CompiledPlan struct {
	FormatVersion     int                    `json:"format_version"`
	PlanRevision      string                 `json:"plan_revision"`
	NibRequired       bool                   `json:"nib_required"`
	RequiredProviders []PlanRequiredProvider `json:"required_providers"`
	Providers         []PlanProvider         `json:"providers"`
	RetireRules       []PlanRetireRule       `json:"retire_rules"`
	Signals           []PlanExternalNode     `json:"signals"`
	Judges            []PlanExternalNode     `json:"judges"`
	Tasks             []PlanExternalNode     `json:"tasks"`
	Reflexes          []PlanExternalNode     `json:"reflexes"`
	Gates             []PlanGateNode         `json:"gates"`
	Timeouts          []PlanTimeoutNode      `json:"timeouts"`
	Neurons           []PlanNeuronNode       `json:"neurons"`
	Locals            map[string]string      `json:"locals"`
	Edges             []PlanEdge             `json:"edges"`
}

// CompileDir loads, validates, and compiles a directory of nerv source files.
func CompileDir(_ context.Context, _ string, _ *SchemaRegistry, _ ValidateOptions) (*CompiledPlan, hcl.Diagnostics, error) {
	return nil, nil, errPlanPending
}

// CompileModule validates and compiles an already loaded source module.
func CompileModule(_ LoadedConfig, _ *SchemaRegistry, _ ValidateOptions) (*CompiledPlan, hcl.Diagnostics, error) {
	return nil, nil, errPlanPending
}
