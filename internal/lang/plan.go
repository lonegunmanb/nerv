package lang

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/gohcl"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/golden"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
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
	ModulePath     string               `json:"module_path,omitempty"`
	Address        string               `json:"address"`
	Kind           BlockKind            `json:"kind"`
	TypeName       string               `json:"type_name"`
	Name           string               `json:"name"`
	Provider       string               `json:"provider"`
	Execution      spi.ExecutionClass   `json:"execution"`
	Idempotency    spi.IdempotencyClass `json:"idempotency,omitempty"`
	OnExpr         string               `json:"on_expr,omitempty"`
	WhenExpr       string               `json:"when_expr,omitempty"`
	Model          string               `json:"model,omitempty"`
	Shadow         bool                 `json:"shadow,omitempty"`
	ShadowOf       string               `json:"shadow_of,omitempty"`
	TimeoutNS      int64                `json:"timeout_ns,omitempty"`
	CooldownNS     int64                `json:"cooldown_ns,omitempty"`
	PollIntervalNS int64                `json:"poll_interval_ns,omitempty"`
	Require        *PlanRequireSpec     `json:"require,omitempty"`
	Attrs          map[string]string    `json:"attrs"`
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
	ModulePath string            `json:"module_path,omitempty"`
	Address    string            `json:"address"`
	Name       string            `json:"name"`
	KeyBy      KeyType           `json:"key_by"`
	OnSlots    []PlanGateOnSlot  `json:"on_slots"`
	Merge      map[string]string `json:"merge"`
	Derived    map[string]string `json:"derived"`
	GC         *PlanGateGC       `json:"gc,omitempty"`
}

type PlanTimeoutNode struct {
	ModulePath    string `json:"module_path,omitempty"`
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
	ModulePath        string            `json:"module_path,omitempty"`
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
	From string `json:"from"` // Upstream block address, e.g. "signal.github_pr_state.pr" or "gate.pr_auto_merge".
	To   string `json:"to"`   // Downstream block address; "retire." + reason when Kind == "retire".
	Kind string `json:"kind"` // "event" | "state" | "retire".
}

// PlanSourceFile preserves original module source for the observation surface.
type PlanSourceFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// PlanModuleMetadata is optional for plans compiled without modules.
type PlanModuleMetadata struct {
	ExpandedSourceFiles []PlanSourceFile `json:"expanded_source_files,omitempty"`
}

type CompiledPlan struct {
	PlanModuleMetadata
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
func CompileDir(ctx context.Context, dir string, reg *SchemaRegistry, opts ValidateOptions) (*CompiledPlan, hcl.Diagnostics, error) {
	if ctx != nil {
		opts.Context = ctx
	}
	loaded, loadDiags, err := LoadDirectory(ctx, dir)
	if err != nil {
		return nil, loadDiags, err
	}
	if loadDiags.HasErrors() {
		return nil, loadDiags, nil
	}
	plan, diags, err := CompileModule(loaded, reg, opts)
	if len(loadDiags) > 0 {
		diags = append(slices.Clone(loadDiags), diags...)
	}
	return plan, diags, err
}

// CompileModule validates and compiles an already loaded source module.
func CompileModule(loaded LoadedConfig, reg *SchemaRegistry, opts ValidateOptions) (*CompiledPlan, hcl.Diagnostics, error) {
	mod, diags := ValidateModule(loaded, reg, opts)
	if diags.HasErrors() {
		return nil, diags, nil
	}
	plan, buildDiags, err := buildCompiledPlan(mod)
	if err != nil {
		return nil, diags, err
	}
	diags = append(diags, buildDiags...)
	if buildDiags.HasErrors() {
		return nil, diags, nil
	}
	revision, err := ComputePlanRevision(plan)
	if err != nil {
		return nil, diags, err
	}
	plan.PlanRevision = revision
	return plan, diags, nil
}

func buildCompiledPlan(mod ValidatedModule) (*CompiledPlan, hcl.Diagnostics, error) {
	if diags := checkPortableFileOperands(mod); diags.HasErrors() {
		return nil, diags, nil
	}
	meta, metaDiags := collectGoldenMeta(mod)
	if metaDiags.HasErrors() {
		return nil, metaDiags, nil
	}
	if diags := checkPlanPreconditions(meta); diags.HasErrors() {
		return nil, diags, nil
	}
	plan, err := buildPlanDTOs(mod)
	if err != nil {
		return nil, nil, err
	}
	edges, err := buildPlanEdges(mod, meta)
	if err != nil {
		return nil, nil, err
	}
	if cycle := detectStateCycle(edges); len(cycle) > 0 {
		return nil, hcl.Diagnostics{cycleDiagnostic(cycle, blockRanges(mod))}, nil
	}
	plan.Edges = edges
	return plan, nil, nil
}

func buildPlanDTOs(mod ValidatedModule) (*CompiledPlan, error) {
	filesByPath := filesByPathMap(mod.Loaded.Files)
	locals, err := buildPlanLocals(mod.Locals, filesByPath)
	if err != nil {
		return nil, err
	}
	providers, err := buildPlanProviders(mod.Providers, filesByPath)
	if err != nil {
		return nil, err
	}
	retireRules, err := buildPlanRetireRules(mod.Nerv, filesByPath)
	if err != nil {
		return nil, err
	}
	signals, err := buildPlanExternalNodes(mod.External.Signals, filesByPath)
	if err != nil {
		return nil, err
	}
	judges, err := buildPlanExternalNodes(mod.External.Judges, filesByPath)
	if err != nil {
		return nil, err
	}
	tasks, err := buildPlanExternalNodes(mod.External.Tasks, filesByPath)
	if err != nil {
		return nil, err
	}
	reflexes, err := buildPlanExternalNodes(mod.External.Reflexes, filesByPath)
	if err != nil {
		return nil, err
	}
	gates, err := buildPlanGates(mod.Kernel.Gates, filesByPath)
	if err != nil {
		return nil, err
	}
	timeouts, err := buildPlanTimeouts(mod.Kernel.Timeouts, filesByPath)
	if err != nil {
		return nil, err
	}
	neurons, err := buildPlanNeurons(mod.Kernel.Neurons, filesByPath)
	if err != nil {
		return nil, err
	}
	for i := range signals {
		signals[i].ModulePath = mod.ModulePaths[signals[i].Address]
	}
	for i := range judges {
		judges[i].ModulePath = mod.ModulePaths[judges[i].Address]
	}
	for i := range tasks {
		tasks[i].ModulePath = mod.ModulePaths[tasks[i].Address]
	}
	for i := range reflexes {
		reflexes[i].ModulePath = mod.ModulePaths[reflexes[i].Address]
	}
	for i := range gates {
		gates[i].ModulePath = mod.ModulePaths[gates[i].Address]
	}
	for i := range timeouts {
		timeouts[i].ModulePath = mod.ModulePaths[timeouts[i].Address]
	}
	for i := range neurons {
		neurons[i].ModulePath = mod.ModulePaths[neurons[i].Address]
	}
	return &CompiledPlan{
		PlanModuleMetadata: PlanModuleMetadata{ExpandedSourceFiles: mod.ExpandedSourceFiles},
		FormatVersion:      PlanFormatVersion,
		NibRequired:        requiresNib(mod),
		RequiredProviders:  buildPlanRequiredProviders(mod.Nerv),
		Providers:          providers,
		RetireRules:        retireRules,
		Signals:            signals,
		Judges:             judges,
		Tasks:              tasks,
		Reflexes:           reflexes,
		Gates:              gates,
		Timeouts:           timeouts,
		Neurons:            neurons,
		Locals:             locals,
		Edges:              make([]PlanEdge, 0),
	}, nil
}

func filesByPathMap(files []SourceFile) map[string][]byte {
	out := make(map[string][]byte, len(files))
	for _, file := range files {
		out[file.Path] = file.Source
	}
	return out
}

func requiresNib(mod ValidatedModule) bool {
	for _, block := range allExternalBlocks(mod.External) {
		if block.Kind == KindTask || spi.RequireLocalSafe(block.Schema.Execution) != nil {
			return true
		}
	}
	return false
}

func sliceExprSource(filesByPath map[string][]byte, expr hcl.Expression) (string, error) {
	if expr == nil {
		return "", nil
	}
	r := expr.Range()
	src, ok := filesByPath[r.Filename]
	if !ok {
		return "", fmt.Errorf("lang: expression source file %q is not loaded", r.Filename)
	}
	if r.Start.Byte < 0 || r.Start.Byte > r.End.Byte || r.End.Byte > len(src) {
		return "", fmt.Errorf("lang: expression range [%d,%d) is out of bounds for %q (%d bytes)", r.Start.Byte, r.End.Byte, r.Filename, len(src))
	}
	raw := string(src[r.Start.Byte:r.End.Byte])
	raw = strings.ReplaceAll(raw, "\r\n", "\n")
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "<<") {
		return trimmed + "\n", nil
	}
	return trimmed, nil
}

func exprMapToStrings(filesByPath map[string][]byte, exprs map[string]hcl.Expression) (map[string]string, error) {
	out := make(map[string]string, len(exprs))
	for _, name := range sortedExpressionKeys(exprs) {
		src, err := sliceExprSource(filesByPath, exprs[name])
		if err != nil {
			return nil, err
		}
		out[name] = src
	}
	return out, nil
}

func buildPlanLocals(locals map[string]hcl.Expression, filesByPath map[string][]byte) (map[string]string, error) {
	return exprMapToStrings(filesByPath, locals)
}

func buildPlanRequiredProviders(nerv *NervBlock) []PlanRequiredProvider {
	out := make([]PlanRequiredProvider, 0)
	if nerv == nil {
		return out
	}
	for name, provider := range nerv.RequiredProviders {
		providerName := provider.Name
		if providerName == "" {
			providerName = name
		}
		out = append(out, PlanRequiredProvider{
			Name:    providerName,
			Source:  provider.Source,
			Version: provider.Version,
		})
	}
	slices.SortFunc(out, comparePlanRequiredProviders)
	return slices.Compact(out)
}

func comparePlanRequiredProviders(a, b PlanRequiredProvider) int {
	if diff := strings.Compare(a.Name, b.Name); diff != 0 {
		return diff
	}
	if diff := strings.Compare(a.Source, b.Source); diff != 0 {
		return diff
	}
	return strings.Compare(a.Version, b.Version)
}

func buildPlanProviders(providers []ProviderBlock, filesByPath map[string][]byte) ([]PlanProvider, error) {
	out := make([]PlanProvider, 0, len(providers))
	for _, provider := range providers {
		attrs, err := exprMapToStrings(filesByPath, provider.Attributes)
		if err != nil {
			return nil, err
		}
		out = append(out, PlanProvider{
			Address:    provider.Address(),
			Name:       provider.Name,
			Alias:      provider.Alias,
			Model:      provider.Model,
			Transport:  provider.Transport,
			Attributes: attrs,
		})
	}
	slices.SortFunc(out, comparePlanProviders)
	return slices.CompactFunc(out, func(a, b PlanProvider) bool { return a.Address == b.Address }), nil
}

func comparePlanProviders(a, b PlanProvider) int {
	if diff := strings.Compare(a.Address, b.Address); diff != 0 {
		return diff
	}
	if diff := strings.Compare(a.Name, b.Name); diff != 0 {
		return diff
	}
	return strings.Compare(a.Alias, b.Alias)
}

func buildPlanRetireRules(nerv *NervBlock, filesByPath map[string][]byte) ([]PlanRetireRule, error) {
	out := make([]PlanRetireRule, 0)
	if nerv == nil {
		return out, nil
	}
	for _, rule := range nerv.RetireRules {
		onExpr, err := sliceExprSource(filesByPath, rule.OnExpr)
		if err != nil {
			return nil, err
		}
		whenExpr, err := sliceExprSource(filesByPath, rule.WhenExpr)
		if err != nil {
			return nil, err
		}
		out = append(out, PlanRetireRule{Reason: rule.Reason, OnExpr: onExpr, WhenExpr: whenExpr})
	}
	slices.SortFunc(out, func(a, b PlanRetireRule) int { return strings.Compare(a.Reason, b.Reason) })
	return slices.Compact(out), nil
}

func buildPlanExternalNodes(blocks []ExternalBlock, filesByPath map[string][]byte) ([]PlanExternalNode, error) {
	out := make([]PlanExternalNode, 0, len(blocks))
	for _, block := range blocks {
		node, err := buildPlanExternalNode(block, filesByPath)
		if err != nil {
			return nil, err
		}
		out = append(out, node)
	}
	slices.SortFunc(out, func(a, b PlanExternalNode) int { return strings.Compare(a.Address, b.Address) })
	return slices.CompactFunc(out, func(a, b PlanExternalNode) bool { return a.Address == b.Address }), nil
}

func buildPlanExternalNode(block ExternalBlock, filesByPath map[string][]byte) (PlanExternalNode, error) {
	onExpr, err := sliceExprSource(filesByPath, block.OnExpr)
	if err != nil {
		return PlanExternalNode{}, err
	}
	whenExpr, err := sliceExprSource(filesByPath, block.WhenExpr)
	if err != nil {
		return PlanExternalNode{}, err
	}
	attrs, err := exprMapToStrings(filesByPath, block.Attrs)
	if err != nil {
		return PlanExternalNode{}, err
	}
	require, err := buildPlanRequireSpec(block.Require, filesByPath)
	if err != nil {
		return PlanExternalNode{}, err
	}
	var timeoutNS int64
	if block.TimeoutSet {
		timeoutNS = block.Timeout.Nanoseconds()
	}
	var pollIntervalNS int64
	if block.PollIntervalSet {
		pollIntervalNS = block.PollInterval.Nanoseconds()
	}
	var cooldownNS int64
	if block.CooldownSet {
		cooldownNS = block.Cooldown.Nanoseconds()
	}
	return PlanExternalNode{
		Address:        block.Address(),
		Kind:           block.Kind,
		TypeName:       block.TypeName,
		Name:           block.Name,
		Provider:       block.Provider,
		Execution:      block.Schema.Execution,
		Idempotency:    block.Schema.Idempotency,
		OnExpr:         onExpr,
		WhenExpr:       whenExpr,
		Model:          block.Model,
		Shadow:         block.Shadow,
		ShadowOf:       block.ShadowOf,
		TimeoutNS:      timeoutNS,
		CooldownNS:     cooldownNS,
		PollIntervalNS: pollIntervalNS,
		Require:        require,
		Attrs:          attrs,
	}, nil
}

func buildPlanRequireSpec(spec *RequireSpec, filesByPath map[string][]byte) (*PlanRequireSpec, error) {
	if spec == nil {
		return nil, nil
	}
	condition, err := sliceExprSource(filesByPath, spec.Condition)
	if err != nil {
		return nil, err
	}
	unchanged := make([]string, 0, len(spec.Unchanged))
	for _, expr := range spec.Unchanged {
		src, err := sliceExprSource(filesByPath, expr)
		if err != nil {
			return nil, err
		}
		unchanged = append(unchanged, src)
	}
	slices.Sort(unchanged)
	return &PlanRequireSpec{Condition: condition, Unchanged: slices.Compact(unchanged)}, nil
}

func buildPlanGates(gates []GateBlock, filesByPath map[string][]byte) ([]PlanGateNode, error) {
	out := make([]PlanGateNode, 0, len(gates))
	for _, gate := range gates {
		node, err := buildPlanGate(gate, filesByPath)
		if err != nil {
			return nil, err
		}
		out = append(out, node)
	}
	slices.SortFunc(out, func(a, b PlanGateNode) int { return strings.Compare(a.Address, b.Address) })
	return slices.CompactFunc(out, func(a, b PlanGateNode) bool { return a.Address == b.Address }), nil
}

func buildPlanGate(gate GateBlock, filesByPath map[string][]byte) (PlanGateNode, error) {
	slots := make([]PlanGateOnSlot, 0, len(gate.OnSlots))
	for _, slot := range gate.OnSlots {
		fromExpr, err := sliceExprSource(filesByPath, slot.FromExpr)
		if err != nil {
			return PlanGateNode{}, err
		}
		keyExpr, err := sliceExprSource(filesByPath, slot.KeyExpr)
		if err != nil {
			return PlanGateNode{}, err
		}
		whenExpr, err := sliceExprSource(filesByPath, slot.WhenExpr)
		if err != nil {
			return PlanGateNode{}, err
		}
		slots = append(slots, PlanGateOnSlot{Name: slot.Name, FromExpr: fromExpr, KeyExpr: keyExpr, WhenExpr: whenExpr})
	}
	slices.SortFunc(slots, func(a, b PlanGateOnSlot) int { return strings.Compare(a.Name, b.Name) })
	slots = slices.Compact(slots)
	merge, err := exprMapToStrings(filesByPath, gate.Merge)
	if err != nil {
		return PlanGateNode{}, err
	}
	derived, err := exprMapToStrings(filesByPath, gate.Derived)
	if err != nil {
		return PlanGateNode{}, err
	}
	gc, err := buildPlanGateGC(gate.GC, filesByPath)
	if err != nil {
		return PlanGateNode{}, err
	}
	return PlanGateNode{
		Address: gate.Address(),
		Name:    gate.Name,
		KeyBy:   gate.KeyBy,
		OnSlots: slots,
		Merge:   merge,
		Derived: derived,
		GC:      gc,
	}, nil
}

func buildPlanGateGC(spec *GateGCSpec, filesByPath map[string][]byte) (*PlanGateGC, error) {
	if spec == nil {
		return nil, nil
	}
	whenExpr, err := sliceExprSource(filesByPath, spec.WhenExpr)
	if err != nil {
		return nil, err
	}
	return &PlanGateGC{WhenExpr: whenExpr, IdleForNS: spec.IdleFor.Nanoseconds()}, nil
}

func buildPlanTimeouts(timeouts []TimeoutBlock, filesByPath map[string][]byte) ([]PlanTimeoutNode, error) {
	out := make([]PlanTimeoutNode, 0, len(timeouts))
	for _, timeout := range timeouts {
		whileExpr, err := sliceExprSource(filesByPath, timeout.WhileExpr)
		if err != nil {
			return nil, err
		}
		out = append(out, PlanTimeoutNode{
			Address:       timeout.Address(),
			Name:          timeout.Name,
			WhileExpr:     whileExpr,
			AfterNS:       timeout.After.Nanoseconds(),
			RepeatEveryNS: timeout.RepeatEvery.Nanoseconds(),
		})
	}
	slices.SortFunc(out, func(a, b PlanTimeoutNode) int { return strings.Compare(a.Address, b.Address) })
	return slices.Compact(out), nil
}

func buildPlanNeurons(neurons []NeuronBlock, filesByPath map[string][]byte) ([]PlanNeuronNode, error) {
	out := make([]PlanNeuronNode, 0, len(neurons))
	for _, neuron := range neurons {
		inputs, err := buildPlanNeuronInputs(neuron.Inputs, filesByPath)
		if err != nil {
			return nil, err
		}
		emits, err := buildPlanNeuronEmits(neuron.Emits, filesByPath)
		if err != nil {
			return nil, err
		}
		out = append(out, PlanNeuronNode{
			Address:           neuron.Address(),
			Name:              neuron.Name,
			KeyBy:             neuron.KeyBy,
			Threshold:         neuron.Threshold,
			DecayNS:           neuron.Decay.Nanoseconds(),
			CooldownMuteForNS: neuron.Cooldown.Nanoseconds(),
			Inputs:            inputs,
			Emits:             emits,
		})
	}
	slices.SortFunc(out, func(a, b PlanNeuronNode) int { return strings.Compare(a.Address, b.Address) })
	return slices.CompactFunc(out, func(a, b PlanNeuronNode) bool { return a.Address == b.Address }), nil
}

func buildPlanNeuronInputs(inputs []NeuronInput, filesByPath map[string][]byte) ([]PlanNeuronInput, error) {
	out := make([]PlanNeuronInput, 0, len(inputs))
	for _, input := range inputs {
		fromExpr, err := sliceExprSource(filesByPath, input.FromExpr)
		if err != nil {
			return nil, err
		}
		keyExpr, err := sliceExprSource(filesByPath, input.KeyExpr)
		if err != nil {
			return nil, err
		}
		scoreExpr, err := sliceExprSource(filesByPath, input.ScoreExpr)
		if err != nil {
			return nil, err
		}
		whenExpr, err := sliceExprSource(filesByPath, input.WhenExpr)
		if err != nil {
			return nil, err
		}
		evidenceKeyExpr, err := sliceExprSource(filesByPath, input.EvidenceKeyExpr)
		if err != nil {
			return nil, err
		}
		out = append(out, PlanNeuronInput{
			Name:            input.Name,
			FromExpr:        fromExpr,
			KeyExpr:         keyExpr,
			ScoreExpr:       scoreExpr,
			WhenExpr:        whenExpr,
			EvidenceKeyExpr: evidenceKeyExpr,
		})
	}
	slices.SortFunc(out, func(a, b PlanNeuronInput) int { return strings.Compare(a.Name, b.Name) })
	return slices.Compact(out), nil
}

func buildPlanNeuronEmits(emits []NeuronEmit, filesByPath map[string][]byte) ([]PlanNeuronEmit, error) {
	out := make([]PlanNeuronEmit, 0, len(emits))
	for _, emit := range emits {
		attrs, err := exprMapToStrings(filesByPath, emit.Attrs)
		if err != nil {
			return nil, err
		}
		out = append(out, PlanNeuronEmit{Name: emit.Name, Attrs: attrs})
	}
	slices.SortFunc(out, func(a, b PlanNeuronEmit) int { return strings.Compare(a.Name, b.Name) })
	return slices.CompactFunc(out, func(a, b PlanNeuronEmit) bool { return a.Name == b.Name }), nil
}

type edgeBuilder struct {
	locals map[string]hcl.Expression
	edges  map[PlanEdge]struct{}
}

func buildPlanEdges(mod ValidatedModule, meta planGoldenMeta) ([]PlanEdge, error) {
	builder := &edgeBuilder{locals: mod.Locals, edges: make(map[PlanEdge]struct{})}
	if err := builder.collectExternal(mod.External.Signals); err != nil {
		return nil, err
	}
	if err := builder.collectExternal(mod.External.Judges); err != nil {
		return nil, err
	}
	if err := builder.collectExternal(mod.External.Tasks); err != nil {
		return nil, err
	}
	if err := builder.collectExternal(mod.External.Reflexes); err != nil {
		return nil, err
	}
	if err := builder.collectGates(mod.Kernel.Gates); err != nil {
		return nil, err
	}
	if err := builder.collectTimeouts(mod.Kernel.Timeouts); err != nil {
		return nil, err
	}
	if err := builder.collectNeurons(mod.Kernel.Neurons); err != nil {
		return nil, err
	}
	if err := builder.collectRetireRules(mod.Nerv); err != nil {
		return nil, err
	}
	for _, owner := range sortedKeys(meta.dependsOn) {
		for _, upstream := range meta.dependsOn[owner] {
			if upstream == owner {
				continue
			}
			builder.edges[PlanEdge{From: upstream, To: owner, Kind: "state"}] = struct{}{}
		}
	}
	edges := make([]PlanEdge, 0, len(builder.edges))
	for edge := range builder.edges {
		edges = append(edges, edge)
	}
	slices.SortFunc(edges, comparePlanEdges)
	return edges, nil
}

func comparePlanEdges(a, b PlanEdge) int {
	if diff := strings.Compare(a.From, b.From); diff != 0 {
		return diff
	}
	if diff := strings.Compare(a.To, b.To); diff != 0 {
		return diff
	}
	return strings.Compare(a.Kind, b.Kind)
}

func (b *edgeBuilder) addRefs(owner, kind string, expr hcl.Expression) error {
	refs, err := collectBlockRefs(b.locals, expr)
	if err != nil {
		return err
	}
	for ref := range refs {
		if kind == "state" && ref == owner && strings.HasPrefix(owner, "gate.") {
			continue
		}
		b.edges[PlanEdge{From: ref, To: owner, Kind: kind}] = struct{}{}
	}
	return nil
}

func (b *edgeBuilder) collectExternal(blocks []ExternalBlock) error {
	for _, block := range blocks {
		owner := block.Address()
		if err := b.addRefs(owner, "event", block.OnExpr); err != nil {
			return err
		}
		if err := b.addRefs(owner, "state", block.WhenExpr); err != nil {
			return err
		}
		if block.Require != nil {
			if err := b.addRefs(owner, "state", block.Require.Condition); err != nil {
				return err
			}
			for _, expr := range block.Require.Unchanged {
				if err := b.addRefs(owner, "state", expr); err != nil {
					return err
				}
			}
		}
		for _, name := range sortedExpressionKeys(block.Attrs) {
			if err := b.addRefs(owner, "state", block.Attrs[name]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *edgeBuilder) collectGates(gates []GateBlock) error {
	for _, gate := range gates {
		owner := gate.Address()
		for _, slot := range gate.OnSlots {
			if err := b.addRefs(owner, "event", slot.FromExpr); err != nil {
				return err
			}
			if err := b.addRefs(owner, "state", slot.KeyExpr); err != nil {
				return err
			}
			if err := b.addRefs(owner, "state", slot.WhenExpr); err != nil {
				return err
			}
		}
		for _, name := range sortedExpressionKeys(gate.Merge) {
			if err := b.addRefs(owner, "state", gate.Merge[name]); err != nil {
				return err
			}
		}
		for _, name := range sortedExpressionKeys(gate.Derived) {
			if err := b.addRefs(owner, "state", gate.Derived[name]); err != nil {
				return err
			}
		}
		if gate.GC != nil {
			if err := b.addRefs(owner, "state", gate.GC.WhenExpr); err != nil {
				return err
			}
		}
	}
	return nil
}

func (b *edgeBuilder) collectTimeouts(timeouts []TimeoutBlock) error {
	for _, timeout := range timeouts {
		if err := b.addRefs(timeout.Address(), "state", timeout.WhileExpr); err != nil {
			return err
		}
	}
	return nil
}

func (b *edgeBuilder) collectNeurons(neurons []NeuronBlock) error {
	for _, neuron := range neurons {
		owner := neuron.Address()
		for _, input := range neuron.Inputs {
			if err := b.addRefs(owner, "event", input.FromExpr); err != nil {
				return err
			}
			if err := b.addRefs(owner, "state", input.KeyExpr); err != nil {
				return err
			}
			if err := b.addRefs(owner, "state", input.ScoreExpr); err != nil {
				return err
			}
			if err := b.addRefs(owner, "state", input.WhenExpr); err != nil {
				return err
			}
			if err := b.addRefs(owner, "state", input.EvidenceKeyExpr); err != nil {
				return err
			}
		}
		for _, emit := range neuron.Emits {
			for _, name := range sortedExpressionKeys(emit.Attrs) {
				if err := b.addRefs(owner, "state", emit.Attrs[name]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (b *edgeBuilder) collectRetireRules(nerv *NervBlock) error {
	if nerv == nil {
		return nil
	}
	for _, rule := range nerv.RetireRules {
		owner := "retire." + rule.Reason
		if err := b.addRefs(owner, "retire", rule.OnExpr); err != nil {
			return err
		}
		if err := b.addRefs(owner, "retire", rule.WhenExpr); err != nil {
			return err
		}
	}
	return nil
}

func collectBlockRefs(locals map[string]hcl.Expression, expr hcl.Expression) (map[string]struct{}, error) {
	refs := make(map[string]struct{})
	if expr == nil {
		return refs, nil
	}
	seenLocals := make(map[string]struct{})
	if err := collectExprRefs(locals, expr, refs, seenLocals); err != nil {
		return nil, err
	}
	return refs, nil
}

func collectExprRefs(locals map[string]hcl.Expression, expr hcl.Expression, refs map[string]struct{}, seenLocals map[string]struct{}) error {
	if expr == nil {
		return nil
	}
	for _, traversal := range expr.Variables() {
		if err := collectTraversalRefs(locals, traversal, refs, seenLocals); err != nil {
			return err
		}
	}
	return nil
}

func collectTraversalRefs(locals map[string]hcl.Expression, traversal hcl.Traversal, refs map[string]struct{}, seenLocals map[string]struct{}) error {
	if len(traversal) == 0 {
		return nil
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return nil
	}
	switch root.Name {
	case "local":
		name, ok := traversalAttr(traversal, 1)
		if !ok {
			return nil
		}
		if _, seen := seenLocals[name]; seen {
			return nil
		}
		seenLocals[name] = struct{}{}
		return collectExprRefs(locals, locals[name], refs, seenLocals)
	case "signal", "judge", "task", "reflex":
		if addr, ok := externalAddress(root.Name, traversal); ok {
			refs[addr] = struct{}{}
		}
	case "gate":
		if name, ok := traversalAttr(traversal, 1); ok {
			refs["gate."+name] = struct{}{}
		}
	case "timeout":
		if name, ok := traversalAttr(traversal, 1); ok {
			refs["timeout."+name] = struct{}{}
		}
	case "neuron":
		if name, ok := traversalAttr(traversal, 1); ok {
			refs["neuron."+name] = struct{}{}
		}
	}
	return nil
}

func detectStateCycle(edges []PlanEdge) []string {
	adj := make(map[string][]string)
	nodes := make(map[string]struct{})
	for _, edge := range edges {
		if edge.Kind != "state" {
			continue
		}
		adj[edge.From] = append(adj[edge.From], edge.To)
		nodes[edge.From] = struct{}{}
		nodes[edge.To] = struct{}{}
	}
	for from := range adj {
		slices.Sort(adj[from])
		adj[from] = slices.Compact(adj[from])
	}
	sortedNodes := make([]string, 0, len(nodes))
	for node := range nodes {
		sortedNodes = append(sortedNodes, node)
	}
	slices.Sort(sortedNodes)

	const (
		white = 0
		gray  = 1
		black = 2
	)
	color := make(map[string]int, len(sortedNodes))
	var stack []string
	var cycle []string

	var visit func(node string) bool
	visit = func(node string) bool {
		color[node] = gray
		stack = append(stack, node)
		for _, next := range adj[node] {
			switch color[next] {
			case gray:
				start := slices.Index(stack, next)
				cycle = append(slices.Clone(stack[start:]), next)
				return true
			case white:
				if visit(next) {
					return true
				}
			}
		}
		stack = stack[:len(stack)-1]
		color[node] = black
		return false
	}

	for _, node := range sortedNodes {
		if color[node] == white && visit(node) {
			return cycle
		}
	}
	return nil
}

func cycleDiagnostic(cycle []string, ranges map[string]hcl.Range) *hcl.Diagnostic {
	var subject *hcl.Range
	if len(cycle) > 0 {
		if r, ok := ranges[cycle[0]]; ok {
			subject = rangePtr(r)
		}
	}
	return diagnosticError(
		"Cyclic synchronous dependency",
		fmt.Sprintf("synchronous state dependency cycle: %s", strings.Join(cycle, " -> ")),
		subject,
	)
}

func blockRanges(mod ValidatedModule) map[string]hcl.Range {
	ranges := make(map[string]hcl.Range)
	for _, block := range allExternalBlocks(mod.External) {
		ranges[block.Address()] = block.Range
	}
	for _, gate := range mod.Kernel.Gates {
		ranges[gate.Address()] = gate.Range
	}
	for _, timeout := range mod.Kernel.Timeouts {
		ranges[timeout.Address()] = timeout.Range
	}
	for _, neuron := range mod.Kernel.Neurons {
		ranges[neuron.Address()] = neuron.Range
	}
	if mod.Nerv != nil {
		for _, rule := range mod.Nerv.RetireRules {
			ranges["retire."+rule.Reason] = rule.Range
		}
	}
	return ranges
}

type planPrecondition struct {
	owner        string
	condition    bool
	errorMessage string
	range_       hcl.Range
}

type planGoldenMeta struct {
	dependsOn     map[string][]string
	preconditions []planPrecondition
}

func checkPortableFileOperands(mod ValidatedModule) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, block := range mod.Loaded.Blocks {
		if block == nil || block.Block == nil {
			continue
		}
		diags = append(diags, checkBlockFileOperands(block)...)
	}
	return diags
}

func checkBlockFileOperands(block *golden.HclBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		attr := attrs[name]
		if attr == nil || attr.Expr == nil {
			continue
		}
		diags = append(diags, checkExprFileOperands(attr.Expr)...)
	}
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil {
			continue
		}
		diags = append(diags, checkBlockFileOperands(nested)...)
	}
	return diags
}

func checkExprFileOperands(expr hcl.Expression) hcl.Diagnostics {
	syntaxExpr, ok := expr.(hclsyntax.Expression)
	if !ok {
		return nil
	}
	return hclsyntax.VisitAll(syntaxExpr, func(node hclsyntax.Node) hcl.Diagnostics {
		call, ok := node.(*hclsyntax.FunctionCallExpr)
		if !ok || (call.Name != "file" && call.Name != "templatefile") || len(call.Args) == 0 {
			return nil
		}
		val, valDiags := call.Args[0].Value(nil)
		if valDiags.HasErrors() || !val.IsKnown() || val.IsNull() || !val.Type().Equals(cty.String) {
			return nil
		}
		path := val.AsString()
		if !isHostAbsolutePath(path) {
			return nil
		}
		return hcl.Diagnostics{diagnosticError(
			"Host absolute path is not portable",
			fmt.Sprintf("%s(%q) embeds a host absolute path in the compiled plan", call.Name, path),
			rangePtr(call.Range()),
		)}
	})
}

func isHostAbsolutePath(path string) bool {
	if path == "" {
		return false
	}
	if filepath.IsAbs(path) || strings.HasPrefix(path, "/") || strings.HasPrefix(path, `\`) {
		return true
	}
	return len(path) >= 2 && path[1] == ':' &&
		((path[0] >= 'a' && path[0] <= 'z') || (path[0] >= 'A' && path[0] <= 'Z'))
}

func collectGoldenMeta(mod ValidatedModule) (planGoldenMeta, hcl.Diagnostics) {
	meta := planGoldenMeta{dependsOn: make(map[string][]string)}
	var diags hcl.Diagnostics
	for _, block := range mod.Loaded.Blocks {
		if block == nil || block.Block == nil {
			continue
		}
		if owner, ok := goldenBlockOwnerAddress(block); ok {
			diags = append(diags, collectBlockGoldenMeta(block, owner, &meta)...)
			continue
		}
		if block.Type == "nerv" {
			for _, nested := range block.NestedBlocks() {
				if nested == nil || nested.Block == nil || nested.Type != "retire" || len(nested.Labels) != 1 {
					continue
				}
				diags = append(diags, collectBlockGoldenMeta(nested, "retire."+nested.Labels[0], &meta)...)
			}
		}
	}
	return meta, diags
}

func goldenBlockOwnerAddress(block *golden.HclBlock) (string, bool) {
	if block == nil || block.Block == nil {
		return "", false
	}
	switch block.Type {
	case "signal", "judge", "task", "reflex":
		if len(block.Labels) != 2 {
			return "", false
		}
		return block.Type + "." + block.Labels[0] + "." + block.Labels[1], true
	case "gate", "timeout", "neuron":
		if len(block.Labels) != 1 {
			return "", false
		}
		return block.Type + "." + block.Labels[0], true
	default:
		return "", false
	}
}

func collectBlockGoldenMeta(block *golden.HclBlock, owner string, meta *planGoldenMeta) hcl.Diagnostics {
	var diags hcl.Diagnostics
	if attr, ok := block.Attributes()["depends_on"]; ok {
		refs, refDiags := decodePlanDependsOn(attr, owner)
		diags = append(diags, refDiags...)
		meta.dependsOn[owner] = append(meta.dependsOn[owner], refs...)
	}
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil {
			continue
		}
		if nested.Type == "precondition" {
			diags = append(diags, collectPlanPrecondition(nested, owner, meta)...)
			continue
		}
		diags = append(diags, collectBlockGoldenMeta(nested, owner, meta)...)
	}
	return diags
}

func decodePlanDependsOn(attr *golden.HclAttribute, owner string) ([]string, hcl.Diagnostics) {
	if attr == nil || attr.Expr == nil {
		return nil, nil
	}
	tuple, ok := attr.Expr.(*hclsyntax.TupleConsExpr)
	if !ok {
		return nil, hcl.Diagnostics{diagnosticError(
			"Invalid depends_on",
			fmt.Sprintf("depends_on on %q must be a list of block addresses", owner),
			rangePtr(attr.SrcRange),
		)}
	}
	var refs []string
	var diags hcl.Diagnostics
	for _, elem := range tuple.Exprs {
		traversalExpr, ok := elem.(*hclsyntax.ScopeTraversalExpr)
		if !ok {
			diags = append(diags, diagnosticError(
				"Invalid depends_on reference",
				fmt.Sprintf("depends_on on %q must contain only block addresses", owner),
				rangePtr(elem.Range()),
			))
			continue
		}
		addr, ok := traversalBlockAddress(traversalExpr.Traversal)
		if !ok {
			diags = append(diags, diagnosticError(
				"Invalid depends_on reference",
				fmt.Sprintf("depends_on on %q contains an invalid block address", owner),
				rangePtr(elem.Range()),
			))
			continue
		}
		refs = append(refs, addr)
	}
	return refs, diags
}

func traversalBlockAddress(traversal hcl.Traversal) (string, bool) {
	if len(traversal) == 0 {
		return "", false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return "", false
	}
	switch root.Name {
	case "signal", "judge", "task", "reflex":
		if len(traversal) != 3 {
			return "", false
		}
		typeAttr, ok1 := traversal[1].(hcl.TraverseAttr)
		nameAttr, ok2 := traversal[2].(hcl.TraverseAttr)
		if !ok1 || !ok2 {
			return "", false
		}
		return root.Name + "." + typeAttr.Name + "." + nameAttr.Name, true
	case "gate", "timeout", "neuron":
		if len(traversal) != 2 {
			return "", false
		}
		nameAttr, ok := traversal[1].(hcl.TraverseAttr)
		if !ok {
			return "", false
		}
		return root.Name + "." + nameAttr.Name, true
	default:
		return "", false
	}
}

func collectPlanPrecondition(block *golden.HclBlock, owner string, meta *planGoldenMeta) hcl.Diagnostics {
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		if name != "condition" && name != "error_message" {
			return hcl.Diagnostics{diagnosticError(
				"Invalid precondition",
				fmt.Sprintf("precondition on %q does not accept attribute %q", owner, name),
				rangePtr(attrs[name].SrcRange),
			)}
		}
	}
	for _, nested := range block.NestedBlocks() {
		if nested != nil && nested.Block != nil {
			return hcl.Diagnostics{diagnosticError(
				"Invalid precondition",
				fmt.Sprintf("precondition on %q does not accept nested block %q", owner, nested.Type),
				rangePtr(nested.Range()),
			)}
		}
	}
	condAttr, ok := attrs["condition"]
	if !ok {
		return hcl.Diagnostics{diagnosticError(
			"Invalid precondition",
			fmt.Sprintf("precondition on %q must declare condition", owner),
			rangePtr(block.Range()),
		)}
	}
	var condition bool
	if diags := gohcl.DecodeExpression(condAttr.Expr, nil, &condition); diags.HasErrors() {
		return hcl.Diagnostics{diagnosticError(
			"Unrepresentable precondition",
			fmt.Sprintf("precondition on %q cannot be statically evaluated and cannot be represented in the compiled plan", owner),
			rangePtr(condAttr.SrcRange),
		)}
	}
	errorMessage := ""
	if errAttr, ok := attrs["error_message"]; ok {
		var em string
		if !gohcl.DecodeExpression(errAttr.Expr, nil, &em).HasErrors() {
			errorMessage = em
		}
	}
	meta.preconditions = append(meta.preconditions, planPrecondition{
		owner:        owner,
		condition:    condition,
		errorMessage: errorMessage,
		range_:       block.Range(),
	})
	return nil
}

func checkPlanPreconditions(meta planGoldenMeta) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, pre := range meta.preconditions {
		if pre.condition {
			continue
		}
		message := pre.errorMessage
		if strings.TrimSpace(message) == "" {
			message = "precondition failed"
		}
		diags = append(diags, diagnosticError(
			"Precondition failed",
			fmt.Sprintf("precondition on %q failed: %s", pre.owner, message),
			rangePtr(pre.range_),
		))
	}
	return diags
}
