// Package replay evaluates compiled plans for deterministic offline replay.
package replay

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	gatedomain "github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/lang"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"
	"github.com/zclconf/go-cty/cty/function"
	"github.com/zclconf/go-cty/cty/function/stdlib"
)

const (
	edgeRising  = "rising"
	edgeFalling = "falling"
	edgeChanged = "changed"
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
	SelfKey      string
	BoundGate    string
	SelfEvent    map[string]any
	SelfResult   map[string]any
	OnSlot       map[string]map[string]any
	Gates        map[string]map[string]GateSnapshot
	JudgeAnswers map[string]any
	TaskResults  map[string]map[string]any
	EdgeMatch    map[string]bool
	gateDefs     map[string]*compiledGate
}

// ExprEvaluator is the expression evaluator for a compiled plan.
type ExprEvaluator struct {
	plan        *lang.CompiledPlan
	localOrder  []compiledLocal
	gates       map[string]*compiledGate
	timeouts    map[string]*compiledTimeout
	reflexes    map[string]*compiledReflex
	judges      map[string]*compiledJudge
	tasks       map[string]*compiledTask
	neurons     map[string]*compiledNeuron
	retireRules []compiledRetireRule
	functions   map[string]function.Function
}

type compiledLocal struct {
	name string
	expr hclsyntax.Expression
}

type compiledGate struct {
	node    lang.PlanGateNode
	onSlots map[string]compiledGateOnSlot
	merge   map[string]compiledMerge
	derived []compiledDerivedPin
	gcExpr  hclsyntax.Expression
}

type compiledGateOnSlot struct {
	name     string
	fromExpr hclsyntax.Expression
	keyExpr  hclsyntax.Expression
	whenExpr hclsyntax.Expression
}

type compiledMerge struct {
	slotName string
	op       string
	args     []hclsyntax.Expression
}

type compiledDerivedPin struct {
	name string
	expr hclsyntax.Expression
}

type compiledTimeout struct {
	node      lang.PlanTimeoutNode
	whileExpr hclsyntax.Expression
}

type compiledReflex struct {
	node           lang.PlanExternalNode
	onExpr         hclsyntax.Expression
	whenExpr       hclsyntax.Expression
	requireCond    hclsyntax.Expression
	unchangedExprs []hclsyntax.Expression
	unchangedKeys  []string
	attrs          map[string]hclsyntax.Expression
}

type compiledRetireRule struct {
	node     lang.PlanRetireRule
	onExpr   hclsyntax.Expression
	whenExpr hclsyntax.Expression
}

type compiledJudge struct {
	node     lang.PlanExternalNode
	whenExpr hclsyntax.Expression
	attrs    map[string]hclsyntax.Expression
}

type compiledTask struct {
	node     lang.PlanExternalNode
	whenExpr hclsyntax.Expression
	attrs    map[string]hclsyntax.Expression
}

type compiledNeuron struct {
	node   lang.PlanNeuronNode
	inputs map[string]compiledNeuronInput
	emits  map[string]map[string]hclsyntax.Expression
}

type compiledNeuronInput struct {
	fromExpr        hclsyntax.Expression
	keyExpr         hclsyntax.Expression
	scoreExpr       hclsyntax.Expression
	whenExpr        hclsyntax.Expression
	evidenceKeyExpr hclsyntax.Expression
}

// NewExprEvaluator constructs an evaluator from a compiled plan.
func NewExprEvaluator(plan *lang.CompiledPlan) (*ExprEvaluator, error) {
	if plan == nil {
		return nil, errors.New("replay: compiled plan must not be nil")
	}
	e := &ExprEvaluator{
		plan:      plan,
		gates:     make(map[string]*compiledGate, len(plan.Gates)),
		timeouts:  make(map[string]*compiledTimeout, len(plan.Timeouts)),
		reflexes:  make(map[string]*compiledReflex, len(plan.Reflexes)),
		judges:    make(map[string]*compiledJudge, len(plan.Judges)),
		tasks:     make(map[string]*compiledTask, len(plan.Tasks)),
		neurons:   make(map[string]*compiledNeuron, len(plan.Neurons)),
		functions: pureFunctions(),
	}
	var err error
	if e.localOrder, err = compileLocals(plan.Locals); err != nil {
		return nil, fmt.Errorf("replay: compile locals: %w", err)
	}
	for _, node := range plan.Gates {
		gate, gateErr := compileGate(node)
		if gateErr != nil {
			return nil, gateErr
		}
		e.gates[gateKey(node.Address, node.Name)] = gate
	}
	for _, node := range plan.Timeouts {
		timeout, timeoutErr := compileTimeout(node)
		if timeoutErr != nil {
			return nil, timeoutErr
		}
		e.timeouts[node.Address] = timeout
	}
	for _, node := range plan.Reflexes {
		reflex, reflexErr := compileReflex(node)
		if reflexErr != nil {
			return nil, reflexErr
		}
		e.reflexes[node.Address] = reflex
	}
	for _, node := range plan.Judges {
		judge, judgeErr := compileJudge(node)
		if judgeErr != nil {
			return nil, judgeErr
		}
		e.judges[node.Address] = judge
	}
	for _, node := range plan.Tasks {
		task, taskErr := compileTask(node)
		if taskErr != nil {
			return nil, taskErr
		}
		e.tasks[node.Address] = task
	}
	for _, node := range plan.Neurons {
		neuron, neuronErr := compileNeuron(node)
		if neuronErr != nil {
			return nil, neuronErr
		}
		e.neurons[node.Address] = neuron
	}
	e.retireRules = make([]compiledRetireRule, len(plan.RetireRules))
	for i, node := range plan.RetireRules {
		rule, ruleErr := compileRetireRule(node)
		if ruleErr != nil {
			return nil, ruleErr
		}
		e.retireRules[i] = rule
	}
	return e, nil
}

func gateKey(address, name string) string {
	if strings.TrimSpace(address) != "" {
		return address
	}
	if strings.TrimSpace(name) != "" {
		return "gate." + name
	}
	return ""
}

func compileLocals(raw map[string]string) ([]compiledLocal, error) {
	names := sortedMapKeys(raw)
	exprs := make(map[string]hclsyntax.Expression, len(raw))
	for _, name := range names {
		if strings.TrimSpace(raw[name]) == "" {
			continue
		}
		expr, err := parseExpression(raw[name])
		if err != nil {
			return nil, fmt.Errorf("local %q: %w", name, err)
		}
		exprs[name] = expr
	}
	order, err := topoSort(names, func(name string) []string {
		return collectLocalDeps(exprs[name], names)
	})
	if err != nil {
		return nil, err
	}
	out := make([]compiledLocal, len(order))
	for i, name := range order {
		out[i] = compiledLocal{name: name, expr: exprs[name]}
	}
	return out, nil
}

func compileGate(node lang.PlanGateNode) (*compiledGate, error) {
	gate := &compiledGate{
		node:    node,
		onSlots: make(map[string]compiledGateOnSlot, len(node.OnSlots)),
		merge:   make(map[string]compiledMerge, len(node.Merge)),
	}
	for _, slot := range node.OnSlots {
		compiled, err := compileGateOnSlot(node.Address, slot)
		if err != nil {
			return nil, err
		}
		gate.onSlots[slot.Name] = compiled
	}
	for _, name := range sortedMapKeys(node.Merge) {
		compiled, err := compileMerge(node.Address, name, node.Merge[name])
		if err != nil {
			return nil, err
		}
		gate.merge[name] = compiled
	}
	derived, err := compileDerived(node.Address, node.Derived)
	if err != nil {
		return nil, err
	}
	gate.derived = derived
	if node.GC != nil && strings.TrimSpace(node.GC.WhenExpr) != "" {
		expr, err := parseExpression(node.GC.WhenExpr)
		if err != nil {
			return nil, fmt.Errorf("gate %q gc.when: %w", node.Address, err)
		}
		gate.gcExpr = expr
	}
	return gate, nil
}

func compileGateOnSlot(gateAddr string, slot lang.PlanGateOnSlot) (compiledGateOnSlot, error) {
	out := compiledGateOnSlot{name: slot.Name}
	if strings.TrimSpace(slot.FromExpr) != "" {
		expr, err := parseExpression(slot.FromExpr)
		if err != nil {
			return out, fmt.Errorf("gate %q slot %q from: %w", gateAddr, slot.Name, err)
		}
		out.fromExpr = expr
	}
	if strings.TrimSpace(slot.KeyExpr) != "" {
		expr, err := parseExpression(slot.KeyExpr)
		if err != nil {
			return out, fmt.Errorf("gate %q slot %q key: %w", gateAddr, slot.Name, err)
		}
		out.keyExpr = expr
	}
	if strings.TrimSpace(slot.WhenExpr) != "" {
		expr, err := parseExpression(slot.WhenExpr)
		if err != nil {
			return out, fmt.Errorf("gate %q slot %q when: %w", gateAddr, slot.Name, err)
		}
		out.whenExpr = expr
	}
	return out, nil
}

func compileMerge(gateAddr, name, src string) (compiledMerge, error) {
	if strings.TrimSpace(src) == "" {
		return compiledMerge{}, fmt.Errorf("gate %q merge %q: empty expression", gateAddr, name)
	}
	expr, err := parseExpression(src)
	if err != nil {
		return compiledMerge{}, fmt.Errorf("gate %q merge %q: %w", gateAddr, name, err)
	}
	call, ok := stripParens(expr).(*hclsyntax.FunctionCallExpr)
	if !ok {
		return compiledMerge{}, fmt.Errorf("gate %q merge %q: must be a lattice function call", gateAddr, name)
	}
	args, err := mergeEffectiveArgs(call)
	if err != nil {
		return compiledMerge{}, fmt.Errorf("gate %q merge %q: %w", gateAddr, name, err)
	}
	switch call.Name {
	case "max_time", "min_time", "max", "min", "set_union":
		if len(args) < 1 {
			return compiledMerge{}, fmt.Errorf("gate %q merge %q: %s requires at least one argument", gateAddr, name, call.Name)
		}
	case "latest_by_revision":
		if len(args) != 2 {
			return compiledMerge{}, fmt.Errorf("gate %q merge %q: latest_by_revision requires exactly two arguments", gateAddr, name)
		}
	default:
		return compiledMerge{}, fmt.Errorf("gate %q merge %q: unapproved lattice function %q", gateAddr, name, call.Name)
	}
	return compiledMerge{slotName: name, op: call.Name, args: args}, nil
}

func mergeEffectiveArgs(call *hclsyntax.FunctionCallExpr) ([]hclsyntax.Expression, error) {
	if !call.ExpandFinal {
		return call.Args, nil
	}
	if len(call.Args) == 0 {
		return nil, errors.New("expanded merge argument requires a tuple literal")
	}
	tuple, ok := stripParens(call.Args[len(call.Args)-1]).(*hclsyntax.TupleConsExpr)
	if !ok {
		return nil, errors.New("cannot verify effective arity of expanded merge argument")
	}
	args := make([]hclsyntax.Expression, 0, len(call.Args)-1+len(tuple.Exprs))
	args = append(args, call.Args[:len(call.Args)-1]...)
	return append(args, tuple.Exprs...), nil
}

func compileDerived(gateAddr string, raw map[string]string) ([]compiledDerivedPin, error) {
	names := sortedMapKeys(raw)
	exprs := make(map[string]hclsyntax.Expression, len(raw))
	for _, name := range names {
		if strings.TrimSpace(raw[name]) == "" {
			continue
		}
		expr, err := parseExpression(raw[name])
		if err != nil {
			return nil, fmt.Errorf("gate %q derived %q: %w", gateAddr, name, err)
		}
		exprs[name] = expr
	}
	order, err := topoSort(names, func(name string) []string {
		return collectDerivedDeps(exprs[name], names)
	})
	if err != nil {
		return nil, fmt.Errorf("gate %q derived: %w", gateAddr, err)
	}
	out := make([]compiledDerivedPin, len(order))
	for i, name := range order {
		out[i] = compiledDerivedPin{name: name, expr: exprs[name]}
	}
	return out, nil
}

func compileTimeout(node lang.PlanTimeoutNode) (*compiledTimeout, error) {
	out := &compiledTimeout{node: node}
	if strings.TrimSpace(node.WhileExpr) != "" {
		expr, err := parseExpression(node.WhileExpr)
		if err != nil {
			return nil, fmt.Errorf("timeout %q while: %w", node.Address, err)
		}
		out.whileExpr = expr
	}
	return out, nil
}

func compileReflex(node lang.PlanExternalNode) (*compiledReflex, error) {
	out := &compiledReflex{node: node, attrs: make(map[string]hclsyntax.Expression, len(node.Attrs))}
	if strings.TrimSpace(node.OnExpr) != "" {
		expr, err := parseExpression(node.OnExpr)
		if err != nil {
			return nil, fmt.Errorf("reflex %q on: %w", node.Address, err)
		}
		out.onExpr = expr
	}
	if strings.TrimSpace(node.WhenExpr) != "" {
		expr, err := parseExpression(node.WhenExpr)
		if err != nil {
			return nil, fmt.Errorf("reflex %q when: %w", node.Address, err)
		}
		out.whenExpr = expr
	}
	if node.Require != nil {
		if strings.TrimSpace(node.Require.Condition) != "" {
			expr, err := parseExpression(node.Require.Condition)
			if err != nil {
				return nil, fmt.Errorf("reflex %q require.condition: %w", node.Address, err)
			}
			out.requireCond = expr
		}
		out.unchangedExprs = make([]hclsyntax.Expression, len(node.Require.Unchanged))
		out.unchangedKeys = make([]string, len(node.Require.Unchanged))
		for i, raw := range node.Require.Unchanged {
			key := strings.TrimSpace(raw)
			expr, err := parseExpression(key)
			if err != nil {
				return nil, fmt.Errorf("reflex %q require.unchanged[%d]: %w", node.Address, i, err)
			}
			out.unchangedKeys[i] = key
			out.unchangedExprs[i] = expr
		}
	}
	for _, name := range sortedMapKeys(node.Attrs) {
		if strings.TrimSpace(node.Attrs[name]) == "" {
			continue
		}
		expr, err := parseExpression(node.Attrs[name])
		if err != nil {
			return nil, fmt.Errorf("reflex %q attr %q: %w", node.Address, name, err)
		}
		out.attrs[name] = expr
	}
	return out, nil
}

func compileJudge(node lang.PlanExternalNode) (*compiledJudge, error) {
	out := &compiledJudge{node: node, attrs: make(map[string]hclsyntax.Expression, len(node.Attrs))}
	if strings.TrimSpace(node.WhenExpr) != "" {
		expr, err := parseExpression(node.WhenExpr)
		if err != nil {
			return nil, fmt.Errorf("judge %q when: %w", node.Address, err)
		}
		out.whenExpr = expr
	}
	for _, name := range sortedMapKeys(node.Attrs) {
		if strings.TrimSpace(node.Attrs[name]) == "" {
			continue
		}
		expr, err := parseExpression(node.Attrs[name])
		if err != nil {
			return nil, fmt.Errorf("judge %q attr %q: %w", node.Address, name, err)
		}
		out.attrs[name] = expr
	}
	return out, nil
}

func compileTask(node lang.PlanExternalNode) (*compiledTask, error) {
	out := &compiledTask{node: node, attrs: make(map[string]hclsyntax.Expression, len(node.Attrs))}
	if strings.TrimSpace(node.WhenExpr) != "" {
		expr, err := parseExpression(node.WhenExpr)
		if err != nil {
			return nil, fmt.Errorf("task %q when: %w", node.Address, err)
		}
		out.whenExpr = expr
	}
	for _, name := range sortedMapKeys(node.Attrs) {
		if strings.TrimSpace(node.Attrs[name]) == "" {
			continue
		}
		expr, err := parseExpression(node.Attrs[name])
		if err != nil {
			return nil, fmt.Errorf("task %q attr %q: %w", node.Address, name, err)
		}
		out.attrs[name] = expr
	}
	return out, nil
}

func compileNeuron(node lang.PlanNeuronNode) (*compiledNeuron, error) {
	out := &compiledNeuron{
		node:   node,
		inputs: make(map[string]compiledNeuronInput, len(node.Inputs)),
		emits:  make(map[string]map[string]hclsyntax.Expression, len(node.Emits)),
	}
	for _, input := range node.Inputs {
		compiled, err := compileNeuronInput(node.Address, input)
		if err != nil {
			return nil, err
		}
		out.inputs[input.Name] = compiled
	}
	for _, emit := range node.Emits {
		attrs, err := compileNeuronEmitAttrs(node.Address, emit)
		if err != nil {
			return nil, err
		}
		out.emits[emit.Name] = attrs
	}
	return out, nil
}

func compileNeuronInput(neuronAddr string, input lang.PlanNeuronInput) (compiledNeuronInput, error) {
	compiled := compiledNeuronInput{}
	fields := []struct {
		label string
		src   string
		dst   *hclsyntax.Expression
	}{
		{"from", input.FromExpr, &compiled.fromExpr},
		{"key", input.KeyExpr, &compiled.keyExpr},
		{"score", input.ScoreExpr, &compiled.scoreExpr},
		{"when", input.WhenExpr, &compiled.whenExpr},
		{"evidence_key", input.EvidenceKeyExpr, &compiled.evidenceKeyExpr},
	}
	for _, field := range fields {
		if strings.TrimSpace(field.src) == "" {
			continue
		}
		expr, err := parseExpression(field.src)
		if err != nil {
			return compiledNeuronInput{}, fmt.Errorf("neuron %q input %q %s: %w", neuronAddr, input.Name, field.label, err)
		}
		*field.dst = expr
	}
	return compiled, nil
}

func compileNeuronEmitAttrs(neuronAddr string, emit lang.PlanNeuronEmit) (map[string]hclsyntax.Expression, error) {
	attrs := make(map[string]hclsyntax.Expression, len(emit.Attrs))
	for _, name := range sortedMapKeys(emit.Attrs) {
		if strings.TrimSpace(emit.Attrs[name]) == "" {
			continue
		}
		expr, err := parseExpression(emit.Attrs[name])
		if err != nil {
			return nil, fmt.Errorf("neuron %q emit %q attr %q: %w", neuronAddr, emit.Name, name, err)
		}
		attrs[name] = expr
	}
	return attrs, nil
}

func compileRetireRule(node lang.PlanRetireRule) (compiledRetireRule, error) {
	out := compiledRetireRule{node: node}
	if strings.TrimSpace(node.OnExpr) != "" {
		expr, err := parseExpression(node.OnExpr)
		if err != nil {
			return out, fmt.Errorf("retire rule %q on: %w", node.Reason, err)
		}
		out.onExpr = expr
	}
	if strings.TrimSpace(node.WhenExpr) == "" {
		return out, nil
	}
	expr, err := parseExpression(node.WhenExpr)
	if err != nil {
		return out, fmt.Errorf("retire rule %q when: %w", node.Reason, err)
	}
	out.whenExpr = expr
	return out, nil
}

func parseExpression(src string) (hclsyntax.Expression, error) {
	expr, diags := hclsyntax.ParseExpression([]byte(strings.TrimSpace(src)), "compiled-plan.nerv.hcl", hcl.InitialPos)
	if diags.HasErrors() {
		return nil, errors.New(diags.Error())
	}
	if expr == nil {
		return nil, errors.New("empty expression")
	}
	return expr, nil
}

func topoSort(nodes []string, depsFor func(string) []string) ([]string, error) {
	known := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		known[node] = struct{}{}
	}
	indegree := make(map[string]int, len(nodes))
	dependents := make(map[string][]string, len(nodes))
	for _, node := range nodes {
		deps := depsFor(node)
		indegree[node] = len(deps)
		for _, dep := range deps {
			if _, ok := known[dep]; ok {
				dependents[dep] = append(dependents[dep], node)
			}
		}
	}
	for dep := range dependents {
		slices.Sort(dependents[dep])
	}
	ready := make([]string, 0, len(nodes))
	for _, node := range nodes {
		if indegree[node] == 0 {
			ready = append(ready, node)
		}
	}
	slices.Sort(ready)
	order := make([]string, 0, len(nodes))
	for len(ready) > 0 {
		node := ready[0]
		ready = ready[1:]
		order = append(order, node)
		for _, next := range dependents[node] {
			indegree[next]--
			if indegree[next] == 0 {
				ready = append(ready, next)
				slices.Sort(ready)
			}
		}
	}
	if len(order) != len(nodes) {
		return nil, errors.New("cyclic dependency detected")
	}
	return order, nil
}

func collectLocalDeps(expr hclsyntax.Expression, knownNames []string) []string {
	if expr == nil {
		return nil
	}
	known := make(map[string]struct{}, len(knownNames))
	for _, name := range knownNames {
		known[name] = struct{}{}
	}
	deps := make(map[string]struct{})
	for _, traversal := range expr.Variables() {
		if len(traversal) < 2 {
			continue
		}
		root, ok := traversal[0].(hcl.TraverseRoot)
		if !ok || root.Name != "local" {
			continue
		}
		attr, ok := traversal[1].(hcl.TraverseAttr)
		if !ok {
			continue
		}
		if _, exists := known[attr.Name]; exists {
			deps[attr.Name] = struct{}{}
		}
	}
	return sortedMapKeys(deps)
}

func collectDerivedDeps(expr hclsyntax.Expression, knownNames []string) []string {
	if expr == nil {
		return nil
	}
	known := make(map[string]struct{}, len(knownNames))
	for _, name := range knownNames {
		known[name] = struct{}{}
	}
	deps := make(map[string]struct{})
	for _, traversal := range expr.Variables() {
		if len(traversal) == 0 {
			continue
		}
		root, ok := traversal[0].(hcl.TraverseRoot)
		if !ok {
			continue
		}
		if _, exists := known[root.Name]; exists {
			deps[root.Name] = struct{}{}
		}
	}
	return sortedMapKeys(deps)
}

func collectOnSlots(expr hclsyntax.Expression) []string {
	if expr == nil {
		return nil
	}
	slots := make(map[string]struct{})
	for _, traversal := range expr.Variables() {
		if len(traversal) < 2 {
			continue
		}
		root, ok := traversal[0].(hcl.TraverseRoot)
		if !ok || root.Name != "on" {
			continue
		}
		attr, ok := traversal[1].(hcl.TraverseAttr)
		if !ok {
			continue
		}
		slots[attr.Name] = struct{}{}
	}
	return sortedMapKeys(slots)
}

// EvalTriBool evaluates an expression in Kleene three-valued logic.
func EvalTriBool(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	if expr == nil {
		return gatedomain.TriUnknown, errors.New("replay: nil expression")
	}
	switch e := expr.(type) {
	case *hclsyntax.ParenthesesExpr:
		return EvalTriBool(e.Expression, hclCtx, ctx)
	case *hclsyntax.UnaryOpExpr:
		return evalUnaryTri(e, hclCtx, ctx)
	case *hclsyntax.ConditionalExpr:
		return evalConditionalTri(e, hclCtx, ctx)
	case *hclsyntax.FunctionCallExpr:
		if isEdgeFunction(e.Name) {
			return evalEdgeCall(e, hclCtx, ctx)
		}
		return evalValueAsTri(e, hclCtx, ctx)
	case *hclsyntax.BinaryOpExpr:
		return evalBinaryTri(e, hclCtx, ctx)
	default:
		return evalValueAsTri(expr, hclCtx, ctx)
	}
}

func evalUnaryTri(e *hclsyntax.UnaryOpExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	if e.Op != hclsyntax.OpLogicalNot {
		return evalValueAsTri(e, hclCtx, ctx)
	}
	val, err := EvalTriBool(e.Val, hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, err
	}
	return gatedomain.Not(val), nil
}

func evalConditionalTri(e *hclsyntax.ConditionalExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	cond, err := EvalTriBool(e.Condition, hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, err
	}
	switch cond {
	case gatedomain.TriTrue:
		return EvalTriBool(e.TrueResult, hclCtx, ctx)
	case gatedomain.TriFalse:
		return EvalTriBool(e.FalseResult, hclCtx, ctx)
	default:
		return gatedomain.TriUnknown, nil
	}
}

func evalBinaryTri(e *hclsyntax.BinaryOpExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	switch e.Op {
	case hclsyntax.OpLogicalAnd, hclsyntax.OpLogicalOr:
		return evalLogicalTri(e, hclCtx, ctx)
	case hclsyntax.OpEqual, hclsyntax.OpNotEqual:
		return evalEqualityTri(e, hclCtx, ctx)
	case hclsyntax.OpGreaterThan, hclsyntax.OpGreaterThanOrEqual, hclsyntax.OpLessThan, hclsyntax.OpLessThanOrEqual:
		left, err := evalValue(e.LHS, hclCtx, ctx)
		if err != nil {
			return gatedomain.TriUnknown, err
		}
		right, err := evalValue(e.RHS, hclCtx, ctx)
		if err != nil {
			return gatedomain.TriUnknown, err
		}
		return compareCty(e.Op, left, right)
	default:
		return evalValueAsTri(e, hclCtx, ctx)
	}
}

func evalLogicalTri(e *hclsyntax.BinaryOpExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	left, err := EvalTriBool(e.LHS, hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, err
	}
	right, err := EvalTriBool(e.RHS, hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, err
	}
	if e.Op == hclsyntax.OpLogicalAnd {
		return gatedomain.And(left, right), nil
	}
	return gatedomain.Or(left, right), nil
}

func evalEqualityTri(e *hclsyntax.BinaryOpExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	if isLiteralNull(e.LHS) || isLiteralNull(e.RHS) {
		other := e.RHS
		if isLiteralNull(e.RHS) && !isLiteralNull(e.LHS) {
			other = e.LHS
		}
		val, err := evalValue(other, hclCtx, ctx)
		if err != nil {
			return gatedomain.TriUnknown, err
		}
		if !val.IsKnown() {
			return gatedomain.TriUnknown, nil
		}
		isNull := val.IsNull()
		if e.Op == hclsyntax.OpEqual {
			return triFromBool(isNull), nil
		}
		return triFromBool(!isNull), nil
	}
	left, err := evalValue(e.LHS, hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, err
	}
	right, err := evalValue(e.RHS, hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, err
	}
	return compareCty(e.Op, left, right)
}

func evalValueAsTri(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	val, err := evalValue(expr, hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, err
	}
	if !val.IsKnown() || val.IsNull() {
		return gatedomain.TriUnknown, nil
	}
	if val.Type() != cty.Bool {
		return gatedomain.TriUnknown, fmt.Errorf("replay: expression is not boolean (%s)", val.Type().FriendlyName())
	}
	return triFromBool(val.True()), nil
}

func compareCty(op *hclsyntax.Operation, left, right cty.Value) (gatedomain.TriBool, error) {
	if !left.IsWhollyKnown() || !right.IsWhollyKnown() || left.IsNull() || right.IsNull() {
		return gatedomain.TriUnknown, nil
	}
	if left.Type() == cty.String && right.Type() == cty.String {
		ls, rs := left.AsString(), right.AsString()
		if lt, err := parseRFC3339(ls); err == nil {
			if rt, err := parseRFC3339(rs); err == nil {
				return compareTimes(op, lt, rt), nil
			}
		}
		return compareOrdered(op, strings.Compare(ls, rs))
	}
	if left.Type() == cty.Number && right.Type() == cty.Number {
		return compareNumbers(op, left, right)
	}
	if left.Type() == cty.Bool && right.Type() == cty.Bool {
		return compareBools(op, left.True(), right.True())
	}
	return compareOther(op, left, right)
}

func compareTimes(op *hclsyntax.Operation, left, right time.Time) gatedomain.TriBool {
	switch op {
	case hclsyntax.OpEqual:
		return triFromBool(left.Equal(right))
	case hclsyntax.OpNotEqual:
		return triFromBool(!left.Equal(right))
	case hclsyntax.OpGreaterThan:
		return triFromBool(left.After(right))
	case hclsyntax.OpGreaterThanOrEqual:
		return triFromBool(!left.Before(right))
	case hclsyntax.OpLessThan:
		return triFromBool(left.Before(right))
	case hclsyntax.OpLessThanOrEqual:
		return triFromBool(!left.After(right))
	default:
		return gatedomain.TriUnknown
	}
}

func compareOrdered(op *hclsyntax.Operation, cmp int) (gatedomain.TriBool, error) {
	switch op {
	case hclsyntax.OpEqual:
		return triFromBool(cmp == 0), nil
	case hclsyntax.OpNotEqual:
		return triFromBool(cmp != 0), nil
	case hclsyntax.OpGreaterThan:
		return triFromBool(cmp > 0), nil
	case hclsyntax.OpGreaterThanOrEqual:
		return triFromBool(cmp >= 0), nil
	case hclsyntax.OpLessThan:
		return triFromBool(cmp < 0), nil
	case hclsyntax.OpLessThanOrEqual:
		return triFromBool(cmp <= 0), nil
	default:
		return gatedomain.TriUnknown, fmt.Errorf("replay: unsupported comparison")
	}
}

func compareNumbers(op *hclsyntax.Operation, left, right cty.Value) (gatedomain.TriBool, error) {
	switch op {
	case hclsyntax.OpEqual:
		return triFromCtyBool(left.Equals(right)), nil
	case hclsyntax.OpNotEqual:
		return triFromCtyBool(left.Equals(right).Not()), nil
	case hclsyntax.OpGreaterThan:
		return triFromCtyBool(left.GreaterThan(right)), nil
	case hclsyntax.OpGreaterThanOrEqual:
		return triFromCtyBool(left.LessThan(right).Not()), nil
	case hclsyntax.OpLessThan:
		return triFromCtyBool(left.LessThan(right)), nil
	case hclsyntax.OpLessThanOrEqual:
		return triFromCtyBool(left.GreaterThan(right).Not()), nil
	default:
		return gatedomain.TriUnknown, errors.New("replay: unsupported numeric comparison")
	}
}

func compareBools(op *hclsyntax.Operation, left, right bool) (gatedomain.TriBool, error) {
	if op == hclsyntax.OpEqual {
		return triFromBool(left == right), nil
	}
	if op == hclsyntax.OpNotEqual {
		return triFromBool(left != right), nil
	}
	l, r := 0, 0
	if left {
		l = 1
	}
	if right {
		r = 1
	}
	return compareOrdered(op, l-r)
}

func compareOther(op *hclsyntax.Operation, left, right cty.Value) (gatedomain.TriBool, error) {
	if op != hclsyntax.OpEqual && op != hclsyntax.OpNotEqual {
		return gatedomain.TriUnknown, fmt.Errorf("replay: values of type %s are not ordered", left.Type().FriendlyName())
	}
	equal := false
	if left.Type().Equals(right.Type()) {
		equal = left.Equals(right).True()
	}
	if op == hclsyntax.OpEqual {
		return triFromBool(equal), nil
	}
	return triFromBool(!equal), nil
}

func parseRFC3339(raw string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339, raw)
	if err == nil {
		return parsed, nil
	}
	return time.Parse(time.RFC3339Nano, raw)
}

func isLiteralNull(expr hclsyntax.Expression) bool {
	lit, ok := stripParens(expr).(*hclsyntax.LiteralValueExpr)
	return ok && lit.Val.IsNull()
}

func stripParens(expr hclsyntax.Expression) hclsyntax.Expression {
	for {
		paren, ok := expr.(*hclsyntax.ParenthesesExpr)
		if !ok {
			return expr
		}
		expr = paren.Expression
	}
}

func isEdgeFunction(name string) bool {
	return name == edgeRising || name == edgeFalling || name == edgeChanged
}

func evalEdgeCall(call *hclsyntax.FunctionCallExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (gatedomain.TriBool, error) {
	if len(call.Args) != 1 || call.ExpandFinal {
		return gatedomain.TriUnknown, fmt.Errorf("replay: %s expects exactly one argument", call.Name)
	}
	target, err := resolveEdgeTarget(call.Args[0], hclCtx, ctx)
	if err != nil {
		return gatedomain.TriUnknown, fmt.Errorf("replay: %s: %w", call.Name, err)
	}
	if !target.ok {
		return gatedomain.TriUnknown, fmt.Errorf("replay: %s requires a gate.<name>.<pin> traversal", call.Name)
	}
	edgeKey := call.Name + ":" + target.gateAddr + "." + target.pin
	if matched, exists := ctx.EdgeMatch[edgeKey]; exists {
		return triFromBool(matched), nil
	}
	if target.keyUnknown {
		return gatedomain.TriUnknown, nil
	}
	snapshot, exists := gateInstanceSnapshot(target.gateAddr, target.key, ctx)
	if !exists {
		return gatedomain.TriFalse, nil
	}
	edges := edgeMap(call.Name, snapshot)
	return triFromBool(edges != nil && edges[target.pin]), nil
}

func edgeMap(op string, snapshot GateSnapshot) map[string]bool {
	switch op {
	case edgeRising:
		return snapshot.Rising
	case edgeFalling:
		return snapshot.Falling
	case edgeChanged:
		return snapshot.Changed
	default:
		return nil
	}
}

type edgeTarget struct {
	gateAddr   string
	pin        string
	key        string
	keyUnknown bool
	ok         bool
}

func resolveEdgeTarget(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (edgeTarget, error) {
	switch e := stripParens(expr).(type) {
	case *hclsyntax.ScopeTraversalExpr:
		return edgeTargetFromScope(e.Traversal, hclCtx, ctx)
	case *hclsyntax.RelativeTraversalExpr:
		return edgeTargetFromRelative(e, hclCtx, ctx)
	default:
		return edgeTarget{}, nil
	}
}

func edgeTargetFromScope(traversal hcl.Traversal, hclCtx *hcl.EvalContext, ctx EvalContext) (edgeTarget, error) {
	if gateNamespaceShadowed(hclCtx) {
		return edgeTarget{}, nil
	}
	if len(traversal) < 3 {
		return edgeTarget{}, nil
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != "gate" {
		return edgeTarget{}, nil
	}
	gateAttr, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return edgeTarget{}, nil
	}
	pinAttr, ok := traversal[len(traversal)-1].(hcl.TraverseAttr)
	if !ok {
		return edgeTarget{}, nil
	}
	var indexVal cty.Value
	hasIndex := false
	for _, step := range traversal[2 : len(traversal)-1] {
		idx, ok := step.(hcl.TraverseIndex)
		if !ok || hasIndex {
			return edgeTarget{}, nil
		}
		indexVal = idx.Key
		hasIndex = true
	}
	target := edgeTarget{gateAddr: "gate." + gateAttr.Name, pin: pinAttr.Name, key: ctx.SelfKey, ok: true}
	if hasIndex {
		key, unknown, err := edgeKeyFromValue(indexVal)
		if err != nil {
			return edgeTarget{}, err
		}
		target.key, target.keyUnknown = key, unknown
	}
	return target, nil
}

func edgeTargetFromRelative(e *hclsyntax.RelativeTraversalExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (edgeTarget, error) {
	if len(e.Traversal) != 1 {
		return edgeTarget{}, nil
	}
	pinAttr, ok := e.Traversal[0].(hcl.TraverseAttr)
	if !ok {
		return edgeTarget{}, nil
	}
	gateName, key, keyUnknown, ok, err := gateIndexSource(e.Source, hclCtx, ctx)
	if err != nil || !ok {
		return edgeTarget{}, err
	}
	return edgeTarget{gateAddr: "gate." + gateName, pin: pinAttr.Name, key: key, keyUnknown: keyUnknown, ok: true}, nil
}

func gateIndexSource(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (string, string, bool, bool, error) {
	if gateNamespaceShadowed(hclCtx) {
		return "", "", false, false, nil
	}
	switch e := stripParens(expr).(type) {
	case *hclsyntax.ScopeTraversalExpr:
		if len(e.Traversal) != 2 {
			return "", "", false, false, nil
		}
		root, ok := e.Traversal[0].(hcl.TraverseRoot)
		if !ok || root.Name != "gate" {
			return "", "", false, false, nil
		}
		gateAttr, ok := e.Traversal[1].(hcl.TraverseAttr)
		if !ok {
			return "", "", false, false, nil
		}
		return gateAttr.Name, ctx.SelfKey, false, true, nil
	case *hclsyntax.IndexExpr:
		gateName, _, _, ok, err := gateIndexSource(e.Collection, hclCtx, ctx)
		if err != nil || !ok {
			return "", "", false, false, err
		}
		keyVal, err := evalValue(e.Key, hclCtx, ctx)
		if err != nil {
			return "", "", false, false, err
		}
		key, unknown, err := edgeKeyFromValue(keyVal)
		return gateName, key, unknown, true, err
	default:
		return "", "", false, false, nil
	}
}

func edgeKeyFromValue(val cty.Value) (string, bool, error) {
	if !val.IsKnown() {
		return "", true, nil
	}
	if val.IsNull() {
		return "", false, errors.New("gate index must not be null")
	}
	key, err := keyString(val)
	if err != nil {
		return "", false, err
	}
	return key, false, nil
}

func gateInstanceSnapshot(gateAddr, key string, ctx EvalContext) (GateSnapshot, bool) {
	snapshots := ctx.Gates[gateAddr]
	if snapshots == nil {
		snapshots = ctx.Gates[strings.TrimPrefix(gateAddr, "gate.")]
	}
	snapshot, exists := snapshots[key]
	return snapshot, exists
}

func evalValue(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if expr == nil {
		return cty.NilVal, errors.New("replay: nil expression")
	}
	if hclCtx == nil {
		return cty.NilVal, errors.New("replay: nil evaluation context")
	}
	switch e := expr.(type) {
	case *hclsyntax.ParenthesesExpr:
		return evalValue(e.Expression, hclCtx, ctx)
	case *hclsyntax.LiteralValueExpr:
		return e.Val, nil
	case *hclsyntax.ScopeTraversalExpr:
		return evalScopeTraversal(e.Traversal, hclCtx, ctx)
	case *hclsyntax.RelativeTraversalExpr:
		source, err := evalValue(e.Source, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		return applyTraversal(source, e.Traversal)
	case *hclsyntax.IndexExpr:
		return evalIndexExpr(e, hclCtx, ctx)
	case *hclsyntax.FunctionCallExpr:
		return evalFunctionCall(e, hclCtx, ctx)
	case *hclsyntax.UnaryOpExpr:
		return evalUnaryValue(e, hclCtx, ctx)
	case *hclsyntax.BinaryOpExpr:
		return evalBinaryValue(e, hclCtx, ctx)
	case *hclsyntax.ConditionalExpr:
		return evalConditionalValue(e, hclCtx, ctx)
	case *hclsyntax.TupleConsExpr:
		return evalTupleValue(e, hclCtx, ctx)
	case *hclsyntax.ObjectConsExpr:
		return evalObjectValue(e, hclCtx, ctx)
	case *hclsyntax.TemplateWrapExpr:
		return evalValue(e.Wrapped, hclCtx, ctx)
	case *hclsyntax.TemplateExpr:
		return evalTemplateExpr(e, hclCtx, ctx)
	case *hclsyntax.ForExpr:
		return evalForExpr(e, hclCtx, ctx)
	case *hclsyntax.ObjectConsKeyExpr:
		return evalObjectKeyExpr(e, hclCtx, ctx)
	default:
		val, diags := expr.Value(hclCtx)
		if diags.HasErrors() {
			return cty.NilVal, errors.New(diags.Error())
		}
		return val, nil
	}
}

func evalTraversal(traversal hcl.Traversal, hclCtx *hcl.EvalContext) (cty.Value, error) {
	if len(traversal) == 0 {
		return cty.NilVal, errors.New("replay: empty traversal")
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return cty.NilVal, errors.New("replay: traversal must start with a root")
	}
	val, ok := lookupVariable(hclCtx, root.Name)
	if !ok {
		return cty.NilVal, fmt.Errorf("replay: unknown variable %q", root.Name)
	}
	return applyTraversal(val, traversal[1:])
}

func evalScopeTraversal(traversal hcl.Traversal, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if !gateNamespaceShadowed(hclCtx) && len(traversal) >= 3 {
		root, rootOK := traversal[0].(hcl.TraverseRoot)
		gateAttr, gateOK := traversal[1].(hcl.TraverseAttr)
		index, indexOK := traversal[2].(hcl.TraverseIndex)
		if rootOK && gateOK && indexOK && root.Name == "gate" {
			instance, err := evalGateInstanceIndex(gateAttr.Name, index.Key, ctx)
			if err != nil {
				return cty.NilVal, err
			}
			return applyTraversal(instance, traversal[3:])
		}
	}
	return evalTraversal(traversal, hclCtx)
}

func gateNamespaceShadowed(hclCtx *hcl.EvalContext) bool {
	for current := hclCtx; current != nil; current = current.Parent() {
		if current.Variables == nil {
			continue
		}
		if _, ok := current.Variables["gate"]; ok {
			return current.Parent() != nil
		}
	}
	return false
}

func lookupVariable(hclCtx *hcl.EvalContext, name string) (cty.Value, bool) {
	for current := hclCtx; current != nil; current = current.Parent() {
		if current.Variables == nil {
			continue
		}
		if val, ok := current.Variables[name]; ok {
			return val, true
		}
	}
	return cty.NilVal, false
}

func lookupFunction(hclCtx *hcl.EvalContext, name string) (function.Function, bool) {
	for current := hclCtx; current != nil; current = current.Parent() {
		if current.Functions == nil {
			continue
		}
		if fn, ok := current.Functions[name]; ok {
			return fn, true
		}
	}
	return function.Function{}, false
}

func applyTraversal(val cty.Value, traversal hcl.Traversal) (cty.Value, error) {
	current := val
	for _, traverser := range traversal {
		next, err := applyTraverser(current, traverser)
		if err != nil {
			return cty.NilVal, err
		}
		current = next
	}
	return current, nil
}

func applyTraverser(val cty.Value, traverser hcl.Traverser) (cty.Value, error) {
	if !val.IsKnown() {
		return cty.DynamicVal, nil
	}
	if val.IsNull() {
		return cty.NilVal, errors.New("replay: cannot traverse null value")
	}
	switch t := traverser.(type) {
	case hcl.TraverseAttr:
		return attrValue(val, t.Name)
	case hcl.TraverseIndex:
		return indexValue(val, t.Key)
	default:
		return cty.NilVal, fmt.Errorf("replay: unsupported traversal step %T", traverser)
	}
}

func attrValue(val cty.Value, name string) (cty.Value, error) {
	if val.Type().IsObjectType() {
		if !val.Type().HasAttribute(name) {
			return cty.NilVal, fmt.Errorf("replay: unsupported attribute %q", name)
		}
		return val.GetAttr(name), nil
	}
	if val.Type().IsMapType() {
		return mapIndexValue(val, name)
	}
	return cty.NilVal, fmt.Errorf("replay: cannot access attribute %q on %s", name, val.Type().FriendlyName())
}

func mapIndexValue(val cty.Value, name string) (cty.Value, error) {
	has := val.HasIndex(cty.StringVal(name))
	if !has.IsKnown() {
		return cty.DynamicVal, nil
	}
	if !has.True() {
		return cty.NilVal, fmt.Errorf("replay: unsupported attribute %q", name)
	}
	return val.Index(cty.StringVal(name)), nil
}

func evalIndexExpr(e *hclsyntax.IndexExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if !gateNamespaceShadowed(hclCtx) {
		if gateName, ok := gateTraversalName(e.Collection); ok {
			keyVal, err := evalValue(e.Key, hclCtx, ctx)
			if err != nil {
				return cty.NilVal, err
			}
			return evalGateInstanceIndex(gateName, keyVal, ctx)
		}
	}
	collection, err := evalValue(e.Collection, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	key, err := evalValue(e.Key, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	return indexValue(collection, key)
}

func indexValue(collection, key cty.Value) (cty.Value, error) {
	if !collection.IsKnown() || !key.IsKnown() {
		return cty.DynamicVal, nil
	}
	if collection.IsNull() || key.IsNull() {
		return cty.NilVal, errors.New("replay: cannot index null value")
	}
	ty := collection.Type()
	if ty.IsObjectType() || ty.IsMapType() {
		name, err := keyString(key)
		if err != nil {
			return cty.NilVal, err
		}
		if ty.IsObjectType() {
			if !ty.HasAttribute(name) {
				return cty.NilVal, fmt.Errorf("replay: unsupported attribute %q", name)
			}
			return collection.GetAttr(name), nil
		}
		return mapIndexValue(collection, name)
	}
	if ty.IsListType() || ty.IsTupleType() {
		index, err := numberToInt(key)
		if err != nil {
			return cty.NilVal, err
		}
		if index < 0 || index >= int64(collection.LengthInt()) {
			return cty.NilVal, fmt.Errorf("replay: index %d out of range", index)
		}
		return collection.Index(cty.NumberIntVal(index)), nil
	}
	return cty.NilVal, fmt.Errorf("replay: cannot index value of type %s", ty.FriendlyName())
}

func gateTraversalName(expr hclsyntax.Expression) (string, bool) {
	scope, ok := stripParens(expr).(*hclsyntax.ScopeTraversalExpr)
	if !ok || len(scope.Traversal) != 2 {
		return "", false
	}
	root, ok := scope.Traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != "gate" {
		return "", false
	}
	attr, ok := scope.Traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", false
	}
	return attr.Name, true
}

func evalGateInstanceIndex(gateName string, keyVal cty.Value, ctx EvalContext) (cty.Value, error) {
	if !keyVal.IsKnown() {
		return cty.DynamicVal, nil
	}
	if keyVal.IsNull() {
		return cty.NilVal, errors.New("replay: cannot index null value")
	}
	key, err := keyString(keyVal)
	if err != nil {
		return cty.NilVal, err
	}
	gateAddr := "gate." + gateName
	snapshot, exists := gateInstanceSnapshot(gateAddr, key, ctx)
	if !exists {
		return cty.NilVal, fmt.Errorf("replay: unsupported attribute %q", key)
	}
	return gateSnapshotCty(findCompiledGate(ctx.gateDefs, gateAddr), snapshot)
}

func keyString(key cty.Value) (string, error) {
	if key.Type() == cty.String {
		return key.AsString(), nil
	}
	if key.Type() == cty.Number {
		return numberToKey(key)
	}
	return "", fmt.Errorf("replay: index key must be string or number, got %s", key.Type().FriendlyName())
}

func evalFunctionCall(call *hclsyntax.FunctionCallExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if call.Name == "can" {
		if len(call.Args) != 1 || call.ExpandFinal {
			return cty.NilVal, errors.New("replay: can expects exactly one argument")
		}
		return evalCan(call.Args[0], hclCtx, ctx), nil
	}
	if isEdgeFunction(call.Name) {
		tri, err := evalEdgeCall(call, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		return triToCtyValue(tri), nil
	}
	fn, ok := lookupFunction(hclCtx, call.Name)
	if !ok {
		fn, ok = builtinFunctions[call.Name]
	}
	if !ok {
		return cty.NilVal, fmt.Errorf("replay: unknown function %q", call.Name)
	}
	args, err := evalCallArgs(call, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	return fn.Call(args)
}

func evalCan(arg hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) cty.Value {
	val, err := evalValue(arg, hclCtx, ctx)
	if err != nil {
		return cty.False
	}
	if !val.IsWhollyKnown() {
		return cty.UnknownVal(cty.Bool)
	}
	return cty.True
}

func evalCallArgs(call *hclsyntax.FunctionCallExpr, hclCtx *hcl.EvalContext, ctx EvalContext) ([]cty.Value, error) {
	args := make([]cty.Value, 0, len(call.Args))
	for i, argExpr := range call.Args {
		val, err := evalValue(argExpr, hclCtx, ctx)
		if err != nil {
			return nil, err
		}
		if call.ExpandFinal && i == len(call.Args)-1 {
			expanded, expandErr := expandFinalValue(val)
			if expandErr != nil {
				return nil, expandErr
			}
			args = append(args, expanded...)
			continue
		}
		args = append(args, val)
	}
	return args, nil
}

func expandFinalValue(val cty.Value) ([]cty.Value, error) {
	if !val.IsKnown() || val.IsNull() {
		return nil, errors.New("replay: expanded argument must be a known collection")
	}
	ty := val.Type()
	if !ty.IsListType() && !ty.IsTupleType() && !ty.IsSetType() {
		return nil, errors.New("replay: expanded argument must be a list, tuple, or set")
	}
	out := make([]cty.Value, 0, val.LengthInt())
	it := val.ElementIterator()
	for it.Next() {
		_, elem := it.Element()
		out = append(out, elem)
	}
	return out, nil
}

func evalUnaryValue(e *hclsyntax.UnaryOpExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if e.Op == hclsyntax.OpLogicalNot {
		tri, err := EvalTriBool(e, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		return triToCtyValue(tri), nil
	}
	val, err := evalValue(e.Val, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	if e.Op == nil {
		return evalFallback(e, hclCtx)
	}
	return e.Op.Impl.Call([]cty.Value{val})
}

func evalBinaryValue(e *hclsyntax.BinaryOpExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if isTriBoolOp(e.Op) {
		tri, err := evalBinaryTri(e, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		return triToCtyValue(tri), nil
	}
	left, err := evalValue(e.LHS, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	right, err := evalValue(e.RHS, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	if e.Op == nil {
		return evalFallback(e, hclCtx)
	}
	return e.Op.Impl.Call([]cty.Value{left, right})
}

func isTriBoolOp(op *hclsyntax.Operation) bool {
	return op == hclsyntax.OpLogicalAnd || op == hclsyntax.OpLogicalOr || op == hclsyntax.OpEqual ||
		op == hclsyntax.OpNotEqual || op == hclsyntax.OpGreaterThan || op == hclsyntax.OpGreaterThanOrEqual ||
		op == hclsyntax.OpLessThan || op == hclsyntax.OpLessThanOrEqual
}

func evalConditionalValue(e *hclsyntax.ConditionalExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	cond, err := EvalTriBool(e.Condition, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	switch cond {
	case gatedomain.TriTrue:
		return evalValue(e.TrueResult, hclCtx, ctx)
	case gatedomain.TriFalse:
		return evalValue(e.FalseResult, hclCtx, ctx)
	default:
		trueVal, trueErr := evalValue(e.TrueResult, hclCtx, ctx)
		falseVal, falseErr := evalValue(e.FalseResult, hclCtx, ctx)
		if trueErr == nil && falseErr == nil && trueVal.Type().Equals(falseVal.Type()) {
			return cty.UnknownVal(trueVal.Type()), nil
		}
		return cty.DynamicVal, nil
	}
}

func evalTupleValue(e *hclsyntax.TupleConsExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if len(e.Exprs) == 0 {
		return cty.EmptyTupleVal, nil
	}
	vals := make([]cty.Value, len(e.Exprs))
	for i, item := range e.Exprs {
		val, err := evalValue(item, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		vals[i] = val
	}
	return cty.TupleVal(vals), nil
}

func evalObjectValue(e *hclsyntax.ObjectConsExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if len(e.Items) == 0 {
		return cty.EmptyObjectVal, nil
	}
	vals := make(map[string]cty.Value, len(e.Items))
	for _, item := range e.Items {
		keyVal, err := evalValue(item.KeyExpr, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		if !keyVal.IsKnown() || keyVal.IsNull() {
			return cty.NilVal, errors.New("replay: object key must be known and non-null")
		}
		key, err := objectKeyString(keyVal)
		if err != nil {
			return cty.NilVal, err
		}
		if _, exists := vals[key]; exists {
			return cty.NilVal, fmt.Errorf("replay: duplicate object key %q", key)
		}
		val, err := evalValue(item.ValueExpr, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		vals[key] = val
	}
	return cty.ObjectVal(vals), nil
}

func evalObjectKeyExpr(e *hclsyntax.ObjectConsKeyExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	if !e.ForceNonLiteral {
		if trav, ok := e.Wrapped.(*hclsyntax.ScopeTraversalExpr); ok && len(trav.Traversal) > 1 {
			return cty.NilVal, errors.New("replay: ambiguous attribute key")
		}
		if name := hcl.ExprAsKeyword(e.Wrapped); name != "" {
			return cty.StringVal(name), nil
		}
	}
	return evalValue(e.Wrapped, hclCtx, ctx)
}

func evalTemplateExpr(e *hclsyntax.TemplateExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	var buf strings.Builder
	known := true
	for _, part := range e.Parts {
		val, err := evalValue(part, hclCtx, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		if val.IsNull() {
			return cty.NilVal, errors.New("replay: cannot include null value in string template")
		}
		if !val.IsKnown() {
			known = false
			continue
		}
		strVal, convErr := convert.Convert(val, cty.String)
		if convErr != nil {
			return cty.NilVal, fmt.Errorf("replay: template interpolation: %w", convErr)
		}
		buf.WriteString(strVal.AsString())
	}
	if !known {
		return cty.UnknownVal(cty.String), nil
	}
	return cty.StringVal(buf.String()), nil
}

func evalForExpr(e *hclsyntax.ForExpr, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	coll, err := evalValue(e.CollExpr, hclCtx, ctx)
	if err != nil {
		return cty.NilVal, err
	}
	if coll.IsNull() {
		return cty.NilVal, errors.New("replay: cannot iterate over null value")
	}
	if !coll.IsKnown() {
		return cty.DynamicVal, nil
	}
	if !coll.CanIterateElements() {
		return cty.NilVal, fmt.Errorf("replay: cannot iterate over %s", coll.Type().FriendlyName())
	}
	if e.KeyExpr != nil {
		return evalForObject(e, coll, hclCtx, ctx)
	}
	return evalForTuple(e, coll, hclCtx, ctx)
}

func evalForTuple(e *hclsyntax.ForExpr, coll cty.Value, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	vals := make([]cty.Value, 0, coll.LengthInt())
	it := coll.ElementIterator()
	for it.Next() {
		key, elem := it.Element()
		child := forChildContext(hclCtx, e, key, elem)
		keep, known, err := forCondition(e, child, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		if !known {
			return cty.DynamicVal, nil
		}
		if !keep {
			continue
		}
		val, err := evalValue(e.ValExpr, child, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		vals = append(vals, val)
	}
	if len(vals) == 0 {
		return cty.EmptyTupleVal, nil
	}
	return cty.TupleVal(vals), nil
}

func evalForObject(e *hclsyntax.ForExpr, coll cty.Value, hclCtx *hcl.EvalContext, ctx EvalContext) (cty.Value, error) {
	vals := make(map[string]cty.Value)
	groups := make(map[string][]cty.Value)
	it := coll.ElementIterator()
	for it.Next() {
		key, elem := it.Element()
		child := forChildContext(hclCtx, e, key, elem)
		keep, known, err := forCondition(e, child, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		if !known {
			return cty.DynamicVal, nil
		}
		if !keep {
			continue
		}
		keyVal, err := evalValue(e.KeyExpr, child, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		if keyVal.IsNull() {
			return cty.NilVal, errors.New("replay: for expression key must not be null")
		}
		if !keyVal.IsKnown() {
			return cty.DynamicVal, nil
		}
		keyStr, err := objectKeyString(keyVal)
		if err != nil {
			return cty.NilVal, err
		}
		val, err := evalValue(e.ValExpr, child, ctx)
		if err != nil {
			return cty.NilVal, err
		}
		if e.Group {
			groups[keyStr] = append(groups[keyStr], val)
			continue
		}
		if _, exists := vals[keyStr]; exists {
			return cty.NilVal, fmt.Errorf("replay: duplicate object key %q", keyStr)
		}
		vals[keyStr] = val
	}
	if e.Group {
		for key, group := range groups {
			vals[key] = cty.TupleVal(group)
		}
	}
	return objectOrEmpty(vals), nil
}

func objectKeyString(keyVal cty.Value) (string, error) {
	key, err := convert.Convert(keyVal, cty.String)
	if err != nil {
		return "", fmt.Errorf("replay: invalid object key: %w", err)
	}
	if !key.IsKnown() || key.IsNull() {
		return "", errors.New("replay: object key must be known and non-null")
	}
	return key.AsString(), nil
}

func forChildContext(hclCtx *hcl.EvalContext, e *hclsyntax.ForExpr, key, val cty.Value) *hcl.EvalContext {
	child := hclCtx.NewChild()
	child.Variables = make(map[string]cty.Value, 2)
	if e.KeyVar != "" {
		child.Variables[e.KeyVar] = key
	}
	child.Variables[e.ValVar] = val
	return child
}

func forCondition(e *hclsyntax.ForExpr, child *hcl.EvalContext, ctx EvalContext) (keep, known bool, err error) {
	if e.CondExpr == nil {
		return true, true, nil
	}
	tri, err := EvalTriBool(e.CondExpr, child, ctx)
	if err != nil {
		return false, false, err
	}
	switch tri {
	case gatedomain.TriTrue:
		return true, true, nil
	case gatedomain.TriFalse:
		return false, true, nil
	default:
		return false, false, nil
	}
}

func evalFallback(expr hclsyntax.Expression, hclCtx *hcl.EvalContext) (cty.Value, error) {
	val, diags := expr.Value(hclCtx)
	if diags.HasErrors() {
		return cty.NilVal, errors.New(diags.Error())
	}
	return val, nil
}

func triFromBool(value bool) gatedomain.TriBool {
	if value {
		return gatedomain.TriTrue
	}
	return gatedomain.TriFalse
}

func triFromCtyBool(val cty.Value) gatedomain.TriBool {
	if !val.IsKnown() || val.IsNull() {
		return gatedomain.TriUnknown
	}
	return triFromBool(val.True())
}

func triToCty(tri gatedomain.TriBool) cty.Value {
	switch tri {
	case gatedomain.TriTrue:
		return cty.True
	case gatedomain.TriFalse:
		return cty.False
	default:
		return cty.NullVal(cty.Bool)
	}
}

func triToCtyValue(tri gatedomain.TriBool) cty.Value {
	switch tri {
	case gatedomain.TriTrue:
		return cty.True
	case gatedomain.TriFalse:
		return cty.False
	default:
		return cty.UnknownVal(cty.Bool)
	}
}

func ctyBoolToTri(val cty.Value) gatedomain.TriBool {
	if !val.IsKnown() || val.IsNull() {
		return gatedomain.TriUnknown
	}
	return triFromBool(val.True())
}

func pureFunctions() map[string]function.Function {
	overrides := lang.OverrideFunctions()
	funcs := make(map[string]function.Function, len(overrides)+8)
	for name, fn := range overrides {
		funcs[name] = fn
	}
	funcs["prob_above"] = nullSafeUnpack(overrides["prob_above"], 2, cty.Bool, cty.NullVal(cty.Bool))
	funcs["score_above"] = nullSafeUnpack(overrides["score_above"], 2, cty.Bool, cty.NullVal(cty.Bool))
	funcs["band_noul"] = nullSafeUnpack(overrides["band_noul"], 3, cty.String, cty.NullVal(cty.String))
	funcs["match_answer"] = nullSafeUnpack(overrides["match_answer"], 3, cty.DynamicPseudoType, cty.NullVal(cty.DynamicPseudoType))
	funcs["contains"] = containsFunction()
	funcs["max_time"] = timeExtremaFunction("max_time", true)
	funcs["min_time"] = timeExtremaFunction("min_time", false)
	funcs["max"] = numberExtremaFunction("max", true)
	funcs["min"] = numberExtremaFunction("min", false)
	funcs["set_union"] = setUnionFunction()
	funcs["regex"] = stdlib.RegexFunc
	funcs["jsonencode"] = stdlib.JSONEncodeFunc
	return funcs
}

var builtinFunctions = pureFunctions()

func nullSafeUnpack(inner function.Function, arity int, retType cty.Type, nullVal cty.Value) function.Function {
	const maxNullSafeParams = 4
	params := make([]function.Parameter, min(arity, maxNullSafeParams))
	for i := range params {
		params[i] = function.Parameter{
			Name:             fmt.Sprintf("arg%d", i),
			Type:             cty.DynamicPseudoType,
			AllowDynamicType: true,
			AllowNull:        true,
			AllowUnknown:     true,
		}
	}
	return function.New(&function.Spec{
		Params: params,
		Type:   function.StaticReturnType(retType),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			for _, arg := range args {
				if !arg.IsKnown() {
					return cty.UnknownVal(retType), nil
				}
				if arg.IsNull() {
					return nullVal, nil
				}
			}
			return inner.Call(args)
		},
	})
}

func containsFunction() function.Function {
	return function.New(&function.Spec{
		Params: []function.Parameter{
			{Name: "list", Type: cty.DynamicPseudoType, AllowDynamicType: true, AllowNull: true, AllowUnknown: true},
			{Name: "elem", Type: cty.DynamicPseudoType, AllowDynamicType: true, AllowNull: true, AllowUnknown: true},
		},
		Type: function.StaticReturnType(cty.Bool),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			list, elem := args[0], args[1]
			if !list.IsWhollyKnown() || !elem.IsWhollyKnown() {
				return cty.UnknownVal(cty.Bool), nil
			}
			if list.IsNull() {
				return cty.NullVal(cty.Bool), nil
			}
			ty := list.Type()
			if !ty.IsListType() && !ty.IsTupleType() && !ty.IsSetType() {
				return cty.NilVal, errors.New("contains: first argument must be a list, tuple, or set")
			}
			it := list.ElementIterator()
			for it.Next() {
				_, item := it.Element()
				if item.IsNull() && elem.IsNull() {
					return cty.True, nil
				}
				if item.Type().Equals(elem.Type()) && item.Equals(elem).True() {
					return cty.True, nil
				}
			}
			return cty.False, nil
		},
	})
}

func timeExtremaFunction(name string, wantMax bool) function.Function {
	return function.New(&function.Spec{
		VarParam: &function.Parameter{Name: "times", Type: cty.DynamicPseudoType, AllowDynamicType: true, AllowNull: true, AllowUnknown: true},
		Type:     function.StaticReturnType(cty.String),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			if len(args) == 0 {
				return cty.NilVal, fmt.Errorf("%s requires at least one argument", name)
			}
			var best time.Time
			found := false
			for _, arg := range args {
				if !arg.IsKnown() {
					return cty.UnknownVal(cty.String), nil
				}
				if arg.IsNull() {
					continue
				}
				if arg.Type() != cty.String {
					return cty.NilVal, fmt.Errorf("%s: argument must be an RFC3339 string", name)
				}
				parsed, err := parseRFC3339(arg.AsString())
				if err != nil {
					return cty.NilVal, fmt.Errorf("%s: %w", name, err)
				}
				if !found || (wantMax && parsed.After(best)) || (!wantMax && parsed.Before(best)) {
					best = parsed
					found = true
				}
			}
			if !found {
				return cty.NullVal(cty.String), nil
			}
			return cty.StringVal(best.UTC().Format(time.RFC3339Nano)), nil
		},
	})
}

func numberExtremaFunction(name string, wantMax bool) function.Function {
	return function.New(&function.Spec{
		VarParam: &function.Parameter{Name: "numbers", Type: cty.DynamicPseudoType, AllowDynamicType: true, AllowNull: true, AllowUnknown: true},
		Type:     function.StaticReturnType(cty.Number),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			if len(args) == 0 {
				return cty.NilVal, fmt.Errorf("%s requires at least one argument", name)
			}
			var best cty.Value
			found := false
			for _, arg := range args {
				if !arg.IsKnown() {
					return cty.UnknownVal(cty.Number), nil
				}
				if arg.IsNull() {
					continue
				}
				if arg.Type() != cty.Number {
					return cty.NilVal, fmt.Errorf("%s: argument must be a number", name)
				}
				if !found || (wantMax && arg.GreaterThan(best).True()) || (!wantMax && arg.LessThan(best).True()) {
					best = arg
					found = true
				}
			}
			if !found {
				return cty.NullVal(cty.Number), nil
			}
			return best, nil
		},
	})
}

func setUnionFunction() function.Function {
	return function.New(&function.Spec{
		VarParam: &function.Parameter{Name: "items", Type: cty.DynamicPseudoType, AllowDynamicType: true, AllowNull: true, AllowUnknown: true},
		Type:     function.StaticReturnType(cty.List(cty.String)),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			if len(args) == 0 {
				return cty.NilVal, errors.New("set_union requires at least one argument")
			}
			seen := make(map[string]struct{})
			for _, arg := range args {
				if !arg.IsKnown() {
					return cty.UnknownVal(cty.List(cty.String)), nil
				}
				if arg.IsNull() {
					continue
				}
				if err := collectSetItems(arg, seen); err != nil {
					return cty.NilVal, err
				}
			}
			if len(seen) == 0 {
				return cty.ListValEmpty(cty.String), nil
			}
			names := sortedMapKeys(seen)
			vals := make([]cty.Value, len(names))
			for i, name := range names {
				vals[i] = cty.StringVal(name)
			}
			return cty.ListVal(vals), nil
		},
	})
}

func collectSetItems(arg cty.Value, seen map[string]struct{}) error {
	if arg.Type() == cty.String {
		seen[arg.AsString()] = struct{}{}
		return nil
	}
	ty := arg.Type()
	if !ty.IsListType() && !ty.IsTupleType() && !ty.IsSetType() {
		return fmt.Errorf("set_union: unsupported argument type %s", ty.FriendlyName())
	}
	it := arg.ElementIterator()
	for it.Next() {
		_, item := it.Element()
		if !item.IsKnown() {
			return errors.New("set_union: set item must be known")
		}
		if item.IsNull() {
			return errors.New("set_union: set item must not be null")
		}
		if item.Type() != cty.String {
			return errors.New("set_union: set items must be strings")
		}
		seen[item.AsString()] = struct{}{}
	}
	return nil
}

func (e *ExprEvaluator) buildHCLContext(ctx EvalContext) (*hcl.EvalContext, error) {
	hclCtx, err := e.buildBaseHCLContext(ctx)
	if err != nil {
		return nil, err
	}
	e.bindLocals(hclCtx, ctx)
	return hclCtx, nil
}

func (e *ExprEvaluator) buildBaseHCLContext(ctx EvalContext) (*hcl.EvalContext, error) {
	hclCtx := &hcl.EvalContext{
		Variables: make(map[string]cty.Value),
		Functions: e.functions,
	}
	eventVal, err := eventToCty(ctx.SelfEvent)
	if err != nil {
		return nil, fmt.Errorf("replay: self.event: %w", err)
	}
	resultVal, err := objectToCty(ctx.SelfResult)
	if err != nil {
		return nil, fmt.Errorf("replay: self.result: %w", err)
	}
	keyVal, err := e.selfKeyValue(ctx)
	if err != nil {
		return nil, err
	}
	hclCtx.Variables["self"] = cty.ObjectVal(map[string]cty.Value{
		"key": keyVal, "event": eventVal, "result": resultVal,
	})
	if err := bindOnSlots(hclCtx, ctx.OnSlot); err != nil {
		return nil, err
	}
	gates, err := e.buildGateVariables(ctx)
	if err != nil {
		return nil, err
	}
	hclCtx.Variables["gate"] = objectOrEmpty(gates)
	hclCtx.Variables["local"] = cty.EmptyObjectVal
	judgeVars, err := buildJudgeVariables(ctx.JudgeAnswers)
	if err != nil {
		return nil, err
	}
	hclCtx.Variables["judge"] = judgeVars
	taskVars, err := buildTaskVariables(ctx.TaskResults)
	if err != nil {
		return nil, err
	}
	hclCtx.Variables["task"] = taskVars
	return hclCtx, nil
}

func buildJudgeVariables(answers map[string]any) (cty.Value, error) {
	if len(answers) == 0 {
		return cty.EmptyObjectVal, nil
	}
	nested := make(map[string]map[string]cty.Value)
	for _, addr := range sortedMapKeys(answers) {
		judgeType, name, ok := splitJudgeAddress(addr)
		if !ok {
			continue
		}
		leaf := map[string]any{}
		switch typed := answers[addr].(type) {
		case map[string]any:
			for key, item := range typed {
				if key != "answer" {
					leaf[key] = item
				}
			}
		case map[string]float64:
			for key, item := range typed {
				leaf[key] = item
			}
		}
		leaf["answer"] = answers[addr]
		val, err := toCtyValue(leaf)
		if err != nil {
			return cty.NilVal, fmt.Errorf("replay: judge %q: %w", addr, err)
		}
		if nested[judgeType] == nil {
			nested[judgeType] = make(map[string]cty.Value)
		}
		nested[judgeType][name] = val
	}
	top := make(map[string]cty.Value, len(nested))
	for _, judgeType := range sortedMapKeys(nested) {
		top[judgeType] = cty.ObjectVal(nested[judgeType])
	}
	return objectOrEmpty(top), nil
}

func splitJudgeAddress(addr string) (string, string, bool) {
	trimmed := strings.TrimPrefix(addr, "judge.")
	idx := strings.IndexByte(trimmed, '.')
	if idx <= 0 || idx == len(trimmed)-1 {
		return "", "", false
	}
	return trimmed[:idx], trimmed[idx+1:], true
}

func buildTaskVariables(results map[string]map[string]any) (cty.Value, error) {
	if len(results) == 0 {
		return cty.EmptyObjectVal, nil
	}
	nested := make(map[string]map[string]cty.Value)
	for _, addr := range sortedMapKeys(results) {
		taskType, name, ok := splitTaskAddress(addr)
		if !ok {
			continue
		}
		leaf := make(map[string]any, len(results[addr]))
		for key, item := range results[addr] {
			leaf[key] = item
		}
		val, err := toCtyValue(leaf)
		if err != nil {
			return cty.NilVal, fmt.Errorf("replay: task %q: %w", addr, err)
		}
		if nested[taskType] == nil {
			nested[taskType] = make(map[string]cty.Value)
		}
		nested[taskType][name] = val
	}
	top := make(map[string]cty.Value, len(nested))
	for _, taskType := range sortedMapKeys(nested) {
		top[taskType] = cty.ObjectVal(nested[taskType])
	}
	return objectOrEmpty(top), nil
}

func splitTaskAddress(addr string) (string, string, bool) {
	trimmed := strings.TrimPrefix(addr, "task.")
	idx := strings.IndexByte(trimmed, '.')
	if idx <= 0 || idx == len(trimmed)-1 {
		return "", "", false
	}
	return trimmed[:idx], trimmed[idx+1:], true
}

func (e *ExprEvaluator) selfKeyValue(ctx EvalContext) (cty.Value, error) {
	gate := e.findGate(ctx.BoundGate)
	numeric := gate != nil && gate.node.KeyBy == lang.KeyTypeNumber
	if !numeric && strings.TrimSpace(ctx.BoundGate) != "" {
		neuron := e.findNeuron(ctx.BoundGate)
		numeric = neuron != nil && neuron.node.KeyBy == lang.KeyTypeNumber
	}
	if ctx.SelfKey == "" {
		if numeric {
			return cty.NullVal(cty.Number), nil
		}
		return cty.NullVal(cty.String), nil
	}
	if !numeric {
		return cty.StringVal(ctx.SelfKey), nil
	}
	parsed, err := cty.ParseNumberVal(ctx.SelfKey)
	if err != nil {
		return cty.NilVal, fmt.Errorf("replay: numeric key %q: %w", ctx.SelfKey, err)
	}
	return parsed, nil
}

func (e *ExprEvaluator) withGateDefs(ctx EvalContext) EvalContext {
	ctx.gateDefs = e.gates
	return ctx
}

func bindOnSlots(hclCtx *hcl.EvalContext, onSlot map[string]map[string]any) error {
	vals := make(map[string]cty.Value, len(onSlot))
	for _, name := range sortedMapKeys(onSlot) {
		val, err := eventToCty(onSlot[name])
		if err != nil {
			return fmt.Errorf("replay: on.%s: %w", name, err)
		}
		vals[name] = val
	}
	hclCtx.Variables["on"] = objectOrEmpty(vals)
	return nil
}

func (e *ExprEvaluator) bindLocals(hclCtx *hcl.EvalContext, ctx EvalContext) {
	if len(e.localOrder) == 0 {
		hclCtx.Variables["local"] = cty.EmptyObjectVal
		return
	}
	vals := make(map[string]cty.Value, len(e.localOrder))
	for _, local := range e.localOrder {
		if local.expr == nil {
			continue
		}
		val, err := evalValue(local.expr, hclCtx, ctx)
		if err != nil {
			continue
		}
		vals[local.name] = val
		hclCtx.Variables["local"] = cty.ObjectVal(vals)
	}
	hclCtx.Variables["local"] = objectOrEmpty(vals)
}

func (e *ExprEvaluator) buildGateVariables(ctx EvalContext) (map[string]cty.Value, error) {
	names := make(map[string]struct{})
	for addr, gate := range e.gates {
		name := strings.TrimPrefix(addr, "gate.")
		if name == "" {
			name = gate.node.Name
		}
		names[name] = struct{}{}
	}
	for addr := range ctx.Gates {
		names[strings.TrimPrefix(addr, "gate.")] = struct{}{}
	}
	bound := strings.TrimPrefix(ctx.BoundGate, "gate.")
	out := make(map[string]cty.Value, len(names))
	for _, name := range sortedMapKeys(names) {
		snapshots := ctx.Gates["gate."+name]
		if snapshots == nil {
			snapshots = ctx.Gates[name]
		}
		gate := e.findGate("gate." + name)
		if bound != "" && bound == name && ctx.SelfKey != "" {
			snapshot, ok := snapshots[ctx.SelfKey]
			if !ok {
				snapshot = GateSnapshot{}
			}
			val, err := gateSnapshotCty(gate, snapshot)
			if err != nil {
				return nil, fmt.Errorf("replay: gate %q[%q]: %w", name, ctx.SelfKey, err)
			}
			out[name] = val
			continue
		}
		instances := make(map[string]cty.Value, len(snapshots))
		for _, key := range sortedMapKeys(snapshots) {
			val, err := gateSnapshotCty(gate, snapshots[key])
			if err != nil {
				return nil, fmt.Errorf("replay: gate %q[%q]: %w", name, key, err)
			}
			instances[key] = val
		}
		out[name] = objectOrEmpty(instances)
	}
	return out, nil
}

func gateSnapshotCty(gate *compiledGate, snapshot GateSnapshot) (cty.Value, error) {
	fields := make(map[string]cty.Value, len(snapshot.Slots)+len(snapshot.Pins))
	if gate != nil {
		for name, merge := range gate.merge {
			fields[name] = nullSlotCty(merge.op)
		}
		for _, pin := range gate.derived {
			fields[pin.name] = cty.NullVal(cty.Bool)
		}
	}
	for _, name := range sortedMapKeys(snapshot.Slots) {
		val, err := slotToCty(snapshot.Slots[name])
		if err != nil {
			return cty.NilVal, fmt.Errorf("slot %q: %w", name, err)
		}
		fields[name] = val
	}
	for _, name := range sortedMapKeys(snapshot.Pins) {
		fields[name] = pinToCty(snapshot.Pins[name], snapshot.Conflict)
	}
	return objectOrEmpty(fields), nil
}

func pinToCty(tri gatedomain.TriBool, conflict bool) cty.Value {
	if conflict {
		return cty.NullVal(cty.Bool)
	}
	return triToCty(tri)
}

func slotToCty(st gatedomain.SlotState) (cty.Value, error) {
	if st.Conflict {
		return cty.NullVal(cty.DynamicPseudoType), nil
	}
	switch st.Op {
	case gatedomain.OpMaxTime, gatedomain.OpMinTime:
		if st.TimeVal == nil {
			return cty.NullVal(cty.String), nil
		}
		return cty.StringVal(st.TimeVal.UTC().Format(time.RFC3339Nano)), nil
	case gatedomain.OpMaxNumber, gatedomain.OpMinNumber:
		if st.NumVal == nil {
			return cty.NullVal(cty.Number), nil
		}
		if math.IsNaN(*st.NumVal) || math.IsInf(*st.NumVal, 0) {
			return cty.NilVal, errors.New("numeric slot must be finite")
		}
		return cty.NumberFloatVal(*st.NumVal), nil
	case gatedomain.OpSetUnion:
		items := slices.Clone(st.SetVal)
		slices.Sort(items)
		items = slices.Compact(items)
		if len(items) == 0 {
			return cty.ListValEmpty(cty.String), nil
		}
		vals := make([]cty.Value, len(items))
		for i, item := range items {
			vals[i] = cty.StringVal(item)
		}
		return cty.ListVal(vals), nil
	case gatedomain.OpLatestByRevision:
		if !st.HasRev || len(st.ValueJSON) == 0 {
			return cty.NullVal(cty.DynamicPseudoType), nil
		}
		return decodeJSONToCty(st.ValueJSON)
	default:
		return cty.NilVal, fmt.Errorf("unsupported lattice op %q", st.Op)
	}
}

func decodeJSONToCty(raw []byte) (cty.Value, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return cty.NilVal, err
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return cty.NilVal, errors.New("value_json must contain a single JSON value")
		}
		return cty.NilVal, err
	}
	return toCtyValue(value)
}

func nullSlotCty(op string) cty.Value {
	switch op {
	case "max_time", "min_time":
		return cty.NullVal(cty.String)
	case "max", "min":
		return cty.NullVal(cty.Number)
	case "set_union":
		return cty.NullVal(cty.List(cty.String))
	default:
		return cty.NullVal(cty.DynamicPseudoType)
	}
}

func eventToCty(event map[string]any) (cty.Value, error) {
	if event == nil {
		return cty.EmptyObjectVal, nil
	}
	return toCtyValue(stripIngestedAt(event))
}

func objectToCty(object map[string]any) (cty.Value, error) {
	if object == nil {
		return cty.EmptyObjectVal, nil
	}
	return toCtyValue(object)
}

func stripIngestedAt(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			if key == "ingested_at" {
				continue
			}
			out[key] = stripIngestedAt(item)
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(typed))
		for key, item := range typed {
			if key == "ingested_at" {
				continue
			}
			out[key] = item
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = stripIngestedAt(item)
		}
		return out
	case []map[string]any:
		out := make([]map[string]any, len(typed))
		for i, item := range typed {
			if stripped, ok := stripIngestedAt(item).(map[string]any); ok {
				out[i] = stripped
			}
		}
		return out
	default:
		return value
	}
}

func toCtyValue(value any) (cty.Value, error) {
	switch typed := value.(type) {
	case nil:
		return cty.NullVal(cty.DynamicPseudoType), nil
	case cty.Value:
		return typed, nil
	case bool:
		return cty.BoolVal(typed), nil
	case string:
		return cty.StringVal(typed), nil
	case json.Number:
		return cty.ParseNumberVal(string(typed))
	case int:
		return cty.NumberIntVal(int64(typed)), nil
	case int8:
		return cty.NumberIntVal(int64(typed)), nil
	case int16:
		return cty.NumberIntVal(int64(typed)), nil
	case int32:
		return cty.NumberIntVal(int64(typed)), nil
	case int64:
		return cty.NumberIntVal(typed), nil
	case uint:
		return uintToCty(uint64(typed)), nil
	case uint8:
		return cty.NumberIntVal(int64(typed)), nil
	case uint16:
		return cty.NumberIntVal(int64(typed)), nil
	case uint32:
		return cty.NumberIntVal(int64(typed)), nil
	case uint64:
		return uintToCty(typed), nil
	case float32:
		return floatToCty(float64(typed))
	case float64:
		return floatToCty(typed)
	default:
		if val, handled, err := toCtyCollection(value); handled {
			return val, err
		}
		return cty.NilVal, fmt.Errorf("replay: unsupported Go value type %T", value)
	}
}

func toCtyCollection(value any) (cty.Value, bool, error) {
	switch typed := value.(type) {
	case []any:
		return toCtyTuple(typed)
	case []string:
		return toCtyTuple(typed)
	case []map[string]any:
		return toCtyTuple(typed)
	case map[string]any:
		return toCtyObject(typed)
	case map[string]string:
		return toCtyObject(typed)
	case map[string]float64:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = item
		}
		return toCtyObject(out)
	default:
		return cty.NilVal, false, nil
	}
}

func toCtyTuple[T any](items []T) (cty.Value, bool, error) {
	if len(items) == 0 {
		return cty.EmptyTupleVal, true, nil
	}
	vals := make([]cty.Value, len(items))
	for i, item := range items {
		val, err := toCtyValue(item)
		if err != nil {
			return cty.NilVal, true, err
		}
		vals[i] = val
	}
	return cty.TupleVal(vals), true, nil
}

func toCtyObject[T any](items map[string]T) (cty.Value, bool, error) {
	if len(items) == 0 {
		return cty.EmptyObjectVal, true, nil
	}
	vals := make(map[string]cty.Value, len(items))
	for _, key := range sortedMapKeys(items) {
		val, err := toCtyValue(items[key])
		if err != nil {
			return cty.NilVal, true, err
		}
		vals[key] = val
	}
	return cty.ObjectVal(vals), true, nil
}

func uintToCty(value uint64) cty.Value {
	if value <= math.MaxInt64 {
		return cty.NumberIntVal(int64(value))
	}
	bf := new(big.Float).SetPrec(512).SetUint64(value)
	return cty.NumberVal(bf)
}

func floatToCty(value float64) (cty.Value, error) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return cty.NilVal, errors.New("replay: floating-point value must be finite")
	}
	return cty.NumberFloatVal(value), nil
}

func ctyToGo(val cty.Value) (any, error) {
	if !val.IsWhollyKnown() {
		return nil, errors.New("replay: cannot convert unknown value")
	}
	if val.IsNull() {
		return nil, nil
	}
	ty := val.Type()
	switch {
	case ty == cty.String:
		return val.AsString(), nil
	case ty == cty.Bool:
		return val.True(), nil
	case ty == cty.Number:
		return ctyNumberToGo(val)
	case ty.IsListType() || ty.IsTupleType() || ty.IsSetType():
		out := make([]any, 0, val.LengthInt())
		it := val.ElementIterator()
		for it.Next() {
			_, elem := it.Element()
			item, err := ctyToGo(elem)
			if err != nil {
				return nil, err
			}
			out = append(out, item)
		}
		return out, nil
	case ty.IsMapType() || ty.IsObjectType():
		out := make(map[string]any, val.LengthInt())
		it := val.ElementIterator()
		for it.Next() {
			key, elem := it.Element()
			item, err := ctyToGo(elem)
			if err != nil {
				return nil, err
			}
			out[key.AsString()] = item
		}
		return out, nil
	default:
		return nil, fmt.Errorf("replay: unsupported cty type %s", ty.FriendlyName())
	}
}

func ctyNumberToGo(val cty.Value) (any, error) {
	bf := val.AsBigFloat()
	if bf.IsInf() {
		return nil, errors.New("replay: non-finite number")
	}
	if bf.IsInt() {
		if i, acc := bf.Int64(); acc == big.Exact {
			return i, nil
		}
		if u, acc := bf.Uint64(); acc == big.Exact {
			return u, nil
		}
		return json.Number(bf.Text('f', 0)), nil
	}
	return json.Number(bf.Text('f', -1)), nil
}

func numberToKey(val cty.Value) (string, error) {
	if !val.IsKnown() || val.IsNull() {
		return "", errors.New("replay: key must be known and non-null")
	}
	if val.Type() != cty.Number {
		return "", fmt.Errorf("replay: key must be a number, got %s", val.Type().FriendlyName())
	}
	bf := val.AsBigFloat()
	if bf.IsInf() {
		return "", errors.New("replay: key must be finite")
	}
	if bf.IsInt() {
		if i, acc := bf.Int64(); acc == big.Exact {
			return fmt.Sprintf("%d", i), nil
		}
		if u, acc := bf.Uint64(); acc == big.Exact {
			return fmt.Sprintf("%d", u), nil
		}
		return bf.Text('f', 0), nil
	}
	return bf.Text('f', -1), nil
}

func numberToInt(val cty.Value) (int64, error) {
	if !val.IsKnown() || val.IsNull() || val.Type() != cty.Number {
		return 0, errors.New("replay: index must be a known number")
	}
	bf := val.AsBigFloat()
	if !bf.IsInt() {
		return 0, errors.New("replay: index must be an integer")
	}
	index, acc := bf.Int64()
	if acc != big.Exact {
		return 0, errors.New("replay: index is out of range")
	}
	return index, nil
}

func canonicalJSON(val cty.Value) ([]byte, error) {
	if !val.IsWhollyKnown() {
		return nil, errors.New("replay: cannot encode unknown value")
	}
	goVal, err := ctyToGo(val)
	if err != nil {
		return nil, err
	}
	return json.Marshal(goVal)
}

func (e *ExprEvaluator) findGate(addr string) *compiledGate {
	return findCompiledGate(e.gates, addr)
}

func findCompiledGate(gates map[string]*compiledGate, addr string) *compiledGate {
	if gates == nil {
		return nil
	}
	if gate := gates[addr]; gate != nil {
		return gate
	}
	if !strings.HasPrefix(addr, "gate.") {
		if gate := gates["gate."+addr]; gate != nil {
			return gate
		}
	} else if gate := gates[strings.TrimPrefix(addr, "gate.")]; gate != nil {
		return gate
	}
	for _, key := range sortedMapKeys(gates) {
		if gates[key].node.Name == addr || gates[key].node.Name == strings.TrimPrefix(addr, "gate.") {
			return gates[key]
		}
	}
	return nil
}

func (e *ExprEvaluator) findTimeout(addr string) *compiledTimeout {
	if timeout := e.timeouts[addr]; timeout != nil {
		return timeout
	}
	if !strings.HasPrefix(addr, "timeout.") {
		return e.timeouts["timeout."+addr]
	}
	return e.timeouts[strings.TrimPrefix(addr, "timeout.")]
}

func (e *ExprEvaluator) findJudge(addr string) *compiledJudge {
	return e.judges[addr]
}

func (e *ExprEvaluator) findTask(addr string) *compiledTask {
	return e.tasks[addr]
}

func (e *ExprEvaluator) findReflex(addr string) *compiledReflex {
	if reflex := e.reflexes[addr]; reflex != nil {
		return reflex
	}
	if !strings.HasPrefix(addr, "reflex.") {
		return e.reflexes["reflex."+addr]
	}
	return e.reflexes[strings.TrimPrefix(addr, "reflex.")]
}

// EvalSlotKey evaluates a gate on-slot key expression.
func (e *ExprEvaluator) EvalSlotKey(gateAddr, onSlotName string, ctx EvalContext) (string, error) {
	ctx = e.withGateDefs(ctx)
	gate := e.findGate(gateAddr)
	if gate == nil {
		return "", fmt.Errorf("replay: unknown gate %q", gateAddr)
	}
	slot, ok := gate.onSlots[onSlotName]
	if !ok {
		return "", fmt.Errorf("replay: unknown gate %q slot %q", gateAddr, onSlotName)
	}
	if slot.keyExpr == nil {
		return "", fmt.Errorf("replay: gate %q slot %q has no key expression", gateAddr, onSlotName)
	}
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return "", err
	}
	val, err := evalValue(slot.keyExpr, hclCtx, ctx)
	if err != nil {
		return "", fmt.Errorf("replay: gate %q slot %q key: %w", gateAddr, onSlotName, err)
	}
	if !val.IsKnown() || val.IsNull() {
		return "", fmt.Errorf("replay: gate %q slot %q key must be known and non-null", gateAddr, onSlotName)
	}
	switch val.Type() {
	case cty.String:
		key := val.AsString()
		if strings.TrimSpace(key) == "" {
			return "", fmt.Errorf("replay: gate %q slot %q key must not be blank", gateAddr, onSlotName)
		}
		return key, nil
	case cty.Number:
		return numberToKey(val)
	default:
		return "", fmt.Errorf("replay: gate %q slot %q key has unsupported type %s", gateAddr, onSlotName, val.Type().FriendlyName())
	}
}

// EvalSlotWhen evaluates a gate on-slot when predicate.
func (e *ExprEvaluator) EvalSlotWhen(gateAddr, onSlotName string, ctx EvalContext) (bool, error) {
	gate := e.findGate(gateAddr)
	if gate == nil {
		return false, fmt.Errorf("replay: unknown gate %q", gateAddr)
	}
	slot, ok := gate.onSlots[onSlotName]
	if !ok {
		return false, fmt.Errorf("replay: unknown gate %q slot %q", gateAddr, onSlotName)
	}
	return e.evalPredicate(slot.whenExpr, ctx)
}

// EvalGateObservations extracts lattice observations from arrived on-slots.
func (e *ExprEvaluator) EvalGateObservations(gateAddr string, ctx EvalContext) ([]gatedomain.SlotObservation, error) {
	ctx = e.withGateDefs(ctx)
	gate := e.findGate(gateAddr)
	if gate == nil {
		return nil, fmt.Errorf("replay: unknown gate %q", gateAddr)
	}
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return nil, err
	}
	var out []gatedomain.SlotObservation
	for _, slotName := range sortedMapKeys(gate.merge) {
		merge := gate.merge[slotName]
		if merge.op == "latest_by_revision" && !allOnSlotsAvailable(merge.args, ctx.OnSlot) {
			continue
		}
		args := make([]cty.Value, 0, len(merge.args))
		for _, argExpr := range merge.args {
			if !onSlotsAvailable(argExpr, ctx.OnSlot) {
				continue
			}
			val, evalErr := evalValue(argExpr, hclCtx, ctx)
			if evalErr != nil {
				return nil, fmt.Errorf("replay: gate %q merge %q: %w", gateAddr, slotName, evalErr)
			}
			args = append(args, val)
		}
		if len(args) == 0 {
			continue
		}
		obs, err := observationFromArgs(slotName, merge.op, args)
		if err != nil {
			return nil, fmt.Errorf("replay: gate %q merge %q: %w", gateAddr, slotName, err)
		}
		out = append(out, obs)
	}
	return out, nil
}

func onSlotsAvailable(expr hclsyntax.Expression, onSlot map[string]map[string]any) bool {
	for _, name := range collectOnSlots(expr) {
		if _, ok := onSlot[name]; !ok {
			return false
		}
	}
	return true
}

func allOnSlotsAvailable(exprs []hclsyntax.Expression, onSlot map[string]map[string]any) bool {
	for _, expr := range exprs {
		if !onSlotsAvailable(expr, onSlot) {
			return false
		}
	}
	return true
}

func observationFromArgs(slotName, op string, args []cty.Value) (gatedomain.SlotObservation, error) {
	switch op {
	case "max_time", "min_time":
		return timeObservation(slotName, op, args)
	case "max", "min":
		return numberObservation(slotName, op, args)
	case "set_union":
		return setObservation(slotName, args)
	case "latest_by_revision":
		return revisionObservation(slotName, args)
	default:
		return gatedomain.SlotObservation{}, fmt.Errorf("unsupported merge op %q", op)
	}
}

func timeObservation(slotName, op string, args []cty.Value) (gatedomain.SlotObservation, error) {
	var best time.Time
	found := false
	for _, arg := range args {
		if arg.IsNull() {
			continue
		}
		if !arg.IsKnown() || arg.Type() != cty.String {
			return gatedomain.SlotObservation{}, fmt.Errorf("%s argument must be a known RFC3339 string", op)
		}
		parsed, err := parseRFC3339(arg.AsString())
		if err != nil {
			return gatedomain.SlotObservation{}, fmt.Errorf("%s: %w", op, err)
		}
		if parsed.IsZero() {
			return gatedomain.SlotObservation{}, fmt.Errorf("%s: timestamp must not be zero", op)
		}
		wantMax := op == "max_time"
		if !found || (wantMax && parsed.After(best)) || (!wantMax && parsed.Before(best)) {
			best = parsed
			found = true
		}
	}
	obs := gatedomain.SlotObservation{Slot: slotName, Op: gatedomain.OpMaxTime}
	if op == "min_time" {
		obs.Op = gatedomain.OpMinTime
	}
	if found {
		utc := best.UTC()
		obs.TimeVal = &utc
	}
	return obs, nil
}

func numberObservation(slotName, op string, args []cty.Value) (gatedomain.SlotObservation, error) {
	var best float64
	found := false
	for _, arg := range args {
		if arg.IsNull() {
			continue
		}
		if !arg.IsKnown() || arg.Type() != cty.Number {
			return gatedomain.SlotObservation{}, fmt.Errorf("%s argument must be a known number", op)
		}
		value, _ := arg.AsBigFloat().Float64()
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return gatedomain.SlotObservation{}, fmt.Errorf("%s argument must be finite", op)
		}
		wantMax := op == "max"
		if !found || (wantMax && value > best) || (!wantMax && value < best) {
			best = value
			found = true
		}
	}
	obs := gatedomain.SlotObservation{Slot: slotName, Op: gatedomain.OpMaxNumber}
	if op == "min" {
		obs.Op = gatedomain.OpMinNumber
	}
	if found {
		value := best
		obs.NumVal = &value
	}
	return obs, nil
}

func setObservation(slotName string, args []cty.Value) (gatedomain.SlotObservation, error) {
	seen := make(map[string]struct{})
	for _, arg := range args {
		if arg.IsNull() {
			continue
		}
		if !arg.IsKnown() {
			return gatedomain.SlotObservation{}, errors.New("set_union argument must be known")
		}
		if err := collectSetItems(arg, seen); err != nil {
			return gatedomain.SlotObservation{}, err
		}
	}
	items := sortedMapKeys(seen)
	return gatedomain.SlotObservation{Slot: slotName, Op: gatedomain.OpSetUnion, SetItems: items}, nil
}

func revisionObservation(slotName string, args []cty.Value) (gatedomain.SlotObservation, error) {
	if len(args) != 2 {
		return gatedomain.SlotObservation{}, errors.New("latest_by_revision requires revision and value")
	}
	rev, err := revisionFromCty(args[0])
	if err != nil {
		return gatedomain.SlotObservation{}, err
	}
	valueJSON, err := canonicalJSON(args[1])
	if err != nil {
		return gatedomain.SlotObservation{}, err
	}
	return gatedomain.SlotObservation{
		Slot: slotName, Op: gatedomain.OpLatestByRevision, Rev: rev, ValueJSON: valueJSON,
	}, nil
}

func revisionFromCty(val cty.Value) (uint64, error) {
	if !val.IsKnown() || val.IsNull() || val.Type() != cty.Number {
		return 0, errors.New("latest_by_revision revision must be a known number")
	}
	bf := val.AsBigFloat()
	if bf.IsInf() || !bf.IsInt() || bf.Sign() < 0 {
		return 0, errors.New("latest_by_revision revision must be a non-negative integer")
	}
	rev, acc := bf.Uint64()
	if acc != big.Exact {
		return 0, errors.New("latest_by_revision revision is out of range")
	}
	return rev, nil
}

// BuildGateDerivedFunc builds a derived-pin reducer for a gate instance.
func (e *ExprEvaluator) BuildGateDerivedFunc(gateAddr string, baseCtx EvalContext, onErr func(error)) gatedomain.DerivedFunc {
	gate := e.findGate(gateAddr)
	if gate == nil {
		return func(map[string]gatedomain.SlotState) gatedomain.DerivedResult {
			if onErr != nil {
				onErr(fmt.Errorf("replay: unknown gate %q", gateAddr))
			}
			return gatedomain.DerivedResult{Pins: map[string]gatedomain.TriBool{}, GCWhen: gatedomain.TriUnknown}
		}
	}
	return func(slots map[string]gatedomain.SlotState) gatedomain.DerivedResult {
		result, err := e.evalGateDerived(gate, baseCtx, slots)
		if err != nil {
			if onErr != nil {
				onErr(err)
			}
			return failedDerivedResult(gate)
		}
		return result
	}
}

func failedDerivedResult(gate *compiledGate) gatedomain.DerivedResult {
	pins := make(map[string]gatedomain.TriBool, len(gate.derived))
	for _, pin := range gate.derived {
		pins[pin.name] = gatedomain.TriUnknown
	}
	return gatedomain.DerivedResult{Pins: pins, GCWhen: gatedomain.TriUnknown}
}

func (e *ExprEvaluator) evalGateDerived(gate *compiledGate, baseCtx EvalContext, slots map[string]gatedomain.SlotState) (gatedomain.DerivedResult, error) {
	baseCtx = e.withGateDefs(baseCtx)
	hclCtx, err := e.buildBaseHCLContext(baseCtx)
	if err != nil {
		return gatedomain.DerivedResult{}, err
	}
	for _, name := range sortedMapKeys(gate.merge) {
		merge := gate.merge[name]
		if state, ok := slots[name]; ok {
			val, slotErr := slotToCty(state)
			if slotErr != nil {
				return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q slot %q: %w", gate.node.Address, name, slotErr)
			}
			hclCtx.Variables[name] = val
		} else {
			hclCtx.Variables[name] = nullSlotCty(merge.op)
		}
	}
	e.bindLocals(hclCtx, baseCtx)
	result := gatedomain.DerivedResult{Pins: make(map[string]gatedomain.TriBool, len(gate.derived))}
	for _, pin := range gate.derived {
		if err := evalDerivedPin(pin, hclCtx, baseCtx, &result); err != nil {
			return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q derived %q: %w", gate.node.Address, pin.name, err)
		}
	}
	if gate.node.GC == nil {
		result.GCWhen = gatedomain.TriFalse
		return result, nil
	}
	if gate.gcExpr == nil {
		return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q gc.when is empty", gate.node.Address)
	}
	gcWhen, err := EvalTriBool(gate.gcExpr, hclCtx, baseCtx)
	if err != nil {
		return gatedomain.DerivedResult{}, fmt.Errorf("replay: gate %q gc.when: %w", gate.node.Address, err)
	}
	result.GCWhen = gcWhen
	return result, nil
}

func evalDerivedPin(pin compiledDerivedPin, hclCtx *hcl.EvalContext, ctx EvalContext, result *gatedomain.DerivedResult) error {
	if pin.expr == nil {
		return errors.New("empty derived expression")
	}
	val, err := evalValue(pin.expr, hclCtx, ctx)
	if err != nil {
		return err
	}
	if val.Type() == cty.Bool {
		tri := ctyBoolToTri(val)
		result.Pins[pin.name] = tri
		hclCtx.Variables[pin.name] = triToCty(tri)
		return nil
	}
	if (val.IsNull() || !val.IsKnown()) && exprBooleanCapable(pin.expr, hclCtx, ctx) {
		result.Pins[pin.name] = gatedomain.TriUnknown
		hclCtx.Variables[pin.name] = cty.NullVal(cty.Bool)
		return nil
	}
	hclCtx.Variables[pin.name] = val
	return nil
}

func exprBooleanCapable(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) bool {
	switch e := stripParens(expr).(type) {
	case *hclsyntax.LiteralValueExpr:
		return e.Val.IsNull() || e.Val.Type() == cty.Bool
	case *hclsyntax.ConditionalExpr:
		return exprBooleanCapable(e.TrueResult, hclCtx, ctx) && exprBooleanCapable(e.FalseResult, hclCtx, ctx)
	case *hclsyntax.BinaryOpExpr:
		return isTriBoolOp(e.Op)
	case *hclsyntax.UnaryOpExpr:
		return e.Op == hclsyntax.OpLogicalNot
	case *hclsyntax.FunctionCallExpr:
		if e.Name == "can" || e.Name == "contains" || isEdgeFunction(e.Name) {
			return true
		}
		fn, ok := lookupFunction(hclCtx, e.Name)
		if !ok {
			fn, ok = builtinFunctions[e.Name]
		}
		if !ok {
			return false
		}
		args, err := evalCallArgs(e, hclCtx, ctx)
		if err != nil {
			return false
		}
		retType, err := fn.ReturnTypeForValues(args)
		return err == nil && retType == cty.Bool
	case *hclsyntax.TemplateWrapExpr:
		return exprBooleanCapable(e.Wrapped, hclCtx, ctx)
	case *hclsyntax.ScopeTraversalExpr, *hclsyntax.RelativeTraversalExpr, *hclsyntax.IndexExpr:
		val, err := evalValue(expr, hclCtx, ctx)
		return err == nil && val.Type() == cty.Bool
	default:
		return false
	}
}

// EvalTimeoutWhile evaluates a timeout while predicate.
func (e *ExprEvaluator) EvalTimeoutWhile(timeoutAddr string, ctx EvalContext) (bool, error) {
	timeout := e.findTimeout(timeoutAddr)
	if timeout == nil {
		return false, fmt.Errorf("replay: unknown timeout %q", timeoutAddr)
	}
	if timeout.whileExpr == nil {
		return false, fmt.Errorf("replay: timeout %q has no while expression", timeoutAddr)
	}
	return e.evalPredicate(timeout.whileExpr, ctx)
}

// EvalReflexWhen evaluates a reflex when predicate.
func (e *ExprEvaluator) EvalReflexWhen(reflexAddr string, ctx EvalContext) (bool, error) {
	reflex := e.findReflex(reflexAddr)
	if reflex == nil {
		return false, fmt.Errorf("replay: unknown reflex %q", reflexAddr)
	}
	return e.evalPredicate(reflex.whenExpr, ctx)
}

// EvalReflexRequire evaluates a reflex require condition and unchanged digests.
func (e *ExprEvaluator) EvalReflexRequire(reflexAddr string, ctx EvalContext) (bool, map[string]string, error) {
	ctx = e.withGateDefs(ctx)
	reflex := e.findReflex(reflexAddr)
	if reflex == nil {
		return false, nil, fmt.Errorf("replay: unknown reflex %q", reflexAddr)
	}
	if reflex.node.Require == nil {
		return true, map[string]string{}, nil
	}
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return false, nil, err
	}
	condMet := true
	if reflex.requireCond != nil {
		tri, evalErr := EvalTriBool(reflex.requireCond, hclCtx, ctx)
		if evalErr != nil {
			return false, nil, fmt.Errorf("replay: reflex %q require.condition: %w", reflexAddr, evalErr)
		}
		condMet = tri == gatedomain.TriTrue
	}
	digests := make(map[string]string, len(reflex.unchangedExprs))
	for i, expr := range reflex.unchangedExprs {
		val, evalErr := evalValue(expr, hclCtx, ctx)
		if evalErr != nil {
			return false, nil, fmt.Errorf("replay: reflex %q require.unchanged[%d]: %w", reflexAddr, i, evalErr)
		}
		canon, canonErr := canonicalJSON(val)
		if canonErr != nil {
			return false, nil, fmt.Errorf("replay: reflex %q require.unchanged[%d]: %w", reflexAddr, i, canonErr)
		}
		sum := sha256.Sum256(canon)
		digests[reflex.unchangedKeys[i]] = "sha256:" + hex.EncodeToString(sum[:])
	}
	return condMet, digests, nil
}

// EvalReflexAttrs evaluates all reflex attributes in deterministic key order.
func (e *ExprEvaluator) EvalReflexAttrs(reflexAddr string, ctx EvalContext) (map[string]any, error) {
	ctx = e.withGateDefs(ctx)
	reflex := e.findReflex(reflexAddr)
	if reflex == nil {
		return nil, fmt.Errorf("replay: unknown reflex %q", reflexAddr)
	}
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(reflex.attrs))
	for _, name := range sortedMapKeys(reflex.attrs) {
		val, evalErr := evalValue(reflex.attrs[name], hclCtx, ctx)
		if evalErr != nil {
			return nil, fmt.Errorf("replay: reflex %q attr %q: %w", reflexAddr, name, evalErr)
		}
		goVal, convErr := ctyToGo(val)
		if convErr != nil {
			return nil, fmt.Errorf("replay: reflex %q attr %q: %w", reflexAddr, name, convErr)
		}
		out[name] = goVal
	}
	return out, nil
}

// EvalJudgeWhen evaluates a judge when predicate. A missing when expression is true.
func (e *ExprEvaluator) EvalJudgeWhen(judgeAddr string, ctx EvalContext) (bool, error) {
	judge := e.findJudge(judgeAddr)
	if judge == nil {
		return false, fmt.Errorf("replay: unknown judge %q", judgeAddr)
	}
	if judge.whenExpr == nil {
		return true, nil
	}
	return e.evalPredicate(judge.whenExpr, ctx)
}

// EvalJudgeAttrs evaluates all judge attributes in deterministic key order.
func (e *ExprEvaluator) EvalJudgeAttrs(judgeAddr string, ctx EvalContext) (map[string]any, error) {
	judge := e.findJudge(judgeAddr)
	if judge == nil {
		return nil, fmt.Errorf("replay: unknown judge %q", judgeAddr)
	}
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(judge.attrs))
	for _, name := range sortedMapKeys(judge.attrs) {
		val, evalErr := evalValue(judge.attrs[name], hclCtx, ctx)
		if evalErr != nil {
			return nil, fmt.Errorf("replay: judge %q attr %q: %w", judgeAddr, name, evalErr)
		}
		goVal, convErr := ctyToGo(val)
		if convErr != nil {
			return nil, fmt.Errorf("replay: judge %q attr %q: %w", judgeAddr, name, convErr)
		}
		out[name] = goVal
	}
	return out, nil
}

// EvalTaskWhen evaluates a task when predicate. A missing when expression is true.
func (e *ExprEvaluator) EvalTaskWhen(taskAddr string, ctx EvalContext) (bool, error) {
	task := e.findTask(taskAddr)
	if task == nil {
		return false, fmt.Errorf("replay: unknown task %q", taskAddr)
	}
	if task.whenExpr == nil {
		return true, nil
	}
	return e.evalPredicate(task.whenExpr, ctx)
}

// EvalTaskAttrs evaluates all task attributes in deterministic key order.
func (e *ExprEvaluator) EvalTaskAttrs(taskAddr string, ctx EvalContext) (map[string]any, error) {
	task := e.findTask(taskAddr)
	if task == nil {
		return nil, fmt.Errorf("replay: unknown task %q", taskAddr)
	}
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(task.attrs))
	for _, name := range sortedMapKeys(task.attrs) {
		val, evalErr := evalValue(task.attrs[name], hclCtx, ctx)
		if evalErr != nil {
			return nil, fmt.Errorf("replay: task %q attr %q: %w", taskAddr, name, evalErr)
		}
		goVal, convErr := ctyToGo(val)
		if convErr != nil {
			return nil, fmt.Errorf("replay: task %q attr %q: %w", taskAddr, name, convErr)
		}
		out[name] = goVal
	}
	return out, nil
}

// EvalNeuronInput evaluates one neuron input against the current evaluation context.
// matched is false when the optional when predicate does not hold.
func (e *ExprEvaluator) EvalNeuronInput(neuronAddr, inputName string, ctx EvalContext) (key string, weight float64, evidenceKey string, matched bool, err error) {
	neuron := e.findNeuron(neuronAddr)
	if neuron == nil {
		return "", 0, "", false, fmt.Errorf("replay: unknown neuron %q", neuronAddr)
	}
	input, ok := neuron.inputs[inputName]
	if !ok {
		return "", 0, "", false, fmt.Errorf("replay: neuron %q has no input %q", neuronAddr, inputName)
	}
	if strings.TrimSpace(ctx.BoundGate) == "" {
		ctx.BoundGate = neuron.node.Address
		if ctx.BoundGate == "" {
			ctx.BoundGate = neuronAddr
		}
	}
	ctx = e.withGateDefs(ctx)
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return "", 0, "", false, err
	}
	if input.whenExpr != nil {
		tri, evalErr := EvalTriBool(input.whenExpr, hclCtx, ctx)
		if evalErr != nil {
			return "", 0, "", false, fmt.Errorf("replay: neuron %q input %q when: %w", neuronAddr, inputName, evalErr)
		}
		if tri != gatedomain.TriTrue {
			return "", 0, "", false, nil
		}
	}
	if input.keyExpr == nil {
		key = ctx.SelfKey
	} else {
		key, err = evalNeuronKey(input.keyExpr, hclCtx, ctx)
		if err != nil {
			return "", 0, "", false, fmt.Errorf("replay: neuron %q input %q key: %w", neuronAddr, inputName, err)
		}
	}
	if input.scoreExpr == nil {
		return "", 0, "", false, fmt.Errorf("replay: neuron %q input %q has no score expression", neuronAddr, inputName)
	}
	weight, err = evalNeuronFloat(input.scoreExpr, hclCtx, ctx)
	if err != nil {
		return "", 0, "", false, fmt.Errorf("replay: neuron %q input %q score: %w", neuronAddr, inputName, err)
	}
	if input.evidenceKeyExpr != nil {
		evidenceKey, err = evalNeuronKey(input.evidenceKeyExpr, hclCtx, ctx)
		if err != nil {
			return "", 0, "", false, fmt.Errorf("replay: neuron %q input %q evidence_key: %w", neuronAddr, inputName, err)
		}
	}
	return key, weight, evidenceKey, true, nil
}

// EvalNeuronEmitAttrs evaluates all emit attributes in deterministic key order.
func (e *ExprEvaluator) EvalNeuronEmitAttrs(neuronAddr, emitName string, ctx EvalContext) (map[string]any, error) {
	neuron := e.findNeuron(neuronAddr)
	if neuron == nil {
		return nil, fmt.Errorf("replay: unknown neuron %q", neuronAddr)
	}
	attrs, ok := neuron.emits[emitName]
	if !ok {
		return nil, fmt.Errorf("replay: neuron %q has no emit %q", neuronAddr, emitName)
	}
	if strings.TrimSpace(ctx.BoundGate) == "" {
		ctx.BoundGate = neuron.node.Address
		if ctx.BoundGate == "" {
			ctx.BoundGate = neuronAddr
		}
	}
	ctx = e.withGateDefs(ctx)
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]any, len(attrs))
	for _, name := range sortedMapKeys(attrs) {
		val, evalErr := evalValue(attrs[name], hclCtx, ctx)
		if evalErr != nil {
			return nil, fmt.Errorf("replay: neuron %q emit %q attr %q: %w", neuronAddr, emitName, name, evalErr)
		}
		goVal, convErr := ctyToGo(val)
		if convErr != nil {
			return nil, fmt.Errorf("replay: neuron %q emit %q attr %q: %w", neuronAddr, emitName, name, convErr)
		}
		out[name] = goVal
	}
	return out, nil
}

func (e *ExprEvaluator) findNeuron(addr string) *compiledNeuron {
	if neuron := e.neurons[addr]; neuron != nil {
		return neuron
	}
	name := strings.TrimSpace(addr)
	if !strings.HasPrefix(name, "neuron.") {
		name = "neuron." + name
	}
	return e.neurons[name]
}

func evalNeuronKey(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (string, error) {
	val, err := evalValue(expr, hclCtx, ctx)
	if err != nil {
		return "", err
	}
	if !val.IsKnown() || val.IsNull() {
		return "", errors.New("expression evaluated to null or unknown")
	}
	switch val.Type() {
	case cty.String:
		key := val.AsString()
		if strings.TrimSpace(key) == "" {
			return "", errors.New("key must not be blank")
		}
		return key, nil
	case cty.Number:
		return numberToKey(val)
	default:
		return "", fmt.Errorf("key has unsupported type %s", val.Type().FriendlyName())
	}
}

func evalNeuronFloat(expr hclsyntax.Expression, hclCtx *hcl.EvalContext, ctx EvalContext) (float64, error) {
	val, err := evalValue(expr, hclCtx, ctx)
	if err != nil {
		return 0, err
	}
	if !val.IsKnown() || val.IsNull() {
		return 0, errors.New("expression evaluated to null or unknown")
	}
	if val.Type() != cty.Number {
		return 0, fmt.Errorf("expression is not a number (%s)", val.Type().FriendlyName())
	}
	weight, _ := val.AsBigFloat().Float64()
	return weight, nil
}

// EvalRetireWhen evaluates a retire rule predicate.
func (e *ExprEvaluator) EvalRetireWhen(ruleIdx int, ctx EvalContext) (bool, error) {
	if ruleIdx < 0 || ruleIdx >= len(e.retireRules) {
		return false, fmt.Errorf("replay: retire rule index %d out of range", ruleIdx)
	}
	return e.evalPredicate(e.retireRules[ruleIdx].whenExpr, ctx)
}

func (e *ExprEvaluator) evalPredicate(expr hclsyntax.Expression, ctx EvalContext) (bool, error) {
	ctx = e.withGateDefs(ctx)
	if expr == nil {
		return true, nil
	}
	hclCtx, err := e.buildHCLContext(ctx)
	if err != nil {
		return false, err
	}
	tri, err := EvalTriBool(expr, hclCtx, ctx)
	if err != nil {
		return false, err
	}
	return tri == gatedomain.TriTrue, nil
}

func objectOrEmpty(vals map[string]cty.Value) cty.Value {
	if len(vals) == 0 {
		return cty.EmptyObjectVal
	}
	return cty.ObjectVal(vals)
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
