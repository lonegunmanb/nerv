package lang

import (
	"fmt"
	"math/big"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"
	"github.com/zclconf/go-cty/cty/function"
	"github.com/zclconf/go-cty/cty/function/stdlib"
)

const (
	nerv002Code = "[NERV002]"
	nerv003Code = "[NERV003]"

	edgeRising  = "rising"
	edgeFalling = "falling"
	edgeChanged = "changed"

	unpackProbAbove   = "prob_above"
	unpackBandNoul    = "band_noul"
	unpackMatchAnswer = "match_answer"
	unpackScoreAbove  = "score_above"
)

// OverrideFunctions returns a fresh registry of the NERV edge and unpack built-ins.
func OverrideFunctions() map[string]function.Function {
	return map[string]function.Function{
		edgeRising:        edgeFunction(edgeRising),
		edgeFalling:       edgeFunction(edgeFalling),
		edgeChanged:       changedFunction(),
		unpackProbAbove:   thresholdFunction(unpackProbAbove),
		unpackBandNoul:    bandNoulFunction(),
		unpackMatchAnswer: matchAnswerFunction(),
		unpackScoreAbove:  thresholdFunction(unpackScoreAbove),
	}
}

func edgeFunction(name string) function.Function {
	return function.New(&function.Spec{
		Description: "NERV edge transition " + name,
		Params: []function.Parameter{
			{Name: "state", Type: cty.Bool, AllowDynamicType: true, AllowNull: true},
		},
		Type: function.StaticReturnType(cty.Bool),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			return args[0], nil
		},
	})
}

func changedFunction() function.Function {
	return function.New(&function.Spec{
		Description: "NERV value-change edge transition",
		Params: []function.Parameter{
			{Name: "state", Type: cty.DynamicPseudoType, AllowDynamicType: true, AllowNull: true},
		},
		Type: func(args []cty.Value) (cty.Type, error) {
			if len(args) == 0 || args[0].IsNull() {
				return cty.DynamicPseudoType, nil
			}
			return args[0].Type(), nil
		},
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			return args[0], nil
		},
	})
}

func thresholdFunction(name string) function.Function {
	return function.New(&function.Spec{
		Description: "NERV answer threshold comparison " + name,
		Params: []function.Parameter{
			{Name: "answer", Type: cty.DynamicPseudoType, AllowDynamicType: true},
			{Name: "threshold", Type: cty.Number, AllowDynamicType: true},
		},
		Type: function.StaticReturnType(cty.Bool),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			answer, err := answerNumber(args[0])
			if err != nil {
				return cty.NilVal, err
			}
			return answer.GreaterThan(args[1]), nil
		},
	})
}

func bandNoulFunction() function.Function {
	return function.New(&function.Spec{
		Description: "NERV three-way probability band classifier",
		Params: []function.Parameter{
			{Name: "answer", Type: cty.DynamicPseudoType, AllowDynamicType: true},
			{Name: "low", Type: cty.Number, AllowDynamicType: true},
			{Name: "high", Type: cty.Number, AllowDynamicType: true},
		},
		Type: function.StaticReturnType(cty.String),
		Impl: func(args []cty.Value, _ cty.Type) (cty.Value, error) {
			answer, err := answerNumber(args[0])
			if err != nil {
				return cty.NilVal, err
			}
			switch {
			case answer.LessThan(args[1]).True():
				return cty.StringVal("no"), nil
			case answer.GreaterThan(args[2]).True():
				return cty.StringVal("yes"), nil
			default:
				return cty.StringVal("uncertain"), nil
			}
		},
	})
}

func matchAnswerFunction() function.Function {
	return function.New(&function.Spec{
		Description: "NERV classification answer router with uncertain fallback",
		Params: []function.Parameter{
			{Name: "answer", Type: cty.DynamicPseudoType, AllowDynamicType: true},
			{Name: "opts", Type: cty.DynamicPseudoType, AllowDynamicType: true},
			{Name: "cases", Type: cty.DynamicPseudoType, AllowDynamicType: true},
		},
		Type: function.StaticReturnType(cty.DynamicPseudoType),
		Impl: matchAnswerImpl,
	})
}

func matchAnswerImpl(args []cty.Value, _ cty.Type) (cty.Value, error) {
	opts, ok := objectElements(args[1])
	if !ok {
		return cty.NilVal, fmt.Errorf("match_answer opts must be an object")
	}
	cases, ok := objectElements(args[2])
	if !ok {
		return cty.NilVal, fmt.Errorf("match_answer cases must be an object")
	}
	fallback, ok := cases["uncertain"]
	if !ok {
		return cty.NilVal, fmt.Errorf("match_answer cases must declare uncertain")
	}
	class, probability, hasProbability := answerClassAndProbability(args[0])
	if minProb, exists := opts["min_prob"]; exists {
		threshold, err := answerNumber(minProb)
		if err != nil {
			return cty.NilVal, fmt.Errorf("match_answer min_prob must be numeric: %w", err)
		}
		if !hasProbability || !usableConfidence(probability) || probability.LessThan(threshold).True() {
			return fallback, nil
		}
	}
	if result, exists := cases[class]; exists && class != "" {
		return result, nil
	}
	return fallback, nil
}

func usableConfidence(value cty.Value) bool {
	if value.IsNull() || !value.IsKnown() || !value.Type().Equals(cty.Number) {
		return false
	}
	return !value.AsBigFloat().IsInf()
}

func answerNumber(value cty.Value) (cty.Value, error) {
	if value.IsNull() || !value.IsKnown() {
		return cty.NilVal, fmt.Errorf("answer must be a known number")
	}
	converted, err := convert.Convert(value, cty.Number)
	if err != nil {
		return cty.NilVal, fmt.Errorf("answer must be numeric: %w", err)
	}
	return converted, nil
}

func answerClassAndProbability(value cty.Value) (string, cty.Value, bool) {
	if value.IsNull() || !value.IsKnown() {
		return "", cty.NilVal, false
	}
	if value.Type().Equals(cty.String) {
		return value.AsString(), cty.NilVal, false
	}
	elements, ok := objectElements(value)
	if !ok {
		return "", cty.NilVal, false
	}
	class := firstStringElement(elements, "class", "label", "value", "answer")
	probability, hasProbability := firstNumberElement(elements, "prob", "probability", "confidence")
	return class, probability, hasProbability
}

func firstStringElement(elements map[string]cty.Value, names ...string) string {
	for _, name := range names {
		if value, ok := elements[name]; ok && !value.IsNull() && value.IsKnown() && value.Type().Equals(cty.String) {
			return value.AsString()
		}
	}
	return ""
}

func firstNumberElement(elements map[string]cty.Value, names ...string) (cty.Value, bool) {
	for _, name := range names {
		if value, ok := elements[name]; ok && !value.IsNull() && value.IsKnown() && value.Type().Equals(cty.Number) {
			return value, true
		}
	}
	return cty.NilVal, false
}

func objectElements(value cty.Value) (map[string]cty.Value, bool) {
	if value.IsNull() || !value.IsKnown() {
		return nil, false
	}
	typ := value.Type()
	if !typ.IsObjectType() && !typ.IsMapType() {
		return nil, false
	}
	elements := make(map[string]cty.Value)
	iter := value.ElementIterator()
	for iter.Next() {
		key, element := iter.Element()
		if !key.IsKnown() || key.IsNull() || !key.Type().Equals(cty.String) {
			continue
		}
		elements[key.AsString()] = element
	}
	return elements, true
}

type exprCheckOptions struct {
	allowCapsuleLeaf bool
	checkCrossSignal bool
}

type gateChecker struct {
	sym   *SymbolTable
	diags hcl.Diagnostics
}

// CheckTypeAndAnswerGates validates the [NERV002] and [NERV003] static gates.
func CheckTypeAndAnswerGates(sym *SymbolTable, nerv *NervBlock, ext ExternalBlocks, kern KernelBlocks, locals map[string]hcl.Expression) hcl.Diagnostics {
	if sym == nil {
		return nil
	}
	checker := &gateChecker{sym: sym}
	checker.checkLocals(locals)
	checker.checkSignals(ext)
	checker.checkNerv(nerv)
	checker.checkExternalBlocks(ext)
	checker.checkGates(kern)
	checker.checkTimeouts(kern)
	checker.checkNeurons(kern)
	sortGateDiagnostics(checker.diags)
	return checker.diags
}

func (c *gateChecker) add(code, summary, detail string, subject hcl.Range) {
	c.diags = append(c.diags, diagnosticError(code+" "+summary, detail, rangePtr(subject)))
}

func (c *gateChecker) infer(ctx scopeContext, expr hcl.Expression) StaticType {
	st, _ := c.inferRaw(ctx, expr)
	return st
}

func (c *gateChecker) inferRaw(ctx scopeContext, expr hcl.Expression) (StaticType, hcl.Diagnostics) {
	if expr == nil {
		return StaticType{}, nil
	}
	iv, diags := inferWithContext(c.sym, ctx, expr)
	return iv.st, diags
}

func (c *gateChecker) checkLocals(locals map[string]hcl.Expression) {
	for _, name := range sortedExprKeys(locals) {
		expr := locals[name]
		if expr == nil {
			continue
		}
		c.checkExpr(scopeContext{}, expr, exprCheckOptions{allowCapsuleLeaf: true, checkCrossSignal: true})
	}
}

func (c *gateChecker) checkSignals(ext ExternalBlocks) {
	for _, signal := range sortedExternalBlocks(ext.Signals) {
		for _, name := range sortedExprKeys(signal.Attrs) {
			c.checkExpr(scopeContext{}, signal.Attrs[name], exprCheckOptions{checkCrossSignal: true})
		}
	}
}

func (c *gateChecker) checkNerv(nerv *NervBlock) {
	if nerv == nil {
		return
	}
	rules := slices.Clone(nerv.RetireRules)
	slices.SortStableFunc(rules, compareRetireRules)
	for _, rule := range rules {
		info := c.checkTrigger(rule.OnExpr)
		ctx := contextFromTrigger(info)
		sources := newSourceSet()
		sources.addStrings(info.sources)
		boundary := c.exprBoundary(scopeContext{}, rule.OnExpr)
		if rule.WhenExpr != nil {
			st := c.checkExpr(ctx, rule.WhenExpr, exprCheckOptions{checkCrossSignal: true})
			sources.addType(st)
			boundary.merge(c.exprBoundary(ctx, rule.WhenExpr))
		}
		if sources.overflow() && !boundary.exemptsCrossSignal() {
			c.add(nerv002Code, "Cross-signal retire rule", "retire rule combines multiple signals", rule.Range)
		}
	}
}

func compareRetireRules(a, b RetireRule) int {
	if diff := strings.Compare(a.Reason, b.Reason); diff != 0 {
		return diff
	}
	return a.Range.Start.Byte - b.Range.Start.Byte
}

func (c *gateChecker) checkExternalBlocks(ext ExternalBlocks) {
	for _, block := range sortedExternalBlocks(ext.Judges) {
		c.checkExternalBlock(block, false)
	}
	for _, block := range sortedExternalBlocks(ext.Tasks) {
		c.checkExternalBlock(block, false)
	}
	for _, block := range sortedExternalBlocks(ext.Reflexes) {
		c.checkExternalBlock(block, true)
	}
}

func (c *gateChecker) checkExternalBlock(block ExternalBlock, hasRequire bool) {
	info := c.checkTrigger(block.OnExpr)
	ctx := contextFromTrigger(info)
	sources := newSourceSet()
	sources.addStrings(info.sources)
	boundary := c.exprBoundary(scopeContext{}, block.OnExpr)
	if block.WhenExpr != nil {
		sources.addType(c.checkExpr(ctx, block.WhenExpr, exprCheckOptions{checkCrossSignal: true}))
		boundary.merge(c.exprBoundary(ctx, block.WhenExpr))
	}
	for _, name := range sortedExprKeys(block.Attrs) {
		sources.addType(c.checkExpr(ctx, block.Attrs[name], exprCheckOptions{checkCrossSignal: true}))
		boundary.merge(c.exprBoundary(ctx, block.Attrs[name]))
	}
	if hasRequire && block.Require != nil {
		c.checkRequire(ctx, block.Require, sources, &boundary)
	}
	if sources.overflow() && !boundary.exemptsCrossSignal() {
		c.add(nerv002Code, "Cross-signal block", fmt.Sprintf("%s combines multiple signals", block.Address()), block.Range)
	}
}

func (c *gateChecker) checkRequire(ctx scopeContext, require *RequireSpec, sources *sourceSet, boundary *signalBoundary) {
	if require.Condition != nil {
		sources.addType(c.checkPersistentExpr(ctx, require.Condition, "require.condition"))
		boundary.merge(c.exprBoundary(ctx, require.Condition))
	}
	for _, expr := range require.Unchanged {
		if expr == nil {
			continue
		}
		st := c.checkExpr(ctx, expr, exprCheckOptions{checkCrossSignal: true})
		sources.addType(st)
		boundary.merge(c.exprBoundary(ctx, expr))
		if st.Lifecycle != LifecycleState {
			c.add(nerv002Code, "Invalid require unchanged entry", "require.unchanged entries must be LifecycleState", expr.Range())
		}
	}
}

func (c *gateChecker) checkGates(kern KernelBlocks) {
	for _, gate := range sortedGateBlocks(kern.Gates) {
		c.checkGate(gate)
	}
}

func (c *gateChecker) checkGate(gate GateBlock) {
	for _, slot := range sortedGateSlots(gate.OnSlots) {
		c.checkGateSlot(slot)
	}
	mergeCtx := c.gateSectionContext(gate.Name, "merge")
	for _, name := range sortedExprKeys(gate.Merge) {
		c.checkExpr(mergeCtx, gate.Merge[name], exprCheckOptions{checkCrossSignal: false})
	}
	derivedCtx := c.gateSectionContext(gate.Name, "derived")
	for _, name := range sortedExprKeys(gate.Derived) {
		c.checkExpr(derivedCtx, gate.Derived[name], exprCheckOptions{checkCrossSignal: true})
	}
	if gate.GC != nil && gate.GC.WhenExpr != nil {
		gcCtx := c.gateSectionContext(gate.Name, "gc.when")
		c.checkPersistentExpr(gcCtx, gate.GC.WhenExpr, "gc.when")
	}
}

func (c *gateChecker) checkGateSlot(slot GateOnSlot) {
	info := c.checkTrigger(slot.FromExpr)
	ctx := contextFromTrigger(info)
	sources := newSourceSet()
	sources.addStrings(info.sources)
	boundary := c.exprBoundary(scopeContext{}, slot.FromExpr)
	if slot.KeyExpr != nil {
		sources.addType(c.checkExpr(ctx, slot.KeyExpr, exprCheckOptions{checkCrossSignal: true}))
		boundary.merge(c.exprBoundary(ctx, slot.KeyExpr))
	}
	if slot.WhenExpr != nil {
		sources.addType(c.checkExpr(ctx, slot.WhenExpr, exprCheckOptions{checkCrossSignal: true}))
		boundary.merge(c.exprBoundary(ctx, slot.WhenExpr))
	}
	if sources.overflow() && !boundary.exemptsCrossSignal() {
		c.add(nerv002Code, "Cross-signal gate on slot", fmt.Sprintf("gate on slot %q combines multiple signals", slot.Name), slot.Range)
	}
}

func (c *gateChecker) gateSectionContext(gateName, section string) scopeContext {
	ctx, _ := c.sym.gateScopeContext(EvalScope{Gate: gateName, Section: section})
	return ctx
}

func (c *gateChecker) checkTimeouts(kern KernelBlocks) {
	for _, timeout := range sortedTimeoutBlocks(kern.Timeouts) {
		if timeout.WhileExpr == nil {
			continue
		}
		boundGate := ""
		if info := c.sym.timeouts[timeout.Name]; info != nil {
			boundGate = info.boundGate
		}
		c.checkPersistentExpr(scopeContext{boundGate: boundGate}, timeout.WhileExpr, "timeout.while")
	}
}

func (c *gateChecker) checkNeurons(kern KernelBlocks) {
	for _, neuron := range sortedNeuronBlocks(kern.Neurons) {
		for _, input := range sortedNeuronInputs(neuron.Inputs) {
			c.checkNeuronInput(input)
		}
		emitCtx := c.neuronEmitContext(neuron)
		for _, emit := range sortedNeuronEmits(neuron.Emits) {
			for _, name := range sortedExprKeys(emit.Attrs) {
				c.checkExpr(emitCtx, emit.Attrs[name], exprCheckOptions{checkCrossSignal: true})
			}
		}
	}
}

func (c *gateChecker) checkNeuronInput(input NeuronInput) {
	info := c.checkTrigger(input.FromExpr)
	ctx := contextFromTrigger(info)
	sources := newSourceSet()
	sources.addStrings(info.sources)
	boundary := c.exprBoundary(scopeContext{}, input.FromExpr)
	for _, expr := range []hcl.Expression{input.KeyExpr, input.ScoreExpr, input.WhenExpr, input.EvidenceKeyExpr} {
		if expr != nil {
			sources.addType(c.checkExpr(ctx, expr, exprCheckOptions{checkCrossSignal: true}))
			boundary.merge(c.exprBoundary(ctx, expr))
		}
	}
	if sources.overflow() && !boundary.exemptsCrossSignal() {
		c.add(nerv002Code, "Cross-signal neuron input", fmt.Sprintf("neuron input %q combines multiple signals", input.Name), input.Range)
	}
}

func (c *gateChecker) neuronEmitContext(neuron NeuronBlock) scopeContext {
	unionFields := make(map[string]StaticType)
	for _, input := range neuron.Inputs {
		info, diags := c.sym.triggerFromExpr(input.FromExpr)
		if diags.HasErrors() {
			continue
		}
		for name, field := range info.eventFields {
			if existing, ok := unionFields[name]; ok {
				unionFields[name] = mergeNeuronFieldType(existing, field)
			} else {
				unionFields[name] = field
			}
		}
	}
	sources := []string(nil)
	if info := c.sym.neurons[neuron.Name]; info != nil {
		sources = info.sources
	}
	return scopeContext{
		hasKey:       true,
		keyType:      keyTypeToCty(neuron.KeyBy),
		keySources:   sources,
		hasEvent:     len(unionFields) > 0,
		eventFields:  unionFields,
		eventSources: sources,
	}
}

func (c *gateChecker) checkExpr(ctx scopeContext, expr hcl.Expression, opts exprCheckOptions) StaticType {
	if expr == nil {
		return StaticType{}
	}
	c.checkEdgeCalls(ctx, expr)
	c.checkCapsuleEscapes(ctx, expr, opts.allowCapsuleLeaf)
	st := c.infer(ctx, expr)
	if opts.checkCrossSignal && len(st.SourceSignals) > 1 && !c.exprBoundary(ctx, expr).exemptsCrossSignal() {
		c.add(nerv002Code, "Cross-signal expression", "expression depends on multiple signals", expr.Range())
	}
	return st
}

func (c *gateChecker) checkPersistentExpr(ctx scopeContext, expr hcl.Expression, what string) StaticType {
	st := c.checkExpr(ctx, expr, exprCheckOptions{checkCrossSignal: true})
	if expr == nil {
		return st
	}
	if c.hasTransientEvent(ctx, expr) {
		c.add(nerv002Code, "Transient event in "+what, what+" must be a persistent state, not a LifecycleEvent", expr.Range())
	}
	c.checkSignalDerivedLocals(expr, what)
	return st
}

func (c *gateChecker) hasTransientEvent(ctx scopeContext, expr hcl.Expression) bool {
	found := false
	c.walkScopedExpr(ctx, expr, func(scope scopeContext, node hcl.Expression) bool {
		if found {
			return false
		}
		if c.infer(scope, node).Lifecycle == LifecycleEvent {
			found = true
			return false
		}
		return true
	})
	return found
}

func (c *gateChecker) checkSignalDerivedLocals(expr hcl.Expression, what string) {
	for _, traversal := range expr.Variables() {
		if len(traversal) == 0 {
			continue
		}
		root, ok := traversal[0].(hcl.TraverseRoot)
		if !ok || root.Name != "local" {
			continue
		}
		name, ok := traversalAttr(traversal, 1)
		if !ok {
			continue
		}
		st, exists := c.sym.locals[name]
		if !exists || len(st.SourceSignals) == 0 {
			continue
		}
		c.add(nerv002Code, "Signal-derived local in "+what, fmt.Sprintf("local.%s depends on signals and cannot be used in %s", name, what), expr.Range())
	}
}

func (c *gateChecker) checkTrigger(expr hcl.Expression) triggerInfo {
	if expr == nil {
		return triggerInfo{}
	}
	c.checkCapsuleEscapes(scopeContext{}, expr, false)
	info, diags := c.sym.triggerFromExpr(expr)
	if diags.HasErrors() {
		detail := "trigger must reference an event source"
		if len(diags) > 0 && diags[0] != nil {
			detail = diags[0].Detail
		}
		c.add(nerv002Code, "Invalid trigger expression", detail, expr.Range())
		return triggerInfo{}
	}
	if call, ok := unwrapParenthesesExpr(expr).(*hclsyntax.FunctionCallExpr); ok && isEdgeFunction(call.Name) {
		if call.ExpandFinal {
			c.add(nerv002Code, "Invalid edge function call", call.Name+" does not accept argument expansion", call.Range())
		} else if call.Name == edgeRising || call.Name == edgeFalling {
			c.checkEdgeBoolArg(contextFromTrigger(info), call)
		}
	}
	if len(info.sources) > 1 && !c.exprBoundary(scopeContext{}, expr).exemptsCrossSignal() {
		c.add(nerv002Code, "Cross-signal trigger", "trigger expression depends on multiple signals", expr.Range())
	}
	return info
}

func (c *gateChecker) checkEdgeBoolArg(ctx scopeContext, call *hclsyntax.FunctionCallExpr) {
	if len(call.Args) != 1 {
		return
	}
	arg := call.Args[0]
	argCtx := ctx
	if gateName, _, _, ok := gateFieldAddress(arg); ok {
		argCtx.boundGate = gateName
	}
	st, diags := c.inferRaw(argCtx, arg)
	if diags.HasErrors() {
		return
	}
	if st.Lifecycle != LifecycleState {
		c.add(nerv002Code, "Invalid edge function argument", call.Name+" requires a LifecycleState argument", call.Range())
		return
	}
	argType := normalizeCtyType(st.CtyType)
	if !argType.Equals(cty.DynamicPseudoType) && !argType.Equals(cty.Bool) {
		c.add(nerv002Code, "Invalid edge function argument", call.Name+" requires a boolean LifecycleState", call.Range())
	}
}

func (c *gateChecker) checkEdgeCalls(ctx scopeContext, expr hcl.Expression) {
	c.walkScopedExpr(ctx, expr, func(scope scopeContext, node hcl.Expression) bool {
		if call, ok := node.(*hclsyntax.FunctionCallExpr); ok && isEdgeFunction(call.Name) {
			c.checkEdgeCall(scope, call)
		}
		return true
	})
}

func (c *gateChecker) checkEdgeCall(ctx scopeContext, call *hclsyntax.FunctionCallExpr) {
	if call.ExpandFinal {
		c.add(nerv002Code, "Invalid edge function call", call.Name+" does not accept argument expansion", call.Range())
		return
	}
	if len(call.Args) != 1 {
		c.add(nerv002Code, "Invalid edge function call", call.Name+" requires exactly one argument", call.Range())
		return
	}
	arg := call.Args[0]
	argCtx := ctx
	if gateName, _, _, ok := gateFieldAddress(arg); ok {
		argCtx.boundGate = gateName
	}
	st, diags := c.inferRaw(argCtx, arg)
	if diags.HasErrors() {
		return
	}
	if st.Lifecycle != LifecycleState {
		c.add(nerv002Code, "Invalid edge function argument", call.Name+" requires a LifecycleState argument", call.Range())
		return
	}
	if call.Name == edgeChanged {
		return
	}
	argType := normalizeCtyType(st.CtyType)
	if !argType.Equals(cty.DynamicPseudoType) && !argType.Equals(cty.Bool) {
		c.add(nerv002Code, "Invalid edge function argument", call.Name+" requires a boolean LifecycleState", call.Range())
	}
}

func (c *gateChecker) checkCapsuleEscapes(ctx scopeContext, expr hcl.Expression, allowLeaf bool) {
	if expr == nil {
		return
	}
	expr = unwrapParenthesesExpr(expr)
	if isWholeAnswerNamespaceExpr(expr) && c.answerObjectEscapes(ctx, expr) {
		if !allowLeaf {
			c.addCapsuleEscape(expr.Range())
		}
		return
	}
	st := c.infer(ctx, expr)
	if st.Answer != AnswerNone {
		if c.isDirectCapsuleLeaf(ctx, expr, make(map[string]struct{})) {
			if !allowLeaf {
				c.addCapsuleEscape(expr.Range())
			}
			return
		}
		c.addCapsuleEscape(expr.Range())
	} else if c.checkAnswerIndexOrTraversal(ctx, expr) {
		return
	}
	if call, ok := expr.(*hclsyntax.FunctionCallExpr); ok && isUnpackFunction(call.Name) {
		c.checkUnpackCall(ctx, call)
		for i, arg := range call.Args {
			c.checkCapsuleEscapes(ctx, arg, i == 0)
		}
		return
	}
	c.walkScopedExpr(ctx, expr, func(scope scopeContext, node hcl.Expression) bool {
		if node == expr {
			return true
		}
		c.checkCapsuleEscapes(scope, node, false)
		return false
	})
}

func (c *gateChecker) addCapsuleEscape(subject hcl.Range) {
	c.add(nerv003Code, "Answer capsule must be unpacked", "Answer values may only be assigned to locals or passed as the first argument of an unpack function", subject)
}

func (c *gateChecker) checkAnswerIndexOrTraversal(ctx scopeContext, expr hcl.Expression) bool {
	switch e := expr.(type) {
	case *hclsyntax.IndexExpr:
		return c.checkAnswerIndexExpr(ctx, e)
	case *hclsyntax.ScopeTraversalExpr:
		if c.answerTraversalEscapes(ctx, e) {
			c.addCapsuleEscape(e.Range())
			return true
		}
	case *hclsyntax.RelativeTraversalExpr:
		return c.checkAnswerRelativeTraversal(ctx, e)
	}
	return false
}

func (c *gateChecker) checkAnswerIndexExpr(ctx scopeContext, idx *hclsyntax.IndexExpr) bool {
	fields, isNamespace := c.answerNamespaceFields(ctx, idx.Collection, make(map[string]struct{}))
	if !isNamespace {
		return false
	}
	escapes := false
	if key, ok := evalStaticString(idx.Key); ok {
		field, exists := fields[key]
		escapes = exists && field.Answer != AnswerNone
	} else {
		for _, field := range fields {
			if field.Answer != AnswerNone {
				escapes = true
				break
			}
		}
	}
	if escapes {
		c.addCapsuleEscape(idx.Range())
	}
	c.checkCapsuleEscapes(ctx, idx.Key, false)
	return true
}

func (c *gateChecker) checkAnswerRelativeTraversal(ctx scopeContext, rel *hclsyntax.RelativeTraversalExpr) bool {
	fields, isNamespace := c.answerNamespaceFields(ctx, rel.Source, make(map[string]struct{}))
	if !isNamespace || len(rel.Traversal) == 0 {
		return false
	}
	fieldName, ok := traversalStepField(rel.Traversal[0])
	if !ok {
		return false
	}
	if field, exists := fields[fieldName]; exists && field.Answer != AnswerNone {
		c.addCapsuleEscape(rel.Range())
	}
	return true
}

func isWholeAnswerNamespaceExpr(expr hcl.Expression) bool {
	expr = unwrapParenthesesExpr(expr)
	traversal, ok := expr.(*hclsyntax.ScopeTraversalExpr)
	if !ok || len(traversal.Traversal) == 0 {
		return false
	}
	root, ok := traversal.Traversal[0].(hcl.TraverseRoot)
	if !ok {
		return false
	}
	switch root.Name {
	case "local":
		return len(traversal.Traversal) == 2
	case "judge":
		return len(traversal.Traversal) == 3
	case "self":
		if len(traversal.Traversal) != 2 {
			return false
		}
		attr, ok := traversal.Traversal[1].(hcl.TraverseAttr)
		return ok && attr.Name == "result"
	default:
		return false
	}
}

func (c *gateChecker) answerObjectEscapes(ctx scopeContext, expr hcl.Expression) bool {
	fields, ok := c.answerNamespaceFields(ctx, expr, make(map[string]struct{}))
	if !ok {
		return false
	}
	for _, field := range fields {
		if field.Answer != AnswerNone {
			return true
		}
	}
	return false
}

func (c *gateChecker) isDirectCapsuleLeaf(ctx scopeContext, expr hcl.Expression, seen map[string]struct{}) bool {
	expr = unwrapParenthesesExpr(expr)
	if expr == nil {
		return false
	}
	switch e := expr.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		return c.isDirectCapsuleTraversalLeaf(ctx, e, seen)
	case *hclsyntax.RelativeTraversalExpr:
		return c.isDirectCapsuleProjectionLeaf(ctx, e.Source, e.Traversal, seen)
	case *hclsyntax.IndexExpr:
		key, ok := evalStaticString(e.Key)
		if !ok {
			return false
		}
		return c.isDirectCapsuleProjectionLeaf(ctx, e.Collection, hcl.Traversal{hcl.TraverseIndex{Key: cty.StringVal(key)}}, seen)
	default:
		return false
	}
}

func (c *gateChecker) isDirectCapsuleTraversalLeaf(ctx scopeContext, expr *hclsyntax.ScopeTraversalExpr, seen map[string]struct{}) bool {
	traversal := expr.Traversal
	if len(traversal) == 0 {
		return false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return false
	}
	if root.Name == "local" {
		name, ok := traversalAttr(traversal, 1)
		if !ok {
			return false
		}
		if len(traversal) != 2 {
			return c.isDirectCapsuleLocalProjectionLeaf(ctx, name, traversal[2:], seen)
		}
		if _, cycle := seen[name]; cycle {
			return false
		}
		seen[name] = struct{}{}
		return c.isDirectCapsuleLeaf(ctx, c.sym.localExprs[name], seen)
	}
	if c.infer(ctx, expr).Answer == AnswerNone {
		return false
	}
	switch root.Name {
	case "judge":
		return len(traversal) == 4
	case "self":
		if len(traversal) != 3 {
			return false
		}
		attr, ok := traversal[1].(hcl.TraverseAttr)
		return ok && attr.Name == "result"
	case "gate":
		return len(traversal) == 3
	default:
		return false
	}
}

func (c *gateChecker) isDirectCapsuleLocalProjectionLeaf(ctx scopeContext, name string, steps hcl.Traversal, seen map[string]struct{}) bool {
	if _, cycle := seen[name]; cycle {
		return false
	}
	seen[name] = struct{}{}
	fields, ok := c.answerNamespaceFields(ctx, c.sym.localExprs[name], seen)
	if !ok {
		return false
	}
	return c.traversalProjectsAnswerField(fields, steps)
}

func (c *gateChecker) isDirectCapsuleProjectionLeaf(ctx scopeContext, source hcl.Expression, steps hcl.Traversal, seen map[string]struct{}) bool {
	fields, ok := c.answerNamespaceFields(ctx, source, seen)
	if !ok {
		return false
	}
	return c.traversalProjectsAnswerField(fields, steps)
}

func (c *gateChecker) traversalProjectsAnswerField(fields map[string]StaticType, steps hcl.Traversal) bool {
	if len(steps) != 1 {
		return false
	}
	name, ok := traversalStepField(steps[0])
	if !ok {
		return false
	}
	field, exists := fields[name]
	return exists && field.Answer != AnswerNone
}

func traversalStepField(step hcl.Traverser) (string, bool) {
	switch s := step.(type) {
	case hcl.TraverseAttr:
		return s.Name, true
	case hcl.TraverseIndex:
		return ctyString(s.Key)
	default:
		return "", false
	}
}

func (c *gateChecker) answerTraversalEscapes(ctx scopeContext, traversal *hclsyntax.ScopeTraversalExpr) bool {
	if traversal == nil || len(traversal.Traversal) < 3 {
		return false
	}
	root, ok := traversal.Traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != "local" {
		return false
	}
	name, ok := traversalAttr(traversal.Traversal, 1)
	if !ok {
		return false
	}
	seen := map[string]struct{}{name: {}}
	fields, ok := c.answerNamespaceFields(ctx, c.sym.localExprs[name], seen)
	if !ok {
		return false
	}
	switch step := traversal.Traversal[2].(type) {
	case hcl.TraverseAttr:
		field, exists := fields[step.Name]
		return exists && field.Answer != AnswerNone
	case hcl.TraverseIndex:
		if key, ok := ctyString(step.Key); ok {
			field, exists := fields[key]
			return exists && field.Answer != AnswerNone
		}
		for _, field := range fields {
			if field.Answer != AnswerNone {
				return true
			}
		}
	}
	return false
}

func (c *gateChecker) answerNamespaceFields(ctx scopeContext, expr hcl.Expression, seen map[string]struct{}) (map[string]StaticType, bool) {
	expr = unwrapParenthesesExpr(expr)
	if expr == nil {
		return nil, false
	}
	if traversal, ok := expr.(*hclsyntax.ScopeTraversalExpr); ok {
		if root, rootOK := traversal.Traversal[0].(hcl.TraverseRoot); rootOK && root.Name == "local" {
			if len(traversal.Traversal) != 2 {
				return nil, false
			}
			name, nameOK := traversalAttr(traversal.Traversal, 1)
			if !nameOK {
				return nil, false
			}
			if _, cycle := seen[name]; cycle {
				return nil, false
			}
			seen[name] = struct{}{}
			return c.answerNamespaceFields(ctx, c.sym.localExprs[name], seen)
		}
	}
	iv, _ := inferWithContext(c.sym, ctx, expr)
	if iv.ns == nil {
		return nil, false
	}
	switch iv.ns.kind {
	case nsJudge, nsSelfResult:
		return iv.ns.fields, true
	default:
		return nil, false
	}
}

func (c *gateChecker) checkUnpackCall(ctx scopeContext, call *hclsyntax.FunctionCallExpr) {
	if call.ExpandFinal {
		c.add(nerv003Code, "Invalid unpack function call", call.Name+" does not accept argument expansion", call.Range())
		return
	}
	expected, arity := unpackFunctionSpec(call.Name)
	if len(call.Args) != arity {
		c.add(nerv003Code, "Invalid unpack function arity", fmt.Sprintf("%s requires %d arguments", call.Name, arity), call.Range())
		return
	}
	if st := c.infer(ctx, call.Args[0]); st.Answer != expected {
		c.add(nerv003Code, "Answer capsule kind mismatch", fmt.Sprintf("%s requires %s", call.Name, expected), call.Args[0].Range())
	}
	switch call.Name {
	case unpackProbAbove:
		c.requireProbabilityBound(call.Args[1], "threshold")
	case unpackBandNoul:
		c.requireBandBounds(call.Args[1], call.Args[2], call.Range())
	case unpackMatchAnswer:
		c.checkMatchAnswerArgs(call.Args[1], call.Args[2])
	case unpackScoreAbove:
		c.requireFiniteNumber(call.Args[1], "threshold", call.Range())
	}
}

func unpackFunctionSpec(name string) (AnswerKind, int) {
	switch name {
	case unpackProbAbove:
		return AnswerProb, 2
	case unpackBandNoul:
		return AnswerProb, 3
	case unpackMatchAnswer:
		return AnswerClass, 3
	case unpackScoreAbove:
		return AnswerScore, 2
	default:
		return AnswerNone, 0
	}
}

func isUnpackFunction(name string) bool {
	kind, arity := unpackFunctionSpec(name)
	return kind != AnswerNone && arity > 0
}

func (c *gateChecker) staticNumber(expr hcl.Expression) (cty.Value, bool) {
	value, ok := c.constantValue(expr)
	if !ok || !value.IsKnown() || value.IsNull() || !value.Type().Equals(cty.Number) {
		return cty.NilVal, false
	}
	if value.AsBigFloat().IsInf() {
		return cty.NilVal, false
	}
	return value, true
}

func (c *gateChecker) constantValue(expr hcl.Expression) (cty.Value, bool) {
	return c.constantValueWithLocals(expr, make(map[string]cty.Value), make(map[string]struct{}))
}

func (c *gateChecker) constantValueWithLocals(expr hcl.Expression, locals map[string]cty.Value, visiting map[string]struct{}) (cty.Value, bool) {
	if expr == nil {
		return cty.NilVal, false
	}
	for _, traversal := range expr.Variables() {
		if len(traversal) == 0 {
			return cty.NilVal, false
		}
		root, ok := traversal[0].(hcl.TraverseRoot)
		if !ok || root.Name != "local" {
			return cty.NilVal, false
		}
		name, ok := traversalAttr(traversal, 1)
		if !ok {
			return cty.NilVal, false
		}
		if _, exists := locals[name]; exists {
			continue
		}
		if _, cycle := visiting[name]; cycle {
			return cty.NilVal, false
		}
		visiting[name] = struct{}{}
		value, ok := c.constantValueWithLocals(c.sym.localExprs[name], locals, visiting)
		delete(visiting, name)
		if !ok {
			return cty.NilVal, false
		}
		locals[name] = value
	}
	evalCtx := &hcl.EvalContext{Functions: pureConstantFunctions()}
	if len(locals) > 0 {
		evalCtx.Variables = map[string]cty.Value{"local": cty.ObjectVal(locals)}
	}
	value, diags := expr.Value(evalCtx)
	if diags.HasErrors() || !value.IsKnown() || value.IsNull() {
		return cty.NilVal, false
	}
	return value, true
}

func pureConstantFunctions() map[string]function.Function {
	return map[string]function.Function{
		"abs":      stdlib.AbsoluteFunc,
		"ceil":     stdlib.CeilFunc,
		"floor":    stdlib.FloorFunc,
		"log":      stdlib.LogFunc,
		"max":      stdlib.MaxFunc,
		"min":      stdlib.MinFunc,
		"parseint": stdlib.ParseIntFunc,
		"pow":      stdlib.PowFunc,
		"signum":   stdlib.SignumFunc,
	}
}

func (c *gateChecker) requireProbabilityBound(expr hcl.Expression, name string) {
	value, ok := c.staticNumber(expr)
	if !ok {
		c.add(nerv003Code, "Invalid "+name, name+" must be a static finite number", safeExprRange(expr, hcl.Range{}))
		return
	}
	bigVal := value.AsBigFloat()
	if bigVal.Cmp(big.NewFloat(0)) < 0 || bigVal.Cmp(big.NewFloat(1)) > 0 {
		c.add(nerv003Code, "Out-of-range "+name, name+" must be between 0 and 1", safeExprRange(expr, hcl.Range{}))
	}
}

func (c *gateChecker) requireFiniteNumber(expr hcl.Expression, name string, fallback hcl.Range) {
	if _, ok := c.staticNumber(expr); !ok {
		c.add(nerv003Code, "Invalid "+name, name+" must be a static finite number", safeExprRange(expr, fallback))
	}
}

func (c *gateChecker) requireBandBounds(lowExpr, highExpr hcl.Expression, fallback hcl.Range) {
	low, lowOK := c.staticNumber(lowExpr)
	high, highOK := c.staticNumber(highExpr)
	if !lowOK {
		c.add(nerv003Code, "Invalid low bound", "low must be a static finite number", safeExprRange(lowExpr, fallback))
		return
	}
	if !highOK {
		c.add(nerv003Code, "Invalid high bound", "high must be a static finite number", safeExprRange(highExpr, fallback))
		return
	}
	lowBig := low.AsBigFloat()
	highBig := high.AsBigFloat()
	if lowBig.Cmp(big.NewFloat(0)) < 0 {
		c.add(nerv003Code, "Out-of-range low bound", "low must be between 0 and 1", safeExprRange(lowExpr, fallback))
	}
	if highBig.Cmp(big.NewFloat(1)) > 0 {
		c.add(nerv003Code, "Out-of-range high bound", "high must be between 0 and 1", safeExprRange(highExpr, fallback))
	}
	if lowBig.Cmp(highBig) >= 0 {
		c.add(nerv003Code, "Invalid band bounds", "low must be strictly less than high", safeExprRange(highExpr, fallback))
	}
}

func (c *gateChecker) checkMatchAnswerArgs(optsExpr, casesExpr hcl.Expression) {
	c.checkMatchAnswerOpts(optsExpr)
	c.checkMatchAnswerCases(casesExpr)
}

func (c *gateChecker) checkMatchAnswerOpts(expr hcl.Expression) {
	if value, ok := c.constantValue(expr); ok {
		elements, ok := objectElements(value)
		if !ok {
			c.add(nerv003Code, "Invalid match_answer opts", "match_answer opts must be a static object", safeExprRange(expr, hcl.Range{}))
			return
		}
		if minProb, exists := elements["min_prob"]; exists {
			c.validateMatchMinProbValue(minProb, expr)
		}
		return
	}
	c.checkMatchAnswerOptsExpr(expr, make(map[string]struct{}))
}

type matchOptsThreshold struct {
	hasMinProb bool
	minProb    cty.Value
}

func (c *gateChecker) checkMatchAnswerOptsExpr(expr hcl.Expression, seen map[string]struct{}) (matchOptsThreshold, bool) {
	expr = unwrapParenthesesExpr(expr)
	if expr == nil {
		c.add(nerv003Code, "Invalid match_answer opts", "match_answer opts must be a static object", hcl.Range{})
		return matchOptsThreshold{}, false
	}
	switch e := expr.(type) {
	case *hclsyntax.ObjectConsExpr:
		return c.checkMatchAnswerOptsLiteral(e)
	case *hclsyntax.ConditionalExpr:
		if cond, ok := c.constantValue(e.Condition); ok && cond.Type().Equals(cty.Bool) {
			if cond.True() {
				return c.checkMatchAnswerOptsExpr(e.TrueResult, seen)
			}
			return c.checkMatchAnswerOptsExpr(e.FalseResult, seen)
		}
		trueThreshold, trueOK := c.checkMatchAnswerOptsExpr(e.TrueResult, seen)
		falseThreshold, falseOK := c.checkMatchAnswerOptsExpr(e.FalseResult, seen)
		if !trueOK || !falseOK {
			return matchOptsThreshold{}, false
		}
		if trueThreshold.hasMinProb != falseThreshold.hasMinProb ||
			(trueThreshold.hasMinProb && trueThreshold.minProb.AsBigFloat().Cmp(falseThreshold.minProb.AsBigFloat()) != 0) {
			c.add(nerv003Code, "Invalid match_answer opts", "match_answer opts must use the same static min_prob in every conditional branch", safeExprRange(expr, hcl.Range{}))
			return matchOptsThreshold{}, false
		}
		return trueThreshold, true
	case *hclsyntax.ScopeTraversalExpr:
		name, ok := matchOptsLocalAlias(e.Traversal)
		if !ok {
			c.add(nerv003Code, "Invalid match_answer opts", "match_answer opts must be a static object", safeExprRange(expr, hcl.Range{}))
			return matchOptsThreshold{}, false
		}
		if _, cycle := seen[name]; cycle {
			c.add(nerv003Code, "Invalid match_answer opts", "match_answer opts must be a static object", safeExprRange(expr, hcl.Range{}))
			return matchOptsThreshold{}, false
		}
		seen[name] = struct{}{}
		threshold, ok := c.checkMatchAnswerOptsExpr(c.sym.localExprs[name], seen)
		delete(seen, name)
		return threshold, ok
	default:
		c.add(nerv003Code, "Invalid match_answer opts", "match_answer opts must be a static object", safeExprRange(expr, hcl.Range{}))
		return matchOptsThreshold{}, false
	}
}

func (c *gateChecker) checkMatchAnswerOptsLiteral(obj *hclsyntax.ObjectConsExpr) (matchOptsThreshold, bool) {
	threshold := matchOptsThreshold{}
	valid := true
	for _, item := range obj.Items {
		key, ok := staticObjectKey(item.KeyExpr)
		if !ok {
			c.add(nerv003Code, "Invalid match_answer opts key", "match_answer opts keys must be static strings", item.KeyExpr.Range())
			valid = false
			continue
		}
		if key != "min_prob" {
			continue
		}
		value, ok := c.staticNumber(item.ValueExpr)
		if !ok {
			c.add(nerv003Code, "Invalid min_prob", "min_prob must be a static finite number", safeExprRange(item.ValueExpr, hcl.Range{}))
			valid = false
			continue
		}
		if !c.validateMatchMinProbRange(value, item.ValueExpr) {
			valid = false
			continue
		}
		threshold.hasMinProb = true
		threshold.minProb = value
	}
	return threshold, valid
}

func matchOptsLocalAlias(traversal hcl.Traversal) (string, bool) {
	if len(traversal) != 2 {
		return "", false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != "local" {
		return "", false
	}
	return traversalAttr(traversal, 1)
}

func (c *gateChecker) validateMatchMinProbValue(minProb cty.Value, expr hcl.Expression) {
	if minProb.IsNull() || !minProb.IsKnown() || !minProb.Type().Equals(cty.Number) || minProb.AsBigFloat().IsInf() {
		c.add(nerv003Code, "Invalid min_prob", "min_prob must be a static finite number", safeExprRange(expr, hcl.Range{}))
		return
	}
	c.validateMatchMinProbRange(minProb, expr)
}

func (c *gateChecker) validateMatchMinProbRange(minProb cty.Value, expr hcl.Expression) bool {
	bigVal := minProb.AsBigFloat()
	if bigVal.Cmp(big.NewFloat(0)) < 0 || bigVal.Cmp(big.NewFloat(1)) > 0 {
		c.add(nerv003Code, "Out-of-range min_prob", "min_prob must be between 0 and 1", safeExprRange(expr, hcl.Range{}))
		return false
	}
	return true
}

func (c *gateChecker) checkMatchAnswerCases(expr hcl.Expression) {
	expr = unwrapParenthesesExpr(expr)
	obj, ok := expr.(*hclsyntax.ObjectConsExpr)
	if !ok {
		c.add(nerv003Code, "Invalid match_answer cases", "match_answer cases must be a static object literal", safeExprRange(expr, hcl.Range{}))
		return
	}
	foundUncertain := false
	for _, item := range obj.Items {
		key, ok := staticObjectKey(item.KeyExpr)
		if !ok {
			c.add(nerv003Code, "Invalid match_answer cases key", "match_answer cases keys must be static strings", item.KeyExpr.Range())
			continue
		}
		if key == "uncertain" {
			foundUncertain = true
		}
	}
	if !foundUncertain {
		c.add(nerv003Code, "Missing uncertain branch", "match_answer cases must explicitly declare uncertain", expr.Range())
	}
}

func safeExprRange(expr hcl.Expression, fallback hcl.Range) hcl.Range {
	if expr == nil {
		return fallback
	}
	return expr.Range()
}

func walkExprChildren(expr hcl.Expression, visit func(hcl.Expression)) {
	switch e := expr.(type) {
	case *hclsyntax.ParenthesesExpr:
		visit(e.Expression)
	case *hclsyntax.RelativeTraversalExpr:
		visit(e.Source)
	case *hclsyntax.FunctionCallExpr:
		for _, arg := range e.Args {
			visit(arg)
		}
	case *hclsyntax.ConditionalExpr:
		visit(e.Condition)
		visit(e.TrueResult)
		visit(e.FalseResult)
	case *hclsyntax.IndexExpr:
		visit(e.Collection)
		visit(e.Key)
	case *hclsyntax.UnaryOpExpr:
		visit(e.Val)
	case *hclsyntax.BinaryOpExpr:
		visit(e.LHS)
		visit(e.RHS)
	case *hclsyntax.TemplateExpr:
		for _, part := range e.Parts {
			visit(part)
		}
	case *hclsyntax.TemplateWrapExpr:
		visit(e.Wrapped)
	case *hclsyntax.TemplateJoinExpr:
		visit(e.Tuple)
	case *hclsyntax.TupleConsExpr:
		for _, item := range e.Exprs {
			visit(item)
		}
	case *hclsyntax.ObjectConsExpr:
		for _, item := range e.Items {
			if key, ok := item.KeyExpr.(*hclsyntax.ObjectConsKeyExpr); ok {
				if key.ForceNonLiteral || hcl.ExprAsKeyword(key.Wrapped) == "" {
					visit(key.Wrapped)
				}
			} else {
				visit(item.KeyExpr)
			}
			visit(item.ValueExpr)
		}
	case *hclsyntax.ForExpr:
		visit(e.CollExpr)
		visit(e.KeyExpr)
		visit(e.ValExpr)
		visit(e.CondExpr)
	case *hclsyntax.SplatExpr:
		visit(e.Source)
		visit(e.Each)
	}
}

func (c *gateChecker) walkScopedExpr(ctx scopeContext, expr hcl.Expression, visit func(scopeContext, hcl.Expression) bool) {
	if expr == nil || !visit(ctx, expr) {
		return
	}
	if forExpr, ok := expr.(*hclsyntax.ForExpr); ok {
		collType := c.infer(ctx, forExpr.CollExpr)
		c.walkScopedExpr(ctx, forExpr.CollExpr, visit)
		loopCtx := withLoopBindings(ctx, collType, forExpr.KeyVar, forExpr.ValVar)
		c.walkScopedExpr(loopCtx, forExpr.KeyExpr, visit)
		c.walkScopedExpr(loopCtx, forExpr.ValExpr, visit)
		c.walkScopedExpr(loopCtx, forExpr.CondExpr, visit)
		return
	}
	walkExprChildren(expr, func(child hcl.Expression) {
		c.walkScopedExpr(ctx, child, visit)
	})
}

type signalBoundary struct {
	gateGroups map[string]struct{}
	hasRaw     bool
}

func (b *signalBoundary) addGate(name string) {
	if name == "" {
		b.hasRaw = true
		return
	}
	if b.gateGroups == nil {
		b.gateGroups = make(map[string]struct{})
	}
	b.gateGroups[name] = struct{}{}
}

func (b *signalBoundary) markRaw() {
	b.hasRaw = true
}

func (b *signalBoundary) merge(other signalBoundary) {
	if other.hasRaw {
		b.hasRaw = true
	}
	for name := range other.gateGroups {
		b.addGate(name)
	}
}

func (b signalBoundary) exemptsCrossSignal() bool {
	return !b.hasRaw && len(b.gateGroups) == 1
}

func (c *gateChecker) exprBoundary(ctx scopeContext, expr hcl.Expression) signalBoundary {
	return c.exprBoundaryWithSeen(ctx, expr, make(map[string]struct{}))
}

func (c *gateChecker) exprBoundaryWithSeen(ctx scopeContext, expr hcl.Expression, seen map[string]struct{}) signalBoundary {
	var out signalBoundary
	c.walkExprBoundary(ctx, expr, seen, nil, &out)
	return out
}

func (c *gateChecker) walkExprBoundary(ctx scopeContext, expr hcl.Expression, seen, loopVars map[string]struct{}, out *signalBoundary) {
	if expr == nil {
		return
	}
	expr = unwrapParenthesesExpr(expr)
	switch e := expr.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		if _, shadowed := loopVars[e.Traversal.RootName()]; shadowed {
			return
		}
		out.merge(c.traversalBoundary(ctx, e.Traversal, seen))
	case *hclsyntax.RelativeTraversalExpr:
		if gateName, fieldName, ok := indexedGateFieldAccess(e.Source, e.Traversal); ok {
			out.merge(c.gateFieldBoundary(gateName, fieldName, seen))
			c.walkGateObjectKeys(ctx, e.Source, seen, loopVars, out)
			return
		}
		c.walkExprBoundary(ctx, e.Source, seen, loopVars, out)
	case *hclsyntax.IndexExpr:
		if gateName, fieldName, ok := indexedGateIndexAccess(e.Collection, e.Key); ok {
			out.merge(c.gateFieldBoundary(gateName, fieldName, seen))
			c.walkGateObjectKeys(ctx, e.Collection, seen, loopVars, out)
			c.walkExprBoundary(ctx, e.Key, seen, loopVars, out)
			return
		}
		c.walkExprBoundary(ctx, e.Collection, seen, loopVars, out)
		c.walkExprBoundary(ctx, e.Key, seen, loopVars, out)
	case *hclsyntax.ForExpr:
		c.walkExprBoundary(ctx, e.CollExpr, seen, loopVars, out)
		inner := make(map[string]struct{}, len(loopVars)+2)
		for name := range loopVars {
			inner[name] = struct{}{}
		}
		if e.KeyVar != "" {
			inner[e.KeyVar] = struct{}{}
		}
		if e.ValVar != "" {
			inner[e.ValVar] = struct{}{}
		}
		c.walkExprBoundary(ctx, e.KeyExpr, seen, inner, out)
		c.walkExprBoundary(ctx, e.ValExpr, seen, inner, out)
		c.walkExprBoundary(ctx, e.CondExpr, seen, inner, out)
	default:
		walkExprChildren(expr, func(child hcl.Expression) {
			c.walkExprBoundary(ctx, child, seen, loopVars, out)
		})
	}
}

func indexedGateFieldAccess(source hcl.Expression, steps hcl.Traversal) (string, string, bool) {
	gateName, _, isGate := gateObjectSource(source)
	if !isGate || len(steps) == 0 {
		return "", "", false
	}
	fieldName, ok := traversalStepField(steps[0])
	if !ok {
		return "", "", false
	}
	return gateName, fieldName, true
}

func indexedGateIndexAccess(collection, key hcl.Expression) (string, string, bool) {
	gateName, _, isGate := gateObjectSource(collection)
	if !isGate {
		return "", "", false
	}
	fieldName, ok := evalStaticString(key)
	if !ok {
		return "", "", false
	}
	return gateName, fieldName, true
}

func (c *gateChecker) walkGateObjectKeys(ctx scopeContext, expr hcl.Expression, seen, loopVars map[string]struct{}, out *signalBoundary) {
	expr = unwrapParenthesesExpr(expr)
	index, ok := expr.(*hclsyntax.IndexExpr)
	if !ok {
		return
	}
	if _, _, isGate := gateObjectSource(index.Collection); isGate {
		c.walkGateObjectKeys(ctx, index.Collection, seen, loopVars, out)
	}
	c.walkExprBoundary(ctx, index.Key, seen, loopVars, out)
}

func (c *gateChecker) traversalBoundary(ctx scopeContext, traversal hcl.Traversal, seen map[string]struct{}) signalBoundary {
	root, ok := traversalRootName(traversal)
	if !ok {
		return rawSignalBoundary()
	}
	switch root {
	case "secret":
		// Secret references are credentials, not signal inputs; they do not
		// widen a reflex/action signal boundary for NERV002.
		return signalBoundary{}
	case "gate":
		return c.gateTraversalBoundary(traversal, seen)
	case "self":
		return boundGateBoundary(ctx.boundGate)
	case "local":
		return c.localTraversalBoundary(traversal, seen)
	case "timeout":
		return c.timeoutTraversalBoundary(traversal)
	case "judge":
		return c.judgeTraversalBoundary(traversal)
	case "task":
		return c.taskTraversalBoundary(traversal)
	case "reflex":
		return c.reflexTraversalBoundary(traversal)
	case "neuron":
		return c.neuronTraversalBoundary(traversal)
	default:
		return c.identifierBoundary(ctx, traversal, root, seen)
	}
}

func rawSignalBoundary() signalBoundary {
	var out signalBoundary
	out.markRaw()
	return out
}

func traversalRootName(traversal hcl.Traversal) (string, bool) {
	if len(traversal) == 0 {
		return "", false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return "", false
	}
	return root.Name, true
}

func (c *gateChecker) gateTraversalBoundary(traversal hcl.Traversal, seen map[string]struct{}) signalBoundary {
	gateName, ok := traversalAttr(traversal, 1)
	if !ok {
		return rawSignalBoundary()
	}
	fieldName, ok := traversalAttr(traversal, 2)
	if !ok && len(traversal) >= 4 {
		if _, isIndex := traversal[2].(hcl.TraverseIndex); isIndex {
			fieldName, ok = traversalAttr(traversal, 3)
		}
	}
	if !ok {
		return rawSignalBoundary()
	}
	return c.gateFieldBoundary(gateName, fieldName, seen)
}

func boundGateBoundary(name string) signalBoundary {
	var out signalBoundary
	if name == "" {
		out.markRaw()
		return out
	}
	out.addGate(name)
	return out
}

func (c *gateChecker) localTraversalBoundary(traversal hcl.Traversal, seen map[string]struct{}) signalBoundary {
	localName, ok := traversalAttr(traversal, 1)
	if !ok {
		return rawSignalBoundary()
	}
	return c.localBoundary(localName, seen)
}

func (c *gateChecker) timeoutTraversalBoundary(traversal hcl.Traversal) signalBoundary {
	name, ok := traversalAttr(traversal, 1)
	if !ok {
		return rawSignalBoundary()
	}
	if info := c.sym.timeouts[name]; info != nil {
		return boundGateBoundary(info.boundGate)
	}
	return rawSignalBoundary()
}

func (c *gateChecker) judgeTraversalBoundary(traversal hcl.Traversal) signalBoundary {
	typeName, typeOK := traversalAttr(traversal, 1)
	name, nameOK := traversalAttr(traversal, 2)
	if !typeOK || !nameOK {
		return rawSignalBoundary()
	}
	if info := c.sym.judges["judge."+typeName+"."+name]; info != nil {
		return boundGateBoundary(info.upstream.boundGate)
	}
	return rawSignalBoundary()
}

func (c *gateChecker) taskTraversalBoundary(traversal hcl.Traversal) signalBoundary {
	typeName, typeOK := traversalAttr(traversal, 1)
	name, nameOK := traversalAttr(traversal, 2)
	if !typeOK || !nameOK {
		return rawSignalBoundary()
	}
	if info := c.sym.tasks["task."+typeName+"."+name]; info != nil {
		return boundGateBoundary(info.upstream.boundGate)
	}
	return rawSignalBoundary()
}

func (c *gateChecker) reflexTraversalBoundary(traversal hcl.Traversal) signalBoundary {
	typeName, typeOK := traversalAttr(traversal, 1)
	name, nameOK := traversalAttr(traversal, 2)
	if !typeOK || !nameOK {
		return rawSignalBoundary()
	}
	if info := c.sym.reflexes["reflex."+typeName+"."+name]; info != nil {
		return boundGateBoundary(info.upstream.boundGate)
	}
	return rawSignalBoundary()
}

func (c *gateChecker) neuronTraversalBoundary(traversal hcl.Traversal) signalBoundary {
	name, ok := traversalAttr(traversal, 1)
	if !ok || c.sym.neurons[name] == nil {
		return rawSignalBoundary()
	}
	var out signalBoundary
	out.addGate("neuron:" + name)
	return out
}

func (c *gateChecker) identifierBoundary(ctx scopeContext, _ hcl.Traversal, name string, seen map[string]struct{}) signalBoundary {
	if ctx.gateName != "" && c.gateHasField(ctx.gateName, name) {
		return c.gateFieldBoundary(ctx.gateName, name, seen)
	}
	return rawSignalBoundary()
}

func (c *gateChecker) gateFieldBoundary(gateName, fieldName string, seen map[string]struct{}) signalBoundary {
	gate := c.sym.gates[gateName]
	if gate == nil {
		return rawSignalBoundary()
	}
	if _, isMerge := gate.mergeExprs[fieldName]; isMerge {
		var out signalBoundary
		out.addGate(gateName)
		return out
	}
	expr, isDerived := gate.derivedExprs[fieldName]
	if !isDerived {
		if _, exists := gate.fields[fieldName]; exists {
			var out signalBoundary
			out.addGate(gateName)
			return out
		}
		return rawSignalBoundary()
	}
	key := "gate:" + gateName + ":" + fieldName
	if _, cycle := seen[key]; cycle {
		return rawSignalBoundary()
	}
	seen[key] = struct{}{}
	out := c.exprBoundaryWithSeen(scopeContext{gateName: gateName, section: "derived", gateFields: gate.fields}, expr, seen)
	delete(seen, key)
	return out
}

func (c *gateChecker) localBoundary(name string, seen map[string]struct{}) signalBoundary {
	if _, ok := seen[name]; ok {
		var out signalBoundary
		out.markRaw()
		return out
	}
	expr := c.sym.localExprs[name]
	if expr == nil {
		var out signalBoundary
		out.markRaw()
		return out
	}
	seen[name] = struct{}{}
	out := c.exprBoundaryWithSeen(scopeContext{}, expr, seen)
	delete(seen, name)
	return out
}

func (c *gateChecker) gateHasField(gateName, fieldName string) bool {
	gate := c.sym.gates[gateName]
	if gate == nil {
		return false
	}
	_, ok := gate.fields[fieldName]
	return ok
}

type sourceSet struct {
	seen map[string]struct{}
}

func newSourceSet() *sourceSet {
	return &sourceSet{seen: make(map[string]struct{})}
}

func (s *sourceSet) addStrings(sources []string) {
	for _, source := range sources {
		if source != "" {
			s.seen[source] = struct{}{}
		}
	}
}

func (s *sourceSet) addType(st StaticType) {
	s.addStrings(st.SourceSignals)
}

func (s *sourceSet) overflow() bool {
	return len(s.seen) > 1
}

func sortedExternalBlocks(blocks []ExternalBlock) []ExternalBlock {
	out := slices.Clone(blocks)
	slices.SortFunc(out, func(a, b ExternalBlock) int {
		return strings.Compare(a.Address(), b.Address())
	})
	return out
}

func sortedGateBlocks(gates []GateBlock) []GateBlock {
	out := slices.Clone(gates)
	slices.SortFunc(out, func(a, b GateBlock) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func sortedGateSlots(slots []GateOnSlot) []GateOnSlot {
	out := slices.Clone(slots)
	slices.SortFunc(out, func(a, b GateOnSlot) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func sortedTimeoutBlocks(timeouts []TimeoutBlock) []TimeoutBlock {
	out := slices.Clone(timeouts)
	slices.SortFunc(out, func(a, b TimeoutBlock) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func sortedNeuronBlocks(neurons []NeuronBlock) []NeuronBlock {
	out := slices.Clone(neurons)
	slices.SortFunc(out, func(a, b NeuronBlock) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func sortedNeuronInputs(inputs []NeuronInput) []NeuronInput {
	out := slices.Clone(inputs)
	slices.SortFunc(out, func(a, b NeuronInput) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func sortedNeuronEmits(emits []NeuronEmit) []NeuronEmit {
	out := slices.Clone(emits)
	slices.SortFunc(out, func(a, b NeuronEmit) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func sortGateDiagnostics(diags hcl.Diagnostics) {
	slices.SortStableFunc(diags, compareGateDiagnostics)
}

func compareGateDiagnostics(a, b *hcl.Diagnostic) int {
	aRange, bRange := diagnosticRange(a), diagnosticRange(b)
	if diff := strings.Compare(aRange.Filename, bRange.Filename); diff != 0 {
		return diff
	}
	if diff := aRange.Start.Byte - bRange.Start.Byte; diff != 0 {
		return diff
	}
	if diff := aRange.End.Byte - bRange.End.Byte; diff != 0 {
		return diff
	}
	if diff := strings.Compare(a.Summary, b.Summary); diff != 0 {
		return diff
	}
	return strings.Compare(a.Detail, b.Detail)
}

func diagnosticRange(diag *hcl.Diagnostic) hcl.Range {
	if diag == nil || diag.Subject == nil {
		return hcl.Range{}
	}
	return *diag.Subject
}
