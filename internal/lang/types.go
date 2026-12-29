package lang

import (
	"fmt"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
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
	shape         *typeShape
	projection    *projectionContext
}

type projectionContext struct {
	lifecycle LifecycleKind
	sources   []string
}

type typeShape struct {
	fields  map[string]StaticType
	elems   []StaticType
	dynamic bool
}

// EvalScope identifies the trigger or the gate section supplying contextual bindings.
// Its zero value has no contextual bindings. Gate is the block name; Section is
// "merge", "derived", or "gc.when" when evaluating that section's expressions.
type EvalScope struct {
	On      hcl.Expression
	Gate    string
	Section string
}

type inferred struct {
	st StaticType
	ns *namespace
}

type nsKind int

const (
	nsNone nsKind = iota
	nsSelfEvent
	nsSelfResult
	nsGate
	nsGateIndexed
	nsSignal
	nsJudge
	nsTask
	nsReflex
	nsTimeout
	nsNeuron
	nsNeuronFired
	nsOnSlot
)

type namespace struct {
	kind         nsKind
	fields       map[string]StaticType
	gate         *gateInfo
	gateIndexed  bool
	sources      []string
	indexSources []string
	event        StaticType
	emits        map[string]map[string]StaticType
}

type signalInfo struct {
	address string
	fields  map[string]StaticType
	self    StaticType
}

type judgeInfo struct {
	address   string
	onExpr    hcl.Expression
	rng       hcl.Range
	fields    map[string]StaticType
	completed StaticType
	upstream  triggerInfo
	sources   []string
}

type taskInfo struct {
	address   string
	onExpr    hcl.Expression
	rng       hcl.Range
	outputs   map[string]StaticType
	succeeded StaticType
	upstream  triggerInfo
	sources   []string
}

type reflexInfo struct {
	address   string
	onExpr    hcl.Expression
	rng       hcl.Range
	receipt   map[string]StaticType
	succeeded StaticType
	upstream  triggerInfo
	sources   []string
}

type gateSlotInfo struct {
	fromExpr hcl.Expression
	keyExpr  hcl.Expression
	whenExpr hcl.Expression
	fromType StaticType
	fields   map[string]StaticType
	sources  []string
}

type gateInfo struct {
	name         string
	rng          hcl.Range
	keyBy        KeyType
	slotNames    []string
	slots        map[string]*gateSlotInfo
	mergeExprs   map[string]hcl.Expression
	derivedExprs map[string]hcl.Expression
	gc           *GateGCSpec
	fields       map[string]StaticType
	sources      []string
}

type timeoutInfo struct {
	name        string
	rng         hcl.Range
	whileExpr   hcl.Expression
	boundGate   string
	keyType     cty.Type
	keySources  []string
	expired     StaticType
	eventFields map[string]StaticType
	sources     []string
}

type neuronInfo struct {
	name      string
	rng       hcl.Range
	keyType   cty.Type
	inputs    []NeuronInput
	emitOrder []string
	emitAttrs map[string]map[string]hcl.Expression
	emits     map[string]map[string]StaticType
	sources   []string
}

type triggerInfo struct {
	hasKey        bool
	keyType       cty.Type
	keySources    []string
	boundGate     string
	hasEvent      bool
	eventFields   map[string]StaticType
	eventSources  []string
	hasResult     bool
	resultFields  map[string]StaticType
	resultSources []string
	sources       []string
}

// SymbolTable is the module's static symbol index.
type SymbolTable struct {
	signals    map[string]*signalInfo
	judges     map[string]*judgeInfo
	tasks      map[string]*taskInfo
	reflexes   map[string]*reflexInfo
	gates      map[string]*gateInfo
	timeouts   map[string]*timeoutInfo
	neurons    map[string]*neuronInfo
	locals     map[string]StaticType
	localExprs map[string]hcl.Expression
}

type resolveStatus int

const (
	resolveUnvisited resolveStatus = iota
	resolveVisiting
	resolveDone
)

type builder struct {
	sym    *SymbolTable
	diags  hcl.Diagnostics
	status map[string]resolveStatus
	stack  []string
}

type scopeContext struct {
	hasKey        bool
	keyType       cty.Type
	keySources    []string
	hasEvent      bool
	eventFields   map[string]StaticType
	eventSources  []string
	hasResult     bool
	resultFields  map[string]StaticType
	resultSources []string
	boundGate     string

	locals map[string]StaticType

	gateName     string
	section      string
	onSlots      map[string]*gateSlotInfo
	gateFields   map[string]StaticType
	forbidSignal bool
	forbidSelf   bool
	forbidOn     bool
}

// DecodeLocals extracts module locals from raw or Golden-normalized blocks.
func DecodeLocals(blocks []*golden.HclBlock) (map[string]hcl.Expression, hcl.Diagnostics) {
	locals := make(map[string]hcl.Expression)
	var diags hcl.Diagnostics
	for _, block := range blocks {
		if block == nil || block.Block == nil {
			continue
		}
		switch block.Type {
		case "locals":
			diags = append(diags, decodeRawLocalsBlock(block, locals)...)
		case "local":
			diags = append(diags, decodeNormalizedLocalBlock(block, locals)...)
		}
	}
	return locals, diags
}

func decodeRawLocalsBlock(block *golden.HclBlock, locals map[string]hcl.Expression) hcl.Diagnostics {
	var diags hcl.Diagnostics
	if len(block.Labels) != 0 {
		diags = append(diags, diagnosticError(
			"Invalid locals block labels",
			"locals block must not have labels",
			rangePtr(blockSubjectRange(block)),
		))
	}
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported locals nested block",
			fmt.Sprintf("locals block does not accept nested block %q", nested.Type),
			rangePtr(blockSubjectRange(nested)),
		))
	}
	if diags.HasErrors() {
		return diags
	}
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		attr := attrs[name]
		if attr == nil || attr.Expr == nil {
			continue
		}
		diags = append(diags, claimLocal(name, attr.Expr, attrSubject(attr), locals)...)
	}
	return diags
}

func decodeNormalizedLocalBlock(block *golden.HclBlock, locals map[string]hcl.Expression) hcl.Diagnostics {
	var diags hcl.Diagnostics
	if len(block.Labels) != 2 || block.Labels[0] != "" || strings.TrimSpace(block.Labels[1]) == "" {
		diags = append(diags, diagnosticError(
			"Invalid local block labels",
			"normalized local block must declare labels [\"\", <name>]",
			rangePtr(blockSubjectRange(block)),
		))
	}
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported local nested block",
			fmt.Sprintf("local block does not accept nested block %q", nested.Type),
			rangePtr(blockSubjectRange(nested)),
		))
	}
	if diags.HasErrors() {
		return diags
	}
	attrs := block.Attributes()
	valueAttr, ok := attrs["value"]
	if !ok || valueAttr == nil || valueAttr.Expr == nil || len(attrs) != 1 {
		diags = append(diags, diagnosticError(
			"Invalid local block attributes",
			"local block must declare exactly one value attribute",
			rangePtr(blockSubjectRange(block)),
		))
		return diags
	}
	return claimLocal(block.Labels[1], valueAttr.Expr, attrSubject(valueAttr), locals)
}

func claimLocal(name string, expr hcl.Expression, subject hcl.Range, locals map[string]hcl.Expression) hcl.Diagnostics {
	if _, exists := locals[name]; exists {
		return hcl.Diagnostics{diagnosticError(
			"Duplicate local declaration",
			fmt.Sprintf("local %q is declared more than once", name),
			rangePtr(subject),
		)}
	}
	locals[name] = expr
	return nil
}

func attrSubject(attr *golden.HclAttribute) hcl.Range {
	if attr.SrcRange.End.Byte > attr.SrcRange.Start.Byte && attr.SrcRange.Filename != "" {
		return attr.SrcRange
	}
	if attr.Expr != nil {
		return attr.Expr.Range()
	}
	return hcl.Range{}
}

func blockSubjectRange(block *golden.HclBlock) hcl.Range {
	if block == nil {
		return hcl.Range{}
	}
	if r := hclBlockRange(block); r.End.Byte > r.Start.Byte && r.Filename != "" {
		return r
	}
	if block.Body != nil && block.Body.SrcRange.End.Byte > block.Body.SrcRange.Start.Byte {
		return block.Body.SrcRange
	}
	return hcl.Range{}
}

// BuildSymbolTable registers module symbols and resolves their dependencies.
func BuildSymbolTable(ext ExternalBlocks, kern KernelBlocks, locals map[string]hcl.Expression) (*SymbolTable, hcl.Diagnostics) {
	sym := &SymbolTable{
		signals:    make(map[string]*signalInfo),
		judges:     make(map[string]*judgeInfo),
		tasks:      make(map[string]*taskInfo),
		reflexes:   make(map[string]*reflexInfo),
		gates:      make(map[string]*gateInfo),
		timeouts:   make(map[string]*timeoutInfo),
		neurons:    make(map[string]*neuronInfo),
		locals:     make(map[string]StaticType),
		localExprs: make(map[string]hcl.Expression, len(locals)),
	}
	for name, expr := range locals {
		sym.localExprs[name] = expr
	}
	b := &builder{sym: sym, status: make(map[string]resolveStatus)}
	b.registerSignals(ext.Signals)
	b.registerJudges(ext.Judges)
	b.registerTasks(ext.Tasks)
	b.registerReflexes(ext.Reflexes)
	b.registerGates(kern.Gates)
	b.registerTimeouts(kern.Timeouts)
	b.registerNeurons(kern.Neurons)
	b.resolveAll()
	return sym, b.diags
}

func (b *builder) registerSignals(signals []ExternalBlock) {
	for _, signal := range signals {
		addr := signal.Address()
		fields := make(map[string]StaticType, len(signal.Schema.Outputs))
		for _, name := range sortedCtyTypeKeys(signal.Schema.Outputs) {
			fields[name] = StaticType{
				Lifecycle:     LifecycleEvent,
				CtyType:       normalizeCtyType(signal.Schema.Outputs[name]),
				SourceSignals: []string{addr},
			}
		}
		b.sym.signals[addr] = &signalInfo{
			address: addr,
			fields:  fields,
			self: StaticType{
				Lifecycle:     LifecycleEvent,
				CtyType:       objectTypeFromFields(fields),
				SourceSignals: []string{addr},
			},
		}
	}
}

func (b *builder) registerJudges(judges []ExternalBlock) {
	for _, judge := range judges {
		addr := judge.Address()
		fields := make(map[string]StaticType)
		for _, name := range sortedCtyTypeKeys(judge.Schema.Outputs) {
			fields[name] = StaticType{
				Lifecycle: LifecycleResult,
				Answer:    judge.Schema.OutputAnswers[name],
				CtyType:   normalizeCtyType(judge.Schema.Outputs[name]),
			}
		}
		for _, name := range sortedAnswerKindKeys(judge.Schema.OutputAnswers) {
			if _, exists := fields[name]; exists {
				continue
			}
			fields[name] = StaticType{
				Lifecycle: LifecycleResult,
				Answer:    judge.Schema.OutputAnswers[name],
				CtyType:   cty.DynamicPseudoType,
			}
		}
		if judge.Schema.DynamicAnswerAttr != "" {
			b.diags = append(b.diags, registerJudgeDynamicAnswers(judge, fields)...)
		}
		b.sym.judges[addr] = &judgeInfo{
			address: addr,
			onExpr:  judge.OnExpr,
			rng:     judge.Range,
			fields:  fields,
		}
	}
}

func registerJudgeDynamicAnswers(judge ExternalBlock, fields map[string]StaticType) hcl.Diagnostics {
	attrName := judge.Schema.DynamicAnswerAttr
	expr, ok := judge.Attrs[attrName]
	if !ok || expr == nil {
		return hcl.Diagnostics{diagnosticError(
			"Missing dynamic answer attribute",
			fmt.Sprintf("%s declares dynamic answer attribute %q but does not set it", judge.Address(), attrName),
			rangePtr(judge.Range),
		)}
	}
	obj, ok := unwrapParenthesesExpr(expr).(*hclsyntax.ObjectConsExpr)
	if !ok {
		return hcl.Diagnostics{diagnosticError(
			"Invalid dynamic answer attribute",
			fmt.Sprintf("%s dynamic answer attribute %q must be a static object literal", judge.Address(), attrName),
			rangePtr(expr.Range()),
		)}
	}
	seen := make(map[string]struct{}, len(obj.Items))
	var diags hcl.Diagnostics
	for _, item := range obj.Items {
		key, ok := staticObjectKey(item.KeyExpr)
		if !ok {
			diags = append(diags, diagnosticError(
				"Invalid dynamic answer key",
				fmt.Sprintf("%s dynamic answer attribute %q keys must be static string literals", judge.Address(), attrName),
				rangePtr(item.KeyExpr.Range()),
			))
			continue
		}
		if _, dup := seen[key]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate dynamic answer key",
				fmt.Sprintf("%s repeats dynamic answer key %q", judge.Address(), key),
				rangePtr(item.KeyExpr.Range()),
			))
			continue
		}
		if _, conflict := fields[key]; conflict {
			diags = append(diags, diagnosticError(
				"Duplicate dynamic answer key",
				fmt.Sprintf("%s dynamic answer key %q conflicts with a declared output", judge.Address(), key),
				rangePtr(item.KeyExpr.Range()),
			))
			continue
		}
		seen[key] = struct{}{}
		fields[key] = StaticType{
			Lifecycle: LifecycleResult,
			Answer:    judge.Schema.DynamicAnswerKind,
			CtyType:   dynamicAnswerCtyType(judge.Schema.DynamicAnswerKind),
		}
	}
	return diags
}

func dynamicAnswerCtyType(kind AnswerKind) cty.Type {
	switch kind {
	case AnswerProb, AnswerScore:
		return cty.Number
	case AnswerClass:
		return cty.String
	default:
		return cty.DynamicPseudoType
	}
}

func (b *builder) registerTasks(tasks []ExternalBlock) {
	for _, task := range tasks {
		addr := task.Address()
		outputs := make(map[string]StaticType, len(task.Schema.Outputs))
		for _, name := range sortedCtyTypeKeys(task.Schema.Outputs) {
			outputs[name] = StaticType{
				Lifecycle: LifecycleResult,
				CtyType:   normalizeCtyType(task.Schema.Outputs[name]),
			}
		}
		b.sym.tasks[addr] = &taskInfo{
			address: addr,
			onExpr:  task.OnExpr,
			rng:     task.Range,
			outputs: outputs,
		}
	}
}

func (b *builder) registerReflexes(reflexes []ExternalBlock) {
	for _, reflex := range reflexes {
		addr := reflex.Address()
		receipt := make(map[string]StaticType, len(reflex.Schema.Outputs))
		for _, name := range sortedCtyTypeKeys(reflex.Schema.Outputs) {
			receipt[name] = StaticType{
				Lifecycle: LifecycleEvent,
				CtyType:   normalizeCtyType(reflex.Schema.Outputs[name]),
			}
		}
		b.sym.reflexes[addr] = &reflexInfo{
			address: addr,
			onExpr:  reflex.OnExpr,
			rng:     reflex.Range,
			receipt: receipt,
		}
	}
}

func (b *builder) registerGates(gates []GateBlock) {
	for _, gate := range gates {
		g := &gateInfo{
			name:         gate.Name,
			rng:          gate.Range,
			keyBy:        gate.KeyBy,
			slots:        make(map[string]*gateSlotInfo, len(gate.OnSlots)),
			mergeExprs:   make(map[string]hcl.Expression, len(gate.Merge)),
			derivedExprs: make(map[string]hcl.Expression, len(gate.Derived)),
			gc:           gate.GC,
			fields:       make(map[string]StaticType),
		}
		for _, slot := range gate.OnSlots {
			g.slotNames = append(g.slotNames, slot.Name)
			g.slots[slot.Name] = &gateSlotInfo{
				fromExpr: slot.FromExpr,
				keyExpr:  slot.KeyExpr,
				whenExpr: slot.WhenExpr,
			}
		}
		for name, expr := range gate.Merge {
			g.mergeExprs[name] = expr
		}
		for name, expr := range gate.Derived {
			g.derivedExprs[name] = expr
		}
		b.sym.gates[gate.Name] = g
	}
}

func (b *builder) registerTimeouts(timeouts []TimeoutBlock) {
	for _, timeout := range timeouts {
		b.sym.timeouts[timeout.Name] = &timeoutInfo{
			name:      timeout.Name,
			rng:       timeout.Range,
			whileExpr: timeout.WhileExpr,
			eventFields: map[string]StaticType{
				"elapsed": {Lifecycle: LifecycleEvent, CtyType: cty.String},
			},
		}
	}
}

func (b *builder) registerNeurons(neurons []NeuronBlock) {
	for _, neuron := range neurons {
		n := &neuronInfo{
			name:      neuron.Name,
			rng:       neuron.Range,
			keyType:   keyTypeToCty(neuron.KeyBy),
			inputs:    neuron.Inputs,
			emitAttrs: make(map[string]map[string]hcl.Expression, len(neuron.Emits)),
			emits:     make(map[string]map[string]StaticType, len(neuron.Emits)),
		}
		for _, emit := range neuron.Emits {
			n.emitOrder = append(n.emitOrder, emit.Name)
			attrs := make(map[string]hcl.Expression, len(emit.Attrs))
			for name, expr := range emit.Attrs {
				attrs[name] = expr
			}
			n.emitAttrs[emit.Name] = attrs
			n.emits[emit.Name] = make(map[string]StaticType, len(attrs))
		}
		b.sym.neurons[neuron.Name] = n
	}
}

func (b *builder) resolveAll() {
	for _, name := range sortedExprKeys(b.sym.localExprs) {
		b.resolveLocal(name)
	}
	for _, addr := range sortedJudgeKeys(b.sym.judges) {
		b.resolveJudge(addr)
	}
	for _, addr := range sortedTaskKeys(b.sym.tasks) {
		b.resolveTask(addr)
	}
	for _, addr := range sortedReflexKeys(b.sym.reflexes) {
		b.resolveReflex(addr)
	}
	for _, name := range sortedGateKeys(b.sym.gates) {
		b.resolveGate(name)
	}
	for _, name := range sortedTimeoutKeys(b.sym.timeouts) {
		b.resolveTimeout(name)
	}
	for _, name := range sortedNeuronKeys(b.sym.neurons) {
		b.resolveNeuron(name)
	}
}

func (b *builder) begin(key string, subject hcl.Range) bool {
	switch b.status[key] {
	case resolveDone:
		return true
	case resolveVisiting:
		path := append(append([]string{}, b.stack...), key)
		b.diags = append(b.diags, diagnosticError(
			"Cyclic symbol dependency",
			fmt.Sprintf("symbol dependency cycle: %s", strings.Join(path, " -> ")),
			rangePtr(subject),
		))
		return true
	default:
		b.status[key] = resolveVisiting
		b.stack = append(b.stack, key)
		return false
	}
}

func (b *builder) end(key string) {
	b.status[key] = resolveDone
	if len(b.stack) > 0 {
		b.stack = b.stack[:len(b.stack)-1]
	}
}

func (b *builder) resolveLocal(name string) {
	expr, exists := b.sym.localExprs[name]
	if !exists {
		return
	}
	key := "local:" + name
	var rng hcl.Range
	if expr != nil {
		rng = expr.Range()
	}
	if b.begin(key, rng) {
		if _, ok := b.sym.locals[name]; !ok {
			b.sym.locals[name] = StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType}
		}
		return
	}
	if expr == nil {
		b.diags = append(b.diags, diagnosticError(
			"Missing local expression",
			fmt.Sprintf("local %q has no expression", name),
			nil,
		))
		b.sym.locals[name] = StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType}
		b.end(key)
		return
	}
	b.ensureExprDeps(expr)
	iv, ds := inferWithContext(b.sym, scopeContext{}, expr)
	b.diags = append(b.diags, ds...)
	b.sym.locals[name] = iv.st
	b.end(key)
}

func (b *builder) resolveJudge(addr string) {
	j := b.sym.judges[addr]
	if j == nil {
		return
	}
	key := "judge:" + addr
	if b.begin(key, j.rng) {
		return
	}
	if j.onExpr != nil {
		info, ds := b.resolveTrigger(j.onExpr)
		b.diags = append(b.diags, ds...)
		j.upstream = info
		j.sources = info.sources
	}
	for name, st := range j.fields {
		j.fields[name] = withSources(st, j.sources...)
	}
	j.completed = StaticType{Lifecycle: LifecycleEvent, CtyType: cty.DynamicPseudoType, SourceSignals: j.sources}
	b.end(key)
}

func (b *builder) resolveTask(addr string) {
	t := b.sym.tasks[addr]
	if t == nil {
		return
	}
	key := "task:" + addr
	if b.begin(key, t.rng) {
		return
	}
	if t.onExpr != nil {
		info, ds := b.resolveTrigger(t.onExpr)
		b.diags = append(b.diags, ds...)
		t.upstream = info
		t.sources = info.sources
	}
	for name, st := range t.outputs {
		t.outputs[name] = withSources(st, t.sources...)
	}
	t.succeeded = StaticType{Lifecycle: LifecycleEvent, CtyType: cty.DynamicPseudoType, SourceSignals: t.sources}
	b.end(key)
}

func (b *builder) resolveReflex(addr string) {
	r := b.sym.reflexes[addr]
	if r == nil {
		return
	}
	key := "reflex:" + addr
	if b.begin(key, r.rng) {
		return
	}
	if r.onExpr != nil {
		info, ds := b.resolveTrigger(r.onExpr)
		b.diags = append(b.diags, ds...)
		r.upstream = info
		r.sources = info.sources
	}
	for name, st := range r.receipt {
		r.receipt[name] = withSources(st, r.sources...)
	}
	r.succeeded = StaticType{Lifecycle: LifecycleEvent, CtyType: cty.DynamicPseudoType, SourceSignals: r.sources}
	b.end(key)
}

func (b *builder) resolveGate(name string) {
	g := b.sym.gates[name]
	if g == nil {
		return
	}
	key := "gate:" + name
	if b.begin(key, g.rng) {
		return
	}
	b.resolveGateSlots(g)
	b.resolveGateMerge(g)
	b.resolveGateDerived(g)
	b.resolveGateGC(g)
	b.end(key)
}

func (b *builder) resolveGateSlots(g *gateInfo) {
	for _, slotName := range g.slotNames {
		slot := g.slots[slotName]
		if slot == nil || slot.fromExpr == nil {
			continue
		}
		info, ds := b.resolveTrigger(slot.fromExpr)
		b.diags = append(b.diags, ds...)
		if ds.HasErrors() {
			continue
		}
		slot.fields = mergeFieldMaps(info.eventFields, info.resultFields)
		slot.sources = info.sources
		fromType, fromDS := b.inferWithTrigger(info, slot.fromExpr)
		b.diags = append(b.diags, fromDS...)
		slot.fromType = fromType
		if slot.keyExpr != nil {
			_, keyDS := b.inferWithTrigger(info, slot.keyExpr)
			b.diags = append(b.diags, keyDS...)
		}
		if slot.whenExpr != nil {
			_, whenDS := b.inferWithTrigger(info, slot.whenExpr)
			b.diags = append(b.diags, whenDS...)
		}
		g.sources = mergeSources(StaticType{SourceSignals: g.sources}, StaticType{SourceSignals: slot.sources}, fromType)
	}
}

func (b *builder) resolveGateMerge(g *gateInfo) {
	for _, name := range sortedExprKeys(g.mergeExprs) {
		expr := g.mergeExprs[name]
		inferredType, ds := b.inferExpr(EvalScope{Gate: g.name, Section: "merge"}, expr)
		b.diags = append(b.diags, ds...)
		st := StaticType{
			Lifecycle:     LifecycleState,
			Answer:        inferredType.Answer,
			CtyType:       normalizeCtyType(inferredType.CtyType),
			SourceSignals: inferredType.SourceSignals,
			shape:         inferredType.shape,
			projection:    inferredType.projection,
		}
		g.fields[name] = st
		g.sources = mergeSources(StaticType{SourceSignals: g.sources}, st)
	}
}

func (b *builder) resolveGateDerived(g *gateInfo) {
	names := sortedExprKeys(g.derivedExprs)
	if len(names) == 0 {
		return
	}
	derivedSet := make(map[string]struct{}, len(names))
	for _, name := range names {
		derivedSet[name] = struct{}{}
	}
	state := make(map[string]int, len(names))
	var stack []string
	var visit func(string)
	visit = func(name string) {
		switch state[name] {
		case 2:
			return
		case 1:
			b.reportDerivedCycle(g, name, stack)
			b.fillDerivedCycleFallback(g, stack, name)
			return
		}
		state[name] = 1
		stack = append(stack, name)
		for _, dep := range derivedDeps(g.derivedExprs[name], derivedSet) {
			if dep == name {
				b.reportDerivedCycle(g, name, []string{name})
				b.fillDerivedCycleFallback(g, []string{name}, name)
				continue
			}
			visit(dep)
		}
		stack = stack[:len(stack)-1]
		if _, ok := g.fields[name]; !ok {
			inferredType, ds := b.inferExpr(EvalScope{Gate: g.name, Section: "derived"}, g.derivedExprs[name])
			b.diags = append(b.diags, ds...)
			st := StaticType{
				Lifecycle:     LifecycleState,
				Answer:        inferredType.Answer,
				CtyType:       normalizeCtyType(inferredType.CtyType),
				SourceSignals: inferredType.SourceSignals,
				shape:         inferredType.shape,
				projection:    inferredType.projection,
			}
			g.fields[name] = st
			g.sources = mergeSources(StaticType{SourceSignals: g.sources}, st)
		}
		state[name] = 2
	}
	for _, name := range names {
		visit(name)
	}
}

func (b *builder) reportDerivedCycle(g *gateInfo, name string, stack []string) {
	path := []string{name}
	for i := len(stack) - 1; i >= 0; i-- {
		path = append(path, stack[i])
		if stack[i] == name {
			break
		}
	}
	slices.Reverse(path)
	b.diags = append(b.diags, diagnosticError(
		"Cyclic gate derived dependency",
		fmt.Sprintf("gate %q derived pins form a cycle: %s", g.name, strings.Join(path, " -> ")),
		rangePtr(g.derivedExprs[name].Range()),
	))
}

func (b *builder) fillDerivedCycleFallback(g *gateInfo, stack []string, name string) {
	start := 0
	for i, entry := range stack {
		if entry == name {
			start = i
			break
		}
	}
	for _, pin := range stack[start:] {
		if _, ok := g.fields[pin]; !ok {
			g.fields[pin] = StaticType{Lifecycle: LifecycleState, CtyType: cty.DynamicPseudoType}
		}
	}
}

func (b *builder) resolveGateGC(g *gateInfo) {
	if g.gc == nil || g.gc.WhenExpr == nil {
		return
	}
	_, ds := b.inferExpr(EvalScope{Gate: g.name, Section: "gc.when"}, g.gc.WhenExpr)
	b.diags = append(b.diags, ds...)
}

func (b *builder) resolveTimeout(name string) {
	t := b.sym.timeouts[name]
	if t == nil {
		return
	}
	key := "timeout:" + name
	if b.begin(key, t.rng) {
		return
	}
	if t.whileExpr != nil {
		gateName, ds := timeoutBoundGate(t.whileExpr)
		b.diags = append(b.diags, ds...)
		if gateName != "" {
			b.resolveGate(gateName)
			if g := b.sym.gates[gateName]; g != nil {
				t.boundGate = gateName
				t.keyType = keyTypeToCty(g.keyBy)
				t.keySources = mergeSources(StaticType{SourceSignals: g.sources})
				t.sources = mergeSources(StaticType{SourceSignals: t.sources}, StaticType{SourceSignals: g.sources})
			}
			b.ensureExprDeps(t.whileExpr)
			whileIV, inferDS := inferWithContext(b.sym, scopeContext{boundGate: gateName}, t.whileExpr)
			b.diags = append(b.diags, inferDS...)
			t.sources = mergeSources(StaticType{SourceSignals: t.sources}, whileIV.st)
		}
	}
	t.expired = StaticType{Lifecycle: LifecycleEvent, CtyType: cty.DynamicPseudoType, SourceSignals: t.sources}
	t.eventFields = map[string]StaticType{
		"elapsed": {Lifecycle: LifecycleEvent, CtyType: cty.String, SourceSignals: t.sources},
	}
	b.end(key)
}

func timeoutBoundGate(expr hcl.Expression) (string, hcl.Diagnostics) {
	gates := make(map[string]struct{})
	var diags hcl.Diagnostics
	if node, ok := expr.(hclsyntax.Node); ok {
		diags = append(diags, hclsyntax.VisitAll(node, func(current hclsyntax.Node) hcl.Diagnostics {
			switch n := current.(type) {
			case *hclsyntax.ScopeTraversalExpr:
				if name, unindexed := unindexedGateTraversal(n.Traversal); unindexed {
					gates[name] = struct{}{}
				}
			case *hclsyntax.RelativeTraversalExpr:
				if name, indexed, sourceOK := gateObjectSource(n.Source); sourceOK && !indexed && len(n.Traversal) > 0 {
					if _, isAttr := n.Traversal[0].(hcl.TraverseAttr); isAttr {
						gates[name] = struct{}{}
					}
				}
			}
			return nil
		})...)
	}
	names := sortedKeys(gates)
	if len(names) == 1 {
		return names[0], diags
	}
	if len(names) == 0 {
		return "", append(diags, diagnosticError(
			"Unbound timeout gate",
			"timeout while expression must reference exactly one unindexed gate.<name>.<field>",
			rangePtr(expr.Range()),
		))
	}
	return "", append(diags, diagnosticError(
		"Ambiguous timeout gate",
		fmt.Sprintf("timeout while expression references multiple unindexed gates: %s", strings.Join(names, ", ")),
		rangePtr(expr.Range()),
	))
}

func unindexedGateTraversal(traversal hcl.Traversal) (string, bool) {
	if len(traversal) < 3 {
		return "", false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != "gate" {
		return "", false
	}
	gateAttr, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", false
	}
	if _, isAttr := traversal[2].(hcl.TraverseAttr); isAttr {
		return gateAttr.Name, true
	}
	return "", false
}

func (b *builder) resolveNeuron(name string) {
	n := b.sym.neurons[name]
	if n == nil {
		return
	}
	key := "neuron:" + name
	if b.begin(key, n.rng) {
		return
	}
	unionFields := make(map[string]StaticType)
	var sources []StaticType
	for _, input := range n.inputs {
		if input.FromExpr == nil {
			continue
		}
		info, ds := b.resolveTrigger(input.FromExpr)
		b.diags = append(b.diags, ds...)
		if ds.HasErrors() {
			continue
		}
		for fieldName, fieldType := range info.eventFields {
			if existing, exists := unionFields[fieldName]; exists {
				unionFields[fieldName] = mergeNeuronFieldType(existing, fieldType)
				continue
			}
			unionFields[fieldName] = fieldType
		}
		sources = append(sources, StaticType{SourceSignals: info.sources})
		b.inferNeuronInputExprs(info, input)
	}
	n.sources = mergeSources(sources...)
	emitCtx := scopeContext{
		hasKey:       true,
		keyType:      n.keyType,
		keySources:   n.sources,
		hasEvent:     len(unionFields) > 0,
		eventFields:  unionFields,
		eventSources: n.sources,
	}
	for _, emitName := range n.emitOrder {
		attrs := n.emitAttrs[emitName]
		for _, attrName := range sortedExprKeys(attrs) {
			expr := attrs[attrName]
			if expr == nil {
				b.diags = append(b.diags, diagnosticError(
					"Missing neuron emit attribute",
					fmt.Sprintf("neuron %q emit %q attribute %q has no expression", name, emitName, attrName),
					nil,
				))
				continue
			}
			b.ensureExprDeps(expr)
			iv, ds := inferWithContext(b.sym, emitCtx, expr)
			b.diags = append(b.diags, ds...)
			n.emits[emitName][attrName] = StaticType{
				Lifecycle:     LifecycleEvent,
				CtyType:       normalizeCtyType(iv.st.CtyType),
				SourceSignals: mergeSources(iv.st, StaticType{SourceSignals: n.sources}),
			}
		}
	}
	b.end(key)
}

func mergeNeuronFieldType(existing, incoming StaticType) StaticType {
	out := existing
	if !normalizeCtyType(existing.CtyType).Equals(normalizeCtyType(incoming.CtyType)) {
		out.CtyType = cty.DynamicPseudoType
	}
	out.Lifecycle = combineLifecycle(existing.Lifecycle, incoming.Lifecycle)
	if existing.Answer != incoming.Answer {
		out.Answer = AnswerNone
	}
	out.SourceSignals = mergeSources(existing, incoming)
	return out
}

func (b *builder) inferNeuronInputExprs(info triggerInfo, input NeuronInput) {
	if input.KeyExpr != nil {
		_, ds := b.inferWithTrigger(info, input.KeyExpr)
		b.diags = append(b.diags, ds...)
	}
	if input.ScoreExpr != nil {
		_, ds := b.inferWithTrigger(info, input.ScoreExpr)
		b.diags = append(b.diags, ds...)
	}
	if input.WhenExpr != nil {
		_, ds := b.inferWithTrigger(info, input.WhenExpr)
		b.diags = append(b.diags, ds...)
	}
	if input.EvidenceKeyExpr != nil {
		_, ds := b.inferWithTrigger(info, input.EvidenceKeyExpr)
		b.diags = append(b.diags, ds...)
	}
}

func (b *builder) inferExpr(scope EvalScope, expr hcl.Expression) (StaticType, hcl.Diagnostics) {
	b.ensureExprDeps(expr)
	iv, ds := InferExpr(b.sym, scope, expr)
	return iv, ds
}

func (b *builder) inferWithTrigger(info triggerInfo, expr hcl.Expression) (StaticType, hcl.Diagnostics) {
	b.ensureExprDeps(expr)
	iv, ds := inferWithContext(b.sym, contextFromTrigger(info), expr)
	return iv.st, ds
}

func (b *builder) ensureExprDeps(expr hcl.Expression) {
	if expr == nil {
		return
	}
	for _, traversal := range expr.Variables() {
		b.ensureTraversalDeps(traversal)
	}
}

func (b *builder) ensureTraversalDeps(traversal hcl.Traversal) {
	if len(traversal) == 0 {
		return
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return
	}
	switch root.Name {
	case "local":
		if name, ok := traversalAttr(traversal, 1); ok {
			b.resolveLocal(name)
		}
	case "judge":
		if addr, ok := externalAddress("judge", traversal); ok {
			b.resolveJudge(addr)
		}
	case "task":
		if addr, ok := externalAddress("task", traversal); ok {
			b.resolveTask(addr)
		}
	case "reflex":
		if addr, ok := externalAddress("reflex", traversal); ok {
			b.resolveReflex(addr)
		}
	case "gate":
		if name, ok := traversalAttr(traversal, 1); ok {
			b.resolveGate(name)
		}
	case "timeout":
		if name, ok := traversalAttr(traversal, 1); ok {
			b.resolveTimeout(name)
		}
	case "neuron":
		if name, ok := traversalAttr(traversal, 1); ok {
			b.resolveNeuron(name)
		}
	}
}

func (b *builder) ensureTriggerDeps(expr hcl.Expression) {
	expr = unwrapParenthesesExpr(expr)
	switch e := expr.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		b.ensureTraversalDeps(e.Traversal)
	case *hclsyntax.IndexExpr:
		if st, ok := unwrapParenthesesExpr(e.Collection).(*hclsyntax.ScopeTraversalExpr); ok {
			b.ensureTraversalDeps(st.Traversal)
		}
	case *hclsyntax.RelativeTraversalExpr:
		if st, ok := unwrapParenthesesExpr(e.Source).(*hclsyntax.ScopeTraversalExpr); ok {
			b.ensureTraversalDeps(st.Traversal)
		}
	case *hclsyntax.FunctionCallExpr:
		if len(e.Args) == 1 {
			if st, ok := unwrapParenthesesExpr(e.Args[0]).(*hclsyntax.ScopeTraversalExpr); ok {
				b.ensureTraversalDeps(st.Traversal)
			}
		}
	}
}

func (b *builder) resolveTrigger(expr hcl.Expression) (triggerInfo, hcl.Diagnostics) {
	expr = unwrapParenthesesExpr(expr)
	b.ensureTriggerDeps(expr)
	return b.sym.triggerFromExpr(expr)
}

// InferExpr infers an expression's type and signal dependencies in scope.
func InferExpr(sym *SymbolTable, scope EvalScope, expr hcl.Expression) (StaticType, hcl.Diagnostics) {
	if expr == nil {
		return StaticType{}, hcl.Diagnostics{diagnosticError(
			"Missing expression",
			"cannot infer a nil expression",
			nil,
		)}
	}
	if sym == nil {
		return StaticType{}, hcl.Diagnostics{diagnosticError(
			"Missing symbol table",
			"cannot infer expression without a symbol table",
			rangePtr(expr.Range()),
		)}
	}
	ctx, ds := sym.scopeContext(scope)
	if ds.HasErrors() {
		return StaticType{}, ds
	}
	iv, inferDS := inferWithContext(sym, ctx, expr)
	st := iv.st
	st.SourceSignals = slices.Clone(st.SourceSignals)
	return st, inferDS
}

func (s *SymbolTable) scopeContext(scope EvalScope) (scopeContext, hcl.Diagnostics) {
	if scope.Gate != "" {
		return s.gateScopeContext(scope)
	}
	if scope.On != nil {
		info, ds := s.triggerFromExpr(scope.On)
		if ds.HasErrors() {
			return scopeContext{}, ds
		}
		return contextFromTrigger(info), nil
	}
	return scopeContext{}, nil
}

func (s *SymbolTable) gateScopeContext(scope EvalScope) (scopeContext, hcl.Diagnostics) {
	g := s.gates[scope.Gate]
	if g == nil {
		return scopeContext{}, hcl.Diagnostics{diagnosticError(
			"Unknown gate",
			fmt.Sprintf("gate %q is not declared", scope.Gate),
			nil,
		)}
	}
	ctx := scopeContext{gateName: g.name, section: scope.Section}
	switch scope.Section {
	case "merge":
		ctx.onSlots = g.slots
		ctx.forbidSignal = true
		ctx.forbidSelf = true
	case "derived", "gc.when":
		ctx.gateFields = g.fields
		ctx.forbidSelf = true
		ctx.forbidOn = true
	default:
		return scopeContext{}, hcl.Diagnostics{diagnosticError(
			"Unknown gate section",
			fmt.Sprintf("gate section %q is not supported", scope.Section),
			nil,
		)}
	}
	return ctx, nil
}

func contextFromTrigger(info triggerInfo) scopeContext {
	return scopeContext{
		hasKey:        info.hasKey,
		keyType:       info.keyType,
		keySources:    info.keySources,
		hasEvent:      info.hasEvent,
		eventFields:   info.eventFields,
		eventSources:  info.eventSources,
		hasResult:     info.hasResult,
		resultFields:  info.resultFields,
		resultSources: info.resultSources,
		boundGate:     info.boundGate,
	}
}

func inferWithContext(sym *SymbolTable, ctx scopeContext, expr hcl.Expression) (inferred, hcl.Diagnostics) {
	expr = unwrapParenthesesExpr(expr)
	switch e := expr.(type) {
	case *hclsyntax.LiteralValueExpr:
		return inferLiteral(e)
	case *hclsyntax.TemplateExpr:
		return inferTemplate(sym, ctx, e)
	case *hclsyntax.TemplateWrapExpr:
		return inferTemplateWrap(sym, ctx, e)
	case *hclsyntax.TemplateJoinExpr:
		return inferTemplateJoin(sym, ctx, e)
	case *hclsyntax.TupleConsExpr:
		return inferTuple(sym, ctx, e)
	case *hclsyntax.ObjectConsExpr:
		return inferObject(sym, ctx, e)
	case *hclsyntax.UnaryOpExpr:
		return inferUnary(sym, ctx, e)
	case *hclsyntax.BinaryOpExpr:
		return inferBinary(sym, ctx, e)
	case *hclsyntax.ConditionalExpr:
		return inferConditional(sym, ctx, e)
	case *hclsyntax.ScopeTraversalExpr:
		return inferScopeTraversal(sym, ctx, e)
	case *hclsyntax.FunctionCallExpr:
		return inferFunctionCall(sym, ctx, e)
	case *hclsyntax.IndexExpr:
		return inferIndexExpr(sym, ctx, e)
	case *hclsyntax.RelativeTraversalExpr:
		return inferRelativeTraversal(sym, ctx, e)
	case *hclsyntax.ForExpr:
		return inferForExpr(sym, ctx, e)
	case *hclsyntax.SplatExpr:
		return inferSplatExpr(sym, ctx, e)
	case *hclsyntax.AnonSymbolExpr:
		return inferred{st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType}}, nil
	default:
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unsupported expression",
			fmt.Sprintf("unsupported expression type %T", expr),
			rangePtr(expr.Range()),
		)}
	}
}

func inferLiteral(e *hclsyntax.LiteralValueExpr) (inferred, hcl.Diagnostics) {
	return inferred{st: StaticType{
		Lifecycle: LifecycleScalar,
		CtyType:   normalizeCtyType(e.Val.Type()),
	}}, nil
}

func inferTemplate(sym *SymbolTable, ctx scopeContext, e *hclsyntax.TemplateExpr) (inferred, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	parts := make([]StaticType, 0, len(e.Parts))
	for _, part := range e.Parts {
		iv, ds := inferWithContext(sym, ctx, part)
		diags = append(diags, ds...)
		parts = append(parts, iv.st)
	}
	return inferred{st: StaticType{
		Lifecycle:     LifecycleScalar,
		CtyType:       cty.String,
		SourceSignals: mergeSources(parts...),
	}}, diags
}

func inferTemplateWrap(sym *SymbolTable, ctx scopeContext, e *hclsyntax.TemplateWrapExpr) (inferred, hcl.Diagnostics) {
	return inferWithContext(sym, ctx, e.Wrapped)
}

func inferTemplateJoin(sym *SymbolTable, ctx scopeContext, e *hclsyntax.TemplateJoinExpr) (inferred, hcl.Diagnostics) {
	if e.Tuple == nil {
		return inferred{st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.String}}, nil
	}
	iv, ds := inferWithContext(sym, ctx, e.Tuple)
	return inferred{st: StaticType{
		Lifecycle:     LifecycleScalar,
		CtyType:       cty.String,
		SourceSignals: iv.st.SourceSignals,
	}}, ds
}

func inferTuple(sym *SymbolTable, ctx scopeContext, e *hclsyntax.TupleConsExpr) (inferred, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	parts := make([]StaticType, 0, len(e.Exprs))
	elems := make([]StaticType, 0, len(e.Exprs))
	elemTypes := make([]cty.Type, 0, len(e.Exprs))
	for _, item := range e.Exprs {
		iv, ds := inferWithContext(sym, ctx, item)
		diags = append(diags, ds...)
		parts = append(parts, iv.st)
		elems = append(elems, iv.st)
		elemTypes = append(elemTypes, normalizeCtyType(iv.st.CtyType))
	}
	ctyType := cty.EmptyTuple
	if len(elemTypes) > 0 {
		ctyType = cty.Tuple(elemTypes)
	}
	return inferred{st: StaticType{
		Lifecycle:     LifecycleScalar,
		CtyType:       ctyType,
		SourceSignals: mergeSources(parts...),
		shape:         &typeShape{elems: elems},
	}}, diags
}

func inferObject(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ObjectConsExpr) (inferred, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	parts := make([]StaticType, 0, len(e.Items)*2)
	attrTypes := make(map[string]cty.Type, len(e.Items))
	fields := make(map[string]StaticType, len(e.Items))
	allStatic := true
	for _, item := range e.Items {
		key, ok := staticObjectKey(item.KeyExpr)
		if !ok {
			allStatic = false
		}
		keyIV, keyInferred, keyDS := inferObjectKey(sym, ctx, item.KeyExpr)
		diags = append(diags, keyDS...)
		if keyInferred {
			parts = append(parts, keyIV.st)
		}
		iv, ds := inferWithContext(sym, ctx, item.ValueExpr)
		diags = append(diags, ds...)
		parts = append(parts, iv.st)
		if ok {
			attrTypes[key] = normalizeCtyType(iv.st.CtyType)
			fields[key] = iv.st
		}
	}
	ctyType := cty.DynamicPseudoType
	if allStatic {
		ctyType = cty.Object(attrTypes)
	}
	return inferred{st: StaticType{
		Lifecycle:     LifecycleScalar,
		CtyType:       ctyType,
		SourceSignals: mergeSources(parts...),
		shape:         &typeShape{fields: fields, dynamic: !allStatic},
	}}, diags
}

func inferObjectKey(sym *SymbolTable, ctx scopeContext, keyExpr hcl.Expression) (inferred, bool, hcl.Diagnostics) {
	if keyExpr == nil {
		return inferred{}, false, nil
	}
	if key, ok := keyExpr.(*hclsyntax.ObjectConsKeyExpr); ok {
		if !key.ForceNonLiteral {
			if traversal, isTraversal := key.Wrapped.(*hclsyntax.ScopeTraversalExpr); isTraversal && len(traversal.Traversal) == 1 {
				return inferred{}, false, nil
			}
		}
		iv, ds := inferWithContext(sym, ctx, key.Wrapped)
		return iv, true, ds
	}
	iv, ds := inferWithContext(sym, ctx, keyExpr)
	return iv, true, ds
}

func inferUnary(sym *SymbolTable, ctx scopeContext, e *hclsyntax.UnaryOpExpr) (inferred, hcl.Diagnostics) {
	iv, ds := inferWithContext(sym, ctx, e.Val)
	st := StaticType{
		Lifecycle:     iv.st.Lifecycle,
		Answer:        iv.st.Answer,
		CtyType:       cty.DynamicPseudoType,
		SourceSignals: iv.st.SourceSignals,
	}
	switch e.Op {
	case hclsyntax.OpLogicalNot:
		st.CtyType = cty.Bool
	case hclsyntax.OpNegate:
		st.CtyType = cty.Number
	default:
		ds = append(ds, diagnosticError(
			"Unsupported unary operator",
			"unsupported unary operator",
			rangePtr(e.Range()),
		))
	}
	return inferred{st: st}, ds
}

func inferBinary(sym *SymbolTable, ctx scopeContext, e *hclsyntax.BinaryOpExpr) (inferred, hcl.Diagnostics) {
	lhs, lhsDS := inferWithContext(sym, ctx, e.LHS)
	rhs, rhsDS := inferWithContext(sym, ctx, e.RHS)
	var diags hcl.Diagnostics
	diags = append(diags, lhsDS...)
	diags = append(diags, rhsDS...)
	ctyType := cty.DynamicPseudoType
	switch e.Op {
	case hclsyntax.OpAdd, hclsyntax.OpSubtract, hclsyntax.OpMultiply, hclsyntax.OpDivide, hclsyntax.OpModulo:
		ctyType = cty.Number
	case hclsyntax.OpEqual, hclsyntax.OpNotEqual, hclsyntax.OpGreaterThan,
		hclsyntax.OpGreaterThanOrEqual, hclsyntax.OpLessThan, hclsyntax.OpLessThanOrEqual:
		ctyType = cty.Bool
	case hclsyntax.OpLogicalAnd, hclsyntax.OpLogicalOr:
		ctyType = cty.Bool
	default:
		diags = append(diags, diagnosticError(
			"Unsupported binary operator",
			"unsupported binary operator",
			rangePtr(e.Range()),
		))
	}
	return inferred{st: StaticType{
		Lifecycle:     combineLifecycle(lhs.st.Lifecycle, rhs.st.Lifecycle),
		Answer:        firstAnswer(lhs.st.Answer, rhs.st.Answer),
		CtyType:       ctyType,
		SourceSignals: mergeSources(lhs.st, rhs.st),
	}}, diags
}

func inferConditional(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ConditionalExpr) (inferred, hcl.Diagnostics) {
	cond, condDS := inferWithContext(sym, ctx, e.Condition)
	trueIV, trueDS := inferWithContext(sym, ctx, e.TrueResult)
	falseIV, falseDS := inferWithContext(sym, ctx, e.FalseResult)
	diags := append(append(condDS, trueDS...), falseDS...)
	ctyType := cty.DynamicPseudoType
	if trueIV.st.CtyType != cty.NilType && falseIV.st.CtyType != cty.NilType && trueIV.st.CtyType.Equals(falseIV.st.CtyType) {
		ctyType = trueIV.st.CtyType
	}
	return inferred{st: StaticType{
		Lifecycle:     combineLifecycle(cond.st.Lifecycle, combineLifecycle(trueIV.st.Lifecycle, falseIV.st.Lifecycle)),
		Answer:        firstAnswer(trueIV.st.Answer, falseIV.st.Answer),
		CtyType:       ctyType,
		SourceSignals: mergeSources(cond.st, trueIV.st, falseIV.st),
	}}, diags
}

func inferScopeTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr) (inferred, hcl.Diagnostics) {
	traversal := e.Traversal
	if len(traversal) == 0 {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Empty traversal",
			"traversal expression has no root",
			rangePtr(e.Range()),
		)}
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid traversal root",
			"traversal expression must start with a root identifier",
			rangePtr(e.Range()),
		)}
	}
	if st, exists := ctx.locals[root.Name]; exists {
		iv := inferred{st: st}
		return applyTraversalSteps(sym, ctx, iv, traversal[1:], e.Range())
	}
	if len(traversal) == 1 && root.Name != "self" && root.Name != "on" && (ctx.section == "derived" || ctx.section == "gc.when") {
		if st, exists := ctx.gateFields[root.Name]; exists {
			return inferred{st: st}, nil
		}
	}
	switch root.Name {
	case "self":
		return inferSelfTraversal(sym, ctx, e, traversal)
	case "local":
		return inferLocalTraversal(sym, ctx, e, traversal)
	case "signal":
		return inferSignalTraversal(sym, ctx, e, traversal)
	case "judge":
		return inferJudgeTraversal(sym, ctx, e, traversal)
	case "task":
		return inferTaskTraversal(sym, ctx, e, traversal)
	case "reflex":
		return inferReflexTraversal(sym, ctx, e, traversal)
	case "gate":
		return inferGateTraversal(sym, ctx, e, traversal)
	case "timeout":
		return inferTimeoutTraversal(sym, ctx, e, traversal)
	case "neuron":
		return inferNeuronTraversal(sym, ctx, e, traversal)
	case "on":
		return inferOnTraversal(sym, ctx, e, traversal)
	default:
		return inferBareIdentifier(sym, ctx, e, root.Name, traversal)
	}
}

func inferBareIdentifier(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, name string, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	if ctx.section == "derived" || ctx.section == "gc.when" {
		if st, ok := ctx.gateFields[name]; ok {
			iv := inferred{st: st}
			return applyTraversalSteps(sym, ctx, iv, traversal[1:], e.Range())
		}
		if len(traversal) == 1 {
			return inferred{}, hcl.Diagnostics{diagnosticError(
				"Unknown gate identifier",
				fmt.Sprintf("gate %q section %q does not declare %q", ctx.gateName, ctx.section, name),
				rangePtr(e.Range()),
			)}
		}
	}
	return inferred{}, hcl.Diagnostics{diagnosticError(
		"Unknown root namespace",
		fmt.Sprintf("unknown root namespace %q is not supported in Step 1-5", name),
		rangePtr(e.Range()),
	)}
}

func inferSelfTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	if ctx.forbidSelf {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid self reference",
			fmt.Sprintf("self is not available in gate %q section %q", ctx.gateName, ctx.section),
			rangePtr(e.Range()),
		)}
	}
	if len(traversal) < 2 {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid self reference",
			"self must be followed by .key, .event, or .result",
			rangePtr(e.Range()),
		)}
	}
	attr, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid self reference",
			"self must be followed by .key, .event, or .result",
			rangePtr(e.Range()),
		)}
	}
	switch attr.Name {
	case "key":
		if !ctx.hasKey {
			return inferred{}, hcl.Diagnostics{diagnosticError(
				"Unbound self.key",
				"self.key is not bound in this scope",
				rangePtr(e.Range()),
			)}
		}
		iv := inferred{st: StaticType{
			Lifecycle:     LifecycleScalar,
			CtyType:       normalizeCtyType(ctx.keyType),
			SourceSignals: mergeSources(StaticType{SourceSignals: ctx.keySources}),
		}}
		return applyTraversalSteps(sym, ctx, iv, traversal[2:], e.Range())
	case "event":
		if !ctx.hasEvent {
			return inferred{}, hcl.Diagnostics{diagnosticError(
				"Unbound self.event",
				"self.event is not available in this scope",
				rangePtr(e.Range()),
			)}
		}
		iv := inferred{
			st: StaticType{
				Lifecycle:     LifecycleEvent,
				CtyType:       objectTypeFromFields(ctx.eventFields),
				SourceSignals: mergeSources(StaticType{SourceSignals: ctx.eventSources}),
			},
			ns: &namespace{kind: nsSelfEvent, fields: ctx.eventFields, sources: ctx.eventSources},
		}
		return applyTraversalSteps(sym, ctx, iv, traversal[2:], e.Range())
	case "result":
		if !ctx.hasResult {
			return inferred{}, hcl.Diagnostics{diagnosticError(
				"Unbound self.result",
				"self.result is not available in this scope",
				rangePtr(e.Range()),
			)}
		}
		iv := inferred{
			st: StaticType{
				Lifecycle:     LifecycleResult,
				CtyType:       objectTypeFromFields(ctx.resultFields),
				SourceSignals: mergeSources(StaticType{SourceSignals: ctx.resultSources}),
			},
			ns: &namespace{kind: nsSelfResult, fields: ctx.resultFields, sources: ctx.resultSources},
		}
		return applyTraversalSteps(sym, ctx, iv, traversal[2:], e.Range())
	default:
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown self attribute",
			fmt.Sprintf("self.%s is not supported", attr.Name),
			rangePtr(e.Range()),
		)}
	}
}

func inferLocalTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	name, ok := traversalAttr(traversal, 1)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid local reference",
			"local must be followed by a local name",
			rangePtr(e.Range()),
		)}
	}
	st, exists := sym.locals[name]
	if !exists {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown local",
			fmt.Sprintf("local %q is not declared", name),
			rangePtr(e.Range()),
		)}
	}
	return applyTraversalSteps(sym, ctx, inferred{st: st}, traversal[2:], e.Range())
}

func inferSignalTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	if ctx.forbidSignal {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Forbidden signal reference",
			fmt.Sprintf("signal.* references are not allowed in gate %q merge; use on.<slot>.<field>", ctx.gateName),
			rangePtr(e.Range()),
		)}
	}
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	if !ok1 || !ok2 {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid signal reference",
			"signal reference must be signal.<type>.<name>",
			rangePtr(e.Range()),
		)}
	}
	addr := "signal." + typeName + "." + name
	info := sym.signals[addr]
	if info == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown signal",
			fmt.Sprintf("signal %q is not declared", addr),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: info.self,
		ns: &namespace{kind: nsSignal, fields: info.fields, sources: []string{addr}},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[3:], e.Range())
}

func inferJudgeTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	if !ok1 || !ok2 {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid judge reference",
			"judge reference must be judge.<type>.<name>",
			rangePtr(e.Range()),
		)}
	}
	addr := "judge." + typeName + "." + name
	info := sym.judges[addr]
	if info == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown judge",
			fmt.Sprintf("judge %q is not declared", addr),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: info.sources},
		ns: &namespace{kind: nsJudge, fields: info.fields, event: info.completed, sources: info.sources},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[3:], e.Range())
}

func inferTaskTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	if !ok1 || !ok2 {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid task reference",
			"task reference must be task.<type>.<name>",
			rangePtr(e.Range()),
		)}
	}
	addr := "task." + typeName + "." + name
	info := sym.tasks[addr]
	if info == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown task",
			fmt.Sprintf("task %q is not declared", addr),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: info.sources},
		ns: &namespace{kind: nsTask, fields: info.outputs, event: info.succeeded, sources: info.sources},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[3:], e.Range())
}

func inferReflexTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	if !ok1 || !ok2 {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid reflex reference",
			"reflex reference must be reflex.<type>.<name>",
			rangePtr(e.Range()),
		)}
	}
	addr := "reflex." + typeName + "." + name
	info := sym.reflexes[addr]
	if info == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown reflex",
			fmt.Sprintf("reflex %q is not declared", addr),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: info.sources},
		ns: &namespace{kind: nsReflex, fields: info.receipt, event: info.succeeded, sources: info.sources},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[3:], e.Range())
}

func inferGateTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	name, ok := traversalAttr(traversal, 1)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid gate reference",
			"gate reference must be gate.<name>.<field>",
			rangePtr(e.Range()),
		)}
	}
	g := sym.gates[name]
	if g == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown gate",
			fmt.Sprintf("gate %q is not declared", name),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: StaticType{Lifecycle: LifecycleState, CtyType: cty.DynamicPseudoType, SourceSignals: g.sources},
		ns: &namespace{kind: nsGate, fields: g.fields, gate: g, sources: g.sources},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[2:], e.Range())
}

func inferTimeoutTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	name, ok := traversalAttr(traversal, 1)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid timeout reference",
			"timeout reference must be timeout.<name>.expired",
			rangePtr(e.Range()),
		)}
	}
	info := sym.timeouts[name]
	if info == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown timeout",
			fmt.Sprintf("timeout %q is not declared", name),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: info.sources},
		ns: &namespace{kind: nsTimeout, event: info.expired, sources: info.sources},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[2:], e.Range())
}

func inferNeuronTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	name, ok := traversalAttr(traversal, 1)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid neuron reference",
			"neuron reference must be neuron.<name>.fired[\"<emit>\"]",
			rangePtr(e.Range()),
		)}
	}
	info := sym.neurons[name]
	if info == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown neuron",
			fmt.Sprintf("neuron %q is not declared", name),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: info.sources},
		ns: &namespace{kind: nsNeuron, emits: info.emits, sources: info.sources},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[2:], e.Range())
}

func inferOnTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ScopeTraversalExpr, traversal hcl.Traversal) (inferred, hcl.Diagnostics) {
	if ctx.forbidOn {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid on reference",
			fmt.Sprintf("on.* is not available in gate %q section %q", ctx.gateName, ctx.section),
			rangePtr(e.Range()),
		)}
	}
	if ctx.section != "merge" {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid on reference",
			"on.* is only available in gate.merge",
			rangePtr(e.Range()),
		)}
	}
	slotName, ok := traversalAttr(traversal, 1)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid on reference",
			"on reference must be on.<slot>.<field>",
			rangePtr(e.Range()),
		)}
	}
	slot := ctx.onSlots[slotName]
	if slot == nil {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown gate on slot",
			fmt.Sprintf("gate %q does not declare on slot %q", ctx.gateName, slotName),
			rangePtr(e.Range()),
		)}
	}
	iv := inferred{
		st: StaticType{
			Lifecycle:     LifecycleEvent,
			CtyType:       objectTypeFromFields(slot.fields),
			SourceSignals: slot.sources,
		},
		ns: &namespace{kind: nsOnSlot, fields: slot.fields, sources: slot.sources},
	}
	return applyTraversalSteps(sym, ctx, iv, traversal[2:], e.Range())
}

func applyTraversalSteps(sym *SymbolTable, ctx scopeContext, iv inferred, steps hcl.Traversal, rng hcl.Range) (inferred, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	for _, step := range steps {
		next, stepDS := applyStep(sym, ctx, iv, step, rng)
		diags = append(diags, stepDS...)
		iv = next
		if stepDS.HasErrors() {
			break
		}
	}
	return iv, diags
}

func applyStep(sym *SymbolTable, ctx scopeContext, iv inferred, step hcl.Traverser, rng hcl.Range) (inferred, hcl.Diagnostics) {
	if iv.ns != nil {
		return applyNamespaceStep(sym, ctx, iv, step, rng)
	}
	return applyTypedStep(sym, ctx, iv, step, rng)
}

func applyNamespaceStep(sym *SymbolTable, ctx scopeContext, iv inferred, step hcl.Traverser, rng hcl.Range) (inferred, hcl.Diagnostics) {
	switch iv.ns.kind {
	case nsGate, nsGateIndexed:
		return applyGateStep(sym, ctx, iv, step, rng)
	case nsNeuron:
		return applyNeuronStep(sym, ctx, iv, step, rng)
	case nsNeuronFired:
		return applyNeuronFiredStep(sym, ctx, iv, step, rng)
	default:
		return applyFieldNamespaceStep(sym, ctx, iv, step, rng)
	}
}

func applyGateStep(sym *SymbolTable, ctx scopeContext, iv inferred, step hcl.Traverser, rng hcl.Range) (inferred, hcl.Diagnostics) {
	if idx, ok := step.(hcl.TraverseIndex); ok {
		_ = idx
		return inferred{
			st: StaticType{Lifecycle: LifecycleState, CtyType: cty.DynamicPseudoType, SourceSignals: iv.st.SourceSignals},
			ns: &namespace{
				kind:         nsGateIndexed,
				fields:       iv.ns.fields,
				gate:         iv.ns.gate,
				gateIndexed:  true,
				sources:      iv.ns.sources,
				indexSources: iv.ns.indexSources,
			},
		}, nil
	}
	attr, ok := step.(hcl.TraverseAttr)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid gate reference",
			"gate reference must access a field attribute",
			rangePtr(rng),
		)}
	}
	if attr.Name == "on_true" {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid gate pseudo-attribute",
			fmt.Sprintf("gate %q does not support on_true; use rising(gate.%s.<field>) to extract an edge", iv.ns.gate.name, iv.ns.gate.name),
			rangePtr(rng),
		)}
	}
	if !iv.ns.gateIndexed && ctx.boundGate != iv.ns.gate.name {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unbound gate reference",
			fmt.Sprintf("gate %q requires an explicit index gate.%s[expr].%s in this scope", iv.ns.gate.name, iv.ns.gate.name, attr.Name),
			rangePtr(rng),
		)}
	}
	field, exists := iv.ns.fields[attr.Name]
	if !exists {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown gate field",
			fmt.Sprintf("gate %q does not declare field %q", iv.ns.gate.name, attr.Name),
			rangePtr(rng),
		)}
	}
	return inferred{st: StaticType{
		Lifecycle:     LifecycleState,
		Answer:        field.Answer,
		CtyType:       normalizeCtyType(field.CtyType),
		SourceSignals: mergeSources(field, StaticType{SourceSignals: iv.ns.indexSources}),
		shape:         field.shape,
		projection: mergeProjectionContexts(field.projection, &projectionContext{
			lifecycle: LifecycleState,
			sources:   iv.ns.indexSources,
		}),
	}}, nil
}

func applyNeuronStep(sym *SymbolTable, ctx scopeContext, iv inferred, step hcl.Traverser, rng hcl.Range) (inferred, hcl.Diagnostics) {
	attr, ok := step.(hcl.TraverseAttr)
	if !ok || attr.Name != "fired" {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid neuron reference",
			"neuron reference must access .fired[\"<emit>\"]",
			rangePtr(rng),
		)}
	}
	return inferred{
		st: StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: iv.ns.sources},
		ns: &namespace{kind: nsNeuronFired, emits: iv.ns.emits, sources: iv.ns.sources},
	}, nil
}

func applyNeuronFiredStep(sym *SymbolTable, ctx scopeContext, iv inferred, step hcl.Traverser, rng hcl.Range) (inferred, hcl.Diagnostics) {
	emit, ok := staticTraversalString(step)
	if !ok {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid neuron emit index",
			"neuron.fired requires a static emit name index",
			rangePtr(rng),
		)}
	}
	fields, exists := iv.ns.emits[emit]
	if !exists {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown neuron emit",
			fmt.Sprintf("neuron does not declare emit %q", emit),
			rangePtr(rng),
		)}
	}
	return inferred{st: StaticType{
		Lifecycle:     LifecycleEvent,
		CtyType:       objectTypeFromFields(fields),
		SourceSignals: iv.ns.sources,
	}}, nil
}

func applyFieldNamespaceStep(sym *SymbolTable, ctx scopeContext, iv inferred, step hcl.Traverser, rng hcl.Range) (inferred, hcl.Diagnostics) {
	if attr, ok := step.(hcl.TraverseAttr); ok {
		return applyFieldAttr(iv, attr.Name, rng)
	}
	if idx, ok := step.(hcl.TraverseIndex); ok {
		return applyFieldIndex(iv, idx.Key, rng)
	}
	return inferred{}, hcl.Diagnostics{diagnosticError(
		"Invalid field access",
		"namespace access requires an attribute or index",
		rangePtr(rng),
	)}
}

func applyFieldAttr(iv inferred, name string, rng hcl.Range) (inferred, hcl.Diagnostics) {
	switch iv.ns.kind {
	case nsJudge:
		if name == "completed" {
			return inferred{st: iv.ns.event}, nil
		}
	case nsTask:
		if name == "succeeded" {
			return inferred{st: iv.ns.event}, nil
		}
	case nsReflex:
		if name == "succeeded" {
			return inferred{st: iv.ns.event}, nil
		}
	case nsTimeout:
		if name == "expired" {
			return inferred{st: iv.ns.event}, nil
		}
	}
	field, exists := iv.ns.fields[name]
	if !exists {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown field",
			fmt.Sprintf("field %q is not declared in this namespace", name),
			rangePtr(rng),
		)}
	}
	return inferred{st: withSources(field, iv.ns.sources...)}, nil
}

func applyFieldIndex(iv inferred, key cty.Value, rng hcl.Range) (inferred, hcl.Diagnostics) {
	if !key.IsKnown() || key.IsNull() || !key.Type().Equals(cty.String) {
		return inferred{st: StaticType{
			Lifecycle:     iv.st.Lifecycle,
			CtyType:       cty.DynamicPseudoType,
			SourceSignals: iv.st.SourceSignals,
		}}, nil
	}
	name := key.AsString()
	field, exists := iv.ns.fields[name]
	if !exists {
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Unknown field",
			fmt.Sprintf("field %q is not declared in this namespace", name),
			rangePtr(rng),
		)}
	}
	return inferred{st: withSources(field, iv.ns.sources...)}, nil
}

func applyTypedStep(sym *SymbolTable, ctx scopeContext, iv inferred, step hcl.Traverser, rng hcl.Range) (inferred, hcl.Diagnostics) {
	switch s := step.(type) {
	case hcl.TraverseAttr:
		if member, ok := shapeField(iv.st.shape, s.Name); ok {
			return inferred{st: applyProjectionContext(iv.st, member)}, nil
		}
		attrType, ok := ctyAttrType(iv.st.CtyType, s.Name)
		if !ok {
			return inferred{}, hcl.Diagnostics{diagnosticError(
				"Unknown attribute",
				fmt.Sprintf("cannot access attribute %q on type %s", s.Name, iv.st.CtyType.FriendlyName()),
				rangePtr(rng),
			)}
		}
		return inferred{st: StaticType{
			Lifecycle:     iv.st.Lifecycle,
			Answer:        iv.st.Answer,
			CtyType:       normalizeCtyType(attrType),
			SourceSignals: iv.st.SourceSignals,
		}}, nil
	case hcl.TraverseIndex:
		if member, ok := shapeIndex(iv.st.shape, s.Key); ok {
			return inferred{st: applyProjectionContext(iv.st, member)}, nil
		}
		elemType := ctyIndexType(iv.st.CtyType, s.Key)
		return inferred{st: StaticType{
			Lifecycle:     iv.st.Lifecycle,
			Answer:        iv.st.Answer,
			CtyType:       normalizeCtyType(elemType),
			SourceSignals: iv.st.SourceSignals,
		}}, nil
	default:
		return inferred{}, hcl.Diagnostics{diagnosticError(
			"Invalid traversal step",
			fmt.Sprintf("unsupported traversal step %T", step),
			rangePtr(rng),
		)}
	}
}

func shapeField(shape *typeShape, name string) (StaticType, bool) {
	if shape == nil || shape.fields == nil {
		return StaticType{}, false
	}
	member, ok := shape.fields[name]
	return member, ok
}

func shapeIndex(shape *typeShape, key cty.Value) (StaticType, bool) {
	if shape == nil || !key.IsKnown() || key.IsNull() {
		return StaticType{}, false
	}
	if key.Type().Equals(cty.String) {
		return shapeField(shape, key.AsString())
	}
	if !key.Type().Equals(cty.Number) {
		return StaticType{}, false
	}
	bf := key.AsBigFloat()
	if !bf.IsInt() {
		return StaticType{}, false
	}
	idx, _ := bf.Int64()
	if idx < 0 || int(idx) >= len(shape.elems) {
		return StaticType{}, false
	}
	return shape.elems[int(idx)], true
}

func applyProjectionContext(parent, member StaticType) StaticType {
	if parent.projection == nil {
		return member
	}
	out := member
	out.Lifecycle = combineLifecycle(parent.projection.lifecycle, member.Lifecycle)
	out.SourceSignals = mergeSources(out, StaticType{SourceSignals: parent.projection.sources})
	out.projection = mergeProjectionContexts(member.projection, parent.projection)
	return out
}

func mergeProjectionContexts(first, second *projectionContext) *projectionContext {
	if first == nil && second == nil {
		return nil
	}
	out := &projectionContext{}
	for _, ctx := range []*projectionContext{first, second} {
		if ctx == nil {
			continue
		}
		if ctx.lifecycle != "" {
			if out.lifecycle == "" {
				out.lifecycle = ctx.lifecycle
			} else {
				out.lifecycle = combineLifecycle(out.lifecycle, ctx.lifecycle)
			}
		}
		out.sources = mergeSources(
			StaticType{SourceSignals: out.sources},
			StaticType{SourceSignals: ctx.sources},
		)
	}
	return out
}

func inferFunctionCall(sym *SymbolTable, ctx scopeContext, e *hclsyntax.FunctionCallExpr) (inferred, hcl.Diagnostics) {
	if isEdgeFunction(e.Name) && len(e.Args) == 1 {
		return inferEdgeFunction(sym, ctx, e)
	}
	args := make([]StaticType, 0, len(e.Args))
	var diags hcl.Diagnostics
	for _, arg := range e.Args {
		iv, ds := inferWithContext(sym, ctx, arg)
		diags = append(diags, ds...)
		args = append(args, iv.st)
	}
	st, ok := functionReturnType(e.Name, args)
	if !ok {
		return inferred{}, append(diags, diagnosticError(
			"Unknown function",
			fmt.Sprintf("function %q is not supported", e.Name),
			rangePtr(e.Range()),
		))
	}
	return inferred{st: st}, diags
}

func isEdgeFunction(name string) bool {
	return name == "rising" || name == "falling" || name == "changed"
}

func inferEdgeFunction(sym *SymbolTable, ctx scopeContext, e *hclsyntax.FunctionCallExpr) (inferred, hcl.Diagnostics) {
	arg := e.Args[0]
	if gateName, _, _, ok := gateFieldAddress(arg); ok {
		argCtx := ctx
		argCtx.boundGate = gateName
		iv, ds := inferWithContext(sym, argCtx, arg)
		if ds.HasErrors() {
			return inferred{}, ds
		}
		return inferred{st: StaticType{
			Lifecycle:     LifecycleEvent,
			CtyType:       edgeResultCtyType(e.Name, iv.st.CtyType),
			SourceSignals: mergeSources(iv.st),
		}}, nil
	}
	iv, ds := inferWithContext(sym, ctx, arg)
	if ds.HasErrors() {
		return inferred{}, ds
	}
	st, ok := functionReturnType(e.Name, []StaticType{iv.st})
	if !ok {
		return inferred{}, append(ds, diagnosticError(
			"Unknown function",
			fmt.Sprintf("function %q is not supported", e.Name),
			rangePtr(e.Range()),
		))
	}
	return inferred{st: st}, ds
}

func edgeResultCtyType(name string, argType cty.Type) cty.Type {
	if name == "changed" {
		return normalizeCtyType(argType)
	}
	return cty.Bool
}

func gateFieldAddress(expr hcl.Expression) (gateName, fieldName string, indexed, ok bool) {
	expr = unwrapParenthesesExpr(expr)
	if traversal, isTraversal := expr.(*hclsyntax.ScopeTraversalExpr); isTraversal {
		return parseGateFieldTraversal(traversal.Traversal)
	}
	relative, isRelative := expr.(*hclsyntax.RelativeTraversalExpr)
	if !isRelative {
		return "", "", false, false
	}
	gateName, indexed, ok = gateObjectSource(relative.Source)
	if !ok || len(relative.Traversal) == 0 {
		return "", "", false, false
	}
	if _, isIndex := relative.Traversal[0].(hcl.TraverseIndex); isIndex {
		if len(relative.Traversal) != 2 {
			return "", "", false, false
		}
		attr, isAttr := relative.Traversal[1].(hcl.TraverseAttr)
		if !isAttr {
			return "", "", false, false
		}
		return gateName, attr.Name, true, true
	}
	attr, isAttr := relative.Traversal[0].(hcl.TraverseAttr)
	if !isAttr {
		return "", "", false, false
	}
	return gateName, attr.Name, indexed, true
}

func gateObjectSource(expr hcl.Expression) (gateName string, indexed, ok bool) {
	expr = unwrapParenthesesExpr(expr)
	switch e := expr.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		if len(e.Traversal) != 2 {
			return "", false, false
		}
		root, rootOK := e.Traversal[0].(hcl.TraverseRoot)
		attr, attrOK := e.Traversal[1].(hcl.TraverseAttr)
		if rootOK && attrOK && root.Name == "gate" {
			return attr.Name, false, true
		}
	case *hclsyntax.IndexExpr:
		if name, _, sourceOK := gateObjectSource(e.Collection); sourceOK {
			return name, true, true
		}
	}
	return "", false, false
}

func functionReturnType(name string, args []StaticType) (StaticType, bool) {
	sources := mergeSources(args...)
	switch name {
	case "contains", "can", "prob_above", "score_above":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.Bool, SourceSignals: sources}, true
	case "regex":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: sources}, true
	case "file", "jsonencode", "band_noul":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.String, SourceSignals: sources}, true
	case "max", "min":
		return StaticType{Lifecycle: combineArgLifecycle(args), CtyType: cty.Number, SourceSignals: sources}, true
	case "max_time", "min_time":
		return StaticType{Lifecycle: combineArgLifecycle(args), CtyType: cty.String, SourceSignals: sources}, true
	case "set_union":
		return StaticType{Lifecycle: combineArgLifecycle(args), CtyType: cty.DynamicPseudoType, SourceSignals: sources}, true
	case "latest_by_revision":
		if len(args) >= 2 {
			return StaticType{Lifecycle: args[1].Lifecycle, Answer: args[1].Answer, CtyType: normalizeCtyType(args[1].CtyType), SourceSignals: sources}, true
		}
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: sources}, true
	case "rising", "falling":
		return StaticType{Lifecycle: LifecycleEvent, CtyType: cty.Bool, SourceSignals: sources}, true
	case "changed":
		ctyType := cty.DynamicPseudoType
		if len(args) > 0 {
			ctyType = normalizeCtyType(args[0].CtyType)
		}
		return StaticType{Lifecycle: LifecycleEvent, CtyType: ctyType, SourceSignals: sources}, true
	case "match_answer":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.DynamicPseudoType, SourceSignals: sources}, true
	default:
		return standardFunctionReturnType(name, args, sources)
	}
}

func standardFunctionReturnType(name string, args []StaticType, sources []string) (StaticType, bool) {
	switch name {
	case "tostring", "join", "lower", "upper", "trim", "trimspace", "chomp", "title", "replace", "substr",
		"format", "indent", "base64encode", "base64decode", "md5", "sha1", "sha256", "urlencode",
		"timestamp", "timeadd", "formatdate", "uuid", "uuidv5", "bcrypt", "plantimestamp", "strrev",
		"trimprefix", "trimsuffix", "sha512", "yamlencode":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.String, SourceSignals: sources}, true
	case "tonumber", "length", "abs", "ceil", "floor", "log", "pow", "signum", "parseint", "sum", "timecmp":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.Number, SourceSignals: sources}, true
	case "tobool", "startswith", "endswith", "strcontains", "alltrue", "anytrue":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.Bool, SourceSignals: sources}, true
	case "split", "regexall":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.List(cty.String), SourceSignals: sources}, true
	case "range":
		return StaticType{Lifecycle: LifecycleScalar, CtyType: cty.List(cty.Number), SourceSignals: sources}, true
	case "tolist", "toset", "tomap", "keys", "values", "lookup", "merge", "concat", "flatten", "distinct",
		"sort", "reverse", "compact", "slice", "jsondecode", "csvdecode", "yamldecode", "zipmap",
		"setunion", "setintersection", "setsubtract", "setproduct", "transpose", "matchkeys", "chunklist",
		"one", "index", "element", "coalesce", "try", "formatlist":
		return StaticType{Lifecycle: combineArgLifecycle(args), CtyType: cty.DynamicPseudoType, SourceSignals: sources}, true
	default:
		return StaticType{}, false
	}
}

func inferIndexExpr(sym *SymbolTable, ctx scopeContext, e *hclsyntax.IndexExpr) (inferred, hcl.Diagnostics) {
	collection, colDS := inferWithContext(sym, ctx, e.Collection)
	keyIV, keyDS := inferWithContext(sym, ctx, e.Key)
	var diags hcl.Diagnostics
	diags = append(diags, colDS...)
	diags = append(diags, keyDS...)
	if collection.ns != nil {
		return inferNamespaceIndex(collection, keyIV, e, diags)
	}
	keyValue := staticExprValue(e.Key)
	if member, ok := shapeIndex(collection.st.shape, keyValue); ok {
		return inferred{st: applyProjectionContext(collection.st, withSources(member, keyIV.st.SourceSignals...))}, diags
	}
	elemType := ctyIndexType(collection.st.CtyType, keyValue)
	return inferred{st: StaticType{
		Lifecycle:     collection.st.Lifecycle,
		Answer:        collection.st.Answer,
		CtyType:       normalizeCtyType(elemType),
		SourceSignals: mergeSources(collection.st, keyIV.st),
	}}, diags
}

func inferNamespaceIndex(collection inferred, keyIV inferred, e *hclsyntax.IndexExpr, diags hcl.Diagnostics) (inferred, hcl.Diagnostics) {
	switch collection.ns.kind {
	case nsGate, nsGateIndexed:
		indexSources := mergeSources(StaticType{SourceSignals: collection.ns.indexSources}, keyIV.st)
		sources := mergeSources(collection.st, keyIV.st)
		return inferred{
			st: StaticType{Lifecycle: LifecycleState, CtyType: cty.DynamicPseudoType, SourceSignals: sources},
			ns: &namespace{
				kind:         nsGateIndexed,
				fields:       collection.ns.fields,
				gate:         collection.ns.gate,
				gateIndexed:  true,
				sources:      collection.ns.sources,
				indexSources: indexSources,
			},
		}, diags
	case nsNeuronFired:
		emit, ok := evalStaticString(e.Key)
		if !ok {
			return inferred{}, append(diags, diagnosticError(
				"Invalid neuron emit index",
				"neuron.fired requires a static emit name index",
				rangePtr(e.Range()),
			))
		}
		fields, exists := collection.ns.emits[emit]
		if !exists {
			return inferred{}, append(diags, diagnosticError(
				"Unknown neuron emit",
				fmt.Sprintf("neuron does not declare emit %q", emit),
				rangePtr(e.Range()),
			))
		}
		return inferred{st: StaticType{
			Lifecycle:     LifecycleEvent,
			CtyType:       objectTypeFromFields(fields),
			SourceSignals: mergeSources(StaticType{SourceSignals: collection.ns.sources}, keyIV.st),
		}}, diags
	case nsNeuron:
		return inferred{}, append(diags, diagnosticError(
			"Invalid neuron reference",
			"neuron reference must access .fired[\"<emit>\"]",
			rangePtr(e.Range()),
		))
	default:
		if key, ok := evalStaticString(e.Key); ok {
			field, exists := collection.ns.fields[key]
			if !exists {
				return inferred{}, append(diags, diagnosticError(
					"Unknown field",
					fmt.Sprintf("field %q is not declared in this namespace", key),
					rangePtr(e.Range()),
				))
			}
			return inferred{st: withSources(field, collection.ns.sources...)}, diags
		}
		return inferred{st: StaticType{
			Lifecycle:     collection.st.Lifecycle,
			CtyType:       cty.DynamicPseudoType,
			SourceSignals: mergeSources(collection.st, keyIV.st),
		}}, diags
	}
}

func inferRelativeTraversal(sym *SymbolTable, ctx scopeContext, e *hclsyntax.RelativeTraversalExpr) (inferred, hcl.Diagnostics) {
	iv, diags := inferWithContext(sym, ctx, e.Source)
	out, tds := applyTraversalSteps(sym, ctx, iv, e.Traversal, e.Range())
	return out, append(diags, tds...)
}

func inferForExpr(sym *SymbolTable, ctx scopeContext, e *hclsyntax.ForExpr) (inferred, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	var collIV inferred
	if e.CollExpr != nil {
		var collDS hcl.Diagnostics
		collIV, collDS = inferWithContext(sym, ctx, e.CollExpr)
		diags = append(diags, collDS...)
	}
	loopCtx := withLoopBindings(ctx, collIV.st, e.KeyVar, e.ValVar)
	parts := []StaticType{collIV.st}
	var valIV inferred
	if e.KeyExpr != nil {
		keyIV, ds := inferWithContext(sym, loopCtx, e.KeyExpr)
		diags = append(diags, ds...)
		parts = append(parts, keyIV.st)
	}
	if e.ValExpr != nil {
		var ds hcl.Diagnostics
		valIV, ds = inferWithContext(sym, loopCtx, e.ValExpr)
		diags = append(diags, ds...)
		parts = append(parts, valIV.st)
	}
	if e.CondExpr != nil {
		condIV, ds := inferWithContext(sym, loopCtx, e.CondExpr)
		diags = append(diags, ds...)
		parts = append(parts, condIV.st)
	}
	elemType := normalizeCtyType(valIV.st.CtyType)
	outType := cty.List(elemType)
	if e.KeyExpr != nil {
		outType = cty.Map(elemType)
	}
	return inferred{st: StaticType{
		Lifecycle:     LifecycleScalar,
		CtyType:       outType,
		SourceSignals: mergeSources(parts...),
	}}, diags
}

func withLoopBindings(ctx scopeContext, coll StaticType, keyVar, valVar string) scopeContext {
	keyBound := keyVar != "" && keyVar != "_"
	valBound := valVar != "" && valVar != "_"
	if !keyBound && !valBound {
		return ctx
	}
	locals := make(map[string]StaticType, len(ctx.locals)+2)
	for name, st := range ctx.locals {
		locals[name] = st
	}
	keyType, valType := loopVariableTypes(coll.CtyType)
	if keyBound {
		locals[keyVar] = StaticType{Lifecycle: LifecycleScalar, CtyType: keyType}
	}
	if valBound {
		locals[valVar] = StaticType{Lifecycle: LifecycleScalar, CtyType: valType}
	}
	ctx.locals = locals
	return ctx
}

func loopVariableTypes(t cty.Type) (keyType, valType cty.Type) {
	t = normalizeCtyType(t)
	switch {
	case t.Equals(cty.DynamicPseudoType):
		return cty.DynamicPseudoType, cty.DynamicPseudoType
	case t.IsListType(), t.IsSetType():
		return cty.Number, t.ElementType()
	case t.IsMapType():
		return cty.String, t.ElementType()
	case t.IsTupleType():
		return cty.Number, homogeneousTypes(t.TupleElementTypes())
	case t.IsObjectType():
		attrs := t.AttributeTypes()
		values := make([]cty.Type, 0, len(attrs))
		for _, attrType := range attrs {
			values = append(values, attrType)
		}
		return cty.String, homogeneousTypes(values)
	default:
		return cty.DynamicPseudoType, cty.DynamicPseudoType
	}
}

func homogeneousTypes(types []cty.Type) cty.Type {
	if len(types) == 0 {
		return cty.DynamicPseudoType
	}
	first := normalizeCtyType(types[0])
	for _, t := range types[1:] {
		if !normalizeCtyType(t).Equals(first) {
			return cty.DynamicPseudoType
		}
	}
	return first
}

func inferSplatExpr(sym *SymbolTable, ctx scopeContext, e *hclsyntax.SplatExpr) (inferred, hcl.Diagnostics) {
	source, srcDS := inferWithContext(sym, ctx, e.Source)
	each, eachDS := inferWithContext(sym, ctx, e.Each)
	var diags hcl.Diagnostics
	diags = append(diags, srcDS...)
	diags = append(diags, eachDS...)
	return inferred{st: StaticType{
		Lifecycle:     LifecycleScalar,
		CtyType:       cty.DynamicPseudoType,
		SourceSignals: mergeSources(source.st, each.st),
	}}, diags
}

func (s *SymbolTable) triggerFromExpr(expr hcl.Expression) (triggerInfo, hcl.Diagnostics) {
	expr = unwrapParenthesesExpr(expr)
	switch e := expr.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		return s.triggerFromTraversal(e.Traversal, e.Range())
	case *hclsyntax.IndexExpr:
		return s.triggerFromIndex(e)
	case *hclsyntax.FunctionCallExpr:
		return s.triggerFromFunction(e)
	default:
		return triggerInfo{}, hcl.Diagnostics{diagnosticError(
			"Invalid trigger expression",
			fmt.Sprintf("unsupported trigger expression %T", expr),
			rangePtr(expr.Range()),
		)}
	}
}

func (s *SymbolTable) triggerFromTraversal(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	if len(traversal) == 0 {
		return triggerInfo{}, invalidTriggerDiag("trigger traversal is empty", rng)
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return triggerInfo{}, invalidTriggerDiag("trigger traversal must start with a root identifier", rng)
	}
	switch root.Name {
	case "signal":
		return s.triggerFromSignal(traversal, rng)
	case "judge":
		return s.triggerFromJudge(traversal, rng)
	case "task":
		return s.triggerFromTask(traversal, rng)
	case "reflex":
		return s.triggerFromReflex(traversal, rng)
	case "timeout":
		return s.triggerFromTimeout(traversal, rng)
	case "neuron":
		return s.triggerFromNeuron(traversal, rng)
	case "gate":
		return s.triggerFromGate(traversal, rng)
	default:
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unsupported trigger root %q", root.Name), rng)
	}
}

func (s *SymbolTable) triggerFromGate(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	gateName, ok1 := traversalAttr(traversal, 1)
	fieldName, ok2 := traversalAttr(traversal, 2)
	if len(traversal) < 3 || !ok1 || !ok2 {
		return triggerInfo{}, invalidTriggerDiag("gate trigger must be gate.<name>.<field>", rng)
	}
	if fieldName == "on_true" {
		return triggerInfo{}, invalidTriggerDiag(
			fmt.Sprintf("gate %q does not support on_true; use rising(gate.%s.<field>) to extract an edge", gateName, gateName),
			rng,
		)
	}
	return triggerInfo{}, invalidTriggerDiag(
		fmt.Sprintf("gate %q field %q is not a trigger; use rising(gate.%s.%s), falling(...), or changed(...)", gateName, fieldName, gateName, fieldName),
		rng,
	)
}

func (s *SymbolTable) triggerFromSignal(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	if len(traversal) != 3 || !ok1 || !ok2 {
		return triggerInfo{}, invalidTriggerDiag("signal trigger must be signal.<type>.<name>", rng)
	}
	addr := "signal." + typeName + "." + name
	info := s.signals[addr]
	if info == nil {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unknown signal %q", addr), rng)
	}
	return triggerInfo{
		hasEvent:     true,
		eventFields:  info.fields,
		eventSources: []string{addr},
		sources:      []string{addr},
	}, nil
}

func (s *SymbolTable) triggerFromJudge(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	event, ok3 := traversalAttr(traversal, 3)
	if len(traversal) != 4 || !ok1 || !ok2 || !ok3 || event != "completed" {
		return triggerInfo{}, invalidTriggerDiag("judge trigger must be judge.<type>.<name>.completed", rng)
	}
	addr := "judge." + typeName + "." + name
	info := s.judges[addr]
	if info == nil {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unknown judge %q", addr), rng)
	}
	up := info.upstream
	return triggerInfo{
		hasKey:        up.hasKey,
		keyType:       up.keyType,
		keySources:    up.keySources,
		boundGate:     up.boundGate,
		hasEvent:      up.hasEvent,
		eventFields:   up.eventFields,
		eventSources:  up.eventSources,
		hasResult:     true,
		resultFields:  info.fields,
		resultSources: info.sources,
		sources:       info.sources,
	}, nil
}

func (s *SymbolTable) triggerFromTask(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	event, ok3 := traversalAttr(traversal, 3)
	if len(traversal) != 4 || !ok1 || !ok2 || !ok3 || event != "succeeded" {
		return triggerInfo{}, invalidTriggerDiag("task trigger must be task.<type>.<name>.succeeded", rng)
	}
	addr := "task." + typeName + "." + name
	info := s.tasks[addr]
	if info == nil {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unknown task %q", addr), rng)
	}
	up := info.upstream
	return triggerInfo{
		hasKey:        up.hasKey,
		keyType:       up.keyType,
		keySources:    up.keySources,
		boundGate:     up.boundGate,
		hasEvent:      up.hasEvent,
		eventFields:   up.eventFields,
		eventSources:  up.eventSources,
		hasResult:     true,
		resultFields:  info.outputs,
		resultSources: info.sources,
		sources:       info.sources,
	}, nil
}

func (s *SymbolTable) triggerFromReflex(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	event, ok3 := traversalAttr(traversal, 3)
	if len(traversal) != 4 || !ok1 || !ok2 || !ok3 || event != "succeeded" {
		return triggerInfo{}, invalidTriggerDiag("reflex trigger must be reflex.<type>.<name>.succeeded", rng)
	}
	addr := "reflex." + typeName + "." + name
	info := s.reflexes[addr]
	if info == nil {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unknown reflex %q", addr), rng)
	}
	up := info.upstream
	return triggerInfo{
		hasKey:       up.hasKey,
		keyType:      up.keyType,
		keySources:   up.keySources,
		boundGate:    up.boundGate,
		hasEvent:     true,
		eventFields:  info.receipt,
		eventSources: info.sources,
		sources:      info.sources,
	}, nil
}

func (s *SymbolTable) triggerFromTimeout(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	name, ok1 := traversalAttr(traversal, 1)
	event, ok2 := traversalAttr(traversal, 2)
	if len(traversal) != 3 || !ok1 || !ok2 || event != "expired" {
		return triggerInfo{}, invalidTriggerDiag("timeout trigger must be timeout.<name>.expired", rng)
	}
	info := s.timeouts[name]
	if info == nil {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unknown timeout %q", name), rng)
	}
	return triggerInfo{
		hasKey:       true,
		keyType:      info.keyType,
		keySources:   info.keySources,
		boundGate:    info.boundGate,
		hasEvent:     true,
		eventFields:  info.eventFields,
		eventSources: info.sources,
		sources:      info.sources,
	}, nil
}

func (s *SymbolTable) triggerFromNeuron(traversal hcl.Traversal, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	name, ok1 := traversalAttr(traversal, 1)
	fired, ok2 := traversalAttr(traversal, 2)
	idx, ok3 := traversalIndex(traversal, 3)
	if len(traversal) != 4 || !ok1 || !ok2 || !ok3 || fired != "fired" {
		return triggerInfo{}, invalidTriggerDiag("neuron trigger must be neuron.<name>.fired[\"<emit>\"]", rng)
	}
	emit, ok := ctyString(idx.Key)
	if !ok {
		return triggerInfo{}, invalidTriggerDiag("neuron emit name must be a static string", rng)
	}
	return s.triggerFromNeuronEmit(name, emit, rng)
}

func (s *SymbolTable) triggerFromNeuronEmit(name, emit string, rng hcl.Range) (triggerInfo, hcl.Diagnostics) {
	info := s.neurons[name]
	if info == nil {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unknown neuron %q", name), rng)
	}
	fields, exists := info.emits[emit]
	if !exists {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("neuron %q does not declare emit %q", name, emit), rng)
	}
	return triggerInfo{
		hasKey:       true,
		keyType:      info.keyType,
		keySources:   info.sources,
		hasEvent:     true,
		eventFields:  fields,
		eventSources: info.sources,
		sources:      info.sources,
	}, nil
}

func (s *SymbolTable) triggerFromIndex(e *hclsyntax.IndexExpr) (triggerInfo, hcl.Diagnostics) {
	st, ok := unwrapParenthesesExpr(e.Collection).(*hclsyntax.ScopeTraversalExpr)
	if !ok || len(st.Traversal) == 0 {
		return triggerInfo{}, invalidTriggerDiag("indexed trigger must reference neuron.<name>.fired[\"<emit>\"]", e.Range())
	}
	root, rootOK := st.Traversal[0].(hcl.TraverseRoot)
	if !rootOK || root.Name != "neuron" {
		rootName := ""
		if rootOK {
			rootName = root.Name
		}
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unsupported trigger root %q", rootName), e.Range())
	}
	name, ok1 := traversalAttr(st.Traversal, 1)
	fired, ok2 := traversalAttr(st.Traversal, 2)
	if len(st.Traversal) != 3 || !ok1 || !ok2 || fired != "fired" {
		return triggerInfo{}, invalidTriggerDiag("indexed trigger must reference neuron.<name>.fired[\"<emit>\"]", e.Range())
	}
	emit, ok := evalStaticString(e.Key)
	if !ok {
		return triggerInfo{}, invalidTriggerDiag("neuron emit name must be a static string", e.Range())
	}
	return s.triggerFromNeuronEmit(name, emit, e.Range())
}

func (s *SymbolTable) triggerFromFunction(e *hclsyntax.FunctionCallExpr) (triggerInfo, hcl.Diagnostics) {
	switch e.Name {
	case "rising", "falling", "changed":
	default:
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unsupported trigger function %q", e.Name), e.Range())
	}
	if len(e.Args) != 1 {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("%s trigger requires exactly one argument", e.Name), e.Range())
	}
	arg, ok := unwrapParenthesesExpr(e.Args[0]).(*hclsyntax.ScopeTraversalExpr)
	if !ok {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("%s trigger requires gate.<name>.<field>", e.Name), e.Range())
	}
	gateName, fieldName, indexed, ok := parseGateFieldTraversal(arg.Traversal)
	if !ok {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("%s trigger requires gate.<name>.<field>", e.Name), e.Range())
	}
	if fieldName == "on_true" {
		return triggerInfo{}, invalidTriggerDiag(
			fmt.Sprintf("gate %q does not support on_true; use rising(gate.%s.<field>)", gateName, gateName),
			e.Range(),
		)
	}
	g := s.gates[gateName]
	if g == nil {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("unknown gate %q", gateName), e.Range())
	}
	field, exists := g.fields[fieldName]
	if !exists {
		return triggerInfo{}, invalidTriggerDiag(fmt.Sprintf("gate %q does not declare field %q", gateName, fieldName), e.Range())
	}
	return triggerInfo{
		hasKey:     !indexed,
		keyType:    keyTypeToCty(g.keyBy),
		keySources: field.SourceSignals,
		boundGate:  gateName,
		sources:    field.SourceSignals,
	}, nil
}

func invalidTriggerDiag(detail string, rng hcl.Range) hcl.Diagnostics {
	return hcl.Diagnostics{diagnosticError("Invalid trigger expression", detail, rangePtr(rng))}
}

func parseGateFieldTraversal(traversal hcl.Traversal) (gateName, fieldName string, indexed, ok bool) {
	if len(traversal) < 3 {
		return "", "", false, false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != "gate" {
		return "", "", false, false
	}
	gateAttr, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", "", false, false
	}
	if len(traversal) == 3 {
		fieldAttr, ok := traversal[2].(hcl.TraverseAttr)
		if !ok {
			return "", "", false, false
		}
		return gateAttr.Name, fieldAttr.Name, false, true
	}
	if len(traversal) == 4 {
		if _, isIndex := traversal[2].(hcl.TraverseIndex); isIndex {
			fieldAttr, ok := traversal[3].(hcl.TraverseAttr)
			if !ok {
				return "", "", false, false
			}
			return gateAttr.Name, fieldAttr.Name, true, true
		}
	}
	return "", "", false, false
}

func traversalAttr(traversal hcl.Traversal, idx int) (string, bool) {
	if idx >= len(traversal) {
		return "", false
	}
	attr, ok := traversal[idx].(hcl.TraverseAttr)
	if !ok {
		return "", false
	}
	return attr.Name, true
}

func traversalIndex(traversal hcl.Traversal, idx int) (hcl.TraverseIndex, bool) {
	if idx >= len(traversal) {
		return hcl.TraverseIndex{}, false
	}
	index, ok := traversal[idx].(hcl.TraverseIndex)
	return index, ok
}

func externalAddress(kind string, traversal hcl.Traversal) (string, bool) {
	typeName, ok1 := traversalAttr(traversal, 1)
	name, ok2 := traversalAttr(traversal, 2)
	if !ok1 || !ok2 {
		return "", false
	}
	return kind + "." + typeName + "." + name, true
}

func staticTraversalString(step hcl.Traverser) (string, bool) {
	idx, ok := step.(hcl.TraverseIndex)
	if !ok {
		return "", false
	}
	return ctyString(idx.Key)
}

func ctyString(val cty.Value) (string, bool) {
	if !val.IsKnown() || val.IsNull() || !val.Type().Equals(cty.String) {
		return "", false
	}
	return val.AsString(), true
}

func evalStaticString(expr hcl.Expression) (string, bool) {
	if expr == nil || len(expr.Variables()) != 0 {
		return "", false
	}
	val, diags := expr.Value(nil)
	if diags.HasErrors() {
		return "", false
	}
	return ctyString(val)
}

func staticExprValue(expr hcl.Expression) cty.Value {
	if expr == nil || len(expr.Variables()) != 0 {
		return cty.DynamicVal
	}
	val, diags := expr.Value(nil)
	if diags.HasErrors() || !val.IsKnown() {
		return cty.DynamicVal
	}
	return val
}

func ctyAttrType(t cty.Type, name string) (cty.Type, bool) {
	if t == cty.NilType || t.Equals(cty.DynamicPseudoType) {
		return cty.DynamicPseudoType, true
	}
	if t.IsObjectType() {
		if t.HasAttribute(name) {
			return t.AttributeType(name), true
		}
		return cty.NilType, false
	}
	if t.IsMapType() {
		return t.ElementType(), true
	}
	return cty.NilType, false
}

func ctyIndexType(t cty.Type, key cty.Value) cty.Type {
	if t == cty.NilType || t.Equals(cty.DynamicPseudoType) {
		return cty.DynamicPseudoType
	}
	switch {
	case t.IsListType(), t.IsSetType(), t.IsMapType():
		return t.ElementType()
	case t.IsTupleType():
		if key.IsKnown() && !key.IsNull() && key.Type().Equals(cty.Number) {
			bf := key.AsBigFloat()
			if bf.IsInt() {
				idx, _ := bf.Int64()
				if idx >= 0 && int(idx) < t.Length() {
					return t.TupleElementType(int(idx))
				}
			}
		}
		return cty.DynamicPseudoType
	case t.IsObjectType():
		if key.IsKnown() && !key.IsNull() && key.Type().Equals(cty.String) && t.HasAttribute(key.AsString()) {
			return t.AttributeType(key.AsString())
		}
		return cty.DynamicPseudoType
	default:
		return cty.DynamicPseudoType
	}
}

func keyTypeToCty(keyBy KeyType) cty.Type {
	if keyBy == KeyTypeNumber {
		return cty.Number
	}
	return cty.String
}

func normalizeCtyType(t cty.Type) cty.Type {
	if t == cty.NilType {
		return cty.DynamicPseudoType
	}
	return t
}

func objectTypeFromFields(fields map[string]StaticType) cty.Type {
	if len(fields) == 0 {
		return cty.DynamicPseudoType
	}
	attrs := make(map[string]cty.Type, len(fields))
	for name, st := range fields {
		attrs[name] = normalizeCtyType(st.CtyType)
	}
	return cty.Object(attrs)
}

func mergeFieldMaps(eventFields, resultFields map[string]StaticType) map[string]StaticType {
	out := make(map[string]StaticType, len(eventFields)+len(resultFields))
	for name, st := range eventFields {
		out[name] = st
	}
	for name, st := range resultFields {
		out[name] = st
	}
	return out
}

func mergeSources(types ...StaticType) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, st := range types {
		for _, src := range st.SourceSignals {
			if src == "" {
				continue
			}
			if _, ok := seen[src]; ok {
				continue
			}
			seen[src] = struct{}{}
			out = append(out, src)
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return out
}

func withSources(st StaticType, extra ...string) StaticType {
	if len(extra) == 0 {
		return st
	}
	st.SourceSignals = mergeSources(st, StaticType{SourceSignals: extra})
	return st
}

func combineLifecycle(a, b LifecycleKind) LifecycleKind {
	if a == LifecycleState || b == LifecycleState {
		return LifecycleState
	}
	if a == LifecycleResult || b == LifecycleResult {
		return LifecycleResult
	}
	if a == LifecycleEvent || b == LifecycleEvent {
		return LifecycleEvent
	}
	return LifecycleScalar
}

func combineArgLifecycle(args []StaticType) LifecycleKind {
	out := LifecycleScalar
	for _, arg := range args {
		out = combineLifecycle(out, arg.Lifecycle)
	}
	return out
}

func firstAnswer(a, b AnswerKind) AnswerKind {
	if a != AnswerNone {
		return a
	}
	return b
}

func derivedDeps(expr hcl.Expression, derivedSet map[string]struct{}) []string {
	if expr == nil {
		return nil
	}
	seen := make(map[string]struct{})
	for _, traversal := range expr.Variables() {
		if len(traversal) == 0 {
			continue
		}
		root, ok := traversal[0].(hcl.TraverseRoot)
		if !ok {
			continue
		}
		if _, isDerived := derivedSet[root.Name]; isDerived {
			seen[root.Name] = struct{}{}
		}
	}
	return sortedKeys(seen)
}

func sortedKeys[V any](m map[string]V) []string {
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func sortedExprKeys(m map[string]hcl.Expression) []string {
	return sortedKeys(m)
}

func sortedJudgeKeys(m map[string]*judgeInfo) []string {
	return sortedKeys(m)
}

func sortedTaskKeys(m map[string]*taskInfo) []string {
	return sortedKeys(m)
}

func sortedReflexKeys(m map[string]*reflexInfo) []string {
	return sortedKeys(m)
}

func sortedGateKeys(m map[string]*gateInfo) []string {
	return sortedKeys(m)
}

func sortedTimeoutKeys(m map[string]*timeoutInfo) []string {
	return sortedKeys(m)
}

func sortedNeuronKeys(m map[string]*neuronInfo) []string {
	return sortedKeys(m)
}
