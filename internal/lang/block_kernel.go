package lang

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/golden"
	"github.com/zclconf/go-cty/cty"
)

type KeyType string

const (
	KeyTypeString KeyType = "string"
	KeyTypeNumber KeyType = "number"
)

type GateOnSlot struct {
	Name     string
	FromExpr hcl.Expression
	KeyExpr  hcl.Expression
	WhenExpr hcl.Expression
	Range    hcl.Range
}

type GateGCSpec struct {
	WhenExpr hcl.Expression
	IdleFor  time.Duration
	Range    hcl.Range
}

type GateBlock struct {
	Name    string
	KeyBy   KeyType
	OnSlots []GateOnSlot
	Merge   map[string]hcl.Expression
	Derived map[string]hcl.Expression
	GC      *GateGCSpec
	Range   hcl.Range
}

func (g GateBlock) Address() string { return "gate." + g.Name }

type TimeoutBlock struct {
	Name        string
	WhileExpr   hcl.Expression
	After       time.Duration
	RepeatEvery time.Duration
	Range       hcl.Range
}

func (t TimeoutBlock) Address() string { return "timeout." + t.Name }

type NeuronInput struct {
	Name            string
	FromExpr        hcl.Expression
	KeyExpr         hcl.Expression
	ScoreExpr       hcl.Expression
	WhenExpr        hcl.Expression
	EvidenceKeyExpr hcl.Expression
	Range           hcl.Range
}

type NeuronEmit struct {
	Name  string
	Attrs map[string]hcl.Expression
	Range hcl.Range
}

type NeuronBlock struct {
	Name      string
	KeyBy     KeyType
	Threshold float64
	Decay     time.Duration
	Cooldown  time.Duration
	Inputs    []NeuronInput
	Emits     []NeuronEmit
	Range     hcl.Range
}

func (n NeuronBlock) Address() string { return "neuron." + n.Name }

type KernelBlocks struct {
	Gates    []GateBlock
	Timeouts []TimeoutBlock
	Neurons  []NeuronBlock
}

const (
	durationNanosPerDay = uint64(24 * time.Hour)
	durationScale       = uint64(100_000_000_000_000)
	durationScaleDigits = 14
	maxDurationNanos    = uint64(math.MaxInt64)
)

func ParseDuration(raw string) (time.Duration, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("lang: invalid duration %q: empty", raw)
	}
	for _, r := range s {
		if r == '-' || r == '+' || unicode.IsSpace(r) {
			return 0, fmt.Errorf("lang: invalid duration %q: unexpected character %q", raw, r)
		}
	}

	var total uint64
	for i := 0; i < len(s); {
		part, next, err := parseDurationSegment(s, i)
		if err != nil {
			return 0, fmt.Errorf("lang: invalid duration %q: %w", raw, err)
		}
		if part > maxDurationNanos-total {
			return 0, fmt.Errorf("lang: invalid duration %q: overflow", raw)
		}
		total += part
		i = next
	}
	return time.Duration(total), nil
}

func parseDurationSegment(s string, start int) (uint64, int, error) {
	i := start
	for i < len(s) && isASCIIDigit(s[i]) {
		i++
	}
	if i == start {
		return 0, start, fmt.Errorf("expected integer at offset %d", start)
	}
	intPart, err := parseDurationUint(s[start:i])
	if err != nil {
		return 0, start, err
	}

	fracStart := i
	if i < len(s) && s[i] == '.' {
		i++
		fracStart = i
		for i < len(s) && isASCIIDigit(s[i]) {
			i++
		}
		if i == fracStart {
			return 0, start, fmt.Errorf("expected fraction digits at offset %d", fracStart)
		}
	}
	fracDigits := s[fracStart:i]

	unitStart := i
	for i < len(s) && !isASCIIDigit(s[i]) && s[i] != '.' {
		i++
	}
	unitNs, ok := durationUnitNs(s[unitStart:i])
	if !ok {
		return 0, start, fmt.Errorf("unknown unit %q at offset %d", s[unitStart:i], unitStart)
	}
	part, err := durationSegmentNanos(intPart, fracDigits, unitNs)
	if err != nil {
		return 0, start, err
	}
	return part, i, nil
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func parseDurationUint(digits string) (uint64, error) {
	var v uint64
	for i := 0; i < len(digits); i++ {
		d := uint64(digits[i] - '0')
		if v > (math.MaxUint64-d)/10 {
			return 0, fmt.Errorf("integer overflow")
		}
		v = v*10 + d
	}
	return v, nil
}

func durationUnitNs(unit string) (uint64, bool) {
	switch unit {
	case "ns":
		return uint64(time.Nanosecond), true
	case "us", "µs", "μs":
		return uint64(time.Microsecond), true
	case "ms":
		return uint64(time.Millisecond), true
	case "s":
		return uint64(time.Second), true
	case "m":
		return uint64(time.Minute), true
	case "h":
		return uint64(time.Hour), true
	case "d":
		return durationNanosPerDay, true
	default:
		return 0, false
	}
}

func durationSegmentNanos(intPart uint64, fracDigits string, unitNs uint64) (uint64, error) {
	if intPart > maxDurationNanos/unitNs {
		return 0, fmt.Errorf("segment overflows int64 nanoseconds")
	}
	intNs := intPart * unitNs

	fracNs, err := durationFractionNanos(fracDigits, unitNs)
	if err != nil {
		return 0, err
	}
	if fracNs > maxDurationNanos-intNs {
		return 0, fmt.Errorf("segment overflows int64 nanoseconds")
	}
	return intNs + fracNs, nil
}

func durationFractionNanos(fracDigits string, unitNs uint64) (uint64, error) {
	if fracDigits == "" {
		return 0, nil
	}
	head := fracDigits
	tail := ""
	if len(head) > durationScaleDigits {
		head = head[:durationScaleDigits]
		tail = fracDigits[durationScaleDigits:]
	}
	head += strings.Repeat("0", durationScaleDigits-len(head))
	frac14, err := parseDurationUint(head)
	if err != nil {
		return 0, err
	}
	hi, lo := bits.Mul64(frac14, unitNs)
	quot, rem := bits.Div64(hi, lo, durationScale)
	if !hasNonZeroDigit(tail) {
		return quot, nil
	}
	need := durationScale - rem
	if need >= unitNs {
		return quot, nil
	}
	if fractionTailAtLeast(tail, need, unitNs) {
		return quot + 1, nil
	}
	return quot, nil
}

func hasNonZeroDigit(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] != '0' {
			return true
		}
	}
	return false
}

func fractionTailAtLeast(tail string, need, unit uint64) bool {
	rem := need
	for i := 0; i < len(tail); i++ {
		rem *= 10
		digit := rem / unit
		rem %= unit
		td := uint64(tail[i] - '0')
		if td > digit {
			return true
		}
		if td < digit {
			return false
		}
	}
	return rem == 0
}

func parseKeyBy(expr hcl.Expression) (KeyType, hcl.Diagnostics) {
	traversal, diags := hcl.AbsTraversalForExpr(expr)
	if diags.HasErrors() || len(traversal) != 1 {
		return "", hcl.Diagnostics{diagnosticError(
			"Invalid key_by",
			"key_by must be the bare identifier string or number",
			rangePtr(expr.Range()),
		)}
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return "", hcl.Diagnostics{diagnosticError(
			"Invalid key_by",
			"key_by must be the bare identifier string or number",
			rangePtr(expr.Range()),
		)}
	}
	switch root.Name {
	case string(KeyTypeString):
		return KeyTypeString, nil
	case string(KeyTypeNumber):
		return KeyTypeNumber, nil
	default:
		return "", hcl.Diagnostics{diagnosticError(
			"Invalid key_by",
			fmt.Sprintf("key_by must be string or number, got %q", root.Name),
			rangePtr(expr.Range()),
		)}
	}
}

func DecodeKernelBlocks(blocks []*golden.HclBlock) (KernelBlocks, hcl.Diagnostics) {
	var result KernelBlocks
	var diags hcl.Diagnostics
	diags = append(diags, decodeKernelGates(blocks, &result)...)
	diags = append(diags, decodeKernelTimeouts(blocks, &result)...)
	diags = append(diags, decodeKernelNeurons(blocks, &result)...)
	return result, diags
}

func decodeKernelGates(blocks []*golden.HclBlock, result *KernelBlocks) hcl.Diagnostics {
	var diags hcl.Diagnostics
	seen := make(map[string]struct{})
	for _, block := range filterBlocksByType(blocks, "gate") {
		gate, gateDiags := decodeGateBlock(block)
		diags = append(diags, gateDiags...)
		if gate.Name == "" {
			continue
		}
		address := gate.Address()
		if _, dup := seen[address]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate gate address",
				fmt.Sprintf("gate address %q is declared more than once", address),
				rangePtr(gate.Range),
			))
			continue
		}
		seen[address] = struct{}{}
		if gateDiags.HasErrors() {
			continue
		}
		result.Gates = append(result.Gates, gate)
	}
	return diags
}

func decodeKernelTimeouts(blocks []*golden.HclBlock, result *KernelBlocks) hcl.Diagnostics {
	var diags hcl.Diagnostics
	seen := make(map[string]struct{})
	for _, block := range filterBlocksByType(blocks, "timeout") {
		timeout, timeoutDiags := decodeTimeoutBlock(block)
		diags = append(diags, timeoutDiags...)
		if timeout.Name == "" {
			continue
		}
		address := timeout.Address()
		if _, dup := seen[address]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate timeout address",
				fmt.Sprintf("timeout address %q is declared more than once", address),
				rangePtr(timeout.Range),
			))
			continue
		}
		seen[address] = struct{}{}
		if timeoutDiags.HasErrors() {
			continue
		}
		result.Timeouts = append(result.Timeouts, timeout)
	}
	return diags
}

func decodeKernelNeurons(blocks []*golden.HclBlock, result *KernelBlocks) hcl.Diagnostics {
	var diags hcl.Diagnostics
	seen := make(map[string]struct{})
	for _, block := range filterBlocksByType(blocks, "neuron") {
		neuron, neuronDiags := decodeNeuronBlock(block)
		diags = append(diags, neuronDiags...)
		if neuron.Name == "" {
			continue
		}
		address := neuron.Address()
		if _, dup := seen[address]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate neuron address",
				fmt.Sprintf("neuron address %q is declared more than once", address),
				rangePtr(neuron.Range),
			))
			continue
		}
		seen[address] = struct{}{}
		if neuronDiags.HasErrors() {
			continue
		}
		result.Neurons = append(result.Neurons, neuron)
	}
	return diags
}

func decodeKernelLabel(block *golden.HclBlock, kind string) (string, hcl.Diagnostics) {
	if len(block.Labels) != 1 {
		return "", hcl.Diagnostics{diagnosticError(
			"Invalid "+kind+" block labels",
			fmt.Sprintf("%s block requires exactly one name label", kind),
			rangePtr(hclBlockRange(block)),
		)}
	}
	name := block.Labels[0]
	if strings.TrimSpace(name) == "" {
		return "", hcl.Diagnostics{diagnosticError(
			"Blank "+kind+" name",
			fmt.Sprintf("%s block name label must not be blank", kind),
			rangePtr(hclBlockRange(block)),
		)}
	}
	return name, nil
}

func unwrapParenthesesExpr(expr hcl.Expression) hcl.Expression {
	for {
		parens, ok := expr.(*hclsyntax.ParenthesesExpr)
		if !ok {
			return expr
		}
		expr = parens.Expression
	}
}

func decodePositiveDurationAttr(attr *golden.HclAttribute, name, owner string) (time.Duration, hcl.Diagnostics) {
	raw, ok := staticStringLiteral(unwrapParenthesesExpr(attr.Expr))
	if !ok {
		return 0, hcl.Diagnostics{diagnosticError(
			"Invalid "+name+" duration",
			fmt.Sprintf("%s %s must be a static string literal", owner, name),
			rangePtr(attr.SrcRange),
		)}
	}
	d, err := ParseDuration(raw)
	if err != nil {
		return 0, hcl.Diagnostics{diagnosticError(
			"Invalid "+name+" duration",
			fmt.Sprintf("%s %s %q is invalid: %v", owner, name, raw, err),
			rangePtr(attr.SrcRange),
		)}
	}
	if d <= 0 {
		return 0, hcl.Diagnostics{diagnosticError(
			"Non-positive "+name+" duration",
			fmt.Sprintf("%s %s must be greater than zero, got %q", owner, name, raw),
			rangePtr(attr.SrcRange),
		)}
	}
	return d, nil
}

func decodeGateBlock(block *golden.HclBlock) (GateBlock, hcl.Diagnostics) {
	name, diags := decodeKernelLabel(block, "gate")
	if diags.HasErrors() {
		return GateBlock{}, diags
	}
	gate := GateBlock{
		Name:    name,
		Merge:   make(map[string]hcl.Expression),
		Derived: make(map[string]hcl.Expression),
		Range:   hclBlockRange(block),
	}
	diags = append(diags, decodeGateAttributes(block, &gate)...)
	diags = append(diags, decodeGateNestedBlocks(block, &gate)...)
	return gate, diags
}

func decodeGateAttributes(block *golden.HclBlock, gate *GateBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	keyBySeen := false
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		attr := attrs[attrName]
		switch attrName {
		case "key_by":
			keyBySeen = true
			keyBy, keyDiags := parseKeyBy(attr.Expr)
			diags = append(diags, keyDiags...)
			if !keyDiags.HasErrors() {
				gate.KeyBy = keyBy
			}
		default:
			diags = append(diags, diagnosticError(
				"Unsupported gate attribute",
				fmt.Sprintf("gate %q does not accept attribute %q", gate.Name, attrName),
				rangePtr(attr.SrcRange),
			))
		}
	}
	if !keyBySeen {
		diags = append(diags, diagnosticError(
			"Missing gate key_by",
			fmt.Sprintf("gate %q must declare key_by", gate.Name),
			rangePtr(gate.Range),
		))
	}
	return diags
}

func decodeGateNestedBlocks(block *golden.HclBlock, gate *GateBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	var onBlocks, mergeBlocks, derivedBlocks, gcBlocks []*golden.HclBlock
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		switch nested.Type {
		case "on":
			onBlocks = append(onBlocks, nested)
		case "merge":
			mergeBlocks = append(mergeBlocks, nested)
		case "derived":
			derivedBlocks = append(derivedBlocks, nested)
		case "gc":
			gcBlocks = append(gcBlocks, nested)
		default:
			diags = append(diags, diagnosticError(
				"Unsupported gate nested block",
				fmt.Sprintf("gate %q does not accept nested block %q", gate.Name, nested.Type),
				rangePtr(hclBlockRange(nested)),
			))
		}
	}
	diags = append(diags, decodeGateOnSlots(onBlocks, gate)...)
	diags = append(diags, decodeGateMapBlocks(mergeBlocks, "merge", gate, &gate.Merge)...)
	diags = append(diags, decodeGateMapBlocks(derivedBlocks, "derived", gate, &gate.Derived)...)
	diags = append(diags, decodeGateGCBlocks(gcBlocks, gate)...)
	diags = append(diags, checkGateMergeDerivedConflicts(gate)...)
	return diags
}

func decodeGateOnSlots(blocks []*golden.HclBlock, gate *GateBlock) hcl.Diagnostics {
	if len(blocks) == 0 {
		return hcl.Diagnostics{diagnosticError(
			"Missing gate on block",
			fmt.Sprintf("gate %q must declare at least one on block", gate.Name),
			rangePtr(gate.Range),
		)}
	}
	var diags hcl.Diagnostics
	seen := make(map[string]struct{}, len(blocks))
	for _, block := range blocks {
		slot, slotDiags := decodeGateOnBlock(block)
		diags = append(diags, slotDiags...)
		if slot.Name == "" {
			continue
		}
		if _, dup := seen[slot.Name]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate gate on slot",
				fmt.Sprintf("gate %q declares on slot %q more than once", gate.Name, slot.Name),
				rangePtr(slot.Range),
			))
			continue
		}
		seen[slot.Name] = struct{}{}
		gate.OnSlots = append(gate.OnSlots, slot)
	}
	return diags
}

func decodeGateOnBlock(block *golden.HclBlock) (GateOnSlot, hcl.Diagnostics) {
	name, diags := decodeKernelLabel(block, "on")
	if diags.HasErrors() {
		return GateOnSlot{}, diags
	}
	slot := GateOnSlot{Name: name, Range: hclBlockRange(block)}
	fromSeen, keySeen := false, false
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		attr := attrs[attrName]
		switch attrName {
		case "from":
			slot.FromExpr = attr.Expr
			fromSeen = true
		case "key":
			slot.KeyExpr = attr.Expr
			keySeen = true
		case "when":
			slot.WhenExpr = attr.Expr
		default:
			diags = append(diags, diagnosticError(
				"Unsupported on attribute",
				fmt.Sprintf("on %q does not accept attribute %q", name, attrName),
				rangePtr(attr.SrcRange),
			))
		}
	}
	diags = append(diags, rejectNonMetaNestedBlocks(block, "on", name)...)
	if !fromSeen {
		diags = append(diags, diagnosticError(
			"Missing on from expression",
			fmt.Sprintf("on %q must declare from", name),
			rangePtr(slot.Range),
		))
	}
	if !keySeen {
		diags = append(diags, diagnosticError(
			"Missing on key expression",
			fmt.Sprintf("on %q must declare key", name),
			rangePtr(slot.Range),
		))
	}
	return slot, diags
}

func rejectNonMetaNestedBlocks(block *golden.HclBlock, kind, owner string) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		detail := fmt.Sprintf("%s block does not accept nested block %q", kind, nested.Type)
		if owner != "" {
			detail = fmt.Sprintf("%s %q does not accept nested block %q", kind, owner, nested.Type)
		}
		diags = append(diags, diagnosticError(
			"Unsupported "+kind+" nested block",
			detail,
			rangePtr(hclBlockRange(nested)),
		))
	}
	return diags
}

func decodeGateMapBlocks(blocks []*golden.HclBlock, kind string, gate *GateBlock, target *map[string]hcl.Expression) hcl.Diagnostics {
	if len(blocks) == 0 {
		return hcl.Diagnostics{diagnosticError(
			"Missing gate "+kind+" block",
			fmt.Sprintf("gate %q must declare exactly one %s block", gate.Name, kind),
			rangePtr(gate.Range),
		)}
	}
	var diags hcl.Diagnostics
	for _, extra := range blocks[1:] {
		diags = append(diags, diagnosticError(
			"Duplicate gate "+kind+" block",
			fmt.Sprintf("gate %q allows exactly one %s block", gate.Name, kind),
			rangePtr(hclBlockRange(extra)),
		))
	}
	exprs, mapDiags := decodeGateMapBlock(blocks[0], kind)
	diags = append(diags, mapDiags...)
	*target = exprs
	return diags
}

func decodeGateMapBlock(block *golden.HclBlock, kind string) (map[string]hcl.Expression, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	if len(block.Labels) != 0 {
		diags = append(diags, diagnosticError(
			"Invalid "+kind+" block labels",
			fmt.Sprintf("%s block must not have labels", kind),
			rangePtr(hclBlockRange(block)),
		))
	}
	exprs := make(map[string]hcl.Expression)
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		exprs[attrName] = attrs[attrName].Expr
	}
	if len(exprs) == 0 {
		diags = append(diags, diagnosticError(
			"Empty "+kind+" block",
			fmt.Sprintf("%s block must declare at least one attribute", kind),
			rangePtr(hclBlockRange(block)),
		))
	}
	diags = append(diags, rejectNonMetaNestedBlocks(block, kind, "")...)
	return exprs, diags
}

func decodeGateGCBlocks(blocks []*golden.HclBlock, gate *GateBlock) hcl.Diagnostics {
	if len(blocks) == 0 {
		return nil
	}
	var diags hcl.Diagnostics
	for _, extra := range blocks[1:] {
		diags = append(diags, diagnosticError(
			"Duplicate gate gc block",
			fmt.Sprintf("gate %q allows at most one gc block", gate.Name),
			rangePtr(hclBlockRange(extra)),
		))
	}
	gc, gcDiags := decodeGateGCBlock(blocks[0])
	diags = append(diags, gcDiags...)
	gate.GC = gc
	return diags
}

func decodeGateGCBlock(block *golden.HclBlock) (*GateGCSpec, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	if len(block.Labels) != 0 {
		diags = append(diags, diagnosticError(
			"Invalid gc block labels",
			"gc block must not have labels",
			rangePtr(hclBlockRange(block)),
		))
	}
	gc := &GateGCSpec{Range: hclBlockRange(block)}
	whenSeen, idleSeen := false, false
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		attr := attrs[attrName]
		switch attrName {
		case "when":
			gc.WhenExpr = attr.Expr
			whenSeen = true
		case "idle_for":
			idleSeen = true
			d, dDiags := decodePositiveDurationAttr(attr, "idle_for", "gc")
			diags = append(diags, dDiags...)
			if !dDiags.HasErrors() {
				gc.IdleFor = d
			}
		default:
			diags = append(diags, diagnosticError(
				"Unsupported gc attribute",
				fmt.Sprintf("gc block does not accept attribute %q", attrName),
				rangePtr(attr.SrcRange),
			))
		}
	}
	diags = append(diags, rejectNonMetaNestedBlocks(block, "gc", "")...)
	if !whenSeen {
		diags = append(diags, diagnosticError(
			"Missing gc when expression",
			"gc block must declare when",
			rangePtr(gc.Range),
		))
	}
	if !idleSeen {
		diags = append(diags, diagnosticError(
			"Missing gc idle_for duration",
			"gc block must declare idle_for",
			rangePtr(gc.Range),
		))
	}
	return gc, diags
}

func checkGateMergeDerivedConflicts(gate *GateBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	keys := make([]string, 0, len(gate.Derived))
	for key := range gate.Derived {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if _, ok := gate.Merge[key]; !ok {
			continue
		}
		diags = append(diags, diagnosticError(
			"Derived pin conflicts with merge slot",
			fmt.Sprintf("gate %q derived pin %q conflicts with merge slot %q", gate.Name, key, key),
			rangePtr(gate.Derived[key].Range()),
		))
	}
	return diags
}

func decodeTimeoutBlock(block *golden.HclBlock) (TimeoutBlock, hcl.Diagnostics) {
	name, diags := decodeKernelLabel(block, "timeout")
	if diags.HasErrors() {
		return TimeoutBlock{}, diags
	}
	timeout := TimeoutBlock{Name: name, Range: hclBlockRange(block)}
	whileSeen, afterSeen := false, false
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		attr := attrs[attrName]
		switch attrName {
		case "while":
			timeout.WhileExpr = attr.Expr
			whileSeen = true
		case "after":
			afterSeen = true
			d, dDiags := decodePositiveDurationAttr(attr, "after", "timeout")
			diags = append(diags, dDiags...)
			if !dDiags.HasErrors() {
				timeout.After = d
			}
		case "repeat_every":
			d, dDiags := decodePositiveDurationAttr(attr, "repeat_every", "timeout")
			diags = append(diags, dDiags...)
			if !dDiags.HasErrors() {
				timeout.RepeatEvery = d
			}
		default:
			diags = append(diags, diagnosticError(
				"Unsupported timeout attribute",
				fmt.Sprintf("timeout %q does not accept attribute %q", name, attrName),
				rangePtr(attr.SrcRange),
			))
		}
	}
	diags = append(diags, rejectNonMetaNestedBlocks(block, "timeout", name)...)
	if !whileSeen {
		diags = append(diags, diagnosticError(
			"Missing timeout while expression",
			fmt.Sprintf("timeout %q must declare while", name),
			rangePtr(timeout.Range),
		))
	}
	if !afterSeen {
		diags = append(diags, diagnosticError(
			"Missing timeout after duration",
			fmt.Sprintf("timeout %q must declare after", name),
			rangePtr(timeout.Range),
		))
	}
	return timeout, diags
}

func decodeNeuronBlock(block *golden.HclBlock) (NeuronBlock, hcl.Diagnostics) {
	name, diags := decodeKernelLabel(block, "neuron")
	if diags.HasErrors() {
		return NeuronBlock{}, diags
	}
	neuron := NeuronBlock{Name: name, Range: hclBlockRange(block)}
	keyBySeen, thresholdSeen, decaySeen := false, false, false
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		attr := attrs[attrName]
		switch attrName {
		case "key_by":
			keyBySeen = true
			keyBy, keyDiags := parseKeyBy(attr.Expr)
			diags = append(diags, keyDiags...)
			if !keyDiags.HasErrors() {
				neuron.KeyBy = keyBy
			}
		case "threshold":
			thresholdSeen = true
			threshold, tDiags := decodeNeuronThreshold(attr)
			diags = append(diags, tDiags...)
			if !tDiags.HasErrors() {
				neuron.Threshold = threshold
			}
		case "decay":
			decaySeen = true
			d, dDiags := decodePositiveDurationAttr(attr, "decay", "neuron")
			diags = append(diags, dDiags...)
			if !dDiags.HasErrors() {
				neuron.Decay = d
			}
		case "cooldown":
			d, cDiags := decodeNeuronCooldown(attr)
			diags = append(diags, cDiags...)
			if !cDiags.HasErrors() {
				neuron.Cooldown = d
			}
		default:
			diags = append(diags, diagnosticError(
				"Unsupported neuron attribute",
				fmt.Sprintf("neuron %q does not accept attribute %q", name, attrName),
				rangePtr(attr.SrcRange),
			))
		}
	}
	diags = append(diags, decodeNeuronNestedBlocks(block, &neuron)...)
	if !keyBySeen {
		diags = append(diags, diagnosticError(
			"Missing neuron key_by",
			fmt.Sprintf("neuron %q must declare key_by", name),
			rangePtr(neuron.Range),
		))
	}
	if !thresholdSeen {
		diags = append(diags, diagnosticError(
			"Missing neuron threshold",
			fmt.Sprintf("neuron %q must declare threshold", name),
			rangePtr(neuron.Range),
		))
	}
	if !decaySeen {
		diags = append(diags, diagnosticError(
			"Missing neuron decay",
			fmt.Sprintf("neuron %q must declare decay", name),
			rangePtr(neuron.Range),
		))
	}
	return neuron, diags
}

func decodeNeuronThreshold(attr *golden.HclAttribute) (float64, hcl.Diagnostics) {
	val, valDiags := attr.Expr.Value(nil)
	if valDiags.HasErrors() || !val.IsKnown() || val.IsNull() || !val.Type().Equals(cty.Number) {
		return 0, hcl.Diagnostics{diagnosticError(
			"Invalid neuron threshold",
			"threshold must be a static finite positive number",
			rangePtr(attr.SrcRange),
		)}
	}
	f, _ := val.AsBigFloat().Float64()
	if math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
		return 0, hcl.Diagnostics{diagnosticError(
			"Invalid neuron threshold",
			"threshold must be a finite positive number",
			rangePtr(attr.SrcRange),
		)}
	}
	return f, nil
}

type cooldownItem struct {
	key  string
	item hclsyntax.ObjectConsItem
}

func decodeNeuronCooldown(attr *golden.HclAttribute) (time.Duration, hcl.Diagnostics) {
	obj, ok := unwrapParenthesesExpr(attr.Expr).(*hclsyntax.ObjectConsExpr)
	if !ok {
		return 0, hcl.Diagnostics{diagnosticError(
			"Invalid neuron cooldown",
			"cooldown must be a static object literal with a mute_for duration",
			rangePtr(attr.SrcRange),
		)}
	}
	var diags hcl.Diagnostics
	items := make([]cooldownItem, 0, len(obj.Items))
	for _, item := range obj.Items {
		key, ok := staticObjectKey(item.KeyExpr)
		if !ok {
			diags = append(diags, diagnosticError(
				"Invalid neuron cooldown key",
				"cooldown object keys must be static strings",
				rangePtr(item.KeyExpr.Range()),
			))
			continue
		}
		items = append(items, cooldownItem{key: key, item: item})
	}
	slices.SortStableFunc(items, func(a, b cooldownItem) int {
		return strings.Compare(a.key, b.key)
	})
	muteFor, muteSeen, itemDiags := decodeCooldownItems(items)
	diags = append(diags, itemDiags...)
	if !muteSeen {
		diags = append(diags, diagnosticError(
			"Missing neuron cooldown mute_for",
			"cooldown object must declare mute_for",
			rangePtr(attr.SrcRange),
		))
	}
	return muteFor, diags
}

func decodeCooldownItems(items []cooldownItem) (time.Duration, bool, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	var muteFor time.Duration
	muteSeen := false
	for _, entry := range items {
		if entry.key != "mute_for" {
			diags = append(diags, diagnosticError(
				"Unknown neuron cooldown key",
				fmt.Sprintf("cooldown object does not accept key %q", entry.key),
				rangePtr(entry.item.KeyExpr.Range()),
			))
			continue
		}
		if muteSeen {
			diags = append(diags, diagnosticError(
				"Duplicate neuron cooldown key",
				"cooldown object repeats key \"mute_for\"",
				rangePtr(entry.item.KeyExpr.Range()),
			))
			continue
		}
		muteSeen = true
		d, dDiags := decodeCooldownMuteFor(entry.item)
		diags = append(diags, dDiags...)
		if !dDiags.HasErrors() {
			muteFor = d
		}
	}
	return muteFor, muteSeen, diags
}

func decodeCooldownMuteFor(item hclsyntax.ObjectConsItem) (time.Duration, hcl.Diagnostics) {
	raw, ok := staticStringLiteral(unwrapParenthesesExpr(item.ValueExpr))
	if !ok {
		return 0, hcl.Diagnostics{diagnosticError(
			"Invalid neuron cooldown mute_for",
			"cooldown mute_for must be a static string literal",
			rangePtr(item.ValueExpr.Range()),
		)}
	}
	d, err := ParseDuration(raw)
	if err != nil {
		return 0, hcl.Diagnostics{diagnosticError(
			"Invalid neuron cooldown mute_for",
			fmt.Sprintf("cooldown mute_for %q is invalid: %v", raw, err),
			rangePtr(item.ValueExpr.Range()),
		)}
	}
	if d <= 0 {
		return 0, hcl.Diagnostics{diagnosticError(
			"Non-positive neuron cooldown mute_for",
			fmt.Sprintf("cooldown mute_for must be greater than zero, got %q", raw),
			rangePtr(item.ValueExpr.Range()),
		)}
	}
	return d, nil
}

func decodeNeuronNestedBlocks(block *golden.HclBlock, neuron *NeuronBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	var inputBlocks, emitBlocks []*golden.HclBlock
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		switch nested.Type {
		case "input":
			inputBlocks = append(inputBlocks, nested)
		case "emit":
			emitBlocks = append(emitBlocks, nested)
		default:
			diags = append(diags, diagnosticError(
				"Unsupported neuron nested block",
				fmt.Sprintf("neuron %q does not accept nested block %q", neuron.Name, nested.Type),
				rangePtr(hclBlockRange(nested)),
			))
		}
	}
	diags = append(diags, decodeNeuronInputs(inputBlocks, neuron)...)
	diags = append(diags, decodeNeuronEmits(emitBlocks, neuron)...)
	return diags
}

func decodeNeuronInputs(blocks []*golden.HclBlock, neuron *NeuronBlock) hcl.Diagnostics {
	if len(blocks) == 0 {
		return hcl.Diagnostics{diagnosticError(
			"Missing neuron input block",
			fmt.Sprintf("neuron %q must declare at least one input block", neuron.Name),
			rangePtr(neuron.Range),
		)}
	}
	var diags hcl.Diagnostics
	seen := make(map[string]struct{}, len(blocks))
	for _, block := range blocks {
		input, inputDiags := decodeNeuronInputBlock(block)
		diags = append(diags, inputDiags...)
		if input.Name == "" {
			continue
		}
		if _, dup := seen[input.Name]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate neuron input",
				fmt.Sprintf("neuron %q declares input %q more than once", neuron.Name, input.Name),
				rangePtr(input.Range),
			))
			continue
		}
		seen[input.Name] = struct{}{}
		neuron.Inputs = append(neuron.Inputs, input)
	}
	return diags
}

func decodeNeuronInputBlock(block *golden.HclBlock) (NeuronInput, hcl.Diagnostics) {
	name, diags := decodeKernelLabel(block, "input")
	if diags.HasErrors() {
		return NeuronInput{}, diags
	}
	input := NeuronInput{Name: name, Range: hclBlockRange(block)}
	fromSeen, keySeen, scoreSeen := false, false, false
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		attr := attrs[attrName]
		switch attrName {
		case "from":
			input.FromExpr = attr.Expr
			fromSeen = true
		case "key":
			input.KeyExpr = attr.Expr
			keySeen = true
		case "score":
			input.ScoreExpr = attr.Expr
			scoreSeen = true
		case "when":
			input.WhenExpr = attr.Expr
		case "evidence_key":
			input.EvidenceKeyExpr = attr.Expr
		default:
			diags = append(diags, diagnosticError(
				"Unsupported input attribute",
				fmt.Sprintf("input %q does not accept attribute %q", name, attrName),
				rangePtr(attr.SrcRange),
			))
		}
	}
	diags = append(diags, rejectNonMetaNestedBlocks(block, "input", name)...)
	if !fromSeen {
		diags = append(diags, diagnosticError(
			"Missing input from expression",
			fmt.Sprintf("input %q must declare from", name),
			rangePtr(input.Range),
		))
	}
	if !keySeen {
		diags = append(diags, diagnosticError(
			"Missing input key expression",
			fmt.Sprintf("input %q must declare key", name),
			rangePtr(input.Range),
		))
	}
	if !scoreSeen {
		diags = append(diags, diagnosticError(
			"Missing input score expression",
			fmt.Sprintf("input %q must declare score", name),
			rangePtr(input.Range),
		))
	}
	return input, diags
}

func decodeNeuronEmits(blocks []*golden.HclBlock, neuron *NeuronBlock) hcl.Diagnostics {
	if len(blocks) == 0 {
		return hcl.Diagnostics{diagnosticError(
			"Missing neuron emit block",
			fmt.Sprintf("neuron %q must declare at least one emit block", neuron.Name),
			rangePtr(neuron.Range),
		)}
	}
	var diags hcl.Diagnostics
	seen := make(map[string]struct{}, len(blocks))
	for _, block := range blocks {
		emit, emitDiags := decodeNeuronEmitBlock(block)
		diags = append(diags, emitDiags...)
		if emit.Name == "" {
			continue
		}
		if _, dup := seen[emit.Name]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate neuron emit",
				fmt.Sprintf("neuron %q declares emit %q more than once", neuron.Name, emit.Name),
				rangePtr(emit.Range),
			))
			continue
		}
		seen[emit.Name] = struct{}{}
		neuron.Emits = append(neuron.Emits, emit)
	}
	return diags
}

func decodeNeuronEmitBlock(block *golden.HclBlock) (NeuronEmit, hcl.Diagnostics) {
	name, diags := decodeKernelLabel(block, "emit")
	if diags.HasErrors() {
		return NeuronEmit{}, diags
	}
	emit := NeuronEmit{
		Name:  name,
		Attrs: make(map[string]hcl.Expression),
		Range: hclBlockRange(block),
	}
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		emit.Attrs[attrName] = attrs[attrName].Expr
	}
	diags = append(diags, rejectNonMetaNestedBlocks(block, "emit", name)...)
	return emit, diags
}
