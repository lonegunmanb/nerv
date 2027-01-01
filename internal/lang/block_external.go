package lang

import (
	"fmt"
	"strings"
	"time"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/golden"
	"github.com/zclconf/go-cty/cty"
	"github.com/zclconf/go-cty/cty/convert"
)

// RequireSpec holds the expressions a reflex rechecks before committing.
type RequireSpec struct {
	Condition hcl.Expression
	Unchanged []hcl.Expression
	Range     hcl.Range
}

// ExternalBlock is a decoded signal, judge, task, or reflex.
type ExternalBlock struct {
	Kind              BlockKind
	TypeName          string
	Name              string
	Provider          string
	OnExpr            hcl.Expression
	WhenExpr          hcl.Expression
	Model             string
	ModelRange        hcl.Range
	Shadow            bool
	ShadowSet         bool
	ShadowRange       hcl.Range
	ShadowOf          string
	ShadowOfRange     hcl.Range
	Timeout           time.Duration
	TimeoutSet        bool
	TimeoutRange      hcl.Range
	PollInterval      time.Duration
	PollIntervalSet   bool
	PollIntervalRange hcl.Range
	Cooldown          time.Duration
	CooldownSet       bool
	CooldownRange     hcl.Range
	Require           *RequireSpec
	Attrs             map[string]hcl.Expression
	Schema            BlockSchema
	Range             hcl.Range
}

// Address returns the canonical kind.type.name address.
func (b ExternalBlock) Address() string {
	return string(b.Kind) + "." + b.TypeName + "." + b.Name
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
	var result ExternalBlocks
	var diags hcl.Diagnostics
	seen := make(map[string]struct{})

	for _, block := range blocks {
		if block == nil || block.Block == nil {
			continue
		}
		kind := BlockKind(block.Type)
		if !isValidBlockKind(kind) {
			continue
		}
		decoded, blockDiags := decodeExternalBlock(block, kind, providers, reg, seen)
		diags = append(diags, blockDiags...)
		if blockDiags.HasErrors() {
			continue
		}
		result = appendExternalBlock(result, decoded)
	}
	return result, diags
}

func appendExternalBlock(result ExternalBlocks, block ExternalBlock) ExternalBlocks {
	switch block.Kind {
	case KindSignal:
		result.Signals = append(result.Signals, block)
	case KindJudge:
		result.Judges = append(result.Judges, block)
	case KindTask:
		result.Tasks = append(result.Tasks, block)
	case KindReflex:
		result.Reflexes = append(result.Reflexes, block)
	}
	return result
}

func decodeExternalBlock(block *golden.HclBlock, kind BlockKind, providers []ProviderBlock, reg *SchemaRegistry, seen map[string]struct{}) (ExternalBlock, hcl.Diagnostics) {
	typeName, name, diags := decodeExternalLabels(block)
	if diags.HasErrors() {
		return ExternalBlock{}, diags
	}
	out := ExternalBlock{
		Kind:     kind,
		TypeName: typeName,
		Name:     name,
		Attrs:    make(map[string]hcl.Expression),
		Range:    block.Range(),
	}
	if dupDiags := claimExternalAddress(out, seen); dupDiags.HasErrors() {
		return ExternalBlock{}, dupDiags
	}
	if reg == nil {
		return ExternalBlock{}, hcl.Diagnostics{diagnosticError(
			"Missing schema registry",
			fmt.Sprintf("cannot decode %s without a schema registry", out.Address()),
			rangePtr(out.Range),
		)}
	}
	schema, found := reg.Lookup(kind, typeName)
	if !found {
		return ExternalBlock{}, hcl.Diagnostics{diagnosticError(
			"Unknown external block type",
			fmt.Sprintf("unknown %s type %q", kind, typeName),
			rangePtr(out.Range),
		)}
	}
	out.Schema = schema

	providerName, err := ProviderFromType(typeName)
	if err != nil {
		return ExternalBlock{}, hcl.Diagnostics{diagnosticError(
			"Invalid external block type",
			fmt.Sprintf("cannot derive provider from type %q: %s", typeName, err),
			rangePtr(out.Range),
		)}
	}
	provider, provDiags := resolveExternalProvider(block, kind, typeName, providerName, providers)
	diags = append(diags, provDiags...)
	out.Provider = provider

	diags = append(diags, decodeExternalKernelMeta(block, kind, &out)...)
	diags = append(diags, validateExternalAttrs(block, &out)...)
	return out, diags
}

func decodeExternalLabels(block *golden.HclBlock) (string, string, hcl.Diagnostics) {
	if len(block.Labels) != 2 {
		return "", "", hcl.Diagnostics{diagnosticError(
			"Invalid external block labels",
			fmt.Sprintf("%s block requires exactly two labels: <provider>_<type> and <name>", block.Type),
			rangePtr(block.Range()),
		)}
	}
	typeName := block.Labels[0]
	name := block.Labels[1]
	if strings.TrimSpace(typeName) == "" || strings.TrimSpace(name) == "" {
		return "", "", hcl.Diagnostics{diagnosticError(
			"Blank external block label",
			fmt.Sprintf("%s block labels must not be blank", block.Type),
			rangePtr(block.Range()),
		)}
	}
	return typeName, name, nil
}

func claimExternalAddress(block ExternalBlock, seen map[string]struct{}) hcl.Diagnostics {
	address := block.Address()
	if _, dup := seen[address]; dup {
		return hcl.Diagnostics{diagnosticError(
			"Duplicate external block address",
			fmt.Sprintf("external block address %q is declared more than once", address),
			rangePtr(block.Range),
		)}
	}
	seen[address] = struct{}{}
	return nil
}

func resolveExternalProvider(block *golden.HclBlock, kind BlockKind, typeName, defaultProvider string, providers []ProviderBlock) (string, hcl.Diagnostics) {
	attr, ok := block.Attributes()["provider"]
	if !ok {
		return "provider." + defaultProvider, nil
	}
	traversal, absDiags := hcl.AbsTraversalForExpr(attr.Expr)
	parts, ok := providerTraversalParts(traversal)
	if absDiags.HasErrors() || !ok {
		return "", invalidProviderBinding(kind, typeName, attr.SrcRange)
	}
	if parts[0] != defaultProvider {
		return "", hcl.Diagnostics{diagnosticError(
			"Provider mismatch",
			fmt.Sprintf("%s %q must bind provider %q, got provider.%s", kind, typeName, defaultProvider, strings.Join(parts, ".")),
			rangePtr(attr.SrcRange),
		)}
	}
	binding := "provider." + strings.Join(parts, ".")
	if len(parts) == 2 && !providerAliasDeclared(providers, binding) {
		return "", hcl.Diagnostics{diagnosticError(
			"Unknown provider alias",
			fmt.Sprintf("%s %q provider alias %q is not declared", kind, typeName, binding),
			rangePtr(attr.SrcRange),
		)}
	}
	return binding, nil
}

func providerTraversalParts(traversal hcl.Traversal) ([]string, bool) {
	if len(traversal) < 2 || len(traversal) > 3 {
		return nil, false
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok || root.Name != "provider" {
		return nil, false
	}
	parts := make([]string, 0, len(traversal)-1)
	for _, step := range traversal[1:] {
		segment, ok := step.(hcl.TraverseAttr)
		if !ok {
			return nil, false
		}
		parts = append(parts, segment.Name)
	}
	return parts, len(parts) > 0
}

func invalidProviderBinding(kind BlockKind, typeName string, r hcl.Range) hcl.Diagnostics {
	return hcl.Diagnostics{diagnosticError(
		"Invalid provider binding",
		fmt.Sprintf("%s %q provider must be a static traversal provider.<name> or provider.<name>.<alias>", kind, typeName),
		rangePtr(r),
	)}
}

func providerAliasDeclared(providers []ProviderBlock, address string) bool {
	for _, provider := range providers {
		if provider.Address() == address {
			return true
		}
	}
	return false
}

func decodeExternalKernelMeta(block *golden.HclBlock, kind BlockKind, out *ExternalBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(name) || name == "provider" {
			continue
		}
		diags = append(diags, decodeExternalKernelAttr(kind, name, attrs[name], out)...)
	}
	if requiresOn(kind) && out.OnExpr == nil {
		diags = append(diags, diagnosticError(
			"Missing on expression",
			fmt.Sprintf("%s %q must declare on", kind, out.Address()),
			rangePtr(out.Range),
		))
	}
	diags = append(diags, decodeExternalNestedBlocks(block, kind, out)...)
	return diags
}

func decodeExternalKernelAttr(kind BlockKind, name string, attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	switch name {
	case "on":
		if kind == KindSignal {
			return unsupportedSignalAttr(name, attr, out)
		}
		out.OnExpr = attr.Expr
	case "when":
		if kind == KindSignal {
			return unsupportedSignalAttr(name, attr, out)
		}
		out.WhenExpr = attr.Expr
	case "model":
		if kind == KindJudge {
			return decodeModelAttr(attr, out)
		}
	case "shadow":
		if kind == KindJudge {
			return decodeShadowAttr(attr, out)
		}
	case "shadow_of":
		if kind == KindJudge {
			return decodeShadowOfAttr(attr, out)
		}
	case "timeout":
		if kind == KindTask {
			return decodeTimeoutAttr(attr, out)
		}
	case "poll_interval":
		if kind == KindSignal {
			return decodePollIntervalAttr(attr, out)
		}
	case "cooldown":
		if kind == KindReflex {
			return decodeCooldownAttr(attr, out)
		}
	}
	return nil
}

func unsupportedSignalAttr(name string, attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	return hcl.Diagnostics{diagnosticError(
		"Unsupported signal attribute",
		fmt.Sprintf("signal %q does not accept attribute %q", out.Address(), name),
		rangePtr(attr.SrcRange),
	)}
}

func decodeModelAttr(attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	value, ok := staticStringLiteral(attr.Expr)
	if !ok || strings.TrimSpace(value) == "" {
		return hcl.Diagnostics{diagnosticError(
			"Invalid judge model",
			fmt.Sprintf("judge %q attribute \"model\" must be a non-blank static string literal", out.Address()),
			rangePtr(attr.SrcRange),
		)}
	}
	out.Model = value
	out.ModelRange = attr.SrcRange
	return nil
}

func decodeShadowAttr(attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	value, ok := staticBoolLiteral(attr.Expr)
	if !ok {
		return hcl.Diagnostics{diagnosticError(
			"Invalid judge shadow",
			fmt.Sprintf("judge %q attribute \"shadow\" must be a static bool literal", out.Address()),
			rangePtr(attr.SrcRange),
		)}
	}
	out.Shadow = value
	out.ShadowSet = true
	out.ShadowRange = attr.SrcRange
	return nil
}

func decodeShadowOfAttr(attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	value, ok := staticStringLiteral(attr.Expr)
	if !ok || strings.TrimSpace(value) == "" {
		return hcl.Diagnostics{diagnosticError(
			"Invalid judge shadow_of",
			fmt.Sprintf("judge %q attribute \"shadow_of\" must be a non-blank static string literal", out.Address()),
			rangePtr(attr.SrcRange),
		)}
	}
	out.ShadowOf = value
	out.ShadowOfRange = attr.SrcRange
	return nil
}

func staticBoolLiteral(expr hcl.Expression) (bool, bool) {
	literal, ok := unwrapParenthesesExpr(expr).(*hclsyntax.LiteralValueExpr)
	if !ok || literal.Val.IsNull() || !literal.Val.IsKnown() || !literal.Val.Type().Equals(cty.Bool) {
		return false, false
	}
	return literal.Val.True(), true
}

func decodeTimeoutAttr(attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	value, ok := staticStringLiteral(attr.Expr)
	if !ok || strings.TrimSpace(value) == "" {
		return hcl.Diagnostics{diagnosticError(
			"Invalid task timeout",
			fmt.Sprintf("task %q attribute \"timeout\" must be a non-blank static duration string literal", out.Address()),
			rangePtr(attr.SrcRange),
		)}
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return hcl.Diagnostics{diagnosticError(
			"Invalid task timeout",
			fmt.Sprintf("task %q attribute \"timeout\" must be a positive duration, got %q", out.Address(), value),
			rangePtr(attr.SrcRange),
		)}
	}
	out.Timeout = duration
	out.TimeoutSet = true
	out.TimeoutRange = attr.SrcRange
	return nil
}

func decodePollIntervalAttr(attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	value, ok := staticStringLiteral(attr.Expr)
	if !ok || strings.TrimSpace(value) == "" {
		return hcl.Diagnostics{diagnosticError(
			"Invalid signal poll interval",
			fmt.Sprintf("signal %q attribute \"poll_interval\" must be a non-blank static duration string literal", out.Address()),
			rangePtr(attr.SrcRange),
		)}
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return hcl.Diagnostics{diagnosticError(
			"Invalid signal poll interval",
			fmt.Sprintf("signal %q attribute \"poll_interval\" must be a positive duration, got %q", out.Address(), value),
			rangePtr(attr.SrcRange),
		)}
	}
	out.PollInterval = duration
	out.PollIntervalSet = true
	out.PollIntervalRange = attr.SrcRange
	return nil
}

func decodeCooldownAttr(attr *golden.HclAttribute, out *ExternalBlock) hcl.Diagnostics {
	value, ok := staticStringLiteral(attr.Expr)
	if !ok || strings.TrimSpace(value) == "" {
		return hcl.Diagnostics{diagnosticError(
			"Invalid reflex cooldown",
			fmt.Sprintf("reflex %q attribute \"cooldown\" must be a non-blank static duration string literal", out.Address()),
			rangePtr(attr.SrcRange),
		)}
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration < 0 {
		return hcl.Diagnostics{diagnosticError(
			"Invalid reflex cooldown",
			fmt.Sprintf("reflex %q attribute \"cooldown\" must be a non-negative duration, got %q", out.Address(), value),
			rangePtr(attr.SrcRange),
		)}
	}
	out.Cooldown = duration
	out.CooldownSet = true
	out.CooldownRange = attr.SrcRange
	return nil
}

func requiresOn(kind BlockKind) bool {
	return kind == KindJudge || kind == KindTask || kind == KindReflex
}

func decodeExternalNestedBlocks(block *golden.HclBlock, kind BlockKind, out *ExternalBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	requireSeen := false
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		if kind != KindReflex || nested.Type != "require" {
			diags = append(diags, diagnosticError(
				"Unsupported external nested block",
				fmt.Sprintf("%s %q does not accept nested block %q", kind, out.Address(), nested.Type),
				rangePtr(nested.Range()),
			))
			continue
		}
		if requireSeen {
			diags = append(diags, diagnosticError(
				"Duplicate require block",
				fmt.Sprintf("reflex %q allows at most one require block", out.Address()),
				rangePtr(nested.Range()),
			))
			continue
		}
		requireSeen = true
		spec, reqDiags := decodeRequireBlock(nested, out.Address())
		diags = append(diags, reqDiags...)
		if !reqDiags.HasErrors() {
			out.Require = &spec
		}
	}
	return diags
}

func decodeRequireBlock(block *golden.HclBlock, owner string) (RequireSpec, hcl.Diagnostics) {
	spec := RequireSpec{Range: block.Range()}
	if len(block.Labels) != 0 {
		return spec, hcl.Diagnostics{diagnosticError(
			"Invalid require block labels",
			fmt.Sprintf("require block on %q must not have labels", owner),
			rangePtr(block.Range()),
		)}
	}
	diags := decodeRequireNestedBlocks(block)
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(name) {
			continue
		}
		attr := attrs[name]
		switch name {
		case "condition":
			spec.Condition = attr.Expr
		case "unchanged":
			exprs, ok := decodeUnchangedList(attr.Expr)
			if !ok {
				diags = append(diags, diagnosticError(
					"Invalid require unchanged",
					fmt.Sprintf("require attribute \"unchanged\" on %q must be a non-empty static list literal", owner),
					rangePtr(attr.SrcRange),
				))
				continue
			}
			spec.Unchanged = exprs
		default:
			diags = append(diags, diagnosticError(
				"Unknown require attribute",
				fmt.Sprintf("require block on %q does not accept attribute %q", owner, name),
				rangePtr(attr.SrcRange),
			))
		}
	}
	if spec.Condition == nil && len(spec.Unchanged) == 0 {
		diags = append(diags, diagnosticError(
			"Empty require block",
			fmt.Sprintf("require block on %q must declare condition or unchanged", owner),
			rangePtr(block.Range()),
		))
	}
	return spec, diags
}

func decodeRequireNestedBlocks(block *golden.HclBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported require nested block",
			fmt.Sprintf("require block does not accept nested block %q", nested.Type),
			rangePtr(nested.Range()),
		))
	}
	return diags
}

func decodeUnchangedList(expr hcl.Expression) ([]hcl.Expression, bool) {
	tuple, ok := expr.(*hclsyntax.TupleConsExpr)
	if !ok || len(tuple.Exprs) == 0 {
		return nil, false
	}
	out := make([]hcl.Expression, 0, len(tuple.Exprs))
	for _, item := range tuple.Exprs {
		out = append(out, item)
	}
	return out, true
}

func isExternalNonBusinessAttr(kind BlockKind, name string) bool {
	if golden.MetaAttributeNames.Contains(name) || name == "provider" {
		return true
	}
	switch name {
	case "on", "when":
		return true
	case "model":
		return kind == KindJudge
	case "shadow", "shadow_of":
		return kind == KindJudge
	case "timeout":
		return kind == KindTask
	case "poll_interval":
		return kind == KindSignal
	case "cooldown":
		return kind == KindReflex
	default:
		return false
	}
}

func validateExternalAttrs(block *golden.HclBlock, out *ExternalBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		if isExternalNonBusinessAttr(out.Kind, name) {
			continue
		}
		attr := attrs[name]
		attrSchema, ok := out.Schema.Attributes[name]
		if !ok {
			diags = append(diags, diagnosticError(
				"Unknown attribute",
				fmt.Sprintf("unknown attribute %q on %s", name, out.Address()),
				rangePtr(attr.SrcRange),
			))
			continue
		}
		out.Attrs[name] = attr.Expr
		diags = append(diags, validateExternalAttrValue(attr, attrSchema, out.Address())...)
	}
	return append(diags, validateExternalRequiredAttrs(out)...)
}

func validateExternalAttrValue(attr *golden.HclAttribute, attrSchema AttrSchema, address string) hcl.Diagnostics {
	if len(attr.Expr.Variables()) != 0 {
		return nil
	}
	val, evalDiags := attr.Expr.Value(nil)
	if evalDiags.HasErrors() {
		return nil
	}
	if val.IsNull() {
		if attrSchema.Required {
			return hcl.Diagnostics{diagnosticError(
				"Null required attribute",
				fmt.Sprintf("%s attribute %q must not be null", address, attrSchema.Name),
				rangePtr(attr.SrcRange),
			)}
		}
	}
	if !val.IsKnown() || attrSchema.Type.Equals(cty.NilType) {
		return nil
	}
	if _, err := convert.Convert(val, attrSchema.Type); err != nil {
		return hcl.Diagnostics{diagnosticError(
			"Incompatible attribute type",
			fmt.Sprintf("%s attribute %q has incompatible value type: %s", address, attrSchema.Name, err),
			rangePtr(attr.SrcRange),
		)}
	}
	return nil
}

func validateExternalRequiredAttrs(out *ExternalBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, name := range sortedAttrSchemaKeys(out.Schema.Attributes) {
		attrSchema := out.Schema.Attributes[name]
		if !attrSchema.Required {
			continue
		}
		if _, ok := out.Attrs[name]; ok {
			continue
		}
		diags = append(diags, diagnosticError(
			"Missing required attribute",
			fmt.Sprintf("%s %q missing required attribute %q", out.Kind, out.TypeName, name),
			rangePtr(out.Range),
		))
	}
	return diags
}
