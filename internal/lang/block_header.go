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

type RequiredProvider struct {
	Name    string
	Source  string
	Version string
	Range   hcl.Range
}

type RetireRule struct {
	Reason   string
	OnExpr   hcl.Expression
	WhenExpr hcl.Expression
	Range    hcl.Range
}

type NervBlock struct {
	RequiredProviders map[string]RequiredProvider
	RetireRules       []RetireRule
	Range             hcl.Range
}

type ProviderBlock struct {
	Name       string
	Alias      string
	Model      string
	Transport  string
	Attributes map[string]hcl.Expression
	Range      hcl.Range
}

func (p ProviderBlock) Address() string {
	if p.Alias == "" {
		return "provider." + p.Name
	}
	return "provider." + p.Name + "." + p.Alias
}

// PartitionHeaderBlocks separates compile-time header blocks (nerv and provider)
// from the blocks that remain for golden.InitConfig. It returns the DAG blocks
// first and the header blocks second without mutating the input slice.
func PartitionHeaderBlocks(blocks []*golden.HclBlock) (dagBlocks, headerBlocks []*golden.HclBlock) {
	dagBlocks = make([]*golden.HclBlock, 0, len(blocks))
	headerBlocks = make([]*golden.HclBlock, 0)
	for _, block := range blocks {
		if block == nil || block.Block == nil {
			continue
		}
		if isHeaderBlockType(block.Type) {
			headerBlocks = append(headerBlocks, block)
			continue
		}
		dagBlocks = append(dagBlocks, block)
	}
	return dagBlocks, headerBlocks
}

func isHeaderBlockType(blockType string) bool {
	return blockType == "nerv" || blockType == "provider"
}

func DecodeNervBlocks(blocks []*golden.HclBlock) (*NervBlock, hcl.Diagnostics) {
	nervBlocks := filterBlocksByType(blocks, "nerv")
	if len(nervBlocks) == 0 {
		return nil, nil
	}

	var diags hcl.Diagnostics
	for _, extra := range nervBlocks[1:] {
		diags = append(diags, diagnosticError(
			"Duplicate nerv block",
			"at most one nerv block is allowed per module",
			rangePtr(hclBlockRange(extra)),
		))
	}

	primary := nervBlocks[0]
	if len(primary.Labels) != 0 {
		diags = append(diags, diagnosticError(
			"Invalid nerv block labels",
			"nerv block must not have labels",
			rangePtr(hclBlockRange(primary)),
		))
	}

	result := &NervBlock{
		RequiredProviders: make(map[string]RequiredProvider),
		Range:             hclBlockRange(primary),
	}
	diags = append(diags, decodeNervAttributes(primary)...)
	diags = append(diags, decodeNervNestedBlocks(primary, result)...)
	return result, diags
}

func decodeNervAttributes(block *golden.HclBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(name) {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported nerv attribute",
			fmt.Sprintf("nerv block does not accept attribute %q", name),
			rangePtr(attrs[name].SrcRange),
		))
	}
	return diags
}

func decodeNervNestedBlocks(block *golden.HclBlock, result *NervBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	requiredProvidersSeen := false
	seenReasons := make(map[string]struct{})

	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		switch nested.Type {
		case "required_providers":
			if requiredProvidersSeen {
				diags = append(diags, diagnosticError(
					"Duplicate required_providers block",
					"nerv block allows at most one required_providers block",
					rangePtr(hclBlockRange(nested)),
				))
				continue
			}
			requiredProvidersSeen = true
			diags = append(diags, decodeRequiredProvidersBlock(nested, result)...)
		case "retire":
			diags = append(diags, decodeRetireBlock(nested, result, seenReasons)...)
		default:
			diags = append(diags, diagnosticError(
				"Unsupported nerv nested block",
				fmt.Sprintf("nerv block does not accept nested block %q", nested.Type),
				rangePtr(hclBlockRange(nested)),
			))
		}
	}
	return diags
}

func decodeRequiredProvidersBlock(block *golden.HclBlock, result *NervBlock) hcl.Diagnostics {
	if len(block.Labels) != 0 {
		return hcl.Diagnostics{diagnosticError(
			"Invalid required_providers labels",
			"required_providers block must not have labels",
			rangePtr(hclBlockRange(block)),
		)}
	}

	var diags hcl.Diagnostics
	for _, child := range block.NestedBlocks() {
		if child == nil || child.Block == nil {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported required_providers nested block",
			fmt.Sprintf("required_providers block does not accept nested block %q", child.Type),
			rangePtr(hclBlockRange(child)),
		))
	}

	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		req, reqDiags := decodeRequiredProvider(name, attrs[name])
		diags = append(diags, reqDiags...)
		if !reqDiags.HasErrors() {
			result.RequiredProviders[name] = req
		}
	}
	return diags
}

func decodeRetireBlock(block *golden.HclBlock, result *NervBlock, seenReasons map[string]struct{}) hcl.Diagnostics {
	if len(block.Labels) != 1 {
		return hcl.Diagnostics{diagnosticError(
			"Invalid retire block labels",
			"retire block requires exactly one reason label",
			rangePtr(hclBlockRange(block)),
		)}
	}
	reason := block.Labels[0]
	if strings.TrimSpace(reason) == "" {
		return hcl.Diagnostics{diagnosticError(
			"Blank retire reason",
			"retire block reason label must not be blank",
			rangePtr(hclBlockRange(block)),
		)}
	}
	if _, dup := seenReasons[reason]; dup {
		return hcl.Diagnostics{diagnosticError(
			"Duplicate retire reason",
			fmt.Sprintf("retire reason %q is declared more than once", reason),
			rangePtr(hclBlockRange(block)),
		)}
	}
	seenReasons[reason] = struct{}{}

	rule, diags := decodeRetireRule(block, reason)
	if !diags.HasErrors() {
		result.RetireRules = append(result.RetireRules, rule)
	}
	return diags
}

func decodeRetireRule(block *golden.HclBlock, reason string) (RetireRule, hcl.Diagnostics) {
	rule := RetireRule{Reason: reason, Range: hclBlockRange(block)}
	var diags hcl.Diagnostics

	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		if golden.MetaAttributeNames.Contains(name) {
			continue
		}
		attr := attrs[name]
		switch name {
		case "on":
			rule.OnExpr = attr.Expr
		case "when":
			rule.WhenExpr = attr.Expr
		default:
			diags = append(diags, diagnosticError(
				"Unsupported retire attribute",
				fmt.Sprintf("retire block does not accept attribute %q", name),
				rangePtr(attr.SrcRange),
			))
		}
	}

	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported retire nested block",
			fmt.Sprintf("retire block does not accept nested block %q", nested.Type),
			rangePtr(hclBlockRange(nested)),
		))
	}

	if rule.OnExpr == nil {
		diags = append(diags, diagnosticError(
			"Missing retire on expression",
			fmt.Sprintf("retire %q must declare on", reason),
			rangePtr(hclBlockRange(block)),
		))
	}
	return rule, diags
}

func DecodeProviderBlocks(blocks []*golden.HclBlock) ([]ProviderBlock, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	providers := make([]ProviderBlock, 0)
	seen := make(map[string]struct{})

	for _, block := range filterBlocksByType(blocks, "provider") {
		provider, blockDiags := decodeProviderBlock(block)
		diags = append(diags, blockDiags...)
		if blockDiags.HasErrors() {
			continue
		}
		address := provider.Address()
		if _, dup := seen[address]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate provider address",
				fmt.Sprintf("provider address %q is declared more than once", address),
				rangePtr(provider.Range),
			))
			continue
		}
		seen[address] = struct{}{}
		providers = append(providers, provider)
	}
	return providers, diags
}

func decodeProviderBlock(block *golden.HclBlock) (ProviderBlock, hcl.Diagnostics) {
	if len(block.Labels) != 1 {
		return ProviderBlock{}, hcl.Diagnostics{diagnosticError(
			"Invalid provider block labels",
			"provider block requires exactly one name label",
			rangePtr(hclBlockRange(block)),
		)}
	}
	name := block.Labels[0]
	if strings.TrimSpace(name) == "" {
		return ProviderBlock{}, hcl.Diagnostics{diagnosticError(
			"Blank provider name",
			"provider block name label must not be blank",
			rangePtr(hclBlockRange(block)),
		)}
	}

	provider := ProviderBlock{
		Name:       name,
		Attributes: make(map[string]hcl.Expression),
		Range:      hclBlockRange(block),
	}
	var diags hcl.Diagnostics
	diags = append(diags, validateProviderNestedBlocks(block)...)
	diags = append(diags, decodeProviderAttributes(block, &provider)...)
	return provider, diags
}

func validateProviderNestedBlocks(block *golden.HclBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil || golden.MetaNestedBlockNames.Contains(nested.Type) {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported provider nested block",
			fmt.Sprintf("provider block does not accept nested block %q", nested.Type),
			rangePtr(hclBlockRange(nested)),
		))
	}
	return diags
}

func decodeProviderAttributes(block *golden.HclBlock, provider *ProviderBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	attrs := block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		attr := attrs[attrName]
		if golden.MetaAttributeNames.Contains(attrName) {
			continue
		}
		if !isReservedProviderAttr(attrName) {
			provider.Attributes[attrName] = attr.Expr
			continue
		}
		value, ok := staticStringLiteral(attr.Expr)
		if !ok || strings.TrimSpace(value) == "" {
			diags = append(diags, diagnosticError(
				"Invalid provider attribute",
				fmt.Sprintf("provider %q attribute %q must be a non-blank static string literal", provider.Name, attrName),
				rangePtr(attr.SrcRange),
			))
			continue
		}
		setReservedProviderAttr(provider, attrName, value)
	}
	return diags
}

func isReservedProviderAttr(name string) bool {
	switch name {
	case "alias", "model", "transport":
		return true
	default:
		return false
	}
}

func setReservedProviderAttr(provider *ProviderBlock, name, value string) {
	switch name {
	case "alias":
		provider.Alias = value
	case "model":
		provider.Model = value
	case "transport":
		provider.Transport = value
	}
}

func decodeRequiredProvider(name string, attr *golden.HclAttribute) (RequiredProvider, hcl.Diagnostics) {
	req := RequiredProvider{Name: name, Range: attr.SrcRange}
	if strings.TrimSpace(name) == "" {
		return req, hcl.Diagnostics{diagnosticError(
			"Invalid provider name",
			"required_providers attribute name must not be blank",
			rangePtr(attr.NameRange),
		)}
	}

	obj, ok := attr.Expr.(*hclsyntax.ObjectConsExpr)
	if !ok {
		return req, hcl.Diagnostics{diagnosticError(
			"Invalid provider requirement",
			fmt.Sprintf("required provider %q must be an object literal with source and version", name),
			rangePtr(attr.SrcRange),
		)}
	}

	values, diags := decodeRequirementItems(name, obj.Items)
	if source, ok := values["source"]; ok {
		req.Source = source
	} else {
		diags = append(diags, diagnosticError(
			"Missing provider source",
			fmt.Sprintf("required provider %q must declare source", name),
			rangePtr(attr.SrcRange),
		))
	}
	if version, ok := values["version"]; ok {
		req.Version = version
	} else {
		diags = append(diags, diagnosticError(
			"Missing provider version",
			fmt.Sprintf("required provider %q must declare version", name),
			rangePtr(attr.SrcRange),
		))
	}
	return req, diags
}

func decodeRequirementItems(name string, items []hclsyntax.ObjectConsItem) (map[string]string, hcl.Diagnostics) {
	values := make(map[string]string, 2)
	seenKeys := make(map[string]struct{}, 2)
	var diags hcl.Diagnostics
	for _, item := range items {
		diags = append(diags, decodeRequirementItem(name, item, values, seenKeys)...)
	}
	return values, diags
}

func decodeRequirementItem(name string, item hclsyntax.ObjectConsItem, values map[string]string, seenKeys map[string]struct{}) hcl.Diagnostics {
	key, ok := staticObjectKey(item.KeyExpr)
	if !ok {
		return hcl.Diagnostics{diagnosticError(
			"Invalid provider requirement key",
			"required provider object keys must be static strings",
			rangePtr(item.KeyExpr.Range()),
		)}
	}
	if key != "source" && key != "version" {
		return hcl.Diagnostics{diagnosticError(
			"Unknown provider requirement key",
			fmt.Sprintf("required provider %q only allows source and version keys, got %q", name, key),
			rangePtr(item.KeyExpr.Range()),
		)}
	}
	if _, dup := seenKeys[key]; dup {
		return hcl.Diagnostics{diagnosticError(
			"Duplicate provider requirement key",
			fmt.Sprintf("required provider %q repeats key %q", name, key),
			rangePtr(item.KeyExpr.Range()),
		)}
	}
	seenKeys[key] = struct{}{}
	value, ok := staticStringLiteral(item.ValueExpr)
	if !ok {
		return hcl.Diagnostics{diagnosticError(
			"Invalid provider requirement value",
			fmt.Sprintf("required provider %q %s must be a static string literal", name, key),
			rangePtr(item.ValueExpr.Range()),
		)}
	}
	if strings.TrimSpace(value) == "" {
		return hcl.Diagnostics{diagnosticError(
			"Blank provider requirement value",
			fmt.Sprintf("required provider %q %s must not be blank", name, key),
			rangePtr(item.ValueExpr.Range()),
		)}
	}
	values[key] = value
	return nil
}

func staticStringLiteral(expr hcl.Expression) (string, bool) {
	switch e := expr.(type) {
	case *hclsyntax.TemplateExpr:
		if !e.IsStringLiteral() {
			return "", false
		}
		val, diags := e.Value(nil)
		if diags.HasErrors() || val.IsNull() || !val.IsKnown() || !val.Type().Equals(cty.String) {
			return "", false
		}
		return val.AsString(), true
	case *hclsyntax.LiteralValueExpr:
		if e.Val.IsNull() || !e.Val.IsKnown() || !e.Val.Type().Equals(cty.String) {
			return "", false
		}
		return e.Val.AsString(), true
	default:
		return "", false
	}
}

func staticObjectKey(expr hcl.Expression) (string, bool) {
	keyExpr, ok := expr.(*hclsyntax.ObjectConsKeyExpr)
	if !ok {
		return staticStringLiteral(expr)
	}
	if keyExpr.ForceNonLiteral {
		return "", false
	}
	switch wrapped := keyExpr.Wrapped.(type) {
	case *hclsyntax.ScopeTraversalExpr:
		if len(wrapped.Traversal) != 1 {
			return "", false
		}
		root, ok := wrapped.Traversal[0].(hcl.TraverseRoot)
		if !ok {
			return "", false
		}
		return root.Name, true
	default:
		return staticStringLiteral(keyExpr.Wrapped)
	}
}

func filterBlocksByType(blocks []*golden.HclBlock, blockType string) []*golden.HclBlock {
	var filtered []*golden.HclBlock
	for _, b := range blocks {
		if b != nil && b.Block != nil && b.Type == blockType {
			filtered = append(filtered, b)
		}
	}
	return filtered
}

func sortedHclAttributeNames(attrs map[string]*golden.HclAttribute) []string {
	names := make([]string, 0, len(attrs))
	for name := range attrs {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func hclBlockRange(b *golden.HclBlock) hcl.Range {
	r := b.TypeRange
	if b.CloseBraceRange.End.Byte > r.End.Byte {
		r.End = b.CloseBraceRange.End
	}
	return r
}

func diagnosticError(summary, detail string, subject *hcl.Range) *hcl.Diagnostic {
	return &hcl.Diagnostic{
		Severity: hcl.DiagError,
		Summary:  summary,
		Detail:   detail,
		Subject:  subject,
	}
}

func rangePtr(r hcl.Range) *hcl.Range {
	return &r
}
