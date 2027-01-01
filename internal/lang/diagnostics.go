package lang

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/lonegunmanb/golden"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/zclconf/go-cty/cty"
)

const (
	nerv001Code = "[NERV001]"
	nerv004Code = "[NERV004]"
	nerv005Code = "[NERV005]"
	nerv006Code = "[NERV006]"
	nerv007Code = "[NERV007]"
)

var (
	skSecretPattern = regexp.MustCompile(`(?i)(^|[^a-z0-9_-])sk-[a-z0-9]{16,}`)
	secretRefKeys   = map[string]struct{}{
		"name":   {},
		"source": {},
		"scope":  {},
	}
)

// ValidateOptions controls which execution classes are available.
type ValidateOptions struct {
	NibEnabled     bool
	ModuleResolver ModuleResolver
	Context        context.Context
}

// ValidatedModule holds the compiler front end's decoded configuration.
type ValidatedModule struct {
	Loaded              LoadedConfig
	Nerv                *NervBlock
	Providers           []ProviderBlock
	External            ExternalBlocks
	Kernel              KernelBlocks
	Locals              map[string]hcl.Expression
	Symbols             *SymbolTable
	ModulePaths         map[string]string
	ExpandedSourceFiles []PlanSourceFile
}

// CheckStaticGates checks the model, purity, offload, credential, and merge rules.
func CheckStaticGates(mod ValidatedModule, opts ValidateOptions) hcl.Diagnostics {
	var diags hcl.Diagnostics
	diags = append(diags, checkModelLockGate(mod)...)
	diags = append(diags, checkPurityGate(mod)...)
	diags = append(diags, checkOffloadGate(mod, opts)...)
	diags = append(diags, checkSecretGate(mod)...)
	diags = append(diags, checkMergeGate(mod)...)
	diags = append(diags, checkShadowGate(mod)...)
	return sortModuleDiagnostics(diags)
}

// ValidateModule decodes and checks a loaded configuration.
func ValidateModule(loaded LoadedConfig, reg *SchemaRegistry, opts ValidateOptions) (ValidatedModule, hcl.Diagnostics) {
	flat, modulePaths, sources, expandDiags := ExpandModules(loaded, opts)
	if expandDiags.HasErrors() {
		return ValidatedModule{Loaded: flat, ModulePaths: modulePaths, ExpandedSourceFiles: sources}, sortModuleDiagnostics(slices.Clone(expandDiags))
	}
	mod, decodeDiags := decodeValidatedModule(flat, reg)
	mod.ModulePaths = modulePaths
	mod.ExpandedSourceFiles = sources
	diags := slices.Clone(expandDiags)
	diags = append(diags, decodeDiags...)
	if !decodeDiags.HasErrors() {
		sym, symDiags := BuildSymbolTable(mod.External, mod.Kernel, mod.Locals)
		mod.Symbols = sym
		diags = append(diags, symDiags...)
		diags = append(diags, CheckTypeAndAnswerGates(sym, mod.Nerv, mod.External, mod.Kernel, mod.Locals)...)
	}
	diags = append(diags, CheckStaticGates(mod, opts)...)
	if decodeDiags.HasErrors() {
		diags = append(diags, partialOffloadDiagnostics(flat, mod.External, reg, opts)...)
	}
	return mod, sortModuleDiagnostics(diags)
}

func decodeValidatedModule(loaded LoadedConfig, reg *SchemaRegistry) (ValidatedModule, hcl.Diagnostics) {
	mod := ValidatedModule{Loaded: loaded}
	diags := checkUnknownTopLevelBlocks(loaded.Blocks)
	var blockDiags hcl.Diagnostics
	mod.Nerv, blockDiags = DecodeNervBlocks(loaded.Blocks)
	diags = append(diags, blockDiags...)
	mod.Providers, blockDiags = DecodeProviderBlocks(loaded.Blocks)
	diags = append(diags, blockDiags...)
	mod.External, blockDiags = DecodeExternalBlocks(loaded.Blocks, mod.Providers, reg)
	normalizeMissingRegistryDiagnostics(blockDiags, reg)
	diags = append(diags, blockDiags...)
	mod.Kernel, blockDiags = DecodeKernelBlocks(loaded.Blocks)
	diags = append(diags, blockDiags...)
	mod.Locals, blockDiags = DecodeLocals(loaded.Blocks)
	diags = append(diags, blockDiags...)
	return mod, diags
}

func normalizeMissingRegistryDiagnostics(diags hcl.Diagnostics, reg *SchemaRegistry) {
	if reg != nil {
		return
	}
	for _, diag := range diags {
		if diag != nil && diag.Summary == "Missing schema registry" {
			diag.Subject = nil
		}
	}
}

func checkUnknownTopLevelBlocks(blocks []*golden.HclBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, block := range blocks {
		if block == nil || block.Block == nil || isKnownTopLevelBlock(block.Type) {
			continue
		}
		diags = append(diags, diagnosticError(
			"Unsupported top-level block",
			fmt.Sprintf("top-level block type %q is not recognized", block.Type),
			rangePtr(hclBlockRange(block)),
		))
	}
	return diags
}

func isKnownTopLevelBlock(blockType string) bool {
	switch blockType {
	case "nerv", "provider", "signal", "judge", "task", "reflex",
		"gate", "timeout", "neuron", "locals", "local", "variable":
		return true
	default:
		return false
	}
}

// FormatDiagnostics renders diagnostics in source order.
func FormatDiagnostics(diags hcl.Diagnostics) string {
	sorted := sortModuleDiagnostics(diags)
	lines := make([]string, 0, len(sorted))
	for _, diag := range sorted {
		if diag == nil {
			continue
		}
		lines = append(lines, fmt.Sprintf("%s: %s: %s", formatDiagnosticLocation(diag.Subject), diag.Summary, diag.Detail))
	}
	return strings.Join(lines, "\n")
}

func formatDiagnosticLocation(subject *hcl.Range) string {
	if subject == nil || subject.Filename == "" {
		return "<unknown>:0:0"
	}
	return fmt.Sprintf("%s:%d:%d", subject.Filename, subject.Start.Line, subject.Start.Column)
}

func sortModuleDiagnostics(diags hcl.Diagnostics) hcl.Diagnostics {
	out := slices.Clone(diags)
	slices.SortStableFunc(out, compareModuleDiagnostics)
	return out
}

func compareModuleDiagnostics(a, b *hcl.Diagnostic) int {
	aRange, bRange := diagnosticRange(a), diagnosticRange(b)
	if diff := strings.Compare(aRange.Filename, bRange.Filename); diff != 0 {
		return diff
	}
	if diff := aRange.Start.Line - bRange.Start.Line; diff != 0 {
		return diff
	}
	if diff := aRange.Start.Column - bRange.Start.Column; diff != 0 {
		return diff
	}
	return strings.Compare(diagnosticSummary(a), diagnosticSummary(b))
}

func diagnosticSummary(diag *hcl.Diagnostic) string {
	if diag == nil {
		return ""
	}
	return diag.Summary
}

func checkModelLockGate(mod ValidatedModule) hcl.Diagnostics {
	var diags hcl.Diagnostics
	providerModels := make(map[string]string, len(mod.Providers))
	for _, provider := range mod.Providers {
		providerModels[provider.Address()] = provider.Model
		if isFloatingModel(provider.Model) {
			diags = append(diags, diagnosticError(
				nerv001Code+" Floating model alias",
				fmt.Sprintf("provider %q model %q must pin an exact snapshot version", provider.Address(), provider.Model),
				rangePtr(provider.Range),
			))
		}
	}
	for _, judge := range mod.External.Judges {
		if strings.TrimSpace(judge.Model) != "" {
			if isFloatingModel(judge.Model) {
				subject := judge.ModelRange
				if subject.End.Byte <= subject.Start.Byte {
					subject = judge.Range
				}
				diags = append(diags, diagnosticError(
					nerv001Code+" Floating model alias",
					fmt.Sprintf("judge %q model %q must pin an exact snapshot version", judge.Address(), judge.Model),
					rangePtr(subject),
				))
			}
			continue
		}
		if providerModel, found := providerModels[judge.Provider]; found && strings.TrimSpace(providerModel) != "" {
			continue
		}
		diags = append(diags, diagnosticError(
			nerv001Code+" Missing locked model",
			fmt.Sprintf("judge %q must resolve to a locked model snapshot from itself or provider %q", judge.Address(), judge.Provider),
			rangePtr(judge.Range),
		))
	}
	return diags
}

func isFloatingModel(model string) bool {
	normalized := strings.ToLower(strings.TrimSpace(model))
	if normalized == "" {
		return false
	}
	if normalized == "latest" || strings.Contains(normalized, "*") {
		return true
	}
	for _, suffix := range []string{"-latest", "@latest", ":latest", "-nightly", "-canary", "-preview"} {
		if strings.HasSuffix(normalized, suffix) {
			return true
		}
	}
	return false
}

func checkPurityGate(mod ValidatedModule) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, gate := range mod.Kernel.Gates {
		diags = append(diags, checkGatePurity(gate)...)
	}
	for _, timeout := range mod.Kernel.Timeouts {
		diags = append(diags, checkPurityExpr(timeout.WhileExpr)...)
	}
	for _, neuron := range mod.Kernel.Neurons {
		diags = append(diags, checkNeuronPurity(neuron)...)
	}
	for _, name := range sortedExpressionKeys(mod.Locals) {
		diags = append(diags, checkPurityExpr(mod.Locals[name])...)
	}
	return diags
}

func checkGatePurity(gate GateBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, slot := range gate.OnSlots {
		diags = append(diags, checkPurityExpr(slot.KeyExpr)...)
		diags = append(diags, checkPurityExpr(slot.WhenExpr)...)
	}
	for _, name := range sortedExpressionKeys(gate.Merge) {
		diags = append(diags, checkPurityExpr(gate.Merge[name])...)
	}
	for _, name := range sortedExpressionKeys(gate.Derived) {
		diags = append(diags, checkPurityExpr(gate.Derived[name])...)
	}
	if gate.GC != nil {
		diags = append(diags, checkPurityExpr(gate.GC.WhenExpr)...)
	}
	return diags
}

func checkNeuronPurity(neuron NeuronBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, input := range neuron.Inputs {
		diags = append(diags, checkPurityExpr(input.KeyExpr)...)
		diags = append(diags, checkPurityExpr(input.ScoreExpr)...)
		diags = append(diags, checkPurityExpr(input.WhenExpr)...)
		diags = append(diags, checkPurityExpr(input.EvidenceKeyExpr)...)
	}
	for _, emit := range neuron.Emits {
		for _, name := range sortedExpressionKeys(emit.Attrs) {
			diags = append(diags, checkPurityExpr(emit.Attrs[name])...)
		}
	}
	return diags
}

func checkPurityExpr(expr hcl.Expression) hcl.Diagnostics {
	if expr == nil {
		return nil
	}
	node, ok := expr.(hclsyntax.Expression)
	if !ok {
		return nil
	}
	return hclsyntax.Walk(node, purityWalker{})
}

type purityWalker struct{}

func (purityWalker) Enter(node hclsyntax.Node) hcl.Diagnostics {
	call, ok := node.(*hclsyntax.FunctionCallExpr)
	if !ok || !isImpureFunction(call.Name) {
		return nil
	}
	return hcl.Diagnostics{diagnosticError(
		nerv004Code+" Impure Speed 0 function",
		fmt.Sprintf("function %q is forbidden in deterministic Speed 0 expressions", call.Name),
		rangePtr(call.Range()),
	)}
}

func (purityWalker) Exit(hclsyntax.Node) hcl.Diagnostics {
	return nil
}

func isImpureFunction(name string) bool {
	lower := strings.ToLower(name)
	switch lower {
	case "timestamp", "plantimestamp", "now", "time_now", "uuid", "uuidv4",
		"env", "file", "filebase64", "fileset", "templatefile":
		return true
	default:
		return strings.HasPrefix(lower, "random") || strings.HasPrefix(lower, "http")
	}
}

func checkOffloadGate(mod ValidatedModule, opts ValidateOptions) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, task := range mod.External.Tasks {
		diags = append(diags, checkTaskTimeout(task)...)
		if !opts.NibEnabled {
			diags = append(diags, nibRequiredDiagnostic("task "+task.Address(), task.Range))
		}
	}
	if opts.NibEnabled {
		return diags
	}
	for _, block := range nonTaskExternalBlocks(mod.External) {
		if spi.RequireLocalSafe(block.Schema.Execution) == nil {
			continue
		}
		diags = append(diags, nibRequiredDiagnostic(fmt.Sprintf("%s %q", block.Kind, block.Address()), block.Range))
	}
	return diags
}

func partialOffloadDiagnostics(loaded LoadedConfig, decoded ExternalBlocks, reg *SchemaRegistry, opts ValidateOptions) hcl.Diagnostics {
	seen := make(map[string]struct{}, len(loaded.Blocks))
	for _, block := range allExternalBlocks(decoded) {
		seen[block.Address()] = struct{}{}
	}
	var diags hcl.Diagnostics
	for _, block := range loaded.Blocks {
		if block == nil || block.Block == nil {
			continue
		}
		kind := BlockKind(block.Type)
		if !isValidBlockKind(kind) {
			continue
		}
		address, hasAddress := externalBlockAddress(block, kind)
		if hasAddress {
			if _, already := seen[address]; already {
				continue
			}
			seen[address] = struct{}{}
		} else if kind != KindTask {
			continue
		}
		candidate := partialExternalBlock(block, kind)
		if reg != nil && len(block.Labels) == 2 {
			if schema, found := reg.Lookup(kind, candidate.TypeName); found {
				candidate.Schema = schema
			}
		}
		diags = append(diags, partialOffloadBlockDiagnostics(candidate, opts)...)
	}
	return diags
}

func externalBlockAddress(block *golden.HclBlock, kind BlockKind) (string, bool) {
	if len(block.Labels) != 2 || strings.TrimSpace(block.Labels[0]) == "" || strings.TrimSpace(block.Labels[1]) == "" {
		return "", false
	}
	return string(kind) + "." + block.Labels[0] + "." + block.Labels[1], true
}

func partialExternalBlock(block *golden.HclBlock, kind BlockKind) ExternalBlock {
	out := ExternalBlock{Kind: kind, Range: hclBlockRange(block)}
	if len(block.Labels) == 2 {
		out.TypeName = block.Labels[0]
		out.Name = block.Labels[1]
	}
	if kind == KindTask {
		if attr := block.Attributes()["timeout"]; attr != nil {
			_ = decodeTimeoutAttr(attr, &out)
		}
	}
	return out
}

func partialOffloadBlockDiagnostics(block ExternalBlock, opts ValidateOptions) hcl.Diagnostics {
	if block.Kind == KindTask {
		diags := checkTaskTimeout(block)
		if !opts.NibEnabled {
			owner := "task"
			if block.TypeName != "" && block.Name != "" {
				owner = "task " + block.Address()
			}
			diags = append(diags, nibRequiredDiagnostic(owner, block.Range))
		}
		return diags
	}
	if opts.NibEnabled || block.Schema.Execution == "" || spi.RequireLocalSafe(block.Schema.Execution) == nil {
		return nil
	}
	return hcl.Diagnostics{nibRequiredDiagnostic(fmt.Sprintf("%s %q", block.Kind, block.Address()), block.Range)}
}

func checkTaskTimeout(task ExternalBlock) hcl.Diagnostics {
	if task.TimeoutSet {
		if task.Timeout <= maxTaskTimeout {
			return nil
		}
		subject := task.TimeoutRange
		if subject.End.Byte <= subject.Start.Byte {
			subject = task.Range
		}
		return hcl.Diagnostics{diagnosticError(
			nerv005Code+" Task timeout exceeds 120s",
			fmt.Sprintf("task %q timeout %s must not exceed 120s", task.Address(), task.Timeout),
			rangePtr(subject),
		)}
	}
	if task.Schema.MaxTimeout <= maxTaskTimeout {
		return nil
	}
	return hcl.Diagnostics{diagnosticError(
		nerv005Code+" Task schema timeout exceeds 120s",
		fmt.Sprintf("task %q schema maximum timeout %s must not exceed 120s", task.Address(), task.Schema.MaxTimeout),
		rangePtr(task.Range),
	)}
}

func nibRequiredDiagnostic(owner string, subject hcl.Range) *hcl.Diagnostic {
	return diagnosticError(
		nerv005Code+" Nib adapter required",
		fmt.Sprintf("%s requires a nib adapter in local mode: %v", owner, spi.ErrNibRequired),
		rangePtr(subject),
	)
}

func nonTaskExternalBlocks(ext ExternalBlocks) []ExternalBlock {
	blocks := make([]ExternalBlock, 0, len(ext.Signals)+len(ext.Judges)+len(ext.Reflexes))
	blocks = append(blocks, ext.Signals...)
	blocks = append(blocks, ext.Judges...)
	blocks = append(blocks, ext.Reflexes...)
	return blocks
}

func allExternalBlocks(ext ExternalBlocks) []ExternalBlock {
	blocks := nonTaskExternalBlocks(ext)
	return append(blocks, ext.Tasks...)
}

func checkSecretGate(mod ValidatedModule) hcl.Diagnostics {
	credentialDiags := checkProviderCredentials(mod.Providers)
	credentialDiags = append(credentialDiags, checkExternalCredentials(mod.External)...)
	diags := slices.Clone(credentialDiags)
	seenMarkers := make(map[hcl.Range]struct{})
	for _, marker := range checkSecretMarkers(mod) {
		if markerCoveredByRejectedCredential(marker, credentialDiags) {
			continue
		}
		if marker != nil && marker.Subject != nil {
			if _, seen := seenMarkers[*marker.Subject]; seen {
				continue
			}
			seenMarkers[*marker.Subject] = struct{}{}
		}
		diags = append(diags, marker)
	}
	return diags
}

func markerCoveredByRejectedCredential(marker *hcl.Diagnostic, rejected hcl.Diagnostics) bool {
	if marker == nil || marker.Subject == nil {
		return false
	}
	for _, diag := range rejected {
		if diag != nil && rangeCovers(diag.Subject, marker.Subject) {
			return true
		}
	}
	return false
}

func rangeCovers(outer, inner *hcl.Range) bool {
	if outer == nil || inner == nil || outer.Filename != inner.Filename {
		return false
	}
	if outer.End.Byte > outer.Start.Byte && inner.End.Byte > inner.Start.Byte {
		return inner.Start.Byte >= outer.Start.Byte && inner.End.Byte <= outer.End.Byte
	}
	if outer.Start.Line == 0 || inner.Start.Line == 0 {
		return false
	}
	return compareHclPosition(inner.Start, outer.Start) >= 0 && compareHclPosition(inner.End, outer.End) <= 0
}

func compareHclPosition(a, b hcl.Pos) int {
	if a.Line != b.Line {
		return a.Line - b.Line
	}
	return a.Column - b.Column
}

func checkProviderCredentials(providers []ProviderBlock) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, provider := range providers {
		for _, name := range sortedExpressionKeys(provider.Attributes) {
			if isReservedProviderAttr(name) || !isCredentialKey(name) {
				continue
			}
			diags = append(diags, validateCredentialExpr(name, provider.Attributes[name])...)
		}
	}
	return diags
}

func isCredentialKey(name string) bool {
	lower := strings.ToLower(name)
	if strings.HasSuffix(lower, "_ref") {
		return true
	}
	for _, fragment := range []string{"token", "secret", "password", "credential", "api_key", "pat"} {
		if strings.Contains(lower, fragment) {
			return true
		}
	}
	return false
}

func checkExternalCredentials(ext ExternalBlocks) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, block := range allExternalBlocks(ext) {
		for _, name := range sortedExpressionKeys(block.Attrs) {
			attrSchema, ok := block.Schema.Attributes[name]
			if !ok || !attrSchema.SecretRef {
				continue
			}
			diags = append(diags, validateCredentialExpr(name, block.Attrs[name])...)
		}
	}
	return diags
}

func validateCredentialExpr(name string, expr hcl.Expression) hcl.Diagnostics {
	if expr == nil || isSecretTraversal(expr) {
		return nil
	}
	if name == "secret_refs" {
		return validateSecretRefsList(expr)
	}
	return hcl.Diagnostics{diagnosticError(
		nerv006Code+" Plaintext credential",
		fmt.Sprintf("credential attribute %q must reference secret.<name>[.ref] or a structured secret_refs object list", name),
		rangePtr(expr.Range()),
	)}
}

func isSecretTraversal(expr hcl.Expression) bool {
	expr = unwrapParenthesesExpr(expr)
	scope, ok := expr.(*hclsyntax.ScopeTraversalExpr)
	if !ok {
		return false
	}
	return isSecretTraversalSteps(scope.Traversal)
}

func isSecretTraversalSteps(steps hcl.Traversal) bool {
	if len(steps) < 2 || len(steps) > 3 {
		return false
	}
	root, ok := steps[0].(hcl.TraverseRoot)
	if !ok || root.Name != "secret" {
		return false
	}
	name, ok := steps[1].(hcl.TraverseAttr)
	if !ok || strings.TrimSpace(name.Name) == "" {
		return false
	}
	if len(steps) == 2 {
		return true
	}
	ref, ok := steps[2].(hcl.TraverseAttr)
	return ok && ref.Name == "ref"
}

func validateSecretRefsList(expr hcl.Expression) hcl.Diagnostics {
	expr = unwrapParenthesesExpr(expr)
	tuple, ok := expr.(*hclsyntax.TupleConsExpr)
	if !ok {
		return hcl.Diagnostics{secretRefError("secret_refs must be a static list of secret reference objects", expr.Range())}
	}
	var diags hcl.Diagnostics
	for _, item := range tuple.Exprs {
		diags = append(diags, validateSecretRefObject(item)...)
	}
	return diags
}

func validateSecretRefObject(expr hcl.Expression) hcl.Diagnostics {
	expr = unwrapParenthesesExpr(expr)
	obj, ok := expr.(*hclsyntax.ObjectConsExpr)
	if !ok {
		return hcl.Diagnostics{secretRefError("secret_refs element must be a static object", expr.Range())}
	}
	seenName, seenSource := false, false
	for _, item := range obj.Items {
		name, source, diag := validateSecretRefItem(item)
		if diag != nil {
			return hcl.Diagnostics{diag}
		}
		seenName = seenName || name
		seenSource = seenSource || source
	}
	if !seenName {
		return hcl.Diagnostics{secretRefError("secret_refs object must declare name", obj.Range())}
	}
	if !seenSource {
		return hcl.Diagnostics{secretRefError("secret_refs object must declare source", obj.Range())}
	}
	return nil
}

func validateSecretRefItem(item hclsyntax.ObjectConsItem) (bool, bool, *hcl.Diagnostic) {
	key, ok := staticObjectKey(item.KeyExpr)
	if !ok {
		return false, false, secretRefError("secret_refs object keys must be static strings", item.KeyExpr.Range())
	}
	if _, allowed := secretRefKeys[key]; !allowed {
		return false, false, secretRefError(
			fmt.Sprintf("secret_refs object key %q is not allowed; allowed keys are name, source, scope", key),
			item.KeyExpr.Range(),
		)
	}
	switch key {
	case "name":
		return true, false, checkSecretRefString("name", item.ValueExpr)
	case "source":
		return false, true, checkSecretRefString("source", item.ValueExpr)
	case "scope":
		return false, false, checkSecretRefString("scope", item.ValueExpr)
	default:
		return false, false, nil
	}
}

func checkSecretRefString(field string, expr hcl.Expression) *hcl.Diagnostic {
	value, ok := staticStringLiteral(unwrapParenthesesExpr(expr))
	if !ok || strings.TrimSpace(value) == "" {
		return secretRefError(fmt.Sprintf("secret_refs %s must be a non-blank static string", field), expr.Range())
	}
	return nil
}

func secretRefError(detail string, subject hcl.Range) *hcl.Diagnostic {
	return diagnosticError(nerv006Code+" Invalid secret reference", detail, rangePtr(subject))
}

func checkSecretMarkers(mod ValidatedModule) hcl.Diagnostics {
	visited := make(map[hcl.Expression]struct{})
	var diags hcl.Diagnostics
	for _, block := range mod.Loaded.Blocks {
		diags = append(diags, walkBlockSecretMarkers(block, visited)...)
	}
	for _, provider := range mod.Providers {
		diags = append(diags, walkExpressionMapSecretMarkers(provider.Attributes, visited)...)
	}
	for _, block := range allExternalBlocks(mod.External) {
		diags = append(diags, walkExternalSecretMarkers(block, visited)...)
	}
	if mod.Nerv != nil {
		for _, rule := range mod.Nerv.RetireRules {
			diags = append(diags, walkExprSecretMarkers(rule.OnExpr, visited)...)
			diags = append(diags, walkExprSecretMarkers(rule.WhenExpr, visited)...)
		}
	}
	diags = append(diags, walkKernelSecretMarkers(mod.Kernel, visited)...)
	for _, name := range sortedExpressionKeys(mod.Locals) {
		diags = append(diags, walkExprSecretMarkers(mod.Locals[name], visited)...)
	}
	return diags
}

func walkKernelSecretMarkers(kernel KernelBlocks, visited map[hcl.Expression]struct{}) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, gate := range kernel.Gates {
		for _, slot := range gate.OnSlots {
			diags = append(diags, walkExprSecretMarkers(slot.KeyExpr, visited)...)
			diags = append(diags, walkExprSecretMarkers(slot.WhenExpr, visited)...)
		}
		diags = append(diags, walkExpressionMapSecretMarkers(gate.Merge, visited)...)
		diags = append(diags, walkExpressionMapSecretMarkers(gate.Derived, visited)...)
		if gate.GC != nil {
			diags = append(diags, walkExprSecretMarkers(gate.GC.WhenExpr, visited)...)
		}
	}
	for _, timeout := range kernel.Timeouts {
		diags = append(diags, walkExprSecretMarkers(timeout.WhileExpr, visited)...)
	}
	for _, neuron := range kernel.Neurons {
		for _, input := range neuron.Inputs {
			diags = append(diags, walkExprSecretMarkers(input.KeyExpr, visited)...)
			diags = append(diags, walkExprSecretMarkers(input.ScoreExpr, visited)...)
			diags = append(diags, walkExprSecretMarkers(input.WhenExpr, visited)...)
			diags = append(diags, walkExprSecretMarkers(input.EvidenceKeyExpr, visited)...)
		}
		for _, emit := range neuron.Emits {
			diags = append(diags, walkExpressionMapSecretMarkers(emit.Attrs, visited)...)
		}
	}
	return diags
}

func walkExpressionMapSecretMarkers(exprs map[string]hcl.Expression, visited map[hcl.Expression]struct{}) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, name := range sortedExpressionKeys(exprs) {
		diags = append(diags, walkExprSecretMarkers(exprs[name], visited)...)
	}
	return diags
}

func walkExternalSecretMarkers(block ExternalBlock, visited map[hcl.Expression]struct{}) hcl.Diagnostics {
	var diags hcl.Diagnostics
	diags = append(diags, walkExprSecretMarkers(block.OnExpr, visited)...)
	diags = append(diags, walkExprSecretMarkers(block.WhenExpr, visited)...)
	if block.Require != nil {
		diags = append(diags, walkExprSecretMarkers(block.Require.Condition, visited)...)
		for _, expr := range block.Require.Unchanged {
			diags = append(diags, walkExprSecretMarkers(expr, visited)...)
		}
	}
	return append(diags, walkExpressionMapSecretMarkers(block.Attrs, visited)...)
}

func walkBlockSecretMarkers(block *golden.HclBlock, visited map[hcl.Expression]struct{}) hcl.Diagnostics {
	if block == nil || block.Block == nil {
		return nil
	}
	var diags hcl.Diagnostics
	attrs := block.Attributes()
	for _, name := range sortedHclAttributeNames(attrs) {
		attr := attrs[name]
		if attr == nil {
			continue
		}
		diags = append(diags, walkExprSecretMarkers(attr.Expr, visited)...)
	}
	for _, nested := range block.NestedBlocks() {
		diags = append(diags, walkBlockSecretMarkers(nested, visited)...)
	}
	return diags
}

func walkExprSecretMarkers(expr hcl.Expression, visited map[hcl.Expression]struct{}) hcl.Diagnostics {
	if expr == nil {
		return nil
	}
	if _, seen := visited[expr]; seen {
		return nil
	}
	visited[expr] = struct{}{}
	node, ok := expr.(hclsyntax.Expression)
	if !ok {
		return nil
	}
	return hclsyntax.Walk(node, secretMarkerWalker{})
}

type secretMarkerWalker struct{}

func (secretMarkerWalker) Enter(node hclsyntax.Node) hcl.Diagnostics {
	literal, ok := node.(*hclsyntax.LiteralValueExpr)
	if !ok || !literal.Val.Type().Equals(cty.String) || literal.Val.IsNull() || !literal.Val.IsKnown() {
		return nil
	}
	if !containsSecretMarker(literal.Val.AsString()) {
		return nil
	}
	return hcl.Diagnostics{diagnosticError(
		nerv006Code+" Plaintext secret marker",
		"string literal contains a hardcoded credential or secret marker",
		rangePtr(literal.Range()),
	)}
}

func (secretMarkerWalker) Exit(hclsyntax.Node) hcl.Diagnostics {
	return nil
}

func containsSecretMarker(value string) bool {
	for _, marker := range []string{"ghp_", "github_pat_", "AKIA", "-----BEGIN "} {
		if strings.Contains(value, marker) {
			return true
		}
	}
	return skSecretPattern.MatchString(value)
}

func checkMergeGate(mod ValidatedModule) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, gate := range mod.Kernel.Gates {
		for _, name := range sortedExpressionKeys(gate.Merge) {
			expr := gate.Merge[name]
			if expr == nil {
				continue
			}
			diags = append(diags, checkMergeExpr(expr)...)
		}
	}
	return diags
}

type shadowConsumerExpr struct {
	owner string
	expr  hcl.Expression
}

func checkShadowGate(mod ValidatedModule) hcl.Diagnostics {
	shadowSet, diags := validateShadowDeclarations(mod)
	if len(shadowSet) == 0 {
		return diags
	}
	consumers := collectShadowConsumers(mod)
	diags = append(diags, checkShadowConsumers(mod, consumers, shadowSet)...)
	return diags
}

func validateShadowDeclarations(mod ValidatedModule) (map[string]struct{}, hcl.Diagnostics) {
	judgesByAddr := make(map[string]ExternalBlock, len(mod.External.Judges))
	shadowSet := make(map[string]struct{})
	for _, judge := range mod.External.Judges {
		addr := judge.Address()
		judgesByAddr[addr] = judge
		if judge.Shadow {
			shadowSet[addr] = struct{}{}
		}
	}
	var diags hcl.Diagnostics
	for _, judge := range mod.External.Judges {
		diags = append(diags, validateShadowJudge(mod, judge, judgesByAddr)...)
	}
	return shadowSet, diags
}

func validateShadowJudge(mod ValidatedModule, judge ExternalBlock, judgesByAddr map[string]ExternalBlock) hcl.Diagnostics {
	addr := judge.Address()
	switch {
	case judge.Shadow && strings.TrimSpace(judge.ShadowOf) == "":
		return hcl.Diagnostics{diagnosticError(
			"Invalid shadow judge",
			fmt.Sprintf("judge %q declares shadow = true but does not provide shadow_of", addr),
			rangePtr(nonZeroRange(judge.ShadowRange, judge.Range)),
		)}
	case !judge.Shadow && strings.TrimSpace(judge.ShadowOf) != "":
		return hcl.Diagnostics{diagnosticError(
			"Invalid shadow judge",
			fmt.Sprintf("judge %q declares shadow_of without shadow = true", addr),
			rangePtr(nonZeroRange(judge.ShadowOfRange, judge.Range)),
		)}
	case judge.Shadow:
		return validateShadowTarget(mod, judge, judgesByAddr)
	default:
		return nil
	}
}

func validateShadowTarget(mod ValidatedModule, judge ExternalBlock, judgesByAddr map[string]ExternalBlock) hcl.Diagnostics {
	addr := judge.Address()
	targetAddr := judge.ShadowOf
	if targetAddr == addr {
		return hcl.Diagnostics{diagnosticError(
			"Invalid shadow judge",
			fmt.Sprintf("judge %q shadow_of must not reference itself", addr),
			rangePtr(judge.ShadowOfRange),
		)}
	}
	target, found := judgesByAddr[targetAddr]
	if !found {
		return hcl.Diagnostics{diagnosticError(
			"Invalid shadow judge",
			fmt.Sprintf("judge %q shadow_of %q must reference an existing judge in the same module", addr, targetAddr),
			rangePtr(judge.ShadowOfRange),
		)}
	}
	if target.Shadow {
		return hcl.Diagnostics{diagnosticError(
			"Invalid shadow judge",
			fmt.Sprintf("judge %q shadow_of %q must reference a non-shadow primary judge", addr, targetAddr),
			rangePtr(judge.ShadowOfRange),
		)}
	}
	if mod.ModulePaths[addr] != mod.ModulePaths[targetAddr] {
		return hcl.Diagnostics{diagnosticError(
			"Invalid shadow judge",
			fmt.Sprintf("judge %q shadow_of %q must reference a primary judge in the same module", addr, targetAddr),
			rangePtr(judge.ShadowOfRange),
		)}
	}
	return nil
}

func nonZeroRange(preferred, fallback hcl.Range) hcl.Range {
	if preferred.End.Byte <= preferred.Start.Byte {
		return fallback
	}
	return preferred
}

func collectShadowConsumers(mod ValidatedModule) []shadowConsumerExpr {
	consumers := make([]shadowConsumerExpr, 0, len(mod.External.Judges)*4)
	for _, group := range [][]ExternalBlock{
		mod.External.Signals,
		mod.External.Judges,
		mod.External.Tasks,
		mod.External.Reflexes,
	} {
		for _, block := range group {
			consumers = appendExternalShadowConsumers(consumers, block)
		}
	}
	consumers = append(consumers, collectKernelShadowConsumers(mod)...)
	consumers = append(consumers, collectNervShadowConsumers(mod)...)
	consumers = append(consumers, collectDependsOnConsumers(mod.Loaded.Blocks)...)
	return consumers
}

func appendExternalShadowConsumers(consumers []shadowConsumerExpr, block ExternalBlock) []shadowConsumerExpr {
	owner := block.Address()
	consumers = append(consumers,
		shadowConsumerExpr{owner: owner, expr: block.OnExpr},
		shadowConsumerExpr{owner: owner, expr: block.WhenExpr},
	)
	if block.Require != nil {
		consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: block.Require.Condition})
		for _, expr := range block.Require.Unchanged {
			consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: expr})
		}
	}
	for _, name := range sortedExpressionKeys(block.Attrs) {
		consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: block.Attrs[name]})
	}
	return consumers
}

func collectKernelShadowConsumers(mod ValidatedModule) []shadowConsumerExpr {
	consumers := make([]shadowConsumerExpr, 0)
	for _, gate := range mod.Kernel.Gates {
		owner := gate.Address()
		for _, slot := range gate.OnSlots {
			consumers = append(consumers,
				shadowConsumerExpr{owner: owner, expr: slot.FromExpr},
				shadowConsumerExpr{owner: owner, expr: slot.KeyExpr},
				shadowConsumerExpr{owner: owner, expr: slot.WhenExpr},
			)
		}
		for _, name := range sortedExpressionKeys(gate.Merge) {
			consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: gate.Merge[name]})
		}
		for _, name := range sortedExpressionKeys(gate.Derived) {
			consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: gate.Derived[name]})
		}
		if gate.GC != nil {
			consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: gate.GC.WhenExpr})
		}
	}
	for _, timeout := range mod.Kernel.Timeouts {
		consumers = append(consumers, shadowConsumerExpr{owner: timeout.Address(), expr: timeout.WhileExpr})
	}
	for _, neuron := range mod.Kernel.Neurons {
		owner := neuron.Address()
		for _, input := range neuron.Inputs {
			consumers = append(consumers,
				shadowConsumerExpr{owner: owner, expr: input.FromExpr},
				shadowConsumerExpr{owner: owner, expr: input.KeyExpr},
				shadowConsumerExpr{owner: owner, expr: input.ScoreExpr},
				shadowConsumerExpr{owner: owner, expr: input.WhenExpr},
				shadowConsumerExpr{owner: owner, expr: input.EvidenceKeyExpr},
			)
		}
		for _, emit := range neuron.Emits {
			for _, name := range sortedExpressionKeys(emit.Attrs) {
				consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: emit.Attrs[name]})
			}
		}
	}
	return consumers
}

func collectNervShadowConsumers(mod ValidatedModule) []shadowConsumerExpr {
	if mod.Nerv == nil {
		return nil
	}
	consumers := make([]shadowConsumerExpr, 0, len(mod.Nerv.RetireRules)*2)
	for _, rule := range mod.Nerv.RetireRules {
		owner := "retire." + rule.Reason
		consumers = append(consumers,
			shadowConsumerExpr{owner: owner, expr: rule.OnExpr},
			shadowConsumerExpr{owner: owner, expr: rule.WhenExpr},
		)
	}
	return consumers
}

func checkShadowConsumers(mod ValidatedModule, consumers []shadowConsumerExpr, shadowSet map[string]struct{}) hcl.Diagnostics {
	var diags hcl.Diagnostics
	seen := make(map[string]struct{})
	for _, consumer := range consumers {
		if consumer.expr == nil {
			continue
		}
		refs, err := collectBlockRefs(mod.Locals, consumer.expr)
		if err != nil {
			continue
		}
		for ref := range refs {
			if _, isShadow := shadowSet[ref]; !isShadow {
				continue
			}
			key := consumer.owner + "->" + ref
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			diags = append(diags, diagnosticError(
				"Shadow judge side-effect reference",
				fmt.Sprintf("%q must not reference shadow judge %q directly or through locals", consumer.owner, ref),
				rangePtr(consumer.expr.Range()),
			))
		}
	}
	return diags
}

func collectDependsOnConsumers(blocks []*golden.HclBlock) []shadowConsumerExpr {
	var consumers []shadowConsumerExpr
	var walk func(blocks []*golden.HclBlock)
	walk = func(blocks []*golden.HclBlock) {
		for _, block := range blocks {
			if block == nil || block.Block == nil {
				continue
			}
			if attr, ok := block.Attributes()["depends_on"]; ok && attr != nil && attr.Expr != nil {
				owner, hasAddress := goldenBlockOwnerAddress(block)
				if !hasAddress {
					owner = block.Type
				}
				consumers = append(consumers, shadowConsumerExpr{owner: owner, expr: attr.Expr})
			}
			walk(block.NestedBlocks())
		}
	}
	walk(blocks)
	return consumers
}

func checkMergeExpr(expr hcl.Expression) hcl.Diagnostics {
	unwrapped := unwrapParenthesesExpr(expr)
	call, ok := unwrapped.(*hclsyntax.FunctionCallExpr)
	if !ok {
		return hcl.Diagnostics{mergeError("gate.merge slot must use a controlled semilattice function", unwrapped.Range())}
	}
	if !isAllowedMergeFunction(call.Name) {
		return hcl.Diagnostics{mergeError(fmt.Sprintf("function %q is not an allowed gate.merge semilattice function", call.Name), call.Range())}
	}
	args, diag := mergeEffectiveArgs(call)
	if diag != nil {
		return hcl.Diagnostics{diag}
	}
	if len(args) == 0 {
		return hcl.Diagnostics{mergeError(fmt.Sprintf("function %q requires at least one argument", call.Name), call.Range())}
	}
	if call.Name == "latest_by_revision" {
		return checkLatestByRevision(call, args)
	}
	return nil
}

func mergeEffectiveArgs(call *hclsyntax.FunctionCallExpr) ([]hclsyntax.Expression, *hcl.Diagnostic) {
	if !call.ExpandFinal {
		return call.Args, nil
	}
	if len(call.Args) == 0 {
		return nil, mergeError("expanded merge argument requires a tuple literal", call.Range())
	}
	last := call.Args[len(call.Args)-1]
	tuple, ok := unwrapParenthesesExpr(last).(*hclsyntax.TupleConsExpr)
	if !ok {
		return nil, mergeError("cannot verify effective arity of expanded merge argument", last.Range())
	}
	args := make([]hclsyntax.Expression, 0, len(call.Args)-1+len(tuple.Exprs))
	args = append(args, call.Args[:len(call.Args)-1]...)
	return append(args, tuple.Exprs...), nil
}

func checkLatestByRevision(call *hclsyntax.FunctionCallExpr, args []hclsyntax.Expression) hcl.Diagnostics {
	if len(args) != 2 {
		return hcl.Diagnostics{mergeError("latest_by_revision requires exactly two arguments (revision, value)", call.Range())}
	}
	revSlots := referencedOnSlots(args[0])
	if len(revSlots) != 1 {
		return hcl.Diagnostics{mergeError("latest_by_revision revision must reference exactly one on.<slot>", args[0].Range())}
	}
	var slot string
	for name := range revSlots {
		slot = name
	}
	var outside string
	for name := range referencedOnSlots(args[1]) {
		if name != slot && (outside == "" || name < outside) {
			outside = name
		}
	}
	if outside != "" {
		return hcl.Diagnostics{mergeError(
			fmt.Sprintf("latest_by_revision value references on.%s outside revision slot on.%s", outside, slot),
			args[1].Range(),
		)}
	}
	return nil
}

func isAllowedMergeFunction(name string) bool {
	switch name {
	case "max_time", "min_time", "max", "min", "set_union", "latest_by_revision":
		return true
	default:
		return false
	}
}

func referencedOnSlots(expr hcl.Expression) map[string]struct{} {
	slots := make(map[string]struct{})
	if expr == nil {
		return slots
	}
	for _, traversal := range expr.Variables() {
		if len(traversal) < 2 {
			continue
		}
		root, ok := traversal[0].(hcl.TraverseRoot)
		if !ok || root.Name != "on" {
			continue
		}
		attr, ok := traversal[1].(hcl.TraverseAttr)
		if !ok || strings.TrimSpace(attr.Name) == "" {
			continue
		}
		slots[attr.Name] = struct{}{}
	}
	return slots
}

func mergeError(detail string, subject hcl.Range) *hcl.Diagnostic {
	return diagnosticError(nerv007Code+" Invalid gate.merge expression", detail, rangePtr(subject))
}

func sortedExpressionKeys(exprs map[string]hcl.Expression) []string {
	keys := make([]string, 0, len(exprs))
	for key := range exprs {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
