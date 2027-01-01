package lang

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/hashicorp/hcl/v2"
	"github.com/hashicorp/hcl/v2/hclsyntax"
	"github.com/hashicorp/hcl/v2/hclwrite"
	"github.com/lonegunmanb/golden"
	"github.com/zclconf/go-cty/cty"
)

const (
	maxModuleDepth            = 4
	maxModuleSourceFileBytes  = 256 << 10
	maxModuleSourceTotalBytes = 1 << 20
	maxModuleSourceFiles      = 64
)

// ErrModuleNotInstalled identifies a remote source unavailable offline.
var ErrModuleNotInstalled = errors.New("lang: module source is not installed")

// ResolvedModule is the resolver's offline source snapshot.
type ResolvedModule struct {
	CanonicalKey string
	DisplayRoot  string
	BaseDir      string
	Files        []SourceFile
}

// ModuleResolver resolves a module source relative to its caller.
type ModuleResolver interface {
	Resolve(ctx context.Context, fromBaseDir, rawSource string) (ResolvedModule, error)
}

// LocalModuleResolver resolves sources within AllowedRoot.
type LocalModuleResolver struct {
	AllowedRoot string
}

// Resolve resolves a relative local module directory strictly inside AllowedRoot.
func (r LocalModuleResolver) Resolve(ctx context.Context, fromBaseDir, rawSource string) (ResolvedModule, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ResolvedModule{}, err
		}
	}
	if isRemoteModuleSource(rawSource) {
		return ResolvedModule{}, fmt.Errorf("module source %q is not installed; run 'nerv init': %w", rawSource, ErrModuleNotInstalled)
	}
	if err := validateRelativeModuleSource(rawSource); err != nil {
		return ResolvedModule{}, err
	}

	fromBaseDir, err := filepath.Abs(filepath.Clean(fromBaseDir))
	if err != nil {
		return ResolvedModule{}, fmt.Errorf("lang: resolve module caller directory %q: %w", fromBaseDir, err)
	}
	target := filepath.Clean(filepath.Join(fromBaseDir, filepath.FromSlash(rawSource)))
	realTarget, err := filepath.EvalSymlinks(target)
	if err != nil {
		return ResolvedModule{}, fmt.Errorf("lang: resolve module source %q: %w", rawSource, err)
	}

	allowedRoot := strings.TrimSpace(r.AllowedRoot)
	if allowedRoot == "" {
		allowedRoot = fromBaseDir
	}
	allowedRoot, err = filepath.Abs(filepath.Clean(allowedRoot))
	if err != nil {
		return ResolvedModule{}, fmt.Errorf("lang: resolve allowed module root %q: %w", r.AllowedRoot, err)
	}
	realRoot, err := filepath.EvalSymlinks(allowedRoot)
	if err != nil {
		return ResolvedModule{}, fmt.Errorf("lang: resolve allowed module root %q: %w", allowedRoot, err)
	}
	rel, err := filepath.Rel(realRoot, realTarget)
	if err != nil {
		return ResolvedModule{}, fmt.Errorf("lang: module source %q escapes allowed root %q: %w", rawSource, realRoot, err)
	}
	if rel == "." {
		return ResolvedModule{}, fmt.Errorf("lang: module source %q resolves to allowed root itself; target must be strictly within allowed root", rawSource)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return ResolvedModule{}, fmt.Errorf("lang: module source %q escapes allowed root %q", rawSource, realRoot)
	}

	info, err := os.Stat(realTarget)
	if err != nil {
		return ResolvedModule{}, fmt.Errorf("lang: stat module source %q: %w", rawSource, err)
	}
	if !info.IsDir() {
		return ResolvedModule{}, fmt.Errorf("lang: module source %q is not a directory", rawSource)
	}
	entries, err := os.ReadDir(realTarget)
	if err != nil {
		return ResolvedModule{}, fmt.Errorf("lang: read module source directory %q: %w", rawSource, err)
	}
	files := make([]SourceFile, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ConfigSuffix) || entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		path := filepath.Join(realTarget, name)
		fileInfo, statErr := os.Lstat(path)
		if statErr != nil || !fileInfo.Mode().IsRegular() {
			continue
		}
		src, readErr := os.ReadFile(path) //nolint:gosec // G304: path is validated as a regular file inside the allowed module root.
		if readErr != nil {
			return ResolvedModule{}, fmt.Errorf("lang: read module source %q: %w", path, readErr)
		}
		files = append(files, SourceFile{Path: path, Source: src})
	}
	if len(files) == 0 {
		return ResolvedModule{}, fmt.Errorf("lang: module source %q contains no %s config files", rawSource, ConfigSuffix)
	}
	slices.SortFunc(files, func(a, b SourceFile) int { return strings.Compare(a.Path, b.Path) })
	return ResolvedModule{CanonicalKey: realTarget, BaseDir: realTarget, Files: files}, nil
}

func isRemoteModuleSource(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "git::") || strings.HasPrefix(trimmed, "git@") {
		return true
	}
	for _, prefix := range []string{"http://", "https://", "ssh://", "s3::", "gcs::", "hg::"} {
		if strings.HasPrefix(trimmed, prefix) {
			return true
		}
	}
	return false
}

func validateRelativeModuleSource(raw string) error {
	if strings.Contains(raw, "://") {
		return fmt.Errorf("lang: module source %q is not a supported relative path", raw)
	}
	if filepath.IsAbs(raw) || strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, `\\`) ||
		(len(raw) >= 2 && isASCIIAlpha(raw[0]) && raw[1] == ':') {
		return fmt.Errorf("lang: module source %q must be a relative path starting with ./ or ../; absolute paths are not allowed", raw)
	}
	if !strings.HasPrefix(raw, "./") && !strings.HasPrefix(raw, "../") &&
		!strings.HasPrefix(raw, `.\`) && !strings.HasPrefix(raw, `..\`) {
		return fmt.Errorf("lang: module source %q must be a relative path starting with ./ or ../", raw)
	}
	return nil
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// ExpandModules recursively expands module blocks into flat HCL before validation.
// ExpandModules recursively expands module blocks into flat HCL before validation.
func ExpandModules(loaded LoadedConfig, opts ValidateOptions) (LoadedConfig, map[string]string, []PlanSourceFile, hcl.Diagnostics) {
	if !hasModuleExpansionBlocks(loaded) {
		return loaded, nil, nil, nil
	}
	expander, diags := newModuleExpander(loaded, opts)
	if diags.HasErrors() {
		return LoadedConfig{BaseDir: loaded.BaseDir}, nil, nil, sortModuleDiagnostics(diags)
	}
	rootResult, diags := expander.expandRoot(loaded)
	if diags.HasErrors() {
		return LoadedConfig{BaseDir: loaded.BaseDir}, nil, nil, sortModuleDiagnostics(diags)
	}
	flat, diags := expander.renderFlat(loaded.BaseDir, rootResult)
	if diags.HasErrors() {
		return LoadedConfig{BaseDir: loaded.BaseDir}, nil, nil, sortModuleDiagnostics(diags)
	}
	return flat, expander.modulePaths, expander.sources, sortModuleDiagnostics(diags)
}

func hasModuleExpansionBlocks(loaded LoadedConfig) bool {
	for _, block := range loaded.Blocks {
		if block != nil && block.Block != nil && (block.Type == "module" || block.Type == "output") {
			return true
		}
	}
	return false
}

func newModuleExpander(loaded LoadedConfig, opts ValidateOptions) (*moduleExpander, hcl.Diagnostics) {
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	resolver := opts.ModuleResolver
	if resolver == nil {
		resolver = LocalModuleResolver{AllowedRoot: loaded.BaseDir}
	}
	expander := &moduleExpander{
		ctx:                  ctx,
		resolver:             resolver,
		modulePaths:          make(map[string]string),
		seenModuleSources:    make(map[string]struct{}),
		sourceBytes:          make(map[string][]byte),
		providerAddresses:    make(map[string]struct{}),
		rootProviderBindings: make(map[string]string),
	}
	for _, file := range loaded.Files {
		expander.sourceBytes[file.Path] = file.Source
	}
	if diags := expander.addRootSources(loaded); diags.HasErrors() {
		return expander, diags
	}
	providers, providerDiags := DecodeProviderBlocks(loaded.Blocks)
	if providerDiags.HasErrors() {
		return expander, providerDiags
	}
	for _, provider := range providers {
		expander.providerAddresses[provider.Address()] = struct{}{}
		if provider.Alias == "" {
			expander.rootProviderBindings[provider.Name] = provider.Address()
		} else if _, exists := expander.rootProviderBindings[provider.Name+"."+provider.Alias]; !exists {
			expander.rootProviderBindings[provider.Name+"."+provider.Alias] = provider.Address()
		}
	}
	return expander, nil
}

func (e *moduleExpander) expandRoot(loaded LoadedConfig) (scopeResult, hcl.Diagnostics) {
	rootKey := loaded.BaseDir
	if realRoot, err := filepath.EvalSymlinks(loaded.BaseDir); err == nil {
		rootKey = realRoot
	}
	root := &expandScope{
		owner:            e,
		isRoot:           true,
		depth:            0,
		baseDir:          loaded.BaseDir,
		blocks:           loaded.Blocks,
		callStack:        []string{rootKey},
		vars:             make(map[string]variableBinding),
		locals:           make(map[string]*localDef),
		modules:          make(map[string]*moduleGroup),
		mangles:          make(map[string]string),
		providerBindings: cloneStringMap(e.rootProviderBindings),
	}
	return e.expandScope(root)
}

func (e *moduleExpander) renderFlat(baseDir string, rootResult scopeResult) (LoadedConfig, hcl.Diagnostics) {
	file := hclwrite.NewEmptyFile()
	for _, block := range rootResult.blocks {
		file.Body().AppendBlock(block)
	}
	if len(rootResult.blocks) > 0 {
		file.Body().AppendNewline()
	}
	rendered := file.Bytes()
	virtualPath := filepath.Join(baseDir, ".nerv-expanded.nerv.hcl")
	virtualBlocks, diags := parseConfigFile(virtualPath, rendered)
	if diags.HasErrors() {
		return LoadedConfig{}, diags
	}
	flat := LoadedConfig{
		BaseDir: baseDir,
		Files:   []SourceFile{{Path: virtualPath, Source: rendered}},
		Blocks:  virtualBlocks,
	}
	return flat, diags
}

type moduleExpander struct {
	ctx                  context.Context
	resolver             ModuleResolver
	modulePaths          map[string]string
	sources              []PlanSourceFile
	seenModuleSources    map[string]struct{}
	sourceBytes          map[string][]byte
	providerAddresses    map[string]struct{}
	rootProviderBindings map[string]string
}

func (e *moduleExpander) addRootSources(loaded LoadedConfig) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, file := range loaded.Files {
		rel, err := filepath.Rel(loaded.BaseDir, file.Path)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			rel = filepath.Base(file.Path)
		}
		if diags = append(diags, e.appendSourceFile(filepath.ToSlash(rel), string(file.Source))...); diags.HasErrors() {
			return diags
		}
	}
	return diags
}

func (e *moduleExpander) addModuleSources(resolved ResolvedModule, displayRoot string) hcl.Diagnostics {
	var diags hcl.Diagnostics
	for _, file := range resolved.Files {
		e.sourceBytes[file.Path] = file.Source
	}
	if _, seen := e.seenModuleSources[resolved.CanonicalKey]; seen {
		return nil
	}
	e.seenModuleSources[resolved.CanonicalKey] = struct{}{}
	for _, file := range resolved.Files {
		rel, err := filepath.Rel(resolved.BaseDir, file.Path)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			rel = filepath.Base(file.Path)
		}
		path := filepath.ToSlash(filepath.Join(displayRoot, rel))
		if diags = append(diags, e.appendSourceFile(path, string(file.Source))...); diags.HasErrors() {
			return diags
		}
	}
	return diags
}

func (e *moduleExpander) appendSourceFile(displayPath, content string) hcl.Diagnostics {
	if len(content) > maxModuleSourceFileBytes {
		return hcl.Diagnostics{diagnosticError(
			"Module source file limit exceeded",
			fmt.Sprintf("source file %q is too large: %d bytes exceeds the %d byte file limit", displayPath, len(content), maxModuleSourceFileBytes),
			nil,
		)}
	}
	if len(e.sources)+1 > maxModuleSourceFiles {
		return hcl.Diagnostics{diagnosticError(
			"Module source file limit exceeded",
			fmt.Sprintf("too many module source files: %d exceeds the %d file limit", len(e.sources)+1, maxModuleSourceFiles),
			nil,
		)}
	}
	total := len(content)
	for _, existing := range e.sources {
		total += len(existing.Content)
	}
	if total > maxModuleSourceTotalBytes {
		return hcl.Diagnostics{diagnosticError(
			"Module source file limit exceeded",
			fmt.Sprintf("module source total size %d exceeds the %d byte limit", total, maxModuleSourceTotalBytes),
			nil,
		)}
	}
	e.sources = append(e.sources, PlanSourceFile{Path: displayPath, Content: content})
	return nil
}

type expandScope struct {
	owner            *moduleExpander
	isRoot           bool
	depth            int
	logicalPath      string
	flatPrefix       string
	displayRoot      string
	baseDir          string
	blocks           []*golden.HclBlock
	callStack        []string
	vars             map[string]variableBinding
	locals           map[string]*localDef
	localOrder       []string
	modules          map[string]*moduleGroup
	mangles          map[string]string
	providerBindings map[string]string
	resolvingLocals  map[string]bool
}

type scopeResult struct {
	blocks  []*hclwrite.Block
	outputs map[string]outputDef
}

type variableBinding struct {
	known bool
	val   cty.Value
	expr  string
}

type localDef struct {
	name     string
	flatName string
	expr     hcl.Expression
	rng      hcl.Range
}

type outputDef struct {
	expr string
	pure bool
	rng  hcl.Range
}

type moduleInstance struct {
	logicalPath string
	outputs     map[string]outputDef
}

type moduleGroup struct {
	forEach bool
	single  *moduleInstance
	byKey   map[string]*moduleInstance
}

func (g *moduleGroup) add(spec moduleInstanceSpec, instance *moduleInstance) {
	if g.forEach {
		g.byKey[spec.key] = instance
		return
	}
	g.single = instance
}

type moduleBlockInfo struct {
	block        *golden.HclBlock
	name         string
	source       string
	sourceRange  hcl.Range
	providersRaw *hclsyntax.ObjectConsExpr
}

type moduleInstanceSpec struct {
	hasKey bool
	key    string
	keyVal cty.Value
	valVal cty.Value
}

type forEachBinding struct {
	hasKey bool
	key    cty.Value
	value  cty.Value
}

func (sc *expandScope) mangleName(name string) string {
	if sc.isRoot || sc.flatPrefix == "" {
		return name
	}
	return sc.flatPrefix + encodeMangledComponent('s', name)
}

func (sc *expandScope) localFlatName(name string) string {
	if sc.isRoot || sc.flatPrefix == "" {
		return name
	}
	return sc.flatPrefix + encodeMangledComponent('l', name)
}

func encodeIdentifierPart(value string) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		c := value[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "_%02x_", c)
	}
	return b.String()
}

func encodeMangledComponent(marker byte, value string) string {
	encoded := encodeIdentifierPart(value)
	return string(marker) + strconv.Itoa(len(encoded)) + "_" + encoded
}

func nextModulePrefix(parentPrefix, moduleName, key string, hasKey bool) string {
	part := encodeMangledComponent('m', moduleName)
	if hasKey {
		part += encodeMangledComponent('k', key)
	}
	if parentPrefix == "" {
		return part
	}
	return parentPrefix + part
}

func nextModuleLogicalPath(parent, moduleName, key string, hasKey bool) string {
	segment := "module." + moduleName
	if hasKey {
		segment += "[" + hclStringLiteral(key) + "]"
	}
	if parent == "" {
		return segment
	}
	return parent + "." + segment
}

func hclStringLiteral(value string) string {
	return strings.TrimSpace(string(hclwrite.TokensForValue(cty.StringVal(value)).Bytes()))
}

func (e *moduleExpander) expandScope(sc *expandScope) (scopeResult, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	if sc.isRoot {
		for _, block := range sc.blocks {
			if block != nil && block.Block != nil && block.Type == "output" {
				return scopeResult{}, hcl.Diagnostics{diagnosticError(
					"Output block not allowed in root module",
					"output blocks are only allowed in child modules, not the root module",
					rangePtr(block.Range()),
				)}
			}
		}
	} else {
		for _, block := range sc.blocks {
			if block == nil || block.Block == nil {
				continue
			}
			switch block.Type {
			case "nerv":
				return scopeResult{}, hcl.Diagnostics{diagnosticError(
					"nerv block not allowed in child module",
					"nerv blocks are only allowed in the root module",
					rangePtr(block.Range()),
				)}
			case "provider":
				return scopeResult{}, hcl.Diagnostics{diagnosticError(
					"provider block not allowed in child module",
					"provider blocks are only allowed in the root module",
					rangePtr(block.Range()),
				)}
			}
		}
	}

	diags = append(diags, sc.collectLocalsAndMangles()...)
	if diags.HasErrors() {
		return scopeResult{}, diags
	}

	moduleInfos, moduleDiags := sc.collectModuleBlocks()
	diags = append(diags, moduleDiags...)
	if diags.HasErrors() {
		return scopeResult{}, diags
	}

	var emitted []*hclwrite.Block
	for _, info := range moduleInfos {
		childBlocks, childDiags := e.expandModuleBlock(sc, info)
		diags = append(diags, childDiags...)
		if diags.HasErrors() {
			return scopeResult{}, diags
		}
		emitted = append(emitted, childBlocks...)
	}

	outputs := make(map[string]outputDef)
	if !sc.isRoot {
		var outputDiags hcl.Diagnostics
		outputs, outputDiags = sc.collectOutputs()
		diags = append(diags, outputDiags...)
		if diags.HasErrors() {
			return scopeResult{}, diags
		}
	}

	scopeBlocks, blockDiags := sc.emitScopeBlocks()
	diags = append(diags, blockDiags...)
	if diags.HasErrors() {
		return scopeResult{}, diags
	}
	emitted = append(emitted, scopeBlocks...)
	return scopeResult{blocks: emitted, outputs: outputs}, diags
}

func (sc *expandScope) collectLocalsAndMangles() hcl.Diagnostics {
	diags := sc.collectLocals()
	sc.collectBlockMangles()
	slices.Sort(sc.localOrder)
	return diags
}

func (sc *expandScope) collectLocals() hcl.Diagnostics {
	var diags hcl.Diagnostics
	seenLocals := make(map[string]struct{})
	for _, block := range sc.blocks {
		if block == nil || block.Block == nil || block.Type != "local" {
			continue
		}
		name, ok := normalizedLocalName(block.Labels)
		if !ok {
			continue
		}
		exprAttr, ok := block.Attributes()["value"]
		if !ok || exprAttr == nil || exprAttr.Expr == nil {
			continue
		}
		if _, dup := seenLocals[name]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate local",
				fmt.Sprintf("local %q is declared more than once in this module", name),
				rangePtr(block.Range()),
			))
			continue
		}
		seenLocals[name] = struct{}{}
		flatName := sc.localFlatName(name)
		sc.locals[name] = &localDef{name: name, flatName: flatName, expr: exprAttr.Expr, rng: exprAttr.SrcRange}
		sc.localOrder = append(sc.localOrder, name)
		sc.recordModulePath("local." + flatName)
	}
	return diags
}

func (sc *expandScope) collectBlockMangles() {
	for _, block := range sc.blocks {
		if block == nil || block.Block == nil {
			continue
		}
		switch block.Type {
		case "signal", "judge", "task", "reflex":
			if len(block.Labels) != 2 {
				continue
			}
			orig := block.Type + "." + block.Labels[0] + "." + block.Labels[1]
			flat := block.Type + "." + block.Labels[0] + "." + sc.mangleName(block.Labels[1])
			sc.mangles[orig] = flat
			sc.recordModulePath(flat)
		case "gate", "timeout", "neuron":
			if len(block.Labels) != 1 {
				continue
			}
			orig := block.Type + "." + block.Labels[0]
			flat := block.Type + "." + sc.mangleName(block.Labels[0])
			sc.mangles[orig] = flat
			sc.recordModulePath(flat)
		}
	}
}

func (sc *expandScope) recordModulePath(flatAddr string) {
	if !sc.isRoot && sc.logicalPath != "" {
		sc.owner.modulePaths[flatAddr] = sc.logicalPath
	}
}

func normalizedLocalName(labels []string) (string, bool) {
	if len(labels) == 2 && labels[0] == "" {
		return labels[1], labels[1] != ""
	}
	if len(labels) == 1 && labels[0] != "" {
		return labels[0], true
	}
	return "", false
}

func normalizedSingleLabel(labels []string) (string, bool) {
	if len(labels) == 2 && labels[0] == "" {
		return labels[1], labels[1] != ""
	}
	if len(labels) == 1 && labels[0] != "" {
		return labels[0], true
	}
	return "", false
}

func (sc *expandScope) collectModuleBlocks() ([]moduleBlockInfo, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	var infos []moduleBlockInfo
	seenNames := make(map[string]struct{})
	emptyCtx := NewBaseConfig(sc.owner.ctx, sc.baseDir, OverrideFunctions()).EmptyEvalContext()
	for _, block := range sc.blocks {
		if block == nil || block.Block == nil || block.Type != "module" {
			continue
		}
		if len(block.Labels) != 1 {
			diags = append(diags, diagnosticError(
				"Invalid module block label",
				"module block requires exactly one name label",
				rangePtr(block.Range()),
			))
			continue
		}
		name := block.Labels[0]
		if !hclsyntax.ValidIdentifier(name) {
			diags = append(diags, diagnosticError(
				"Invalid module block label",
				fmt.Sprintf("module name %q must be a valid HCL identifier", name),
				rangePtr(block.Range()),
			))
			continue
		}
		if _, dup := seenNames[name]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate module block",
				fmt.Sprintf("module %q is already declared in this module scope", name),
				rangePtr(block.Range()),
			))
			continue
		}
		seenNames[name] = struct{}{}
		sourceAttr, ok := block.Attributes()["source"]
		if !ok || sourceAttr == nil || sourceAttr.Expr == nil {
			diags = append(diags, diagnosticError(
				"Missing module source",
				fmt.Sprintf("module %q is missing required attribute \"source\"", name),
				rangePtr(block.Range()),
			))
			continue
		}
		value, valueDiags := sourceAttr.Expr.Value(emptyCtx)
		if valueDiags.HasErrors() || !value.IsKnown() || value.IsNull() || !value.Type().Equals(cty.String) {
			diags = append(diags, diagnosticError(
				"Invalid module source",
				fmt.Sprintf("module %q attribute \"source\" must be a static string", name),
				rangePtr(sourceAttr.SrcRange),
			))
			continue
		}
		source := value.AsString()
		if strings.TrimSpace(source) == "" {
			diags = append(diags, diagnosticError(
				"Invalid module source",
				fmt.Sprintf("module %q attribute \"source\" must not be blank", name),
				rangePtr(sourceAttr.SrcRange),
			))
			continue
		}
		info := moduleBlockInfo{block: block, name: name, source: source, sourceRange: sourceAttr.SrcRange}
		if providersAttr, ok := block.Attributes()["providers"]; ok && providersAttr != nil && providersAttr.Expr != nil {
			obj, objDiags := decodeProviderMappingExpr(providersAttr.Expr)
			if objDiags.HasErrors() {
				diags = append(diags, objDiags...)
				continue
			}
			info.providersRaw = obj
		}
		infos = append(infos, info)
	}
	return infos, diags
}

func decodeProviderMappingExpr(expr hcl.Expression) (*hclsyntax.ObjectConsExpr, hcl.Diagnostics) {
	unwrapped := unwrapParenthesesExpr(expr)
	obj, ok := unwrapped.(*hclsyntax.ObjectConsExpr)
	if !ok {
		return nil, hcl.Diagnostics{diagnosticError(
			"Invalid module providers mapping",
			"module attribute \"providers\" must be an object mapping provider names to parent provider references",
			rangePtr(expr.Range()),
		)}
	}
	return obj, nil
}

func (e *moduleExpander) expandModuleBlock(sc *expandScope, info moduleBlockInfo) ([]*hclwrite.Block, hcl.Diagnostics) {
	instances, diags := sc.moduleInstancesFor(info)
	if diags.HasErrors() || len(instances) == 0 {
		return nil, diags
	}
	childDepth := sc.depth + 1
	resolved, childBlocks, displayRoot, diags := e.prepareModuleSource(sc, info, childDepth)
	if diags.HasErrors() {
		return nil, diags
	}
	childProviderBindings, diags := e.childProviderBindings(sc, info)
	if diags.HasErrors() {
		return nil, diags
	}
	childVarsDecl, diags := sc.resolveChildVariables(info, childBlocks, resolved.BaseDir)
	if diags.HasErrors() {
		return nil, diags
	}
	group := sc.ensureModuleGroup(info.name, instances[0].hasKey)
	var emitted []*hclwrite.Block
	for _, spec := range instances {
		childVars, varDiags := sc.childVariablesForInstance(info, childVarsDecl, spec)
		if varDiags.HasErrors() {
			return nil, varDiags
		}
		child := &expandScope{
			owner:            e,
			depth:            childDepth,
			logicalPath:      nextModuleLogicalPath(sc.logicalPath, info.name, spec.key, spec.hasKey),
			flatPrefix:       nextModulePrefix(sc.flatPrefix, info.name, spec.key, spec.hasKey),
			displayRoot:      displayRoot,
			baseDir:          resolved.BaseDir,
			blocks:           childBlocks,
			callStack:        append(slices.Clone(sc.callStack), resolved.CanonicalKey),
			vars:             childVars,
			locals:           make(map[string]*localDef),
			modules:          make(map[string]*moduleGroup),
			mangles:          make(map[string]string),
			providerBindings: cloneStringMap(childProviderBindings),
			resolvingLocals:  make(map[string]bool),
		}
		childResult, childDiags := e.expandScope(child)
		if childDiags.HasErrors() {
			return nil, childDiags
		}
		emitted = append(emitted, childResult.blocks...)
		group.add(spec, &moduleInstance{logicalPath: child.logicalPath, outputs: childResult.outputs})
	}
	return emitted, nil
}

func (e *moduleExpander) prepareModuleSource(sc *expandScope, info moduleBlockInfo, childDepth int) (ResolvedModule, []*golden.HclBlock, string, hcl.Diagnostics) {
	if childDepth > maxModuleDepth {
		return ResolvedModule{}, nil, "", hcl.Diagnostics{diagnosticError(
			"Module nesting depth exceeds limit",
			fmt.Sprintf("module nesting depth %d exceeds maximum depth %d", childDepth, maxModuleDepth),
			rangePtr(info.block.Range()),
		)}
	}
	resolved, err := e.resolver.Resolve(e.ctx, sc.baseDir, info.source)
	if err != nil {
		return ResolvedModule{}, nil, "", moduleResolveDiagnostics(info, err)
	}
	if len(resolved.Files) == 0 {
		return ResolvedModule{}, nil, "", hcl.Diagnostics{diagnosticError(
			"Module source has no files",
			fmt.Sprintf("module %q source %q contains no %s config files", info.name, info.source, ConfigSuffix),
			rangePtr(info.sourceRange),
		)}
	}
	if slices.Contains(sc.callStack, resolved.CanonicalKey) {
		return ResolvedModule{}, nil, "", hcl.Diagnostics{diagnosticError(
			"Circular module dependency",
			fmt.Sprintf("circular module dependency detected for %q (%s)", info.source, resolved.CanonicalKey),
			rangePtr(info.block.Range()),
		)}
	}
	if strings.TrimSpace(resolved.BaseDir) == "" {
		resolved.BaseDir = filepath.Dir(resolved.Files[0].Path)
	}
	displayRoot := moduleDisplayRoot(sc, resolved, info.name)
	if diags := e.addModuleSources(resolved, displayRoot); diags.HasErrors() {
		return ResolvedModule{}, nil, "", diags
	}
	childBlocks, parseDiags := parseModuleFiles(resolved.Files)
	if parseDiags.HasErrors() {
		return ResolvedModule{}, nil, "", parseDiags
	}
	return resolved, childBlocks, displayRoot, nil
}

func moduleDisplayRoot(sc *expandScope, resolved ResolvedModule, name string) string {
	if strings.TrimSpace(resolved.DisplayRoot) != "" {
		return strings.Trim(strings.ReplaceAll(resolved.DisplayRoot, `\`, "/"), "/")
	}
	if sc.isRoot {
		return "module/" + name
	}
	return sc.displayRoot + "/module/" + name
}

func parseModuleFiles(files []SourceFile) ([]*golden.HclBlock, hcl.Diagnostics) {
	blocks := make([]*golden.HclBlock, 0)
	var diags hcl.Diagnostics
	for _, file := range files {
		fileBlocks, fileDiags := parseConfigFile(file.Path, file.Source)
		diags = append(diags, fileDiags...)
		blocks = append(blocks, fileBlocks...)
	}
	return blocks, diags
}

func (sc *expandScope) ensureModuleGroup(name string, forEach bool) *moduleGroup {
	group := sc.modules[name]
	if group == nil {
		group = &moduleGroup{forEach: forEach, byKey: make(map[string]*moduleInstance)}
		sc.modules[name] = group
	}
	return group
}

func (sc *expandScope) childVariablesForInstance(info moduleBlockInfo, decls map[string]childVarDecl, spec moduleInstanceSpec) (map[string]variableBinding, hcl.Diagnostics) {
	childVars := make(map[string]variableBinding, len(decls))
	callCtx := sc.evalContext(eachForSpec(spec, spec.hasKey))
	rewriteCtx := exprRewriteCtx{scope: sc, mode: rewriteEmit, hasEach: spec.hasKey, eachKey: spec.keyVal, eachValue: spec.valVal}
	for _, name := range sortedKeys(decls) {
		decl := decls[name]
		if !decl.hasInput {
			childVars[name] = decl.defaultBinding
			continue
		}
		if known, val := evalKnownExpr(decl.inputExpr, callCtx); known {
			childVars[name] = variableBinding{known: true, val: val}
			continue
		}
		rewritten, diags := sc.owner.rewriteExpr(decl.inputExpr, rewriteCtx)
		if diags.HasErrors() {
			return nil, diags
		}
		childVars[name] = variableBinding{expr: rewritten}
	}
	return childVars, nil
}

func moduleResolveDiagnostics(info moduleBlockInfo, err error) hcl.Diagnostics {
	if errors.Is(err, ErrModuleNotInstalled) {
		return hcl.Diagnostics{diagnosticError(
			"Module source is not installed",
			fmt.Sprintf("module source %q is not installed; run 'nerv init'", info.source),
			rangePtr(info.sourceRange),
		)}
	}
	return hcl.Diagnostics{diagnosticError(
		"Module source resolution failed",
		fmt.Sprintf("cannot resolve module %q source %q: %v", info.name, info.source, err),
		rangePtr(info.sourceRange),
	)}
}

func (sc *expandScope) moduleInstancesFor(info moduleBlockInfo) ([]moduleInstanceSpec, hcl.Diagnostics) {
	forEachAttr, hasForEach := info.block.Attributes()["for_each"]
	if !hasForEach || forEachAttr == nil || forEachAttr.Expr == nil {
		return []moduleInstanceSpec{{}}, nil
	}
	ctx := sc.evalContext(nil)
	val, diags := forEachAttr.Expr.Value(ctx)
	if diags.HasErrors() || !val.IsKnown() || val.IsNull() {
		return nil, hcl.Diagnostics{diagnosticError(
			"Invalid module for_each",
			fmt.Sprintf("module %q for_each must evaluate to a known map, object, or set of strings", info.name),
			rangePtr(forEachAttr.SrcRange),
		)}
	}
	var specs []moduleInstanceSpec
	switch {
	case val.Type().IsSetType():
		iter := val.ElementIterator()
		for iter.Next() {
			_, elem := iter.Element()
			if !elem.Type().Equals(cty.String) || !elem.IsKnown() || elem.IsNull() {
				return nil, hcl.Diagnostics{diagnosticError(
					"Invalid module for_each",
					fmt.Sprintf("module %q for_each set elements must be strings", info.name),
					rangePtr(forEachAttr.SrcRange),
				)}
			}
			key := elem.AsString()
			specs = append(specs, moduleInstanceSpec{hasKey: true, key: key, keyVal: elem, valVal: elem})
		}
	case val.Type().IsMapType(), val.Type().IsObjectType():
		iter := val.ElementIterator()
		for iter.Next() {
			keyVal, elem := iter.Element()
			if !keyVal.Type().Equals(cty.String) || !keyVal.IsKnown() || keyVal.IsNull() {
				return nil, hcl.Diagnostics{diagnosticError(
					"Invalid module for_each",
					fmt.Sprintf("module %q for_each keys must be strings", info.name),
					rangePtr(forEachAttr.SrcRange),
				)}
			}
			specs = append(specs, moduleInstanceSpec{hasKey: true, key: keyVal.AsString(), keyVal: keyVal, valVal: elem})
		}
	default:
		return nil, hcl.Diagnostics{diagnosticError(
			"Invalid module for_each",
			fmt.Sprintf("module %q for_each must be a map, object, or set of strings", info.name),
			rangePtr(forEachAttr.SrcRange),
		)}
	}
	sort.Slice(specs, func(i, j int) bool { return specs[i].key < specs[j].key })
	return specs, nil
}

func eachForSpec(spec moduleInstanceSpec, hasEach bool) *forEachBinding {
	if !hasEach {
		return nil
	}
	return &forEachBinding{hasKey: true, key: spec.keyVal, value: spec.valVal}
}

func (e *moduleExpander) childProviderBindings(sc *expandScope, info moduleBlockInfo) (map[string]string, hcl.Diagnostics) {
	bindings := cloneStringMap(sc.providerBindings)
	if info.providersRaw == nil {
		return bindings, nil
	}
	var diags hcl.Diagnostics
	for _, item := range info.providersRaw.Items {
		key, ok := objectKeyString(item.KeyExpr)
		if !ok || strings.TrimSpace(key) == "" {
			diags = append(diags, diagnosticError(
				"Invalid module providers mapping",
				"module providers mapping keys must be static provider names",
				rangePtr(item.KeyExpr.Range()),
			))
			continue
		}
		traversal, absDiags := hcl.AbsTraversalForExpr(item.ValueExpr)
		parts, ok := providerTraversalParts(traversal)
		if absDiags.HasErrors() || !ok {
			diags = append(diags, diagnosticError(
				"Invalid module providers mapping",
				fmt.Sprintf("module %q providers entry %q must reference provider.<type>[.<alias>]", info.name, key),
				rangePtr(item.ValueExpr.Range()),
			))
			continue
		}
		address := resolveCallerProviderAddress(sc.providerBindings, parts)
		if _, exists := e.providerAddresses[address]; !exists {
			diags = append(diags, diagnosticError(
				"Unknown module provider",
				fmt.Sprintf("module %q providers mapping %q references unknown provider %q", info.name, key, address),
				rangePtr(item.ValueExpr.Range()),
			))
			continue
		}
		bindings[key] = address
	}
	return bindings, diags
}

func resolveCallerProviderAddress(bindings map[string]string, parts []string) string {
	key := strings.Join(parts, ".")
	if mapped, ok := bindings[key]; ok {
		return mapped
	}
	return "provider." + key
}

func objectKeyString(expr hcl.Expression) (string, bool) {
	val, diags := expr.Value(nil)
	if !diags.HasErrors() && val.IsKnown() && !val.IsNull() && val.Type().Equals(cty.String) {
		return val.AsString(), true
	}
	unwrapped := unwrapParenthesesExpr(expr)
	if keyExpr, ok := unwrapped.(*hclsyntax.ObjectConsKeyExpr); ok {
		inner := unwrapParenthesesExpr(keyExpr.Wrapped)
		if traversal, ok := inner.(*hclsyntax.ScopeTraversalExpr); ok && len(traversal.Traversal) == 1 {
			if root, ok := traversal.Traversal[0].(hcl.TraverseRoot); ok {
				return root.Name, true
			}
		}
	}
	return "", false
}

type childVarDecl struct {
	hasInput       bool
	inputExpr      hcl.Expression
	defaultBinding variableBinding
	rng            hcl.Range
}

func (sc *expandScope) resolveChildVariables(info moduleBlockInfo, childBlocks []*golden.HclBlock, childBaseDir string) (map[string]childVarDecl, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	decls := make(map[string]childVarDecl)
	emptyCtx := NewBaseConfig(sc.owner.ctx, childBaseDir, OverrideFunctions()).EmptyEvalContext()
	for _, block := range childBlocks {
		if block == nil || block.Block == nil || block.Type != "variable" {
			continue
		}
		name, ok := normalizedSingleLabel(block.Labels)
		if !ok {
			diags = append(diags, diagnosticError(
				"Invalid variable block labels",
				"variable block requires exactly one name label",
				rangePtr(block.Range()),
			))
			continue
		}
		if _, dup := decls[name]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate variable",
				fmt.Sprintf("variable %q is declared more than once", name),
				rangePtr(block.Range()),
			))
			continue
		}
		decl := childVarDecl{rng: block.Range()}
		if defaultAttr, ok := block.Attributes()["default"]; ok && defaultAttr != nil && defaultAttr.Expr != nil {
			if known, val := evalKnownExpr(defaultAttr.Expr, emptyCtx); known {
				decl.defaultBinding = variableBinding{known: true, val: val}
			} else {
				raw, rawDiags := sc.owner.exprText(defaultAttr.Expr)
				if rawDiags.HasErrors() {
					diags = append(diags, rawDiags...)
				} else {
					decl.defaultBinding = variableBinding{expr: raw}
				}
			}
		}
		decls[name] = decl
	}

	attrs := info.block.Attributes()
	for _, attrName := range sortedHclAttributeNames(attrs) {
		if attrName == "source" || attrName == "for_each" || attrName == "providers" || attrName == "depends_on" {
			continue
		}
		attr := attrs[attrName]
		if _, declared := decls[attrName]; !declared {
			diags = append(diags, diagnosticError(
				"Unknown module input",
				fmt.Sprintf("module %q has unknown input variable %q (not declared by module)", info.name, attrName),
				rangePtr(attr.SrcRange),
			))
			continue
		}
		decl := decls[attrName]
		decl.hasInput = true
		decl.inputExpr = attr.Expr
		decl.rng = attr.SrcRange
		decls[attrName] = decl
	}
	for _, name := range sortedKeys(decls) {
		decl := decls[name]
		if decl.hasInput || decl.defaultBinding.known || decl.defaultBinding.expr != "" {
			continue
		}
		diags = append(diags, diagnosticError(
			"Missing required module variable",
			fmt.Sprintf("module %q is missing required variable %q", info.name, name),
			rangePtr(info.block.Range()),
		))
	}
	return decls, diags
}

func (sc *expandScope) collectOutputs() (map[string]outputDef, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	outputs := make(map[string]outputDef)
	for _, block := range sc.blocks {
		if block == nil || block.Block == nil || block.Type != "output" {
			continue
		}
		name, ok := normalizedSingleLabel(block.Labels)
		if !ok {
			diags = append(diags, diagnosticError(
				"Invalid output block labels",
				"output block requires exactly one name label",
				rangePtr(block.Range()),
			))
			continue
		}
		if _, dup := outputs[name]; dup {
			diags = append(diags, diagnosticError(
				"Duplicate module output",
				fmt.Sprintf("output %q is declared more than once", name),
				rangePtr(block.Range()),
			))
			continue
		}
		valueAttr, ok := block.Attributes()["value"]
		if !ok || valueAttr == nil || valueAttr.Expr == nil {
			diags = append(diags, diagnosticError(
				"Missing module output value",
				fmt.Sprintf("output %q must declare value", name),
				rangePtr(block.Range()),
			))
			continue
		}
		rw := exprRewriteCtx{scope: sc, mode: rewriteResolve, resolvingLocals: make(map[string]bool)}
		expr, rewriteDiags := sc.owner.rewriteExpr(valueAttr.Expr, rw)
		diags = append(diags, rewriteDiags...)
		if rewriteDiags.HasErrors() {
			continue
		}
		if traversal, pure := parsePureTraversalText(expr); pure {
			expr = formatTraversal(traversal)
			outputs[name] = outputDef{expr: expr, pure: true, rng: valueAttr.SrcRange}
			continue
		}
		outputs[name] = outputDef{expr: expr, pure: false, rng: valueAttr.SrcRange}
	}
	return outputs, diags
}

func (sc *expandScope) emitScopeBlocks() ([]*hclwrite.Block, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	var blocks []*hclwrite.Block
	if localBlock, localDiags := sc.emitLocalsBlock(); localDiags.HasErrors() {
		diags = append(diags, localDiags...)
	} else if localBlock != nil {
		blocks = append(blocks, localBlock)
	}
	for _, block := range sc.blocks {
		if sc.skipEmittedBlock(block) {
			continue
		}
		emitted, blockDiags := sc.emitTopLevelBlock(block)
		diags = append(diags, blockDiags...)
		if !blockDiags.HasErrors() {
			blocks = append(blocks, emitted)
		}
	}
	return blocks, diags
}

func (sc *expandScope) emitLocalsBlock() (*hclwrite.Block, hcl.Diagnostics) {
	if len(sc.locals) == 0 {
		return nil, nil
	}
	var diags hcl.Diagnostics
	localBlock := hclwrite.NewBlock("locals", nil)
	names := slices.Clone(sc.localOrder)
	sort.Slice(names, func(i, j int) bool { return sc.locals[names[i]].flatName < sc.locals[names[j]].flatName })
	for _, name := range names {
		def := sc.locals[name]
		rw := exprRewriteCtx{scope: sc, mode: rewriteEmit, resolvingLocals: make(map[string]bool)}
		expr, rewriteDiags := sc.owner.rewriteExpr(def.expr, rw)
		diags = append(diags, rewriteDiags...)
		if rewriteDiags.HasErrors() {
			continue
		}
		tokens, tokenDiags := tokensForExpression(expr)
		diags = append(diags, tokenDiags...)
		if tokenDiags.HasErrors() {
			continue
		}
		localBlock.Body().SetAttributeRaw(def.flatName, tokens)
	}
	if len(localBlock.Body().Attributes()) == 0 {
		return nil, diags
	}
	return localBlock, diags
}

func (sc *expandScope) skipEmittedBlock(block *golden.HclBlock) bool {
	if block == nil || block.Block == nil {
		return true
	}
	switch block.Type {
	case "module", "output", "local", "locals":
		return true
	case "variable", "nerv", "provider":
		return !sc.isRoot
	default:
		return false
	}
}

func (sc *expandScope) emitTopLevelBlock(block *golden.HclBlock) (*hclwrite.Block, hcl.Diagnostics) {
	labels := sc.emittedBlockLabels(block)
	rw := exprRewriteCtx{scope: sc, mode: rewriteEmit, resolvingLocals: make(map[string]bool)}
	return sc.owner.buildHclwriteBlock(block, labels, rw, sc.injectedProviderFor(block))
}

func (sc *expandScope) injectedProviderFor(block *golden.HclBlock) string {
	if sc.isRoot {
		return ""
	}
	switch block.Type {
	case "signal", "judge", "task", "reflex":
	default:
		return ""
	}
	if _, hasProvider := block.Attributes()["provider"]; hasProvider || len(block.Labels) < 1 {
		return ""
	}
	providerType, err := ProviderFromType(block.Labels[0])
	if err != nil {
		return ""
	}
	return sc.providerBindings[providerType]
}

func (sc *expandScope) emittedBlockLabels(block *golden.HclBlock) []string {
	if block.Type == "variable" || block.Type == "output" {
		if name, ok := normalizedSingleLabel(block.Labels); ok {
			return []string{name}
		}
	}
	if sc.isRoot {
		return slices.Clone(block.Labels)
	}
	switch block.Type {
	case "signal", "judge", "task", "reflex":
		if len(block.Labels) == 2 {
			return []string{block.Labels[0], sc.mangleName(block.Labels[1])}
		}
	case "gate", "timeout", "neuron":
		if len(block.Labels) == 1 {
			return []string{sc.mangleName(block.Labels[0])}
		}
	}
	return slices.Clone(block.Labels)
}

func (e *moduleExpander) buildHclwriteBlock(block *golden.HclBlock, labels []string, rw exprRewriteCtx, injectProvider string) (*hclwrite.Block, hcl.Diagnostics) {
	var diags hcl.Diagnostics
	out := hclwrite.NewBlock(block.Type, labels)
	attrs := block.Attributes()
	hasProvider := false
	for _, name := range sortedHclAttributeNames(attrs) {
		attr := attrs[name]
		if attr == nil || attr.Expr == nil {
			continue
		}
		if name == "provider" {
			hasProvider = true
		}
		if block.Type == "judge" && name == "shadow_of" {
			if tokens, ok := e.shadowOfTokens(rw.scope, attr.Expr); ok {
				out.Body().SetAttributeRaw(name, tokens)
				continue
			}
		}
		expr, rewriteDiags := e.rewriteExpr(attr.Expr, rw)
		diags = append(diags, rewriteDiags...)
		if rewriteDiags.HasErrors() {
			continue
		}
		tokens, tokenDiags := tokensForExpression(expr)
		diags = append(diags, tokenDiags...)
		if tokenDiags.HasErrors() {
			continue
		}
		out.Body().SetAttributeRaw(name, tokens)
	}
	if injectProvider != "" && !hasProvider {
		tokens, tokenDiags := tokensForExpression(injectProvider)
		diags = append(diags, tokenDiags...)
		if !tokenDiags.HasErrors() {
			out.Body().SetAttributeRaw("provider", tokens)
		}
	}
	for _, nested := range block.NestedBlocks() {
		if nested == nil || nested.Block == nil {
			continue
		}
		nestedBlock, nestedDiags := e.buildHclwriteBlock(nested, slices.Clone(nested.Labels), rw, "")
		diags = append(diags, nestedDiags...)
		if !nestedDiags.HasErrors() {
			out.Body().AppendBlock(nestedBlock)
		}
	}
	return out, diags
}

func (e *moduleExpander) shadowOfTokens(sc *expandScope, expr hcl.Expression) (hclwrite.Tokens, bool) {
	value, ok := staticStringLiteral(expr)
	if !ok {
		return nil, false
	}
	if sc != nil {
		if mapped, exists := sc.mangles[value]; exists {
			value = mapped
		}
	}
	return hclwrite.TokensForValue(cty.StringVal(value)), true
}

func (sc *expandScope) evalContext(each *forEachBinding) *hcl.EvalContext {
	ctx := NewBaseConfig(sc.owner.ctx, sc.baseDir, OverrideFunctions()).EmptyEvalContext()
	if len(sc.vars) > 0 {
		vals := make(map[string]cty.Value, len(sc.vars))
		for name, binding := range sc.vars {
			if binding.known && binding.val.IsKnown() && !binding.val.IsNull() {
				vals[name] = binding.val
			}
		}
		if len(vals) > 0 {
			ctx.Variables["var"] = cty.ObjectVal(vals)
		}
	}
	localVals := make(map[string]cty.Value)
	for pass := 0; pass < len(sc.locals)+1; pass++ {
		changed := false
		for name, def := range sc.locals {
			if _, known := localVals[name]; known {
				continue
			}
			if len(localVals) > 0 {
				ctx.Variables["local"] = cty.ObjectVal(localVals)
			}
			val, diags := def.expr.Value(ctx)
			if diags.HasErrors() || !val.IsKnown() || val.IsNull() {
				continue
			}
			localVals[name] = val
			changed = true
		}
		if !changed {
			break
		}
	}
	if len(localVals) > 0 {
		ctx.Variables["local"] = cty.ObjectVal(localVals)
	}
	if each != nil && each.hasKey {
		ctx.Variables["each"] = cty.ObjectVal(map[string]cty.Value{
			"key":   each.key,
			"value": each.value,
		})
	}
	return ctx
}

func evalKnownExpr(expr hcl.Expression, ctx *hcl.EvalContext) (bool, cty.Value) {
	if expr == nil {
		return false, cty.NilVal
	}
	val, diags := expr.Value(ctx)
	if diags.HasErrors() || !val.IsKnown() || val.IsNull() {
		return false, cty.NilVal
	}
	return true, val
}

type rewriteMode int

const (
	rewriteEmit rewriteMode = iota
	rewriteResolve
)

type exprRewriteCtx struct {
	scope           *expandScope
	mode            rewriteMode
	hasEach         bool
	eachKey         cty.Value
	eachValue       cty.Value
	resolvingLocals map[string]bool
}

func (e *moduleExpander) exprText(expr hcl.Expression) (string, hcl.Diagnostics) {
	if expr == nil {
		return "", nil
	}
	rng := expr.Range()
	src, ok := e.sourceBytes[rng.Filename]
	if !ok {
		return "", hcl.Diagnostics{diagnosticError(
			"Expression source unavailable",
			fmt.Sprintf("expression source file %q is not loaded", rng.Filename),
			rangePtr(rng),
		)}
	}
	if rng.Start.Byte < 0 || rng.End.Byte > len(src) || rng.Start.Byte > rng.End.Byte {
		return "", hcl.Diagnostics{diagnosticError(
			"Expression source range invalid",
			fmt.Sprintf("expression range [%d,%d) is out of bounds for %q", rng.Start.Byte, rng.End.Byte, rng.Filename),
			rangePtr(rng),
		)}
	}
	return string(src[rng.Start.Byte:rng.End.Byte]), nil
}

func (e *moduleExpander) rewriteExpr(expr hcl.Expression, rw exprRewriteCtx) (string, hcl.Diagnostics) {
	if expr == nil {
		return "", nil
	}
	rng := expr.Range()
	src, ok := e.sourceBytes[rng.Filename]
	if !ok {
		return "", hcl.Diagnostics{diagnosticError(
			"Expression source unavailable",
			fmt.Sprintf("expression source file %q is not loaded", rng.Filename),
			rangePtr(rng),
		)}
	}
	if rng.Start.Byte < 0 || rng.End.Byte > len(src) || rng.Start.Byte > rng.End.Byte {
		return "", hcl.Diagnostics{diagnosticError(
			"Expression source range invalid",
			fmt.Sprintf("expression range [%d,%d) is out of bounds for %q", rng.Start.Byte, rng.End.Byte, rng.Filename),
			rangePtr(rng),
		)}
	}
	var diags hcl.Diagnostics
	type replacement struct {
		start int
		end   int
		text  string
	}
	var replacements []replacement
	for _, traversal := range expr.Variables() {
		travRange := traversal.SourceRange()
		if travRange.Filename != rng.Filename || travRange.Start.Byte < rng.Start.Byte || travRange.End.Byte > rng.End.Byte {
			continue
		}
		replaced, changed, rewriteDiags := e.rewriteTraversal(traversal, rw)
		diags = append(diags, rewriteDiags...)
		if rewriteDiags.HasErrors() || !changed {
			continue
		}
		replacements = append(replacements, replacement{start: travRange.Start.Byte, end: travRange.End.Byte, text: replaced})
	}
	if len(replacements) == 0 {
		return string(src[rng.Start.Byte:rng.End.Byte]), diags
	}
	sort.Slice(replacements, func(i, j int) bool {
		if replacements[i].start != replacements[j].start {
			return replacements[i].start < replacements[j].start
		}
		return replacements[i].end > replacements[j].end
	})
	var out strings.Builder
	out.Grow(rng.End.Byte - rng.Start.Byte)
	cursor := rng.Start.Byte
	for _, rep := range replacements {
		if rep.start < cursor {
			continue
		}
		out.Write(src[cursor:rep.start])
		out.WriteString(rep.text)
		cursor = rep.end
	}
	out.Write(src[cursor:rng.End.Byte])
	return out.String(), diags
}

func (e *moduleExpander) rewriteTraversal(traversal hcl.Traversal, rw exprRewriteCtx) (string, bool, hcl.Diagnostics) {
	if len(traversal) == 0 {
		return "", false, nil
	}
	root, ok := traversal[0].(hcl.TraverseRoot)
	if !ok {
		return "", false, nil
	}
	switch root.Name {
	case "var":
		return rewriteVarTraversal(rw.scope, traversal)
	case "each":
		return rewriteEachTraversal(rw, traversal)
	case "local":
		return e.rewriteLocalTraversal(rw, traversal)
	case "module":
		return e.rewriteModuleTraversal(traversal, rw.scope)
	case "provider":
		return e.rewriteProviderTraversal(traversal, rw.scope)
	case "signal", "judge", "task", "reflex":
		return rewriteMangledTraversal(rw.scope, root.Name, traversal, 2)
	case "gate", "timeout", "neuron":
		return rewriteMangledTraversal(rw.scope, root.Name, traversal, 1)
	default:
		return "", false, nil
	}
}

func rewriteVarTraversal(sc *expandScope, traversal hcl.Traversal) (string, bool, hcl.Diagnostics) {
	if len(traversal) < 2 {
		return "", false, nil
	}
	nameStep, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", false, nil
	}
	binding, exists := sc.vars[nameStep.Name]
	if !exists {
		return "", false, nil
	}
	tail := traversal[2:]
	if binding.known {
		return substituteKnownValue(binding.val, tail), true, nil
	}
	return substituteResolvedExpr(binding.expr, tail), true, nil
}

func rewriteEachTraversal(rw exprRewriteCtx, traversal hcl.Traversal) (string, bool, hcl.Diagnostics) {
	if !rw.hasEach || len(traversal) < 2 {
		return "", false, nil
	}
	attr, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", false, nil
	}
	var val cty.Value
	switch attr.Name {
	case "key":
		val = rw.eachKey
	case "value":
		val = rw.eachValue
	default:
		return "", false, nil
	}
	return substituteKnownValue(val, traversal[2:]), true, nil
}

func (e *moduleExpander) rewriteLocalTraversal(rw exprRewriteCtx, traversal hcl.Traversal) (string, bool, hcl.Diagnostics) {
	if len(traversal) < 2 {
		return "", false, nil
	}
	nameStep, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", false, nil
	}
	def, exists := rw.scope.locals[nameStep.Name]
	if !exists {
		return "", false, nil
	}
	tail := traversal[2:]
	if rw.mode == rewriteResolve {
		if rw.resolvingLocals == nil {
			rw.resolvingLocals = make(map[string]bool)
		}
		if rw.resolvingLocals[nameStep.Name] {
			return "", true, hcl.Diagnostics{diagnosticError(
				"Circular local reference",
				fmt.Sprintf("local %q references itself while resolving a module output", nameStep.Name),
				rangePtr(traversal.SourceRange()),
			)}
		}
		rw.resolvingLocals[nameStep.Name] = true
		expr, diags := e.rewriteExpr(def.expr, rw)
		delete(rw.resolvingLocals, nameStep.Name)
		if diags.HasErrors() {
			return "", true, diags
		}
		return substituteResolvedExpr(expr, tail), true, nil
	}
	result := "local." + def.flatName
	if len(tail) > 0 {
		result += formatTraversalSteps(tail)
	}
	return result, true, nil
}

func rewriteMangledTraversal(sc *expandScope, rootName string, traversal hcl.Traversal, labelDepth int) (string, bool, hcl.Diagnostics) {
	if len(traversal) < 1+labelDepth {
		return "", false, nil
	}
	parts := make([]string, 0, 1+labelDepth)
	parts = append(parts, rootName)
	for i := 0; i < labelDepth; i++ {
		step, ok := traversal[1+i].(hcl.TraverseAttr)
		if !ok {
			return "", false, nil
		}
		parts = append(parts, step.Name)
	}
	target, exists := sc.mangles[strings.Join(parts, ".")]
	if !exists {
		return "", false, nil
	}
	if len(traversal) > 1+labelDepth {
		target += formatTraversalSteps(traversal[1+labelDepth:])
	}
	return target, true, nil
}

func (e *moduleExpander) rewriteProviderTraversal(traversal hcl.Traversal, sc *expandScope) (string, bool, hcl.Diagnostics) {
	if len(traversal) < 2 {
		return "", false, nil
	}
	typeStep, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", false, nil
	}
	parts := []string{typeStep.Name}
	used := 2
	if len(traversal) >= 3 {
		if aliasStep, ok := traversal[2].(hcl.TraverseAttr); ok {
			parts = append(parts, aliasStep.Name)
			used = 3
		}
	}
	key := strings.Join(parts, ".")
	target := ""
	if len(parts) == 2 {
		if mapped, ok := sc.providerBindings[key]; ok {
			target = mapped
		}
	}
	if target == "" {
		if mapped, ok := sc.providerBindings[parts[0]]; ok {
			target = mapped
		}
	}
	if target == "" {
		return "", false, nil
	}
	if len(traversal) > used {
		target += formatTraversalSteps(traversal[used:])
	}
	return target, true, nil
}

func (e *moduleExpander) rewriteModuleTraversal(traversal hcl.Traversal, sc *expandScope) (string, bool, hcl.Diagnostics) {
	if len(traversal) < 3 {
		return "", false, nil
	}
	nameStep, ok := traversal[1].(hcl.TraverseAttr)
	if !ok {
		return "", false, nil
	}
	group := sc.modules[nameStep.Name]
	if group == nil {
		return "", true, hcl.Diagnostics{diagnosticError(
			"Unknown module reference",
			fmt.Sprintf("module %q is not declared in this scope", nameStep.Name),
			rangePtr(traversal.SourceRange()),
		)}
	}
	instance, idx, diags := group.instanceFor(nameStep.Name, traversal)
	if diags.HasErrors() {
		return "", true, diags
	}
	outputStep, ok := traversal[idx].(hcl.TraverseAttr)
	if !ok {
		return "", true, hcl.Diagnostics{diagnosticError(
			"Invalid module reference",
			fmt.Sprintf("module %q reference must name an output attribute", nameStep.Name),
			rangePtr(traversal.SourceRange()),
		)}
	}
	return formatModuleOutput(nameStep.Name, outputStep.Name, instance, traversal[idx+1:], traversal.SourceRange())
}

func (g *moduleGroup) instanceFor(name string, traversal hcl.Traversal) (*moduleInstance, int, hcl.Diagnostics) {
	idx := 2
	hasKey := false
	key := ""
	if idx < len(traversal) {
		if indexStep, ok := traversal[idx].(hcl.TraverseIndex); ok {
			hasKey = true
			if indexStep.Key.Type().Equals(cty.String) && indexStep.Key.IsKnown() && !indexStep.Key.IsNull() {
				key = indexStep.Key.AsString()
			}
			idx++
		}
	}
	if idx >= len(traversal) {
		return nil, idx, hcl.Diagnostics{diagnosticError(
			"Invalid module reference",
			fmt.Sprintf("module %q reference must select an output", name),
			rangePtr(traversal.SourceRange()),
		)}
	}
	return g.selectInstance(name, traversal, hasKey, key, idx)
}

func (g *moduleGroup) selectInstance(name string, traversal hcl.Traversal, hasKey bool, key string, idx int) (*moduleInstance, int, hcl.Diagnostics) {
	if g.forEach {
		if !hasKey {
			return nil, idx, hcl.Diagnostics{diagnosticError(
				"Invalid module reference",
				fmt.Sprintf("module %q uses for_each and must be indexed by an instance key", name),
				rangePtr(traversal.SourceRange()),
			)}
		}
		instance := g.byKey[key]
		if instance == nil {
			return nil, idx, hcl.Diagnostics{diagnosticError(
				"Unknown module instance",
				fmt.Sprintf("module %q has no for_each instance %q", name, key),
				rangePtr(traversal.SourceRange()),
			)}
		}
		return instance, idx, nil
	}
	if hasKey {
		return nil, idx, hcl.Diagnostics{diagnosticError(
			"Invalid module reference",
			fmt.Sprintf("module %q does not use for_each and cannot be indexed", name),
			rangePtr(traversal.SourceRange()),
		)}
	}
	return g.single, idx, nil
}

func formatModuleOutput(moduleName, outputName string, instance *moduleInstance, tail hcl.Traversal, fullRange hcl.Range) (string, bool, hcl.Diagnostics) {
	output, exists := instance.outputs[outputName]
	if !exists {
		return "", true, hcl.Diagnostics{diagnosticError(
			"Unknown module output",
			fmt.Sprintf("module %q does not declare output %q", moduleName, outputName),
			rangePtr(fullRange),
		)}
	}
	if len(tail) > 0 {
		if !output.pure {
			return "", true, hcl.Diagnostics{diagnosticError(
				"Invalid module output traversal",
				fmt.Sprintf("output %q of module %q is not a pure traversal and cannot be followed by attribute access", outputName, moduleName),
				rangePtr(fullRange),
			)}
		}
		return output.expr + formatTraversalSteps(tail), true, nil
	}
	if output.pure {
		return output.expr, true, nil
	}
	return wrapParentheses(output.expr), true, nil
}

func substituteKnownValue(val cty.Value, tail hcl.Traversal) string {
	if len(tail) == 0 {
		return formatCtyValue(val)
	}
	if remaining, ok := indexKnownValue(val, tail); ok {
		return formatCtyValue(remaining)
	}
	base := formatCtyValue(val)
	if isSimpleValue(val) {
		return base + formatTraversalSteps(tail)
	}
	return wrapParentheses(base) + formatTraversalSteps(tail)
}

func indexKnownValue(val cty.Value, tail hcl.Traversal) (cty.Value, bool) {
	current := val
	for _, step := range tail {
		if !current.IsKnown() || current.IsNull() {
			return cty.NilVal, false
		}
		next, ok := indexKnownStep(current, step)
		if !ok {
			return cty.NilVal, false
		}
		current = next
	}
	if !current.IsKnown() || current.IsNull() {
		return cty.NilVal, false
	}
	return current, true
}

func indexKnownStep(current cty.Value, step hcl.Traverser) (cty.Value, bool) {
	switch s := step.(type) {
	case hcl.TraverseAttr:
		if !current.Type().IsObjectType() || !current.Type().HasAttribute(s.Name) {
			return cty.NilVal, false
		}
		return current.GetAttr(s.Name), true
	case hcl.TraverseIndex:
		return indexKnownCollection(current, s.Key)
	default:
		return cty.NilVal, false
	}
}

func indexKnownCollection(current, key cty.Value) (cty.Value, bool) {
	if !key.IsKnown() || key.IsNull() {
		return cty.NilVal, false
	}
	ty := current.Type()
	switch {
	case ty.IsMapType():
		if !key.Type().Equals(cty.String) {
			return cty.NilVal, false
		}
		if _, ok := current.AsValueMap()[key.AsString()]; !ok {
			return cty.NilVal, false
		}
	case ty.IsListType(), ty.IsTupleType():
		if !key.Type().Equals(cty.Number) {
			return cty.NilVal, false
		}
		idx, _ := key.AsBigFloat().Int64()
		if idx < 0 || idx >= int64(current.LengthInt()) {
			return cty.NilVal, false
		}
	default:
		return cty.NilVal, false
	}
	return current.Index(key), true
}

func substituteResolvedExpr(expr string, tail hcl.Traversal) string {
	base := strings.TrimSpace(expr)
	if !isAtomicExpressionText(base) {
		base = wrapParentheses(base)
	}
	if len(tail) > 0 {
		return base + formatTraversalSteps(tail)
	}
	return base
}

func isSimpleValue(val cty.Value) bool {
	if !val.IsKnown() || val.IsNull() {
		return true
	}
	t := val.Type()
	return t.Equals(cty.String) || t.Equals(cty.Number) || t.Equals(cty.Bool)
}

func formatCtyValue(val cty.Value) string {
	return strings.TrimSpace(string(hclwrite.TokensForValue(val).Bytes()))
}

func formatTraversal(traversal hcl.Traversal) string {
	var b strings.Builder
	for _, step := range traversal {
		switch s := step.(type) {
		case hcl.TraverseRoot:
			b.WriteString(s.Name)
		case hcl.TraverseAttr:
			b.WriteString(".")
			b.WriteString(s.Name)
		case hcl.TraverseIndex:
			b.WriteByte('[')
			b.WriteString(formatCtyValue(s.Key))
			b.WriteByte(']')
		case hcl.TraverseSplat:
			b.WriteString("[*]")
		}
	}
	return b.String()
}

func formatTraversalSteps(steps hcl.Traversal) string {
	var b strings.Builder
	for _, step := range steps {
		switch s := step.(type) {
		case hcl.TraverseRoot:
			b.WriteString(s.Name)
		case hcl.TraverseAttr:
			b.WriteString(".")
			b.WriteString(s.Name)
		case hcl.TraverseIndex:
			b.WriteByte('[')
			b.WriteString(formatCtyValue(s.Key))
			b.WriteByte(']')
		case hcl.TraverseSplat:
			b.WriteString("[*]")
		}
	}
	return b.String()
}

func parsePureTraversalText(expr string) (hcl.Traversal, bool) {
	parsed, diags := hclsyntax.ParseExpression([]byte(strings.TrimSpace(expr)), "<module-output>", hcl.InitialPos)
	if diags.HasErrors() {
		return nil, false
	}
	var unwrapped hcl.Expression = parsed
	unwrapped = unwrapParenthesesExpr(unwrapped)
	traversalExpr, ok := unwrapped.(*hclsyntax.ScopeTraversalExpr)
	if !ok {
		return nil, false
	}
	return traversalExpr.Traversal, true
}

func isAtomicExpressionText(expr string) bool {
	parsed, diags := hclsyntax.ParseExpression([]byte(strings.TrimSpace(expr)), "<module-expression>", hcl.InitialPos)
	if diags.HasErrors() {
		return false
	}
	switch node := parsed.(type) {
	case *hclsyntax.LiteralValueExpr, *hclsyntax.ScopeTraversalExpr:
		return true
	case *hclsyntax.ParenthesesExpr:
		return true
	case *hclsyntax.TemplateExpr:
		if node == nil || len(node.Parts) != 1 {
			return false
		}
		_, ok := node.Parts[0].(*hclsyntax.LiteralValueExpr)
		return ok
	case *hclsyntax.TemplateWrapExpr:
		_, ok := node.Wrapped.(*hclsyntax.ScopeTraversalExpr)
		return ok
	default:
		return false
	}
}

func wrapParentheses(expr string) string {
	trimmed := strings.TrimSpace(expr)
	if hasOuterParentheses(trimmed) {
		return trimmed
	}
	return "(" + trimmed + ")"
}

func hasOuterParentheses(expr string) bool {
	if len(expr) < 2 || expr[0] != '(' || expr[len(expr)-1] != ')' {
		return false
	}
	depth := 0
	inString := false
	escaped := false
	for i := 0; i < len(expr); i++ {
		c := expr[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' {
				escaped = true
				continue
			}
			if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			continue
		}
		switch c {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i < len(expr)-1 {
				return false
			}
		}
	}
	return depth == 0
}

func tokensForExpression(expr string) (hclwrite.Tokens, hcl.Diagnostics) {
	source := []byte("x = " + strings.TrimSpace(expr) + "\n")
	file, diags := hclwrite.ParseConfig(source, "<module-expanded>", hcl.InitialPos)
	if diags.HasErrors() {
		return nil, diags
	}
	attr, ok := file.Body().Attributes()["x"]
	if !ok {
		return nil, hcl.Diagnostics{diagnosticError(
			"Invalid rewritten expression",
			fmt.Sprintf("rewritten expression %q could not be encoded as HCL", expr),
			nil,
		)}
	}
	return attr.Expr().BuildTokens(nil), nil
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return make(map[string]string)
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
