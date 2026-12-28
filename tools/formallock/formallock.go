// Package formallock defines the static check for formal test proof caching.
package formallock

import (
	"cmp"
	"fmt"
	"go/ast"
	"go/build"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	tlcFunctions = map[string]bool{"RunTLC": true, "VerifyModel": true, "ExecuteTLC": true}
	lockChecks   = map[string]bool{"VerifyCached": true, "CheckLock": true, "CheckProofLock": true, "LoadProofLock": true, "ShouldSkipTLC": true}
)

type Violation struct {
	File   string
	Line   int
	Func   string
	Reason string
}

type funcNode struct {
	name  string
	file  string
	line  int
	calls map[string]bool
	tlc   bool
	lock  bool
}

type parsedFile struct {
	path      string
	functions map[string]*funcNode
	tests     []*funcNode
}

type packageKey struct {
	dir  string
	name string
}

type packageGroup struct {
	files []parsedFile
}

func CheckRepo(root string) ([]Violation, error) {
	rootFS := os.DirFS(root)
	fset := token.NewFileSet()
	groups := make(map[packageKey]*packageGroup)
	err := fs.WalkDir(rootFS, ".", func(relPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if relPath != "." && shouldSkipDir(entry.Name()) {
				return fs.SkipDir
			}
			return nil
		}
		name := entry.Name()
		if !strings.HasSuffix(name, "_test.go") || isIgnoredGoFile(name) {
			return nil
		}
		return collectTestFile(rootFS, relPath, fset, groups)
	})
	if err != nil {
		return nil, fmt.Errorf("scan formal tests under %s: %w", root, err)
	}
	violations, err := analyzeGroups(root, groups)
	if err != nil {
		return nil, err
	}
	sortViolations(violations)
	return violations, nil
}

func FormatViolations(violations []Violation) string {
	if len(violations) == 0 {
		return ""
	}
	lines := make([]string, 0, len(violations))
	for _, violation := range violations {
		lines = append(lines, fmt.Sprintf("%s:%d: %s: %s", violation.File, violation.Line, violation.Func, violation.Reason))
	}
	return strings.Join(lines, "\n")
}

func shouldSkipDir(name string) bool {
	switch name {
	case ".git", ".agents", ".specify", "testdata", "vendor", "node_modules", ".cache":
		return true
	default:
		return strings.HasPrefix(name, ".nerv")
	}
}

func isIgnoredGoFile(name string) bool {
	return strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".")
}

func collectTestFile(rootFS fs.FS, relPath string, fset *token.FileSet, groups map[packageKey]*packageGroup) error {
	src, err := fs.ReadFile(rootFS, relPath)
	if err != nil {
		return fmt.Errorf("read %s: %w", relPath, err)
	}
	file, err := parser.ParseFile(fset, relPath, src, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("parse %s: %w", relPath, err)
	}
	formal, err := classifyTestFile(file)
	if err != nil {
		return fmt.Errorf("parse build constraint in %s: %w", relPath, err)
	}
	parsed := parsedFile{path: relPath, functions: make(map[string]*funcNode)}
	tlcAliases := tlcImportAliases(file)
	testingAliases := testingImportAliases(file)
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil || fn.Recv != nil {
			continue
		}
		node := buildFuncNode(relPath, fn, tlcAliases, fset)
		parsed.functions[fn.Name.Name] = node
		if formal && isTestFunction(fn, testingAliases) && !isNegativeControl(fn.Name.Name) {
			parsed.tests = append(parsed.tests, node)
		}
	}
	key := packageKey{dir: path.Dir(relPath), name: file.Name.Name}
	group := groups[key]
	if group == nil {
		group = &packageGroup{}
		groups[key] = group
	}
	group.files = append(group.files, parsed)
	return nil
}

func classifyTestFile(file *ast.File) (bool, error) {
	for _, group := range file.Comments {
		if group.Pos() > file.Package {
			break
		}
		for _, comment := range group.List {
			if !constraint.IsGoBuild(comment.Text) {
				continue
			}
			expr, err := constraint.Parse(comment.Text)
			if err != nil {
				return false, err
			}
			active := expr.Eval(isFormalTag)
			return active && !expr.Eval(isNeverTag), nil
		}
	}
	return false, nil
}

func isFormalTag(tag string) bool { return tag == "formal" }

func isNeverTag(string) bool { return false }

func analyzeGroups(root string, groups map[packageKey]*packageGroup) ([]Violation, error) {
	keys := make([]packageKey, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(left, right packageKey) int {
		if order := cmp.Compare(left.dir, right.dir); order != 0 {
			return order
		}
		return cmp.Compare(left.name, right.name)
	})
	var violations []Violation
	for _, key := range keys {
		groupViolations, err := analyzeGroup(root, groups[key])
		if err != nil {
			return nil, err
		}
		violations = append(violations, groupViolations...)
	}
	return violations, nil
}

func analyzeGroup(root string, group *packageGroup) ([]Violation, error) {
	var violations []Violation
	for _, rootFile := range group.files {
		if len(rootFile.tests) == 0 {
			continue
		}
		ctx, err := rootBuildContext(root, rootFile.path)
		if err != nil {
			return nil, err
		}
		functions, err := compatibleFunctions(root, rootFile.path, group, &ctx)
		if err != nil {
			return nil, err
		}
		for _, test := range rootFile.tests {
			tlc, lock := reachableFlags(test, functions)
			if tlc && !lock {
				violations = append(violations, Violation{
					File:   test.file,
					Line:   test.line,
					Func:   test.name,
					Reason: "formal TLC test does not verify proofs.lock.json before running TLC",
				})
			}
		}
	}
	return violations, nil
}

func compatibleFunctions(root, rootPath string, group *packageGroup, ctx *build.Context) (map[string]*funcNode, error) {
	functions := make(map[string]*funcNode)
	for _, file := range group.files {
		if file.path != rootPath {
			match, err := contextMatchesFile(ctx, root, file.path)
			if err != nil {
				return nil, err
			}
			if !match {
				continue
			}
		}
		for name, node := range file.functions {
			functions[name] = node
		}
	}
	return functions, nil
}

func rootBuildContext(root, relPath string) (build.Context, error) {
	ctx := formalBuildContext()
	if ok, err := contextMatchesFile(&ctx, root, relPath); err != nil || ok {
		return ctx, err
	}
	_, name := fileLocation(root, relPath)
	candidate, ok := targetBuildContext(ctx, filenameBuildTokens(name))
	if !ok {
		return ctx, nil
	}
	matches, err := contextMatchesFile(&candidate, root, relPath)
	if err != nil {
		return ctx, err
	}
	if matches {
		return candidate, nil
	}
	return ctx, nil
}

func targetBuildContext(ctx build.Context, tokens []string) (build.Context, bool) {
	if len(tokens) == 0 {
		return ctx, false
	}
	last := tokens[len(tokens)-1]
	if len(tokens) >= 2 {
		goos := tokens[len(tokens)-2]
		if knownGOOS[goos] && knownGOARCH[last] {
			return withBuildTarget(ctx, goos, last), true
		}
	}
	if knownGOOS[last] {
		return withBuildTarget(ctx, last, ctx.GOARCH), true
	}
	if knownGOARCH[last] {
		return withBuildTarget(ctx, ctx.GOOS, last), true
	}
	return ctx, false
}

var (
	knownGOOS = map[string]bool{
		"aix": true, "android": true, "darwin": true, "dragonfly": true,
		"freebsd": true, "hurd": true, "illumos": true, "ios": true,
		"js": true, "linux": true, "nacl": true, "netbsd": true,
		"openbsd": true, "plan9": true, "solaris": true, "wasip1": true,
		"windows": true, "zos": true,
	}
	knownGOARCH = map[string]bool{
		"386": true, "amd64": true, "amd64p32": true, "arm": true,
		"armbe": true, "arm64": true, "arm64be": true, "loong64": true,
		"mips": true, "mipsle": true, "mips64": true, "mips64le": true,
		"mips64p32": true, "mips64p32le": true, "ppc": true, "ppc64": true,
		"ppc64le": true, "riscv": true, "riscv64": true, "s390": true,
		"s390x": true, "sparc": true, "sparc64": true, "wasm": true,
	}
)

func formalBuildContext() build.Context {
	ctx := build.Default
	ctx.BuildTags = []string{"formal"}
	return ctx
}

func withBuildTarget(ctx build.Context, goos, goarch string) build.Context {
	ctx.GOOS = goos
	ctx.GOARCH = goarch
	return ctx
}

func contextMatchesFile(ctx *build.Context, root, relPath string) (bool, error) {
	dir, name := fileLocation(root, relPath)
	match, err := ctx.MatchFile(dir, name)
	if err != nil {
		return false, fmt.Errorf("evaluate build target for %s: %w", relPath, err)
	}
	return match, nil
}

func fileLocation(root, relPath string) (string, string) {
	fullPath := filepath.Join(root, filepath.FromSlash(relPath))
	return filepath.Dir(fullPath), filepath.Base(fullPath)
}

func filenameBuildTokens(name string) []string {
	base, _, _ := strings.Cut(name, ".")
	underscore := strings.IndexByte(base, '_')
	if underscore < 0 {
		return nil
	}
	tokens := strings.Split(base[underscore+1:], "_")
	if len(tokens) > 0 && tokens[len(tokens)-1] == "test" {
		tokens = tokens[:len(tokens)-1]
	}
	return tokens
}

func buildFuncNode(filePath string, fn *ast.FuncDecl, tlcAliases map[string]bool, fset *token.FileSet) *funcNode {
	node := &funcNode{
		name:  fn.Name.Name,
		file:  filePath,
		line:  fset.Position(fn.Pos()).Line,
		calls: make(map[string]bool),
	}
	ast.Inspect(fn.Body, func(current ast.Node) bool {
		call, ok := current.(*ast.CallExpr)
		if !ok {
			return true
		}
		callee := unwrapCallFun(call.Fun)
		if isTLCCall(callee, tlcAliases) {
			node.tlc = true
		}
		if isLockCheckCall(callee) {
			node.lock = true
		}
		if ident, ok := callee.(*ast.Ident); ok {
			node.calls[ident.Name] = true
		}
		return true
	})
	return node
}

func unwrapCallFun(expr ast.Expr) ast.Expr {
	for {
		switch typed := expr.(type) {
		case *ast.ParenExpr:
			expr = typed.X
		case *ast.IndexExpr:
			expr = typed.X
		case *ast.IndexListExpr:
			expr = typed.X
		default:
			return expr
		}
	}
}

func tlcImportAliases(file *ast.File) map[string]bool {
	aliases := make(map[string]bool)
	for _, imported := range file.Imports {
		importPath, err := strconv.Unquote(imported.Path.Value)
		if err != nil || path.Base(importPath) != "tlcrunner" {
			continue
		}
		if imported.Name == nil {
			aliases["tlcrunner"] = true
			continue
		}
		if imported.Name.Name != "_" && imported.Name.Name != "." {
			aliases[imported.Name.Name] = true
		}
	}
	return aliases
}

func testingImportAliases(file *ast.File) map[string]bool {
	aliases := make(map[string]bool)
	for _, imported := range file.Imports {
		importPath, err := strconv.Unquote(imported.Path.Value)
		if err != nil || importPath != "testing" {
			continue
		}
		if imported.Name == nil {
			aliases["testing"] = true
			continue
		}
		if imported.Name.Name != "_" {
			aliases[imported.Name.Name] = true
		}
	}
	return aliases
}

func isTLCCall(fun ast.Expr, aliases map[string]bool) bool {
	switch callee := fun.(type) {
	case *ast.Ident:
		return tlcFunctions[callee.Name]
	case *ast.SelectorExpr:
		if tlcFunctions[callee.Sel.Name] {
			return true
		}
		if callee.Sel.Name != "Run" {
			return false
		}
		identifier, ok := callee.X.(*ast.Ident)
		return ok && (identifier.Name == "tlcrunner" || aliases[identifier.Name])
	default:
		return false
	}
}

func isLockCheckCall(fun ast.Expr) bool {
	switch callee := fun.(type) {
	case *ast.Ident:
		return lockChecks[callee.Name]
	case *ast.SelectorExpr:
		return lockChecks[callee.Sel.Name]
	default:
		return false
	}
}

func isTestFunction(fn *ast.FuncDecl, testingAliases map[string]bool) bool {
	if fn.Recv != nil || !isTestName(fn.Name.Name) {
		return false
	}
	if fn.Type.Results != nil && len(fn.Type.Results.List) > 0 {
		return false
	}
	params := fn.Type.Params
	if params == nil || len(params.List) != 1 || len(params.List[0].Names) > 1 {
		return false
	}
	return isTestingTPointer(params.List[0].Type, testingAliases)
}

func isTestName(name string) bool {
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	if len(name) == len("Test") {
		return true
	}
	first, _ := utf8.DecodeRuneInString(name[len("Test"):])
	return !unicode.IsLower(first)
}

func isTestingTPointer(expr ast.Expr, aliases map[string]bool) bool {
	star, ok := expr.(*ast.StarExpr)
	if !ok {
		return false
	}
	switch typed := star.X.(type) {
	case *ast.SelectorExpr:
		pkg, ok := typed.X.(*ast.Ident)
		return ok && aliases[pkg.Name] && typed.Sel.Name == "T"
	case *ast.Ident:
		return aliases["."] && typed.Name == "T"
	default:
		return false
	}
}

func isNegativeControl(name string) bool {
	return strings.Contains(name, "NegativeControl") || strings.Contains(name, "Mutation") || strings.Contains(name, "FailsOn")
}

func reachableFlags(start *funcNode, functions map[string]*funcNode) (bool, bool) {
	visited := make(map[*funcNode]bool, len(functions))
	tlc, lock := false, false
	var walk func(*funcNode)
	walk = func(node *funcNode) {
		if node == nil || visited[node] {
			return
		}
		visited[node] = true
		tlc = tlc || node.tlc
		lock = lock || node.lock
		for callee := range node.calls {
			walk(functions[callee])
		}
	}
	walk(start)
	return tlc, lock
}

func sortViolations(violations []Violation) {
	slices.SortFunc(violations, func(left, right Violation) int {
		if order := cmp.Compare(left.File, right.File); order != 0 {
			return order
		}
		if order := cmp.Compare(left.Line, right.Line); order != 0 {
			return order
		}
		return cmp.Compare(left.Func, right.Func)
	})
}
