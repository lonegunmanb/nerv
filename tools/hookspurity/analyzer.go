// Package hookspurity defines the Speed 0 domain purity analyzer.
package hookspurity

import (
	"go/ast"
	"go/token"
	"go/types"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
)

const (
	codeConcurrency = "HP001"
	codeExternalIO  = "HP002"
	codeMutableVar  = "HP003"
	codeClockRandom = "HP004"
	codeMutableSvc  = "HP005"
)

var forbiddenTimeFuncs = map[string]bool{
	"Now": true, "Since": true, "Until": true, "Sleep": true, "After": true,
	"Tick": true, "NewTimer": true, "NewTicker": true, "AfterFunc": true,
}

var randomPkgPaths = map[string]bool{
	"math/rand": true, "math/rand/v2": true, "crypto/rand": true,
}

var forbiddenExactImports = map[string]bool{
	"context": true, "os": true, "syscall": true, "unsafe": true,
	"reflect": true, "net": true, "io/ioutil": true, "database/sql": true,
	"plugin": true, "runtime": true, "hash/maphash": true, "log": true,
	"math/rand": true, "math/rand/v2": true, "crypto/rand": true,
}

var forbiddenImportPrefixes = []string{
	"github.com/dapr/", "os/", "runtime/", "database/",
}

var forbiddenRepoComponents = []string{
	"internal/actorrt", "internal/relay", "internal/runtime",
	"internal/spi", "internal/tlcrunner", "adapters",
}

// Analyzer is the entry point for the domain purity gate.
var Analyzer = &analysis.Analyzer{
	Name: "hookspurity",
	Doc:  "check Speed 0 domain packages for impurity",
	Run:  run,
}

func run(pass *analysis.Pass) (any, error) {
	if !isTargetDomainPkg(pass.Pkg) {
		return nil, nil
	}
	for _, file := range pass.Files {
		if isTestFile(pass, file) {
			continue
		}
		checkImports(pass, file)
		checkConcurrencyAST(pass, file)
		checkPkgVars(pass, file)
		checkNondeterminism(pass, file)
		checkAuditTimestamp(pass, file)
	}
	checkServiceStructs(pass)
	return nil, nil
}

func isTargetDomainPkg(pkg *types.Package) bool {
	if pkg == nil || strings.HasSuffix(pkg.Name(), "_test") {
		return false
	}
	p := filepath.ToSlash(pkg.Path())
	if p == "internal/domain" || strings.HasSuffix(p, "/internal/domain") || strings.Contains(p, "/internal/domain/") {
		return true
	}
	return strings.Contains(p, "/internal/actor/") && strings.HasSuffix(p, "/domain")
}

func isTestFile(pass *analysis.Pass, file *ast.File) bool {
	return strings.HasSuffix(pass.Fset.Position(file.Pos()).Filename, "_test.go")
}

func checkImports(pass *analysis.Pass, file *ast.File) {
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			continue
		}
		if code := isForbiddenImport(path); code != "" {
			pass.Reportf(spec.Pos(), "[%s] forbidden import %q", code, path)
		}
	}
}

func isForbiddenImport(path string) string {
	if path == "sync" || path == "sync/atomic" ||
		path == "golang.org/x/sync" || strings.HasPrefix(path, "golang.org/x/sync/") {
		return codeConcurrency
	}
	if isForbiddenExternalImport(path) {
		return codeExternalIO
	}
	return ""
}

func isForbiddenExternalImport(path string) bool {
	if forbiddenExactImports[path] {
		return true
	}
	if path == "net/url" || path == "net/netip" {
		return false
	}
	if strings.HasPrefix(path, "net/") || matchesPathOrSubpath(path, "io/fs") ||
		matchesPathOrSubpath(path, "path/filepath") {
		return true
	}
	for _, prefix := range forbiddenImportPrefixes {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return isForbiddenRepoPath(path)
}

func isForbiddenRepoPath(path string) bool {
	for _, component := range forbiddenRepoComponents {
		if matchesComponent(path, component) {
			return true
		}
	}
	return false
}

func matchesComponent(path, component string) bool {
	return path == component || strings.HasPrefix(path, component+"/") ||
		strings.HasSuffix(path, "/"+component) || strings.Contains(path, "/"+component+"/")
}

func matchesPathOrSubpath(path, root string) bool {
	return path == root || strings.HasPrefix(path, root+"/")
}

func checkConcurrencyAST(pass *analysis.Pass, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.GoStmt:
			pass.Reportf(node.Pos(), "[%s] goroutines are forbidden in domain packages", codeConcurrency)
		case *ast.ChanType:
			pass.Reportf(node.Pos(), "[%s] channel types are forbidden in domain packages", codeConcurrency)
		case *ast.SendStmt:
			pass.Reportf(node.Pos(), "[%s] channel sends are forbidden in domain packages", codeConcurrency)
		case *ast.UnaryExpr:
			if node.Op == token.ARROW {
				pass.Reportf(node.Pos(), "[%s] channel receives are forbidden in domain packages", codeConcurrency)
			}
		}
		return true
	})
}

func checkPkgVars(pass *analysis.Pass, file *ast.File) {
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			valueSpec, ok := spec.(*ast.ValueSpec)
			if !ok || isExemptVarSpec(pass, valueSpec) {
				continue
			}
			pass.Reportf(valueSpec.Pos(), "[%s] package-level mutable var is forbidden", codeMutableVar)
		}
	}
}

func isExemptVarSpec(pass *analysis.Pass, spec *ast.ValueSpec) bool {
	if len(spec.Names) == 0 {
		return false
	}
	if allBlankNames(spec.Names) {
		return true
	}
	if len(spec.Names) != 1 {
		return false
	}
	name := spec.Names[0]
	return strings.HasPrefix(name.Name, "Err") && isErrorsNewLiteral(pass, spec)
}

func allBlankNames(names []*ast.Ident) bool {
	for _, name := range names {
		if name.Name != "_" {
			return false
		}
	}
	return true
}

func isErrorsNewLiteral(pass *analysis.Pass, spec *ast.ValueSpec) bool {
	if len(spec.Values) != 1 {
		return false
	}
	call, ok := spec.Values[0].(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return false
	}
	if _, ok := ast.Unparen(call.Args[0]).(*ast.BasicLit); !ok {
		return false
	}
	ident := calleeIdent(call.Fun)
	if ident == nil {
		return false
	}
	fn, ok := pass.TypesInfo.ObjectOf(ident).(*types.Func)
	return ok && fn.Pkg() != nil && fn.Pkg().Path() == "errors" && fn.Name() == "New"
}

func calleeIdent(expr ast.Expr) *ast.Ident {
	switch fun := ast.Unparen(expr).(type) {
	case *ast.Ident:
		return fun
	case *ast.SelectorExpr:
		return fun.Sel
	default:
		return nil
	}
}

func checkNondeterminism(pass *analysis.Pass, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		if pkgPath, name, ok := calledFunc(pass, call); ok && isForbiddenCall(pkgPath, name) {
			pass.Reportf(call.Pos(), "[%s] nondeterministic call %s.%s is forbidden", codeClockRandom, pkgPath, name)
		}
		return true
	})
}

func calledFunc(pass *analysis.Pass, call *ast.CallExpr) (string, string, bool) {
	ident := calleeIdent(call.Fun)
	if ident == nil {
		return "", "", false
	}
	fn, ok := pass.TypesInfo.ObjectOf(ident).(*types.Func)
	if !ok || fn.Pkg() == nil {
		return "", "", false
	}
	return fn.Pkg().Path(), fn.Name(), true
}

func isForbiddenCall(pkgPath, name string) bool {
	if pkgPath == "time" {
		return forbiddenTimeFuncs[name]
	}
	return randomPkgPaths[pkgPath]
}

func checkAuditTimestamp(pass *analysis.Pass, file *ast.File) {
	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		field, ok := pass.TypesInfo.ObjectOf(sel.Sel).(*types.Var)
		if !ok || !isProtocolIngestedAtField(field) {
			return true
		}
		pass.Reportf(sel.Pos(), "[%s] audit-only field protocol.EventEnvelope.IngestedAt must not be used in Speed 0 logic", codeClockRandom)
		return true
	})
}

func isProtocolIngestedAtField(field *types.Var) bool {
	if field == nil || !field.IsField() || field.Name() != "IngestedAt" || field.Pkg() == nil {
		return false
	}
	if !isProtocolPkgPath(field.Pkg().Path()) {
		return false
	}
	typeName, ok := field.Pkg().Scope().Lookup("EventEnvelope").(*types.TypeName)
	if !ok {
		return false
	}
	named, ok := types.Unalias(typeName.Type()).(*types.Named)
	if !ok {
		return false
	}
	strct, ok := named.Underlying().(*types.Struct)
	if !ok {
		return false
	}
	for i := 0; i < strct.NumFields(); i++ {
		if strct.Field(i) == field {
			return true
		}
	}
	return false
}

func isProtocolPkgPath(path string) bool {
	return path == "internal/protocol" || strings.HasSuffix(path, "/internal/protocol")
}

type pointerMethod struct {
	decl *ast.FuncDecl
	recv types.Object
}

func checkServiceStructs(pass *analysis.Pass) {
	services := make(map[*types.TypeName]bool)
	var methods []pointerMethod
	for _, file := range pass.Files {
		if isTestFile(pass, file) {
			continue
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok {
				continue
			}
			named := receiverNamed(pass, fn)
			if named == nil {
				continue
			}
			services[named.Obj()] = true
			if recv := receiverObject(pass, fn); recv != nil {
				methods = append(methods, pointerMethod{decl: fn, recv: recv})
			}
		}
	}
	for obj := range services {
		named, ok := obj.Type().(*types.Named)
		if !ok {
			continue
		}
		if strct, ok := named.Underlying().(*types.Struct); ok {
			checkServiceFields(pass, strct)
		}
	}
	for _, method := range methods {
		if method.decl.Body == nil {
			continue
		}
		checkReceiverMutations(pass, method.decl.Body, method.recv)
	}
}

func receiverNamed(pass *analysis.Pass, fn *ast.FuncDecl) *types.Named {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return nil
	}
	recvType := types.Unalias(pass.TypesInfo.TypeOf(fn.Recv.List[0].Type))
	ptr, ok := recvType.(*types.Pointer)
	if !ok {
		return nil
	}
	named, _ := types.Unalias(ptr.Elem()).(*types.Named)
	return named
}

func receiverObject(pass *analysis.Pass, fn *ast.FuncDecl) types.Object {
	if fn.Recv == nil || len(fn.Recv.List) == 0 || len(fn.Recv.List[0].Names) == 0 {
		return nil
	}
	return pass.TypesInfo.ObjectOf(fn.Recv.List[0].Names[0])
}

func checkServiceFields(pass *analysis.Pass, strct *types.Struct) {
	for i := 0; i < strct.NumFields(); i++ {
		field := strct.Field(i)
		if isMutableField(field.Type(), make(map[types.Type]bool)) {
			pass.Reportf(field.Pos(), "[%s] mutable service field %s is forbidden", codeMutableSvc, field.Name())
		}
	}
}

func isMutableField(t types.Type, seen map[types.Type]bool) bool {
	if isSlogLoggerPointer(t) {
		return false
	}
	if seen[t] {
		return false
	}
	seen[t] = true
	switch underlying := t.Underlying().(type) {
	case *types.Map, *types.Slice, *types.Chan, *types.Signature, *types.Pointer, *types.Interface:
		return true
	case *types.Struct:
		for i := 0; i < underlying.NumFields(); i++ {
			if isMutableField(underlying.Field(i).Type(), seen) {
				return true
			}
		}
	}
	return false
}

func isSlogLoggerPointer(t types.Type) bool {
	ptr, ok := types.Unalias(t).(*types.Pointer)
	if !ok {
		return false
	}
	named, ok := types.Unalias(ptr.Elem()).(*types.Named)
	if !ok || named.Obj().Pkg() == nil {
		return false
	}
	return named.Obj().Pkg().Path() == "log/slog" && named.Obj().Name() == "Logger"
}

func checkReceiverMutations(pass *analysis.Pass, body *ast.BlockStmt, recv types.Object) {
	ast.Inspect(body, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.AssignStmt:
			for _, lhs := range node.Lhs {
				reportReceiverMutation(pass, lhs, recv)
			}
		case *ast.IncDecStmt:
			reportReceiverMutation(pass, node.X, recv)
		case *ast.UnaryExpr:
			if node.Op == token.AND {
				reportReceiverMutation(pass, node.X, recv)
			}
		case *ast.RangeStmt:
			if node.Tok == token.ASSIGN {
				reportReceiverMutation(pass, node.Key, recv)
				reportReceiverMutation(pass, node.Value, recv)
			}
		}
		return true
	})
}

func reportReceiverMutation(pass *analysis.Pass, expr ast.Expr, recv types.Object) {
	if expr == nil {
		return
	}
	root := rootIdent(expr)
	if root == nil || pass.TypesInfo.ObjectOf(root) != recv {
		return
	}
	pass.Reportf(expr.Pos(), "[%s] in-place mutation of receiver %s is forbidden", codeMutableSvc, recv.Name())
}

func rootIdent(expr ast.Expr) *ast.Ident {
	for {
		switch e := expr.(type) {
		case *ast.Ident:
			return e
		case *ast.SelectorExpr:
			expr = e.X
		case *ast.ParenExpr:
			expr = e.X
		case *ast.StarExpr:
			expr = e.X
		case *ast.IndexExpr:
			expr = e.X
		case *ast.IndexListExpr:
			expr = e.X
		case *ast.SliceExpr:
			expr = e.X
		default:
			return nil
		}
	}
}
