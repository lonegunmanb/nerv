package specgen

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/token"
	"go/types"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/tools/go/packages"
)

const actorspecImportPath = "github.com/lonegunmanb/nerv/internal/actorspec"

type specParser struct {
	pkg           *packages.Package
	file          *ast.File
	absPath       string
	ir            *ActorSpecIR
	diags         []Diagnostic
	actorTypeName string
	recvName      string
	recvObj       *types.Var
	reqParamName  string
	reqObj        *types.Var
	domainHandle  string
	domainObj     *types.Var
	effectsHandle string
	effectsObj    *types.Var
	ctrlFieldName string
	ctrlObj       *types.Var
	ctrlFields    map[string]*types.Var
	evalRespStack []types.Type
	actionDomResp types.Type

	actionResultCount  int
	actionHasResp      bool
	actionHasError     bool
	actionNamedResults bool
}

type actorField struct {
	name  string
	typ   TypeRef
	field *ast.Field
	obj   *types.Var
}

type actorLayout struct {
	pos     SourcePos
	hasCtx  bool
	domains []actorField
	effects []actorField
	ctrls   []actorField
	badCtrl *ast.Field
}

type directives struct {
	actor         string
	actorSet      bool
	actorPos      token.Pos
	actorType     string
	ackReminder   string
	rpc           bool
	triggerWake   bool
	reminder      string
	retrySchedule bool
	invariant     bool
	liveness      bool
	set           bool
	seq           bool
	bound         int
	boundSet      bool
	defaultVal    string
	defaultSet    bool
}

// ParseSpecFile parses a Go actor specification into its intermediate representation.
func ParseSpecFile(path string) (*ActorSpecIR, error) {
	ir, diags, err := parseSpec(path)
	if err != nil {
		return nil, err
	}
	if len(diags) > 0 {
		return ir, &ValidationError{Diagnostics: diags}
	}
	return ir, nil
}

// LoadAndValidate parses and validates a Go actor specification.
func LoadAndValidate(path string) (*ActorSpecIR, error) {
	ir, parseErr := ParseSpecFile(path)
	var diags []Diagnostic
	if parseErr != nil {
		var validation *ValidationError
		if !errors.As(parseErr, &validation) {
			return nil, parseErr
		}
		diags = append(diags, validation.Diagnostics...)
	}
	if ir != nil {
		if validateErr := ValidateIR(ir); validateErr != nil {
			var validation *ValidationError
			if !errors.As(validateErr, &validation) {
				return nil, validateErr
			}
			diags = append(diags, validation.Diagnostics...)
		}
	}
	if len(diags) > 0 {
		return nil, &ValidationError{Diagnostics: diags}
	}
	return ir, nil
}

func parseSpec(path string) (*ActorSpecIR, []Diagnostic, error) {
	absPath, pkg, file, err := loadSpecPackage(path)
	if err != nil {
		return nil, nil, err
	}
	parser := &specParser{
		pkg:     pkg,
		file:    file,
		absPath: absPath,
		ir: &ActorSpecIR{
			PackageName: pkg.Name,
			PackagePath: pkg.PkgPath,
			SourceFile:  absPath,
		},
	}
	parser.parseFile()
	return parser.ir, parser.diags, nil
}

func loadSpecPackage(path string) (string, *packages.Package, *ast.File, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return "", nil, nil, fmt.Errorf("specgen: resolve %q: %w", path, err)
	}
	absPath = filepath.Clean(absPath)
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedSyntax |
			packages.NeedTypes | packages.NeedTypesInfo | packages.NeedImports,
		Dir: filepath.Dir(absPath),
		Env: append(os.Environ(), "GOWORK=off", "GOPACKAGESDRIVER=off"),
	}
	pkgs, err := packages.Load(cfg, ".")
	if err != nil {
		return "", nil, nil, fmt.Errorf("specgen: load package for %s: %w", absPath, err)
	}
	if len(pkgs) != 1 {
		return "", nil, nil, fmt.Errorf("specgen: load package for %s: expected 1 package, got %d", absPath, len(pkgs))
	}
	pkg := pkgs[0]
	if len(pkg.Errors) > 0 {
		return "", nil, nil, fmt.Errorf("specgen: package errors for %s: %s", absPath, formatPackageErrors(pkg.Errors))
	}
	file := findSyntaxFile(pkg, absPath)
	if file == nil {
		return "", nil, nil, fmt.Errorf("specgen: file %s not found in package %s", absPath, pkg.PkgPath)
	}
	if err := checkDependencyErrors(filepath.Dir(absPath), cfg.Env); err != nil {
		return "", nil, nil, fmt.Errorf("specgen: package errors for %s: %w", absPath, err)
	}
	return absPath, pkg, file, nil
}

func checkDependencyErrors(dir string, env []string) error {
	cmd := exec.CommandContext(context.Background(), "go", "list", "-e", "-export", "-f",
		`{{if .Error}}{{.Error.Err}}{{end}}{{range .DepsErrors}}{{.Err}}{{end}}`, ".")
	cmd.Dir = dir
	cmd.Env = env
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("check dependencies: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	if msg := strings.TrimSpace(string(out)); msg != "" {
		return errors.New(msg)
	}
	return nil
}

func formatPackageErrors(errs []packages.Error) string {
	parts := make([]string, 0, len(errs))
	for _, pkgErr := range errs {
		parts = append(parts, pkgErr.Error())
	}
	return strings.Join(parts, "; ")
}

func findSyntaxFile(pkg *packages.Package, absPath string) *ast.File {
	for _, file := range pkg.Syntax {
		filename := pkg.Fset.Position(file.Pos()).Filename
		if sameFilePath(filename, absPath) {
			return file
		}
	}
	return nil
}

func sameFilePath(a, b string) bool {
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	if errA == nil && errB == nil {
		return filepath.Clean(absA) == filepath.Clean(absB)
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

func (p *specParser) parseFile() {
	p.ctrlFields = make(map[string]*types.Var)
	p.parseEnums()
	p.parseActorDeclarations()
	p.parseMethods()
}

func (p *specParser) parseActorDeclarations() {
	actors := 0
	for _, decl := range p.file.Decls {
		genDecl, ok := decl.(*ast.GenDecl)
		if !ok || genDecl.Tok != token.TYPE {
			continue
		}
		for _, spec := range genDecl.Specs {
			typeSpec, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			doc := parseDirectives(genDecl.Doc, typeSpec.Doc)
			if !doc.actorSet {
				continue
			}
			actors++
			if actors > 1 {
				p.addDiag("SPEC007", p.pos(typeSpec), "multiple //nerv:actor declarations are not allowed")
				continue
			}
			p.setActorIdentity(typeSpec, doc)
			p.parseActorLayout(typeSpec)
		}
	}
}

func (p *specParser) setActorIdentity(typeSpec *ast.TypeSpec, doc directives) {
	p.actorTypeName = typeSpec.Name.Name
	p.ir.ActorName = strings.TrimSpace(doc.actor)
	if doc.actorSet && p.ir.ActorName == "" {
		p.addDiag("SPEC001", p.posFromToken(doc.actorPos), "//nerv:actor requires a non-empty actor name")
	}
	p.ir.ActorType = doc.actorType
	if p.ir.ActorType == "" {
		p.ir.ActorType = typeSpec.Name.Name
	}
	p.ir.AckReminderName = doc.ackReminder
}

func (p *specParser) parseActorLayout(typeSpec *ast.TypeSpec) {
	structType, ok := typeSpec.Type.(*ast.StructType)
	if !ok {
		p.addDiag("SPEC001", p.pos(typeSpec), "actor declaration must be a struct type")
		return
	}
	layout := p.scanActorFields(structType, p.actorStructType(typeSpec))
	layout.pos = p.pos(typeSpec)
	layout.reportDiagnostics(p)
	if len(layout.domains) == 1 {
		p.domainHandle = layout.domains[0].name
		p.domainObj = layout.domains[0].obj
		p.ir.DomainType = layout.domains[0].typ
	}
	if len(layout.effects) == 1 {
		p.effectsHandle = layout.effects[0].name
		p.effectsObj = layout.effects[0].obj
		p.ir.EffectsType = layout.effects[0].typ
	}
	if len(layout.ctrls) == 1 {
		p.ctrlFieldName = layout.ctrls[0].name
		p.ctrlObj = layout.ctrls[0].obj
		p.ir.ControlType = layout.ctrls[0].typ
		p.ir.ControlFields = p.parseControlFields(layout.ctrls[0].field)
	}
}

func (p *specParser) scanActorFields(structType *ast.StructType, actorStruct *types.Struct) actorLayout {
	var layout actorLayout
	for _, field := range structType.Fields.List {
		fieldType := p.typeOf(field.Type)
		if len(field.Names) == 0 {
			if isActorspecCtx(fieldType) {
				layout.hasCtx = true
				continue
			}
			name := embeddedFieldName(field.Type, fieldType)
			if name == "" {
				continue
			}
			obj := findStructFieldVar(actorStruct, name)
			p.classifyActorField(&layout, actorField{name: name, typ: p.typeRef(fieldType), field: field, obj: obj}, fieldType)
			continue
		}
		for _, name := range field.Names {
			obj := findStructFieldVar(actorStruct, name.Name)
			entry := actorField{name: name.Name, typ: p.typeRef(fieldType), field: field, obj: obj}
			p.classifyActorField(&layout, entry, fieldType)
		}
	}
	return layout
}

func (p *specParser) actorStructType(typeSpec *ast.TypeSpec) *types.Struct {
	obj, ok := p.pkg.TypesInfo.Defs[typeSpec.Name].(*types.TypeName)
	if !ok || obj == nil {
		return nil
	}
	st, _ := obj.Type().Underlying().(*types.Struct)
	return st
}

func embeddedFieldName(expr ast.Expr, typ types.Type) string {
	expr = unwrapParen(expr)
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = unwrapParen(star.X)
	}
	if ident, ok := expr.(*ast.Ident); ok {
		return ident.Name
	}
	if named, ok := types.Unalias(typ).(*types.Named); ok && named.Obj() != nil {
		return named.Obj().Name()
	}
	return ""
}

func findStructFieldVar(st *types.Struct, name string) *types.Var {
	if st == nil || name == "" {
		return nil
	}
	for i := 0; i < st.NumFields(); i++ {
		if st.Field(i).Name() == name {
			return st.Field(i)
		}
	}
	return nil
}

func (p *specParser) classifyActorField(layout *actorLayout, entry actorField, fieldType types.Type) {
	if entry.name == "ctrl" {
		if isStructType(fieldType) {
			layout.ctrls = append(layout.ctrls, entry)
		} else {
			layout.badCtrl = entry.field
		}
		return
	}
	if p.implementsActorspec(fieldType, "Domain") {
		layout.domains = append(layout.domains, entry)
		return
	}
	if p.implementsActorspec(fieldType, "Effects") {
		layout.effects = append(layout.effects, entry)
	}
}

func (p *specParser) implementsActorspec(typ types.Type, name string) bool {
	if typ == nil {
		return false
	}
	iface := p.actorspecInterface(name)
	if iface == nil {
		return false
	}
	return types.Implements(types.Unalias(typ), iface)
}

func (p *specParser) actorspecInterface(name string) *types.Interface {
	for _, imported := range p.pkg.Types.Imports() {
		if imported.Path() != actorspecImportPath {
			continue
		}
		obj, ok := imported.Scope().Lookup(name).(*types.TypeName)
		if !ok {
			return nil
		}
		iface, _ := obj.Type().Underlying().(*types.Interface)
		return iface
	}
	return nil
}

func (l actorLayout) reportDiagnostics(p *specParser) {
	if !l.hasCtx {
		p.addDiag("SPEC001", l.pos, "actor struct must anonymously embed actorspec.Ctx")
	}
	if len(l.domains) == 0 {
		p.addDiag("SPEC001", l.pos, "actor struct must declare exactly one domain handle implementing actorspec.Domain")
	} else if len(l.domains) > 1 {
		p.addDiag("SPEC001", l.pos, "actor struct declares duplicate domain handles")
	}
	if len(l.effects) > 1 {
		p.addDiag("SPEC001", l.pos, "actor struct declares duplicate effects handles")
	}
	switch {
	case len(l.ctrls) == 0 && l.badCtrl != nil:
		p.addDiag("SPEC001", p.pos(l.badCtrl), "ctrl field must be a struct type")
	case len(l.ctrls) == 0:
		p.addDiag("SPEC001", l.pos, "actor struct must declare exactly one ctrl struct field")
	case len(l.ctrls) > 1:
		p.addDiag("SPEC001", l.pos, "actor struct must declare exactly one ctrl struct field")
	}
}

func (p *specParser) parseControlFields(ctrlField *ast.Field) []FieldIR {
	ctrlType := p.typeOf(ctrlField.Type)
	if ctrlType == nil {
		return nil
	}
	structType, ok := ctrlType.Underlying().(*types.Struct)
	if !ok {
		return nil
	}
	fieldDocs := indexFieldDocs(p.resolveStructAST(ctrlField, ctrlType))
	fields := make([]FieldIR, 0, structType.NumFields())
	for i := 0; i < structType.NumFields(); i++ {
		v := structType.Field(i)
		if !v.Exported() || v.Anonymous() {
			continue
		}
		fields = append(fields, p.buildFieldIR(v, fieldDocs[v.Name()]))
		p.ctrlFields[v.Name()] = v
	}
	return fields
}

func (p *specParser) resolveStructAST(field *ast.Field, typ types.Type) *ast.StructType {
	if field != nil {
		if st, ok := unwrapParen(field.Type).(*ast.StructType); ok {
			return st
		}
	}
	return p.structASTForType(typ, 0)
}

func (p *specParser) structASTForType(typ types.Type, depth int) *ast.StructType {
	if typ == nil || depth > 8 {
		return nil
	}
	named, ok := types.Unalias(typ).(*types.Named)
	if !ok || named.Obj() == nil {
		return nil
	}
	typeSpec := p.findTypeSpec(named.Obj())
	if typeSpec == nil {
		return nil
	}
	switch t := unwrapParen(typeSpec.Type).(type) {
	case *ast.StructType:
		return t
	case *ast.Ident, *ast.SelectorExpr:
		next := p.typeOf(typeSpec.Type)
		if next != nil && !types.Identical(next, typ) {
			return p.structASTForType(next, depth+1)
		}
	}
	return nil
}

func (p *specParser) findTypeSpec(obj types.Object) *ast.TypeSpec {
	for _, file := range p.pkg.Syntax {
		for _, decl := range file.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.TYPE {
				continue
			}
			for _, spec := range genDecl.Specs {
				typeSpec, ok := spec.(*ast.TypeSpec)
				if !ok || p.pkg.TypesInfo.Defs[typeSpec.Name] != obj {
					continue
				}
				return typeSpec
			}
		}
	}
	return nil
}

func indexFieldDocs(structType *ast.StructType) map[string]*ast.Field {
	docs := make(map[string]*ast.Field)
	if structType == nil {
		return docs
	}
	for _, field := range structType.Fields.List {
		for _, name := range field.Names {
			docs[name.Name] = field
		}
	}
	return docs
}

func (p *specParser) buildFieldIR(v *types.Var, astField *ast.Field) FieldIR {
	doc := directives{}
	if astField != nil {
		doc = parseDirectives(astField.Doc)
	}
	field := FieldIR{
		Name:   v.Name(),
		GoType: p.typeRef(v.Type()),
		Pos:    p.fieldPos(v, astField),
	}
	p.classifyFieldType(&field, v.Type(), doc)
	if doc.boundSet {
		field.Bound = doc.bound
	}
	if doc.defaultSet {
		field.DefaultVal = doc.defaultVal
	}
	return field
}

func (p *specParser) classifyFieldType(field *FieldIR, typ types.Type, doc directives) {
	switch underlying := typ.Underlying().(type) {
	case *types.Basic:
		field.Kind = FieldScalar
		field.DefaultVal = scalarZeroLiteral(underlying)
		field.underlyingBool = underlying.Info()&types.IsBoolean != 0
	case *types.Slice:
		field.Kind = FieldSeq
		if doc.set {
			field.Kind = FieldSet
		}
		field.ElemType = p.typeRef(underlying.Elem())
		field.DefaultVal = "nil"
	case *types.Array:
		field.Kind = FieldSeq
		field.ElemType = p.typeRef(underlying.Elem())
	case *types.Map:
		field.Kind = FieldMap
		field.KeyType = p.typeRef(underlying.Key())
		field.ElemType = p.typeRef(underlying.Elem())
		field.DefaultVal = "nil"
	default:
		field.Kind = FieldScalar
		field.DefaultVal = scalarZeroLiteral(typ.Underlying())
	}
}

func scalarZeroLiteral(typ types.Type) string {
	basic, ok := typ.(*types.Basic)
	if !ok {
		return ""
	}
	switch {
	case basic.Info()&types.IsBoolean != 0:
		return "false"
	case basic.Info()&types.IsInteger != 0:
		return "0"
	case basic.Info()&types.IsString != 0:
		return `""`
	default:
		return ""
	}
}

func (p *specParser) parseEnums() {
	order := make([]string, 0)
	byName := make(map[string]*EnumIR)
	for _, file := range p.pkg.Syntax {
		p.collectEnumTypes(file, &order, byName)
	}
	for _, file := range p.pkg.Syntax {
		p.collectEnumValues(file, byName)
	}
	enums := make([]EnumIR, 0, len(order))
	for _, name := range order {
		if enum := byName[name]; enum != nil && len(enum.Values) > 0 {
			enums = append(enums, *enum)
		}
	}
	p.ir.Enums = enums
}

func (p *specParser) collectEnumTypes(file *ast.File, order *[]string, byName map[string]*EnumIR) {
	for _, decl := range file.Decls {
		genDecl, ok := decl.(*ast.GenDecl)
		if !ok || genDecl.Tok != token.TYPE {
			continue
		}
		for _, spec := range genDecl.Specs {
			typeSpec, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			typeName, ok := p.pkg.TypesInfo.Defs[typeSpec.Name].(*types.TypeName)
			if !ok || typeName.IsAlias() {
				continue
			}
			basic, ok := typeName.Type().Underlying().(*types.Basic)
			if !ok || basic.Info()&(types.IsInteger|types.IsString) == 0 {
				continue
			}
			name := typeName.Name()
			if _, exists := byName[name]; exists {
				continue
			}
			*order = append(*order, name)
			byName[name] = &EnumIR{Type: p.typeRef(typeName.Type())}
		}
	}
}

func (p *specParser) collectEnumValues(file *ast.File, byName map[string]*EnumIR) {
	for _, decl := range file.Decls {
		genDecl, ok := decl.(*ast.GenDecl)
		if !ok || genDecl.Tok != token.CONST {
			continue
		}
		for _, spec := range genDecl.Specs {
			valueSpec, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, ident := range valueSpec.Names {
				p.appendEnumValue(ident, byName)
			}
		}
	}
}

func (p *specParser) appendEnumValue(ident *ast.Ident, byName map[string]*EnumIR) {
	constObj, ok := p.pkg.TypesInfo.Defs[ident].(*types.Const)
	if !ok {
		return
	}
	named, ok := types.Unalias(constObj.Type()).(*types.Named)
	if !ok || named.Obj() == nil || named.Obj().Pkg() == nil || named.Obj().Pkg().Path() != p.pkg.PkgPath {
		return
	}
	enum, ok := byName[named.Obj().Name()]
	if !ok {
		return
	}
	enum.Values = append(enum.Values, EnumValueIR{Name: ident.Name, Literal: constObj.Val().ExactString()})
}

func (p *specParser) ensureEnumType(typ types.Type) {
	if typ == nil {
		return
	}
	named, ok := types.Unalias(typ).(*types.Named)
	if !ok || named.Obj() == nil {
		return
	}
	ref := p.typeRef(typ)
	if _, exists := findEnum(p.ir.Enums, ref); exists {
		return
	}
	if named.Obj().Pkg() == nil || named.Obj().Pkg() == p.pkg.Types || named.Obj().Pkg().Path() == p.pkg.PkgPath {
		return
	}
	values := enumScopeValues(named.Obj().Pkg().Scope(), named)
	for _, local := range p.pkg.Types.Scope().Names() {
		constObj, ok := p.pkg.Types.Scope().Lookup(local).(*types.Const)
		if ok && types.Identical(types.Unalias(constObj.Type()), named) {
			values = appendEnumValueIfMissing(values, constObj)
		}
	}
	if len(values) > 0 {
		p.ir.Enums = append(p.ir.Enums, EnumIR{Type: ref, Values: values})
	}
}

func enumScopeValues(scope *types.Scope, named *types.Named) []EnumValueIR {
	var values []EnumValueIR
	for _, name := range scope.Names() {
		constObj, ok := scope.Lookup(name).(*types.Const)
		if !ok || !types.Identical(types.Unalias(constObj.Type()), named) {
			continue
		}
		values = appendEnumValueIfMissing(values, constObj)
	}
	return values
}

func appendEnumValueIfMissing(values []EnumValueIR, constObj *types.Const) []EnumValueIR {
	for _, value := range values {
		if value.Name == constObj.Name() {
			return values
		}
	}
	return append(values, EnumValueIR{Name: constObj.Name(), Literal: constObj.Val().ExactString()})
}

func (p *specParser) parseMethods() {
	for _, decl := range p.file.Decls {
		funcDecl, ok := decl.(*ast.FuncDecl)
		if !ok || funcDecl.Recv == nil || len(funcDecl.Recv.List) == 0 {
			continue
		}
		if receiverTypeName(funcDecl.Recv.List[0].Type) != p.actorTypeName {
			continue
		}
		doc := parseDirectives(funcDecl.Doc)
		p.startMethod(funcDecl)
		if doc.invariant || doc.liveness {
			p.resetActionState()
			p.parseProperty(funcDecl, doc)
		}
		if doc.rpc || doc.triggerWake {
			p.parseAction(funcDecl, doc)
		}
	}
	p.clearMethodState()
}

func (p *specParser) startMethod(funcDecl *ast.FuncDecl) {
	p.recvName = receiverName(funcDecl.Recv.List[0])
	p.recvObj = nil
	if len(funcDecl.Recv.List[0].Names) > 0 {
		p.recvObj, _ = p.pkg.TypesInfo.Defs[funcDecl.Recv.List[0].Names[0]].(*types.Var)
	}
	p.resetActionState()
}

func (p *specParser) resetActionState() {
	p.reqParamName = ""
	p.reqObj = nil
	p.evalRespStack = nil
	p.actionDomResp = nil
	p.actionResultCount = 0
	p.actionHasResp = false
	p.actionHasError = false
	p.actionNamedResults = false
}

func (p *specParser) clearMethodState() {
	p.recvName = ""
	p.recvObj = nil
	p.resetActionState()
}

func receiverTypeName(expr ast.Expr) string {
	expr = unwrapParen(expr)
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = unwrapParen(star.X)
	}
	switch typ := expr.(type) {
	case *ast.Ident:
		return typ.Name
	case *ast.IndexExpr:
		return receiverTypeName(typ.X)
	case *ast.IndexListExpr:
		return receiverTypeName(typ.X)
	default:
		return ""
	}
}

func receiverName(field *ast.Field) string {
	if len(field.Names) == 0 {
		return ""
	}
	return field.Names[0].Name
}

func (p *specParser) parseProperty(funcDecl *ast.FuncDecl, doc directives) {
	propExpr, ok := p.propertyExpr(funcDecl)
	if !ok {
		return
	}
	prop := PropertyIR{Name: funcDecl.Name.Name, Expr: propExpr, Pos: p.pos(funcDecl)}
	if doc.invariant {
		p.ir.Invariants = append(p.ir.Invariants, prop)
	}
	if doc.liveness {
		p.ir.Liveness = append(p.ir.Liveness, prop)
	}
}

func (p *specParser) propertyExpr(funcDecl *ast.FuncDecl) (ExprIR, bool) {
	if funcDecl.Body == nil {
		p.addDiag("SPEC001", p.pos(funcDecl), "property method must have a body")
		return ExprIR{}, false
	}
	if !p.returnsBool(funcDecl.Type.Results) {
		p.addDiag("SPEC001", p.pos(funcDecl), "property method must return a single bool predicate")
		return ExprIR{}, false
	}
	if len(funcDecl.Body.List) != 1 {
		p.addDiag("SPEC001", p.pos(funcDecl), "property method must contain a single return statement")
		return ExprIR{}, false
	}
	ret, ok := funcDecl.Body.List[0].(*ast.ReturnStmt)
	if !ok || len(ret.Results) != 1 {
		p.addDiag("SPEC001", p.pos(funcDecl), "property method must return a single predicate")
		return ExprIR{}, false
	}
	return p.parseExpr(ret.Results[0])
}

func (p *specParser) returnsBool(list *ast.FieldList) bool {
	if list == nil {
		return false
	}
	results := p.resultTypes(list)
	if len(results) != 1 {
		return false
	}
	basic, ok := results[0].Underlying().(*types.Basic)
	return ok && basic.Info()&types.IsBoolean != 0
}

func (p *specParser) parseAction(funcDecl *ast.FuncDecl, doc directives) {
	action := ActionIR{
		Name:          funcDecl.Name.Name,
		Trigger:       TriggerRPC,
		ReminderName:  doc.reminder,
		RetrySchedule: doc.retrySchedule,
		Pos:           p.pos(funcDecl),
	}
	if doc.triggerWake {
		action.Trigger = TriggerWake
	}
	p.resetActionState()
	p.parseActionSignature(funcDecl, &action)
	if funcDecl.Body == nil {
		p.addDiag("SPEC001", p.pos(funcDecl), "action method must have a body")
		return
	}
	p.parseActionBody(funcDecl.Body, &action)
	p.ir.Actions = append(p.ir.Actions, action)
}

func (p *specParser) parseActionSignature(funcDecl *ast.FuncDecl, action *ActionIR) {
	p.parseActionParams(funcDecl.Type.Params, action)
	p.parseActionResults(funcDecl.Type.Results, action)
}

func (p *specParser) parseActionParams(params *ast.FieldList, action *ActionIR) {
	if params == nil {
		return
	}
	count := 0
	var firstField *ast.Field
	var firstName *ast.Ident
	for _, field := range params.List {
		if len(field.Names) == 0 {
			count++
		} else {
			count += len(field.Names)
		}
		if firstField == nil {
			firstField = field
			if len(field.Names) > 0 {
				firstName = field.Names[0]
			}
		}
	}
	if count > 1 {
		p.addDiag("SPEC001", p.pos(params), "action supports at most one request parameter")
	}
	if firstField == nil {
		return
	}
	if _, variadic := firstField.Type.(*ast.Ellipsis); variadic {
		p.addDiag("SPEC001", p.pos(firstField), "variadic action parameters are unsupported")
	}
	action.ReqType = p.typeRef(p.typeOf(firstField.Type))
	if firstName != nil {
		p.reqParamName = firstName.Name
		p.reqObj, _ = p.pkg.TypesInfo.Defs[firstName].(*types.Var)
	}
}

func (p *specParser) parseActionResults(results *ast.FieldList, action *ActionIR) {
	if results == nil {
		return
	}
	list := p.resultTypes(results)
	p.actionResultCount = len(list)
	p.actionNamedResults = resultListHasNames(results)
	switch len(list) {
	case 0:
		return
	case 1:
		p.applySingleResult(action, list[0])
	case 2:
		p.applyTwoResults(results, action, list)
	default:
		p.addDiag("SPEC001", p.pos(results), "action supports at most response and error results")
	}
}

func resultListHasNames(results *ast.FieldList) bool {
	for _, field := range results.List {
		if len(field.Names) > 0 {
			return true
		}
	}
	return false
}

func (p *specParser) applySingleResult(action *ActionIR, result types.Type) {
	if isErrorType(result) {
		p.actionHasError = true
		return
	}
	action.RespType = p.typeRef(result)
	p.actionHasResp = true
}

func (p *specParser) applyTwoResults(results *ast.FieldList, action *ActionIR, list []types.Type) {
	action.RespType = p.typeRef(list[0])
	p.actionHasResp = true
	if !isErrorType(list[1]) {
		p.addDiag("SPEC001", p.pos(results), "second action result must be error")
		return
	}
	p.actionHasError = true
}

func (p *specParser) resultTypes(list *ast.FieldList) []types.Type {
	var results []types.Type
	for _, field := range list.List {
		typ := p.typeOf(field.Type)
		count := len(field.Names)
		if count == 0 {
			count = 1
		}
		for i := 0; i < count; i++ {
			results = append(results, typ)
		}
	}
	return results
}

func (p *specParser) parseActionBody(body *ast.BlockStmt, action *ActionIR) {
	stages := make([]StageIR, 0)
	current := StageIR{Index: 0}
	for idx, raw := range body.List {
		if call, ok := p.singleFlightCall(raw); ok {
			action.SingleFlight = true
			if idx != 0 {
				p.addDiag("SPEC004", p.pos(call), "SingleFlight() must be the first statement of the action")
			}
			continue
		}
		stmt, ok := p.parseStmt(raw)
		if !ok {
			continue
		}
		if reason, isCut := cutReasonFor(stmt.Kind); isCut {
			cut := stmt
			current.CutStmt = &cut
			current.CutReason = reason
			stages = append(stages, current)
			current = StageIR{Index: len(stages)}
			continue
		}
		current.Stmts = append(current.Stmts, stmt)
	}
	if len(current.Stmts) > 0 || len(stages) == 0 {
		current.CutReason = CutEndOfTurn
		stages = append(stages, current)
	}
	action.Stages = stages
}

func cutReasonFor(kind StmtKind) (CutReason, bool) {
	switch kind {
	case StmtEffectsCall:
		return CutEffectsCall, true
	case StmtWakeSelf:
		return CutWakeSelf, true
	case StmtScheduleReminder:
		return CutScheduleReminder, true
	case StmtCancelReminder:
		return CutCancelReminder, true
	default:
		return CutEndOfTurn, false
	}
}

func (p *specParser) singleFlightCall(stmt ast.Stmt) (*ast.CallExpr, bool) {
	exprStmt, ok := stmt.(*ast.ExprStmt)
	if !ok {
		return nil, false
	}
	call, ok := unwrapParen(exprStmt.X).(*ast.CallExpr)
	if !ok {
		return nil, false
	}
	sel, ok := unwrapParen(call.Fun).(*ast.SelectorExpr)
	if !ok || !p.isCtxMethodSelector(sel, "SingleFlight") {
		return nil, false
	}
	return call, true
}

func (p *specParser) parseStmt(raw ast.Stmt) (StmtIR, bool) {
	switch stmt := raw.(type) {
	case *ast.ExprStmt:
		return p.parseExprStmt(stmt)
	case *ast.AssignStmt:
		return p.parseAssign(stmt)
	case *ast.IfStmt:
		return p.parseIfStmt(stmt)
	case *ast.SwitchStmt:
		return p.parseSwitchStmt(stmt)
	case *ast.ReturnStmt:
		return p.parseReturnStmt(stmt)
	default:
		p.addDiag("SPEC001", p.pos(raw), fmt.Sprintf("unsupported statement %T", raw))
		return StmtIR{}, false
	}
}

func (p *specParser) parseStmtList(stmts []ast.Stmt) []StmtIR {
	out, _ := p.parseStmtListChecked(stmts)
	return out
}

func (p *specParser) parseStmtListChecked(stmts []ast.Stmt) ([]StmtIR, bool) {
	out := make([]StmtIR, 0, len(stmts))
	allOK := true
	for _, raw := range stmts {
		stmt, ok := p.parseStmt(raw)
		if !ok {
			allOK = false
			continue
		}
		out = append(out, stmt)
	}
	return out, allOK
}

func (p *specParser) parseExprStmt(exprStmt *ast.ExprStmt) (StmtIR, bool) {
	call, ok := unwrapParen(exprStmt.X).(*ast.CallExpr)
	if !ok {
		p.addDiag("SPEC001", p.pos(exprStmt), "unsupported expression statement")
		return StmtIR{}, false
	}
	if stmt, handled, ok := p.parseCtxCall(call); handled {
		return stmt, ok
	}
	if stmt, handled, ok := p.parseContainerCall(call); handled {
		return stmt, ok
	}
	if stmt, handled, ok := p.parseEffectsCall(call, ""); handled {
		return stmt, ok
	}
	p.addDiag("SPEC001", p.pos(call), "unsupported call statement")
	return StmtIR{}, false
}

func (p *specParser) parseCtxCall(call *ast.CallExpr) (StmtIR, bool, bool) {
	sel, ok := unwrapParen(call.Fun).(*ast.SelectorExpr)
	if !ok || !p.isCtxMethodSelector(sel, sel.Sel.Name) {
		return StmtIR{}, false, false
	}
	switch sel.Sel.Name {
	case "Require", "BranchRequire":
		return p.parseRequireCall(call, sel.Sel.Name)
	case "Emit":
		stmt, ok := p.parseEmitCall(call)
		return stmt, true, ok
	case "WakeSelf":
		stmt, ok := p.parseWakeCall(call)
		return stmt, true, ok
	case "ScheduleReminder":
		stmt, ok := p.parseScheduleCall(call)
		return stmt, true, ok
	case "CancelReminder":
		stmt, ok := p.parseCancelCall(call)
		return stmt, true, ok
	case "SingleFlight":
		p.addDiag("SPEC004", p.pos(call), "SingleFlight() must be the first top-level statement of the action")
		return StmtIR{}, true, false
	default:
		p.addDiag("SPEC001", p.pos(call), fmt.Sprintf("unsupported Ctx method %q", sel.Sel.Name))
		return StmtIR{}, true, false
	}
}

func (p *specParser) parseRequireCall(call *ast.CallExpr, name string) (StmtIR, bool, bool) {
	if len(call.Args) != 1 {
		p.addDiag("SPEC001", p.pos(call), name+" requires exactly one condition")
		return StmtIR{}, true, false
	}
	cond, ok := p.parseExpr(call.Args[0])
	if !ok {
		return StmtIR{}, true, false
	}
	kind := StmtRequire
	if name == "BranchRequire" {
		kind = StmtBranchRequire
	}
	return StmtIR{Kind: kind, Pos: p.pos(call), Cond: cond}, true, true
}

func (p *specParser) parseEmitCall(call *ast.CallExpr) (StmtIR, bool) {
	if len(call.Args) < 4 || (len(call.Args)-4)%2 != 0 {
		p.addDiag("SPEC001", p.pos(call), "Emit requires boundary, actor, id, method, and key/value pairs")
		return StmtIR{}, false
	}
	boundary, ok := p.stringLiteral(call.Args[0])
	if !ok {
		return StmtIR{}, false
	}
	actor, ok := p.stringLiteral(call.Args[1])
	if !ok {
		return StmtIR{}, false
	}
	targetID, ok := p.parseExpr(call.Args[2])
	if !ok {
		return StmtIR{}, false
	}
	method, ok := p.stringLiteral(call.Args[3])
	if !ok {
		return StmtIR{}, false
	}
	kv, ok := p.parseEmitKV(call.Args[4:])
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{
		Kind: StmtEmit, Pos: p.pos(call), Boundary: boundary, TargetActor: actor,
		TargetID: targetID, TargetMethod: method, KV: kv,
	}, true
}

func (p *specParser) parseEmitKV(args []ast.Expr) ([]EmitKVPair, bool) {
	pairs := make([]EmitKVPair, 0, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		key, ok := p.stringLiteral(args[i])
		if !ok {
			return nil, false
		}
		value, ok := p.parseExpr(args[i+1])
		if !ok {
			return nil, false
		}
		pairs = append(pairs, EmitKVPair{Key: key, Value: value})
	}
	return pairs, true
}

func (p *specParser) parseWakeCall(call *ast.CallExpr) (StmtIR, bool) {
	if len(call.Args) != 2 {
		p.addDiag("SPEC001", p.pos(call), "WakeSelf requires target method and reason")
		return StmtIR{}, false
	}
	target, ok := p.stringLiteral(call.Args[0])
	if !ok {
		return StmtIR{}, false
	}
	reason, ok := p.stringLiteral(call.Args[1])
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{Kind: StmtWakeSelf, Pos: p.pos(call), TargetMethod: target, Reason: reason}, true
}

func (p *specParser) parseScheduleCall(call *ast.CallExpr) (StmtIR, bool) {
	if len(call.Args) != 2 {
		p.addDiag("SPEC001", p.pos(call), "ScheduleReminder requires name and ttl")
		return StmtIR{}, false
	}
	name, ok := p.stringLiteral(call.Args[0])
	if !ok {
		return StmtIR{}, false
	}
	ttl, ok := p.parseExpr(call.Args[1])
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{Kind: StmtScheduleReminder, Pos: p.pos(call), ReminderName: name, TTL: ttl}, true
}

func (p *specParser) parseCancelCall(call *ast.CallExpr) (StmtIR, bool) {
	if len(call.Args) != 1 {
		p.addDiag("SPEC001", p.pos(call), "CancelReminder requires a name")
		return StmtIR{}, false
	}
	name, ok := p.stringLiteral(call.Args[0])
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{Kind: StmtCancelReminder, Pos: p.pos(call), ReminderName: name}, true
}

func (p *specParser) stringLiteral(expr ast.Expr) (string, bool) {
	expr = unwrapParen(expr)
	if lit, ok := expr.(*ast.BasicLit); ok {
		if lit.Kind != token.STRING {
			p.addDiag("SPEC001", p.pos(expr), "expected a string literal")
			return "", false
		}
		value, err := strconv.Unquote(lit.Value)
		if err != nil {
			p.addDiag("SPEC001", p.pos(lit), "invalid string literal")
			return "", false
		}
		return value, true
	}
	if constObj := p.stringConstObject(expr); constObj != nil {
		value, err := strconv.Unquote(constObj.Val().ExactString())
		if err != nil {
			p.addDiag("SPEC001", p.pos(expr), "invalid string constant")
			return "", false
		}
		return value, true
	}
	p.addDiag("SPEC001", p.pos(expr), "expected a string literal")
	return "", false
}

func (p *specParser) stringConstObject(expr ast.Expr) *types.Const {
	var obj types.Object
	switch value := expr.(type) {
	case *ast.Ident:
		obj = p.pkg.TypesInfo.Uses[value]
	case *ast.SelectorExpr:
		obj = p.pkg.TypesInfo.Uses[value.Sel]
	default:
		return nil
	}
	constObj, ok := obj.(*types.Const)
	if !ok {
		return nil
	}
	basic, ok := constObj.Type().Underlying().(*types.Basic)
	if !ok || basic.Info()&types.IsString == 0 {
		return nil
	}
	return constObj
}

func (p *specParser) parseContainerCall(call *ast.CallExpr) (StmtIR, bool, bool) {
	sel, _, ok := p.callSelector(call)
	if !ok || !p.isActorspecSelector(sel) {
		return StmtIR{}, false, false
	}
	switch sel.Sel.Name {
	case "SetAdd", "SetDel":
		return p.parseSetCall(call, sel.Sel.Name)
	case "MapSet", "MapDel":
		return p.parseMapCall(call, sel.Sel.Name)
	default:
		return StmtIR{}, false, false
	}
}

func (p *specParser) parseSetCall(call *ast.CallExpr, name string) (StmtIR, bool, bool) {
	if len(call.Args) != 2 {
		p.addDiag("SPEC001", p.pos(call), name+" requires a field pointer and a value")
		return StmtIR{}, true, false
	}
	field, ok := p.ctrlAddrField(call.Args[0])
	if !ok {
		return StmtIR{}, true, false
	}
	value, ok := p.parseExpr(call.Args[1])
	if !ok {
		return StmtIR{}, true, false
	}
	kind := StmtSetAdd
	if name == "SetDel" {
		kind = StmtSetDel
	}
	return StmtIR{Kind: kind, Pos: p.pos(call), Field: field, Value: value}, true, true
}

func (p *specParser) parseMapCall(call *ast.CallExpr, name string) (StmtIR, bool, bool) {
	wantArgs := 2
	if name == "MapSet" {
		wantArgs = 3
	}
	if len(call.Args) != wantArgs {
		p.addDiag("SPEC001", p.pos(call), fmt.Sprintf("%s requires %d arguments", name, wantArgs))
		return StmtIR{}, true, false
	}
	field, ok := p.ctrlAddrField(call.Args[0])
	if !ok {
		return StmtIR{}, true, false
	}
	key, ok := p.parseExpr(call.Args[1])
	if !ok {
		return StmtIR{}, true, false
	}
	stmt := StmtIR{Kind: StmtMapDel, Pos: p.pos(call), Field: field, Key: key}
	if name == "MapSet" {
		value, ok := p.parseExpr(call.Args[2])
		if !ok {
			return StmtIR{}, true, false
		}
		stmt.Kind = StmtMapSet
		stmt.Value = value
	}
	return stmt, true, true
}

func (p *specParser) ctrlAddrField(expr ast.Expr) (string, bool) {
	unary, ok := unwrapParen(expr).(*ast.UnaryExpr)
	if !ok || unary.Op != token.AND {
		p.addDiag("SPEC001", p.pos(expr), "expected &s.<ctrl>.<field>")
		return "", false
	}
	field, ok := p.ctrlFieldSelector(unary.X)
	if !ok {
		p.addDiag("SPEC001", p.pos(expr), "expected &s.<ctrl>.<field>")
		return "", false
	}
	return field, true
}

func (p *specParser) ctrlFieldSelector(expr ast.Expr) (string, bool) {
	sel, ok := unwrapParen(expr).(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	fieldSel := p.pkg.TypesInfo.Selections[sel]
	if fieldSel == nil {
		return "", false
	}
	fieldVar, ok := fieldSel.Obj().(*types.Var)
	if !ok || !fieldVar.Exported() || p.ctrlFields[fieldVar.Name()] != fieldVar {
		return "", false
	}
	if !p.isReceiverFieldSelector(sel.X, p.ctrlObj) {
		return "", false
	}
	return fieldVar.Name(), true
}

func (p *specParser) isReceiverFieldSelector(expr ast.Expr, fieldObj *types.Var) bool {
	sel, ok := unwrapParen(expr).(*ast.SelectorExpr)
	if !ok || fieldObj == nil {
		return false
	}
	selection := p.pkg.TypesInfo.Selections[sel]
	if selection == nil || selection.Obj() != fieldObj {
		return false
	}
	return p.receiverIdent(sel.X)
}

func (p *specParser) receiverIdent(expr ast.Expr) bool {
	ident, ok := unwrapParen(expr).(*ast.Ident)
	if !ok || p.recvObj == nil {
		return false
	}
	obj := p.pkg.TypesInfo.Uses[ident]
	if obj == nil {
		obj = p.pkg.TypesInfo.Defs[ident]
	}
	return obj == p.recvObj
}

func (p *specParser) requestIdent(expr ast.Expr) bool {
	ident, ok := unwrapParen(expr).(*ast.Ident)
	if !ok || p.reqObj == nil {
		return false
	}
	return p.pkg.TypesInfo.Uses[ident] == p.reqObj
}

func (p *specParser) parseEffectsCall(call *ast.CallExpr, varName string) (StmtIR, bool, bool) {
	sel, ok := unwrapParen(call.Fun).(*ast.SelectorExpr)
	if !ok || p.effectsObj == nil {
		return StmtIR{}, false, false
	}
	methodSel := p.pkg.TypesInfo.Selections[sel]
	if methodSel == nil {
		return StmtIR{}, false, false
	}
	method, ok := methodSel.Obj().(*types.Func)
	if !ok || !p.isReceiverFieldSelector(sel.X, p.effectsObj) {
		return StmtIR{}, false, false
	}
	if call.Ellipsis.IsValid() {
		p.addDiag("SPEC001", p.posFromToken(call.Ellipsis), "variadic argument expansion is unsupported in effects calls")
		return StmtIR{}, true, false
	}
	args, ok := p.parseExprList(call.Args)
	if !ok {
		return StmtIR{}, true, false
	}
	return StmtIR{
		Kind:          StmtEffectsCall,
		Pos:           p.pos(call),
		VarName:       varName,
		EffectsMethod: method.Name(),
		Args:          args,
		HasError:      p.effectsCallHasError(call),
	}, true, true
}

func (p *specParser) effectsCallHasError(call *ast.CallExpr) bool {
	sig, ok := p.typeOf(call.Fun).(*types.Signature)
	if !ok || sig.Results() == nil || sig.Results().Len() == 0 {
		return false
	}
	return isErrorType(sig.Results().At(sig.Results().Len() - 1).Type())
}

func (p *specParser) parseAssign(assign *ast.AssignStmt) (StmtIR, bool) {
	if len(assign.Rhs) != 1 {
		p.addDiag("SPEC001", p.pos(assign), "only single-variable assignments are supported")
		return StmtIR{}, false
	}
	if len(assign.Lhs) == 2 && assign.Tok == token.DEFINE {
		return p.parseEffectsAssign(assign)
	}
	if len(assign.Lhs) != 1 {
		p.addDiag("SPEC001", p.pos(assign), "only single-variable assignments are supported")
		return StmtIR{}, false
	}
	switch assign.Tok {
	case token.DEFINE:
		return p.parseDefine(assign)
	case token.ASSIGN:
		return p.parseCtrlAssign(assign)
	default:
		p.addDiag("SPEC001", p.pos(assign), fmt.Sprintf("unsupported assignment operator %s", assign.Tok))
		return StmtIR{}, false
	}
}

func (p *specParser) parseEffectsAssign(assign *ast.AssignStmt) (StmtIR, bool) {
	valueIdent, firstOK := assign.Lhs[0].(*ast.Ident)
	errorIdent, secondOK := assign.Lhs[1].(*ast.Ident)
	call, callOK := unwrapParen(assign.Rhs[0]).(*ast.CallExpr)
	if !firstOK || !secondOK || !callOK {
		p.addDiag("SPEC001", p.pos(assign), "multi-variable assignment is only supported for effects calls")
		return StmtIR{}, false
	}
	stmt, handled, ok := p.parseEffectsCall(call, valueIdent.Name)
	if !handled {
		p.addDiag("SPEC001", p.pos(assign), "multi-variable assignment is only supported for effects calls")
		return StmtIR{}, false
	}
	if !ok {
		return StmtIR{}, false
	}
	if sig, isSig := p.typeOf(call.Fun).(*types.Signature); !isSig || sig.Results() == nil ||
		sig.Results().Len() != 2 || !isErrorType(sig.Results().At(1).Type()) {
		p.addDiag("SPEC001", p.pos(assign), "two-variable effects call must return a value and an error")
		return StmtIR{}, false
	}
	if errorIdent.Name != "err" {
		p.addDiag("SPEC001", p.pos(errorIdent), fmt.Sprintf("effects error capture %q is unsupported; name it err", errorIdent.Name))
		return StmtIR{}, false
	}
	return stmt, ok
}

func (p *specParser) parseDefine(assign *ast.AssignStmt) (StmtIR, bool) {
	ident, ok := assign.Lhs[0].(*ast.Ident)
	if !ok {
		p.addDiag("SPEC001", p.pos(assign), "local declaration must target an identifier")
		return StmtIR{}, false
	}
	if call, ok := unwrapParen(assign.Rhs[0]).(*ast.CallExpr); ok {
		if p.isPinIDCall(call) {
			return p.parsePinnedLocal(assign, ident.Name, call)
		}
		if stmt, handled, ok := p.parseEffectsCall(call, ident.Name); handled {
			return stmt, ok
		}
	}
	value, ok := p.parseExpr(assign.Rhs[0])
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{Kind: StmtLocalVar, Pos: p.pos(assign), VarName: ident.Name, Value: value}, true
}

func (p *specParser) parsePinnedLocal(assign *ast.AssignStmt, name string, call *ast.CallExpr) (StmtIR, bool) {
	if len(call.Args) != 1 {
		p.addDiag("SPEC001", p.pos(call), "PinID requires exactly one argument")
		return StmtIR{}, false
	}
	value, ok := p.parseExpr(call.Args[0])
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{Kind: StmtLocalVar, Pos: p.pos(assign), VarName: name, IsPinned: true, Value: value}, true
}

func (p *specParser) isPinIDCall(call *ast.CallExpr) bool {
	sel, _, ok := p.callSelector(call)
	return ok && sel.Sel.Name == "PinID" && p.isActorspecSelector(sel)
}

func (p *specParser) parseCtrlAssign(assign *ast.AssignStmt) (StmtIR, bool) {
	field, ok := p.ctrlFieldSelector(assign.Lhs[0])
	if !ok {
		p.addDiag("SPEC001", p.pos(assign), "assignment target must be a ctrl field")
		return StmtIR{}, false
	}
	value, ok := p.parseExpr(assign.Rhs[0])
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{Kind: StmtAssignCtrl, Pos: p.pos(assign), Field: field, Value: value}, true
}

func (p *specParser) parseIfStmt(ifStmt *ast.IfStmt) (StmtIR, bool) {
	if ifStmt.Init != nil {
		p.addDiag("SPEC001", p.pos(ifStmt.Init), "if initialization statements are unsupported")
		return StmtIR{}, false
	}
	cond, ok := p.parseExpr(ifStmt.Cond)
	if !ok {
		return StmtIR{}, false
	}
	return StmtIR{
		Kind: StmtIf, Pos: p.pos(ifStmt), Cond: cond,
		Then: p.parseStmtList(ifStmt.Body.List), Else: p.parseElse(ifStmt.Else),
	}, true
}

func (p *specParser) parseElse(elseStmt ast.Stmt) []StmtIR {
	if elseStmt == nil {
		return nil
	}
	switch branch := elseStmt.(type) {
	case *ast.BlockStmt:
		return p.parseStmtList(branch.List)
	case *ast.IfStmt:
		stmt, ok := p.parseIfStmt(branch)
		if !ok {
			return nil
		}
		return []StmtIR{stmt}
	default:
		p.addDiag("SPEC001", p.pos(elseStmt), "unsupported else branch")
		return nil
	}
}

func (p *specParser) parseSwitchStmt(switchStmt *ast.SwitchStmt) (StmtIR, bool) {
	if switchStmt.Init != nil {
		p.addDiag("SPEC001", p.pos(switchStmt.Init), "switch initialization statements are unsupported")
		return StmtIR{}, false
	}
	if switchStmt.Tag == nil {
		p.addDiag("SPEC001", p.pos(switchStmt), "expressionless switch is unsupported")
		return StmtIR{}, false
	}
	call, ok := unwrapParen(switchStmt.Tag).(*ast.CallExpr)
	if !ok {
		p.addDiag("SPEC001", p.pos(switchStmt.Tag), "switch must evaluate actorspec.Eval or actorspec.EvalResp")
		return StmtIR{}, false
	}
	evalName, ok := p.actorspecCallName(call)
	if !ok || (evalName != "Eval" && evalName != "EvalResp") {
		p.addDiag("SPEC001", p.pos(switchStmt.Tag), "switch must evaluate actorspec.Eval or actorspec.EvalResp")
		return StmtIR{}, false
	}
	if len(call.Args) != 1 {
		p.addDiag("SPEC001", p.pos(call), evalName+" requires exactly one domain call argument")
		return StmtIR{}, false
	}
	info, ok := p.parseEvalDomainCall(call.Args[0], evalName == "EvalResp")
	if !ok {
		return StmtIR{}, false
	}
	if evalName == "EvalResp" && info.respType != nil {
		p.actionDomResp = info.respType
	}
	stmt := info.stmt
	stmt.Pos = p.pos(switchStmt)
	stmt.Cases = p.parseEvalCases(switchStmt.Body, info)
	return stmt, true
}

func (p *specParser) actorspecCallName(call *ast.CallExpr) (string, bool) {
	sel, _, ok := p.callSelector(call)
	if !ok || !p.isActorspecSelector(sel) {
		return "", false
	}
	return sel.Sel.Name, true
}

type evalSwitchInfo struct {
	stmt     StmtIR
	enumType types.Type
	respType types.Type
}

func (p *specParser) parseEvalDomainCall(arg ast.Expr, hasResp bool) (evalSwitchInfo, bool) {
	call, ok := unwrapParen(arg).(*ast.CallExpr)
	if !ok {
		p.addDiag("SPEC001", p.pos(arg), "actorspec.Eval argument must be a domain method call")
		return evalSwitchInfo{}, false
	}
	sel, ok := unwrapParen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		p.addDiag("SPEC001", p.pos(arg), "actorspec.Eval argument must be a domain method call")
		return evalSwitchInfo{}, false
	}
	methodSel := p.pkg.TypesInfo.Selections[sel]
	if methodSel == nil {
		p.addDiag("SPEC001", p.pos(arg), "actorspec.Eval argument must be a domain method call")
		return evalSwitchInfo{}, false
	}
	method, ok := methodSel.Obj().(*types.Func)
	if !ok || !p.isReceiverFieldSelector(sel.X, p.domainObj) {
		p.addDiag("SPEC001", p.pos(arg), "actorspec.Eval argument must be a domain method call")
		return evalSwitchInfo{}, false
	}
	if call.Ellipsis.IsValid() {
		p.addDiag("SPEC001", p.posFromToken(call.Ellipsis), "variadic argument expansion is unsupported in domain calls")
		return evalSwitchInfo{}, false
	}
	sig, _ := p.typeOf(call.Fun).(*types.Signature)
	outcome, response, core, hasErr := domainResultShape(sig)
	if !validDomainResultShape(hasResp, outcome, core) {
		p.addDiag("SPEC001", p.pos(call), "domain method result tuple does not match "+evalShapeName(hasResp))
		return evalSwitchInfo{}, false
	}
	args, ok := p.parseExprList(call.Args)
	if !ok {
		return evalSwitchInfo{}, false
	}
	stmt := StmtIR{
		Kind: StmtDomainEvalSwitch, Pos: p.pos(call), DomainMethod: method.Name(), Args: args,
		ResultEnumType: p.typeRef(outcome), HasResp: hasResp, HasError: hasErr,
	}
	p.ensureEnumType(outcome)
	return evalSwitchInfo{stmt: stmt, enumType: outcome, respType: response}, true
}

func domainResultShape(sig *types.Signature) (outcome, response types.Type, core int, hasErr bool) {
	if sig == nil || sig.Results() == nil || sig.Results().Len() == 0 {
		return nil, nil, 0, false
	}
	results := sig.Results()
	count := results.Len()
	if count > 1 && isErrorType(results.At(count-1).Type()) {
		hasErr = true
		count--
	}
	if count >= 1 {
		outcome = results.At(0).Type()
	}
	if count >= 2 {
		response = results.At(1).Type()
	}
	return outcome, response, count, hasErr
}

func validDomainResultShape(hasResp bool, outcome types.Type, core int) bool {
	if outcome == nil || isErrorType(outcome) {
		return false
	}
	if hasResp {
		return core == 2
	}
	return core == 1
}

func evalShapeName(hasResp bool) string {
	if hasResp {
		return "EvalResp (outcome, response, optional error)"
	}
	return "Eval (outcome, optional error)"
}

func (p *specParser) parseEvalCases(body *ast.BlockStmt, info evalSwitchInfo) []SwitchCaseIR {
	pushed := info.stmt.HasResp && info.respType != nil
	if pushed {
		p.evalRespStack = append(p.evalRespStack, info.respType)
	}
	cases := p.parseSwitchCases(body, info.enumType)
	if pushed {
		p.evalRespStack = p.evalRespStack[:len(p.evalRespStack)-1]
	}
	return cases
}

func (p *specParser) parseSwitchCases(body *ast.BlockStmt, enumType types.Type) []SwitchCaseIR {
	if body == nil {
		return nil
	}
	cases := make([]SwitchCaseIR, 0, len(body.List))
	for _, raw := range body.List {
		clause, ok := raw.(*ast.CaseClause)
		if !ok {
			p.addDiag("SPEC001", p.pos(raw), "only expression switch cases are supported")
			continue
		}
		cases = append(cases, p.parseSwitchCase(clause, enumType))
	}
	return cases
}

func (p *specParser) parseSwitchCase(clause *ast.CaseClause, enumType types.Type) SwitchCaseIR {
	out := SwitchCaseIR{IsDefault: len(clause.List) == 0, Pos: p.pos(clause)}
	for _, expr := range clause.List {
		obj, ok := p.enumCaseObject(expr)
		if !ok {
			p.addDiag("SPEC001", p.pos(expr), "switch case must name an enum constant")
			out.invalidLabel = true
			continue
		}
		label, ok := p.enumCaseLabel(obj, enumType)
		if !ok {
			p.addDiag("SPEC001", p.pos(expr), "switch case must resolve to a constant of the switched enum type")
			out.invalidLabel = true
			continue
		}
		out.EnumValues = append(out.EnumValues, label)
	}
	var bodyOK bool
	out.Body, bodyOK = p.parseStmtListChecked(clause.Body)
	out.invalidBody = !bodyOK
	return out
}

func (p *specParser) enumCaseObject(expr ast.Expr) (types.Object, bool) {
	expr = unwrapParen(expr)
	switch value := expr.(type) {
	case *ast.Ident:
		return p.pkg.TypesInfo.Uses[value], true
	case *ast.SelectorExpr:
		return p.pkg.TypesInfo.Uses[value.Sel], true
	default:
		return nil, false
	}
}

func (p *specParser) enumCaseLabel(obj types.Object, enumType types.Type) (string, bool) {
	constObj, ok := obj.(*types.Const)
	if !ok || enumType == nil || !types.Identical(types.Unalias(constObj.Type()), types.Unalias(enumType)) {
		return "", false
	}
	enum, ok := findEnum(p.ir.Enums, p.typeRef(enumType))
	if !ok {
		return "", false
	}
	literal := constObj.Val().ExactString()
	fallback := ""
	for _, value := range enum.Values {
		if value.Literal != literal {
			continue
		}
		if value.Name == constObj.Name() {
			return value.Name, true
		}
		if fallback == "" {
			fallback = value.Name
		}
	}
	if fallback == "" {
		return "", false
	}
	return fallback, true
}

func (p *specParser) parseReturnStmt(ret *ast.ReturnStmt) (StmtIR, bool) {
	stmt := StmtIR{Kind: StmtReturn, Pos: p.pos(ret)}
	if len(ret.Results) == 0 {
		if p.actionNamedResults && p.actionResultCount > 0 {
			p.addDiag("SPEC001", p.pos(ret), "naked return with named results is unsupported")
			return StmtIR{}, false
		}
		return stmt, true
	}
	if p.actionResultCount == 0 {
		p.addDiag("SPEC001", p.pos(ret), "void action must not return values")
		return StmtIR{}, false
	}
	if len(ret.Results) > 2 {
		p.addDiag("SPEC001", p.pos(ret), "return supports at most response and error")
		return StmtIR{}, false
	}
	if len(ret.Results) == 1 {
		expr, ok := p.parseExpr(ret.Results[0])
		if !ok {
			return StmtIR{}, false
		}
		if p.actionResultCount == 1 && p.actionHasError && !p.actionHasResp {
			stmt.Err = expr
		} else {
			stmt.Resp = expr
		}
		return stmt, true
	}
	resp, ok := p.parseExpr(ret.Results[0])
	if !ok {
		return StmtIR{}, false
	}
	errExpr, ok := p.parseExpr(ret.Results[1])
	if !ok {
		return StmtIR{}, false
	}
	stmt.Resp, stmt.Err = resp, errExpr
	return stmt, true
}

func (p *specParser) parseExpr(expr ast.Expr) (ExprIR, bool) {
	if expr == nil {
		return ExprIR{}, false
	}
	switch value := expr.(type) {
	case *ast.ParenExpr:
		return p.parseExpr(value.X)
	case *ast.BasicLit:
		return p.parseBasicLit(value)
	case *ast.Ident:
		return p.parseIdent(value)
	case *ast.SelectorExpr:
		return p.parseSelector(value)
	case *ast.UnaryExpr:
		return p.parseUnary(value)
	case *ast.BinaryExpr:
		return p.parseBinary(value)
	case *ast.CallExpr:
		return p.parseCall(value)
	case *ast.FuncLit:
		p.addDiag("SPEC001", p.pos(value), "closure literals are unsupported")
		return ExprIR{}, false
	default:
		p.addDiag("SPEC001", p.pos(expr), fmt.Sprintf("unsupported expression %T", expr))
		return ExprIR{}, false
	}
}

func (p *specParser) parseBasicLit(lit *ast.BasicLit) (ExprIR, bool) {
	switch lit.Kind {
	case token.STRING:
		value, err := strconv.Unquote(lit.Value)
		if err != nil {
			p.addDiag("SPEC001", p.pos(lit), "invalid string literal")
			return ExprIR{}, false
		}
		return ExprIR{Kind: ExprLitString, Pos: p.pos(lit), StrVal: value}, true
	case token.INT:
		value, err := strconv.ParseInt(lit.Value, 0, 64)
		if err != nil {
			p.addDiag("SPEC001", p.pos(lit), "invalid integer literal")
			return ExprIR{}, false
		}
		return ExprIR{Kind: ExprLitInt, Pos: p.pos(lit), IntVal: value}, true
	default:
		p.addDiag("SPEC001", p.pos(lit), "unsupported literal kind")
		return ExprIR{}, false
	}
}

func (p *specParser) parseIdent(ident *ast.Ident) (ExprIR, bool) {
	switch obj := p.pkg.TypesInfo.Uses[ident].(type) {
	case *types.Nil:
		return ExprIR{Kind: ExprLitNil, Pos: p.pos(ident)}, true
	case *types.Const:
		if obj.Pkg() == nil && (obj.Name() == "true" || obj.Name() == "false") {
			return ExprIR{Kind: ExprLitBool, Pos: p.pos(ident), BoolVal: obj.Name() == "true", Name: ident.Name}, true
		}
		if _, ok := types.Unalias(obj.Type()).(*types.Named); ok {
			if _, isEnum := findEnum(p.ir.Enums, p.typeRef(obj.Type())); isEnum {
				return ExprIR{
					Kind: ExprEnumConst, Pos: p.pos(ident), EnumType: p.typeRef(obj.Type()),
					EnumValue: ident.Name, Name: ident.Name,
				}, true
			}
		}
		if basic, ok := obj.Type().Underlying().(*types.Basic); ok {
			switch {
			case basic.Info()&types.IsString != 0:
				if value, err := strconv.Unquote(obj.Val().ExactString()); err == nil {
					return ExprIR{Kind: ExprLitString, Pos: p.pos(ident), StrVal: value}, true
				}
			case basic.Info()&types.IsInteger != 0:
				if value, err := strconv.ParseInt(obj.Val().ExactString(), 10, 64); err == nil {
					return ExprIR{Kind: ExprLitInt, Pos: p.pos(ident), IntVal: value}, true
				}
			}
		}
	case *types.Var:
		if obj == p.reqObj {
			return ExprIR{Kind: ExprReqField, Pos: p.pos(ident), Name: ""}, true
		}
		if p.isLocalVar(obj) {
			return ExprIR{Kind: ExprLocalVar, Pos: p.pos(ident), Name: ident.Name}, true
		}
	}
	p.addDiag("SPEC001", p.pos(ident), fmt.Sprintf("unsupported identifier %q", ident.Name))
	return ExprIR{}, false
}

func (p *specParser) isLocalVar(obj *types.Var) bool {
	if obj == nil || obj.Pkg() == nil || obj.Pkg() != p.pkg.Types {
		return false
	}
	if obj.Parent() == obj.Pkg().Scope() {
		return false
	}
	return obj != p.recvObj && obj != p.reqObj
}

func (p *specParser) parseSelector(sel *ast.SelectorExpr) (ExprIR, bool) {
	if field, ok := p.ctrlFieldSelector(sel); ok {
		return ExprIR{Kind: ExprCtrlField, Pos: p.pos(sel), Name: field}, true
	}
	if field, ok := p.reqFieldSelector(sel); ok {
		return ExprIR{Kind: ExprReqField, Pos: p.pos(sel), Name: field}, true
	}
	if enumExpr, isEnum := p.enumConstExpr(sel); isEnum {
		return enumExpr, true
	}
	p.addDiag("SPEC001", p.pos(sel), "unsupported selector expression")
	return ExprIR{}, false
}

func (p *specParser) reqFieldSelector(sel *ast.SelectorExpr) (string, bool) {
	if p.reqObj == nil || !p.requestIdent(sel.X) {
		return "", false
	}
	selection := p.pkg.TypesInfo.Selections[sel]
	if selection == nil {
		return "", false
	}
	field, ok := selection.Obj().(*types.Var)
	if !ok {
		return "", false
	}
	return field.Name(), true
}

func (p *specParser) enumConstExpr(sel *ast.SelectorExpr) (ExprIR, bool) {
	ident, ok := unwrapParen(sel.X).(*ast.Ident)
	if !ok {
		return ExprIR{}, false
	}
	pkgName, ok := p.pkg.TypesInfo.Uses[ident].(*types.PkgName)
	if !ok || pkgName.Imported() == nil {
		return ExprIR{}, false
	}
	obj, ok := p.pkg.TypesInfo.Uses[sel.Sel].(*types.Const)
	if !ok || obj.Pkg() != pkgName.Imported() {
		return ExprIR{}, false
	}
	if _, ok := types.Unalias(obj.Type()).(*types.Named); !ok {
		return ExprIR{}, false
	}
	return ExprIR{
		Kind: ExprEnumConst, Pos: p.pos(sel), EnumType: p.typeRef(obj.Type()),
		EnumValue: sel.Sel.Name, Name: sel.Sel.Name,
	}, true
}

func (p *specParser) parseUnary(unary *ast.UnaryExpr) (ExprIR, bool) {
	switch unary.Op {
	case token.NOT, token.SUB, token.ADD:
	default:
		p.addDiag("SPEC001", p.pos(unary), fmt.Sprintf("unsupported unary operator %s", unary.Op))
		return ExprIR{}, false
	}
	operand, ok := p.parseExpr(unary.X)
	if !ok {
		return ExprIR{}, false
	}
	return ExprIR{Kind: ExprUnary, Pos: p.pos(unary), Op: unary.Op.String(), Left: &operand}, true
}

func (p *specParser) parseBinary(binary *ast.BinaryExpr) (ExprIR, bool) {
	left, ok := p.parseExpr(binary.X)
	if !ok {
		return ExprIR{}, false
	}
	right, ok := p.parseExpr(binary.Y)
	if !ok {
		return ExprIR{}, false
	}
	return ExprIR{Kind: ExprBinary, Pos: p.pos(binary), Op: binary.Op.String(), Left: &left, Right: &right}, true
}

func (p *specParser) parseCall(call *ast.CallExpr) (ExprIR, bool) {
	if _, ok := unwrapParen(call.Fun).(*ast.FuncLit); ok {
		p.addDiag("SPEC001", p.pos(call.Fun), "closure literals are unsupported")
		return ExprIR{}, false
	}
	sel, typeArgs, ok := p.callSelector(call)
	if !ok {
		p.addDiag("SPEC001", p.pos(call), "unsupported function call")
		return ExprIR{}, false
	}
	if !p.isActorspecSelector(sel) {
		p.addDiag("SPEC001", p.pos(call), "non-whitelist package function call")
		return ExprIR{}, false
	}
	if sel.Sel.Name == "DomainResp" {
		return p.parseDomainRespCall(call, typeArgs)
	}
	return p.parseActorspecExprCall(call, sel)
}

func (p *specParser) callSelector(call *ast.CallExpr) (*ast.SelectorExpr, []ast.Expr, bool) {
	base, typeArgs := unwrapGenericFunc(call.Fun)
	sel, ok := base.(*ast.SelectorExpr)
	return sel, typeArgs, ok
}

func unwrapGenericFunc(expr ast.Expr) (ast.Expr, []ast.Expr) {
	expr = unwrapParen(expr)
	switch value := expr.(type) {
	case *ast.IndexExpr:
		return unwrapParen(value.X), []ast.Expr{value.Index}
	case *ast.IndexListExpr:
		return unwrapParen(value.X), value.Indices
	default:
		return expr, nil
	}
}

func (p *specParser) parseDomainRespCall(call *ast.CallExpr, typeArgs []ast.Expr) (ExprIR, bool) {
	if len(call.Args) != 0 || len(typeArgs) != 1 {
		p.addDiag("SPEC001", p.pos(call), "DomainResp requires exactly one type argument and no value arguments")
		return ExprIR{}, false
	}
	typeArg := p.typeOf(typeArgs[0])
	if typeArg == nil {
		p.addDiag("SPEC001", p.pos(typeArgs[0]), "unable to resolve DomainResp type argument")
		return ExprIR{}, false
	}
	active := p.actionDomResp
	if len(p.evalRespStack) > 0 {
		active = p.evalRespStack[len(p.evalRespStack)-1]
	}
	if active == nil {
		p.addDiag("SPEC001", p.pos(call), "DomainResp requires an enclosing actorspec.EvalResp capture")
		return ExprIR{}, false
	}
	if !types.Identical(types.Unalias(active), types.Unalias(typeArg)) {
		p.addDiag("SPEC001", p.pos(call), "DomainResp type argument does not match the enclosing EvalResp response type")
		return ExprIR{}, false
	}
	ref := p.typeRef(typeArg)
	return ExprIR{Kind: ExprDomainResp, Pos: p.pos(call), FuncName: "DomainResp", TypeArg: ref}, true
}

func (p *specParser) parseActorspecExprCall(call *ast.CallExpr, sel *ast.SelectorExpr) (ExprIR, bool) {
	if !isExpressionBuiltin(sel.Sel.Name) {
		p.addDiag("SPEC001", p.pos(call), fmt.Sprintf("unsupported actorspec call %q", sel.Sel.Name))
		return ExprIR{}, false
	}
	args, ok := p.parseExprList(call.Args)
	if !ok {
		return ExprIR{}, false
	}
	return ExprIR{Kind: ExprCall, Pos: p.pos(call), FuncName: sel.Sel.Name, Args: args}, true
}

func (p *specParser) parseExprList(args []ast.Expr) ([]ExprIR, bool) {
	out := make([]ExprIR, 0, len(args))
	for _, arg := range args {
		expr, ok := p.parseExpr(arg)
		if !ok {
			return nil, false
		}
		out = append(out, expr)
	}
	return out, true
}

func isExpressionBuiltin(name string) bool {
	switch name {
	case "SetHas", "SetLen", "SetPeek", "SeqLen", "SeqHas", "SeqHead", "SeqTail",
		"SeqAppend", "SeqPrepend", "SeqRemove", "MapGet", "PinID", "Implies", "OutboxEmpty":
		return true
	default:
		return false
	}
}

func (p *specParser) isActorspecSelector(sel *ast.SelectorExpr) bool {
	ident, ok := unwrapParen(sel.X).(*ast.Ident)
	if !ok {
		return false
	}
	pkgName, ok := p.pkg.TypesInfo.Uses[ident].(*types.PkgName)
	if !ok || pkgName.Imported() == nil {
		return false
	}
	return pkgName.Imported().Path() == actorspecImportPath
}

func (p *specParser) isCtxMethodSelector(sel *ast.SelectorExpr, name string) bool {
	if sel == nil || sel.Sel.Name != name || !p.receiverIdent(sel.X) {
		return false
	}
	selection := p.pkg.TypesInfo.Selections[sel]
	if selection == nil {
		return false
	}
	fn, ok := selection.Obj().(*types.Func)
	return ok && fn.Name() == name && fn.Pkg() != nil && fn.Pkg().Path() == actorspecImportPath
}

func (p *specParser) typeRef(typ types.Type) TypeRef {
	if typ == nil {
		return TypeRef{}
	}
	typ = derefPointer(typ)
	switch value := typ.(type) {
	case *types.Basic:
		return TypeRef{Name: value.Name()}
	case *types.Named:
		return p.namedTypeRef(value)
	case *types.Alias:
		return p.typeRef(types.Unalias(value))
	default:
		return TypeRef{Name: typ.String()}
	}
}

func (p *specParser) namedTypeRef(named *types.Named) TypeRef {
	obj := named.Obj()
	if obj == nil {
		return TypeRef{Name: named.String()}
	}
	if obj.Pkg() == nil || obj.Pkg() == p.pkg.Types || obj.Pkg().Path() == p.pkg.PkgPath {
		return TypeRef{Name: obj.Name()}
	}
	return TypeRef{PkgPath: obj.Pkg().Path(), PkgName: obj.Pkg().Name(), Name: obj.Name()}
}

func (p *specParser) typeOf(expr ast.Expr) types.Type {
	if expr == nil {
		return nil
	}
	if typ := p.pkg.TypesInfo.TypeOf(expr); typ != nil {
		return typ
	}
	if ident, ok := expr.(*ast.Ident); ok {
		if obj := p.pkg.TypesInfo.Uses[ident]; obj != nil {
			return obj.Type()
		}
	}
	return nil
}

func (p *specParser) pos(node ast.Node) SourcePos {
	if node == nil {
		return SourcePos{File: p.absPath, Line: 1, Col: 1}
	}
	return p.posFromToken(node.Pos())
}

func (p *specParser) posFromToken(pos token.Pos) SourcePos {
	position := p.pkg.Fset.Position(pos)
	file := position.Filename
	if file == "" {
		file = p.absPath
	} else {
		file = filepath.Clean(file)
	}
	line, column := position.Line, position.Column
	if line < 1 {
		line = 1
	}
	if column < 1 {
		column = 1
	}
	return SourcePos{File: file, Line: line, Col: column}
}

func (p *specParser) fieldPos(v *types.Var, field *ast.Field) SourcePos {
	if v != nil && v.Pos().IsValid() {
		return p.posFromToken(v.Pos())
	}
	if field != nil {
		return p.pos(field)
	}
	return p.posFromToken(token.NoPos)
}

func (p *specParser) addDiag(code string, pos SourcePos, message string) {
	p.diags = append(p.diags, Diagnostic{Code: code, Pos: pos, Message: message})
}

func unwrapParen(expr ast.Expr) ast.Expr {
	for {
		paren, ok := expr.(*ast.ParenExpr)
		if !ok {
			return expr
		}
		expr = paren.X
	}
}

func derefPointer(typ types.Type) types.Type {
	if ptr, ok := typ.(*types.Pointer); ok {
		return ptr.Elem()
	}
	return typ
}

func isActorspecCtx(typ types.Type) bool {
	named, ok := types.Unalias(derefPointer(typ)).(*types.Named)
	if !ok || named.Obj() == nil || named.Obj().Pkg() == nil {
		return false
	}
	return named.Obj().Pkg().Path() == actorspecImportPath && named.Obj().Name() == "Ctx"
}

func isStructType(typ types.Type) bool {
	if typ == nil {
		return false
	}
	_, ok := typ.Underlying().(*types.Struct)
	return ok
}

func isErrorType(typ types.Type) bool {
	if typ == nil {
		return false
	}
	errType := types.Universe.Lookup("error").Type()
	return types.Identical(typ, errType) || types.AssignableTo(typ, errType)
}

func parseDirectives(groups ...*ast.CommentGroup) directives {
	var doc directives
	for _, group := range groups {
		if group == nil {
			continue
		}
		for _, comment := range group.List {
			line := strings.TrimSpace(strings.TrimPrefix(comment.Text, "//"))
			applyDirective(&doc, line, comment.Pos())
		}
	}
	return doc
}

func applyDirective(doc *directives, line string, pos token.Pos) {
	switch {
	case hasDirectiveKey(line, "nerv:actor_type"):
		doc.actorType, _ = directiveArg(line, "nerv:actor_type")
	case hasDirectiveKey(line, "nerv:actor"):
		doc.actor, _ = directiveArg(line, "nerv:actor")
		doc.actorSet = true
		doc.actorPos = pos
	case hasDirectiveKey(line, "nerv:ack_reminder"):
		doc.ackReminder, _ = directiveArg(line, "nerv:ack_reminder")
	case hasDirectiveKey(line, "nerv:trigger"):
		value, _ := directiveValue(line, "nerv:trigger")
		doc.triggerWake = value == "wake"
	case hasDirectiveKey(line, "nerv:reminder"):
		doc.reminder, _ = directiveValue(line, "nerv:reminder")
	case line == "nerv:schedule_retry":
		doc.retrySchedule = true
	case hasDirectiveKey(line, "tla:bound"):
		arg, _ := directiveArg(line, "tla:bound")
		if bound, err := strconv.Atoi(arg); err == nil {
			doc.bound = bound
			doc.boundSet = true
		}
	case hasDirectiveKey(line, "tla:default"):
		doc.defaultVal, _ = directiveArg(line, "tla:default")
		doc.defaultSet = true
	case line == "nerv:rpc":
		doc.rpc = true
	case line == "tla:invariant":
		doc.invariant = true
	case line == "tla:liveness":
		doc.liveness = true
	case line == "tla:set":
		doc.set = true
	case line == "tla:seq":
		doc.seq = true
	}
}

func hasDirectiveKey(line, key string) bool {
	if line == key {
		return true
	}
	if !strings.HasPrefix(line, key) || len(line) == len(key) {
		return false
	}
	rest := line[len(key)]
	return rest == ' ' || rest == '\t' || rest == '='
}

func directiveArg(line, key string) (string, bool) {
	if line == key {
		return "", true
	}
	if !strings.HasPrefix(line, key) || len(line) == len(key) {
		return "", false
	}
	rest := line[len(key):]
	if rest[0] != ' ' && rest[0] != '\t' {
		return "", false
	}
	return strings.TrimSpace(rest), true
}

func directiveValue(line, key string) (string, bool) {
	if arg, ok := directiveArg(line, key); ok && arg != "" {
		return arg, true
	}
	rest, ok := strings.CutPrefix(line, key+"=")
	if !ok {
		return "", false
	}
	value := strings.TrimSpace(rest)
	return value, value != ""
}
