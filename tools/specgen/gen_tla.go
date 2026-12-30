package specgen

import (
	"errors"
	"fmt"
	"go/ast"
	goparser "go/parser"
	"go/token"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

const (
	tlaMaxOutboxLen            = 2
	tlaOutboxMsgLit            = `"msg"`
	tlaNonEmptyID              = "s1"
	tlaNoneSentinel            = "NONE"
	tlaErrSentinel             = "ERR"
	tlaIndent                  = "    "
	tlaStringDomainPreallocCap = 1024
)

var tlaIdentifierPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*$`)

var tlaReservedWords = map[string]bool{
	"ACTION": true, "ASSUME": true, "ASSUMPTION": true, "AXIOM": true,
	"BOOLEAN": true, "BY": true, "CASE": true, "CHOOSE": true,
	"CONSTANT": true, "CONSTANTS": true, "COROLLARY": true, "DEFINE": true,
	"DEFS": true, "DOMAIN": true, "ELSE": true, "ENABLED": true,
	"EXCEPT": true, "EXTENDS": true, "FALSE": true, "FORALL": true,
	"HAVE": true, "HIDE": true, "IF": true, "IN": true,
	"INSTANCE": true, "LAMBDA": true, "LEMMA": true, "LET": true,
	"LOCAL": true, "MODULE": true, "NEW": true, "OBVIOUS": true,
	"OMITTED": true, "ONLY": true, "OTHER": true, "PICK": true,
	"PROOF": true, "PROVE": true, "PROVER": true, "QED": true,
	"RECURSIVE": true, "SF_": true, "STATE": true, "STRING": true,
	"SUBSET": true, "SUFFICES": true, "TAKE": true, "TEMPORAL": true,
	"THEN": true, "THEOREM": true, "TRUE": true, "UNCHANGED": true,
	"UNION": true, "USE": true, "WF_": true, "WITH": true,
	"WITNESS": true,
}

var tlaStandardModuleNames = map[string]bool{
	"Integers": true, "Sequences": true, "FiniteSets": true, "TLC": true,
	"Naturals": true, "Reals": true, "Bags": true, "IOUtils": true,
	"Randomization": true, "RealTime": true,
}

var tlaImportedSymbols = map[string]bool{
	"Len": true, "Seq": true, "Append": true, "Head": true, "Tail": true,
	"SubSeq": true, "SelectSeq": true, "Cardinality": true, "IsFiniteSet": true,
	"Int": true, "Nat": true, "Infinity": true, "Real": true,
	"SortSeq": true, "ToString": true, "Assert": true, "Print": true,
	"PrintT": true, "Trace": true, "Java": true, "Permutations": true,
	"RandomSubset": true, "SetToSeq": true, "FoldLeft": true, "FoldRight": true,
	"Range": true, "Zip": true, "Transpose": true, "TLCGet": true, "TLCSet": true,
	"TLCWait": true, "TLCGetSet": true, "Timer": true, "NotAValue": true, "Nil": true,
}

var tlaHelperOperatorNames = map[string]bool{
	"SetHas": true, "SetPeek": true, "SeqHas": true, "SeqHead": true,
	"SeqTail": true, "SeqPrepend": true, "SeqRemove": true, "MapGet": true,
}

var tlaFixedOperatorNames = map[string]bool{
	"Init": true, "Next": true, "Spec": true, "TypeOK": true, "vars": true,
	"OutboxMsgDom": true, "OutboxAckReminderInvariant": true,
	"DeliverOutboxHead": true, "RunWake": true, "FireReminder": true,
}

var tlaFixedVarNames = map[string]bool{
	"outbox": true, "reminders": true, "sf_wake": true, "inflight": true, "cont": true, "vars": true,
}

func isReservedTLAIdentifier(name string) bool {
	return tlaReservedWords[name] || tlaStandardModuleNames[name] || tlaImportedSymbols[name] ||
		tlaHelperOperatorNames[name] || tlaFixedOperatorNames[name] || tlaFixedVarNames[name]
}

type tlaKind int

const (
	tlaKindUnknown tlaKind = iota
	tlaKindBool
	tlaKindInt
	tlaKindString
	tlaKindEnum
	tlaKindSet
	tlaKindSeq
	tlaKindMap
)

type tlaValueType struct {
	kind     tlaKind
	bound    int
	enumType TypeRef
	elem     *tlaValueType
	key      *tlaValueType
}

func tlaElemType(vt tlaValueType) tlaValueType {
	if vt.elem == nil {
		return tlaValueType{}
	}
	return *vt.elem
}

func tlaKeyType(vt tlaValueType) tlaValueType {
	if vt.key == nil {
		return tlaValueType{}
	}
	return *vt.key
}

func tlaValueTypePtr(vt tlaValueType) *tlaValueType {
	return &vt
}

type tlaDomain struct {
	kind     tlaKind
	expr     string
	zero     string
	sentinel string
	bound    int
	enumType TypeRef
	values   []string
	min      int64
	max      int64
	hasRange bool
}

type tlaTypeHint struct {
	kind     tlaKind
	bound    int
	enumType TypeRef
	elem     *tlaTypeHint
	key      *tlaTypeHint
	values   []string
	min      int64
	max      int64
	hasRange bool
}

type tlaGenerator struct {
	ir                 *ActorSpecIR
	ackName            string
	hasEffectsCut      bool
	hasCont            bool
	hasCustomReminders bool
	vars               []string
	actions            []tlaAction
	allPins            []tlaPin
	wakeTargets        []string
	wakeDomain         []string
	reminderActions    []ActionIR
	reminderDomain     []string
	inflightValues     []string
	contValues         []string
	fieldsByName       map[string]FieldIR
	fieldInits         map[string]string
	helpers            map[string]bool
}

type tlaAction struct {
	action       ActionIR
	segments     []tlaSegment
	pins         []tlaPin
	reqFields    []tlaReqField
	reqState     map[string]string
	reqChoice    map[string]string
	reqHints     map[string]tlaTypeHint
	localHints   map[string]tlaTypeHint
	resultStates []tlaResultState
	hasCuts      bool
}

type tlaSegment struct {
	index          int
	name           string
	stages         []StageIR
	endCutReason   CutReason
	cutStmt        *StmtIR
	hasNext        bool
	isContinuation bool
	prevName       string
	prevCutReason  CutReason
	prevCutStmt    *StmtIR
	bindings       []tlaResultBinding
}

type tlaPin struct {
	local      string
	name       string
	defSeg     int
	lastSeg    int
	domainExpr string
	sentinel   string
	valueType  tlaValueType
}

type tlaReqField struct {
	name       string
	varName    string
	choiceName string
	domainExpr string
	zeroExpr   string
	valueType  tlaValueType
	useState   bool
}

type tlaResultBinding struct {
	localName  string
	tlaName    string
	domainExpr string
	zeroExpr   string
	valueType  tlaValueType
	isError    bool
	stateVar   string
	stateSeg   int
}

type tlaResultState struct {
	name       string
	domainExpr string
	zeroExpr   string
	segIndex   int
}

type tlaBinding struct {
	name       string
	domainExpr string
}

type tlaPath struct {
	guards         []string
	bindings       []tlaBinding
	subst          map[string]string
	entrySubst     map[string]string
	locals         map[string]string
	localTypes     map[string]tlaValueType
	pins           map[string]string
	resultBindings map[string]tlaResultBinding
	reqChoice      map[string]string
	reqState       map[string]string
	returned       bool
	failed         bool
}

type tlaPathResult struct {
	bindings []tlaBinding
	clauses  []string
}

// GenerateTLA renders a validated actor specification as a TLC model and config.
func GenerateTLA(ir *ActorSpecIR) (tlaBytes, cfgBytes []byte, err error) {
	if ir == nil {
		return nil, nil, errors.New("specgen: nil actor spec IR")
	}
	if diags := validateBareRequests(ir); len(diags) > 0 {
		return nil, nil, &ValidationError{Diagnostics: diags}
	}
	if err := validateTLANames(ir); err != nil {
		return nil, nil, err
	}
	gen, err := newTLAGenerator(ir)
	if err != nil {
		return nil, nil, err
	}
	return []byte(gen.renderTLA()), []byte(gen.renderCFG()), nil
}

func newTLAGenerator(ir *ActorSpecIR) (*tlaGenerator, error) {
	gen := &tlaGenerator{
		ir:           ir,
		ackName:      resolveTLAckName(ir),
		fieldsByName: make(map[string]FieldIR, len(ir.ControlFields)),
		fieldInits:   make(map[string]string, len(ir.ControlFields)),
		helpers:      make(map[string]bool),
	}
	for _, field := range ir.ControlFields {
		gen.fieldsByName[field.Name] = field
		initExpr, err := gen.fieldInitExpr(field)
		if err != nil {
			return nil, err
		}
		gen.fieldInits[field.Name] = initExpr
	}
	for _, action := range ir.Actions {
		info, err := gen.buildAction(action)
		if err != nil {
			return nil, err
		}
		gen.actions = append(gen.actions, info)
		gen.allPins = append(gen.allPins, info.pins...)
		for _, seg := range info.segments {
			if seg.endCutReason == CutEffectsCall {
				gen.hasEffectsCut = true
			}
		}
	}
	gen.wakeTargets = collectWakeTargets(ir)
	gen.wakeDomain = sortedUnique(gen.wakeTargets)
	gen.reminderActions = collectReminderActions(ir, gen.ackName)
	gen.hasCustomReminders = len(gen.reminderActions) > 0
	gen.reminderDomain = collectReminderDomain(ir, gen.ackName)
	gen.inflightValues = collectInflightValues(gen.actions)
	gen.contValues = collectContValues(gen.actions)
	gen.hasCont = len(gen.contValues) > 0
	gen.vars = buildTLAVars(ir, gen)
	if err := gen.validateGeneratedNames(); err != nil {
		return nil, err
	}
	if err := gen.validateBuiltins(); err != nil {
		return nil, err
	}
	gen.collectUsedHelpers()
	return gen, nil
}

func resolveTLAckName(ir *ActorSpecIR) string {
	if ir.AckReminderName != "" {
		return ir.AckReminderName
	}
	return actorrt.DefaultAckReminderName
}

func validateTLANames(ir *ActorSpecIR) error {
	if !tlaIdentifierPattern.MatchString(ir.ActorName) || tlaReservedWords[ir.ActorName] {
		return fmt.Errorf("specgen: actor name %q is not a valid TLA+ module identifier", ir.ActorName)
	}
	if tlaStandardModuleNames[ir.ActorName] {
		return fmt.Errorf("specgen: actor name %q conflicts with a standard TLA+ module and would self-extend it", ir.ActorName)
	}
	if tlaImportedSymbols[ir.ActorName] || tlaFixedOperatorNames[ir.ActorName] || tlaHelperOperatorNames[ir.ActorName] {
		return fmt.Errorf("specgen: actor name %q conflicts with a reserved TLA+ symbol", ir.ActorName)
	}
	vars := make(map[string]string)
	for _, field := range ir.ControlFields {
		if err := validateTLAIdentifier(field.Name, "control field"); err != nil {
			return err
		}
		if prev, exists := vars[field.Name]; exists {
			return fmt.Errorf("specgen: control field %q conflicts with %s", field.Name, prev)
		}
		vars[field.Name] = "control field"
	}
	ops := make(map[string]string)
	for _, prop := range ir.Invariants {
		if err := registerTLAOperator(ops, vars, prop.Name, "invariant"); err != nil {
			return err
		}
	}
	for _, prop := range ir.Liveness {
		if err := registerTLAOperator(ops, vars, prop.Name, "liveness property"); err != nil {
			return err
		}
	}
	for _, action := range ir.Actions {
		if err := registerTLAOperator(ops, vars, action.Name, "action"); err != nil {
			return err
		}
	}
	return nil
}

func validateTLAIdentifier(name, kind string) error {
	if !tlaIdentifierPattern.MatchString(name) || isReservedTLAIdentifier(name) {
		return fmt.Errorf("specgen: %s %q is not a valid TLA+ identifier (reserved or imported symbol)", kind, name)
	}
	return nil
}

func registerTLAOperator(ops, vars map[string]string, name, kind string) error {
	if err := validateTLAIdentifier(name, kind); err != nil {
		return err
	}
	if prev, exists := vars[name]; exists {
		return fmt.Errorf("specgen: %s %q conflicts with %s of the same name", kind, name, prev)
	}
	if prev, exists := ops[name]; exists {
		return fmt.Errorf("specgen: %s %q conflicts with %s", kind, name, prev)
	}
	ops[name] = kind
	return nil
}

func (g *tlaGenerator) validateGeneratedNames() error {
	vars := make(map[string]bool, len(g.vars))
	for _, field := range g.ir.ControlFields {
		vars[field.Name] = true
	}
	for _, name := range []string{"outbox", "reminders", "sf_wake"} {
		vars[name] = true
	}
	if g.hasCont {
		vars["cont"] = true
	}
	if g.hasEffectsCut {
		vars["inflight"] = true
	}
	ops := make(map[string]bool)
	for name := range tlaFixedOperatorNames {
		ops[name] = true
	}
	for name := range tlaHelperOperatorNames {
		ops[name] = true
	}
	for _, prop := range g.ir.Invariants {
		ops[prop.Name] = true
	}
	for _, prop := range g.ir.Liveness {
		ops[prop.Name] = true
	}
	boundNames := make(map[string]bool)
	for _, info := range g.actions {
		if err := g.claimActionNames(info, vars, ops, boundNames); err != nil {
			return err
		}
	}
	return nil
}

func (g *tlaGenerator) claimActionNames(info tlaAction, vars, ops, boundNames map[string]bool) error {
	for _, rf := range info.reqFields {
		if rf.useState {
			if err := claimGeneratedVar(vars, ops, rf.varName); err != nil {
				return err
			}
		}
		if err := claimBoundName(boundNames, vars, ops, rf.choiceName); err != nil {
			return err
		}
	}
	for _, rs := range info.resultStates {
		if err := claimGeneratedVar(vars, ops, rs.name); err != nil {
			return err
		}
	}
	for _, seg := range info.segments {
		if err := g.claimSegmentNames(seg, vars, ops, boundNames); err != nil {
			return err
		}
	}
	for _, pin := range info.pins {
		if err := claimGeneratedVar(vars, ops, pin.name); err != nil {
			return err
		}
	}
	return nil
}

func (g *tlaGenerator) claimSegmentNames(seg tlaSegment, vars, ops, boundNames map[string]bool) error {
	if err := claimGeneratedOperator(ops, vars, seg.name); err != nil {
		return err
	}
	for _, b := range seg.bindings {
		if err := claimBoundName(boundNames, vars, ops, b.tlaName); err != nil {
			return err
		}
	}
	return nil
}

func claimGeneratedVar(vars, ops map[string]bool, name string) error {
	if !tlaIdentifierPattern.MatchString(name) || tlaReservedWords[name] || tlaStandardModuleNames[name] ||
		tlaImportedSymbols[name] || tlaHelperOperatorNames[name] || tlaFixedOperatorNames[name] {
		return fmt.Errorf("specgen: generated variable %q is not a valid TLA+ identifier", name)
	}
	if vars != nil && vars[name] {
		return fmt.Errorf("specgen: duplicate generated TLA+ variable %q", name)
	}
	if ops != nil && ops[name] {
		return fmt.Errorf("specgen: generated variable %q conflicts with a TLA+ operator", name)
	}
	if vars != nil {
		vars[name] = true
	}
	return nil
}

func claimGeneratedOperator(ops, vars map[string]bool, name string) error {
	if !tlaIdentifierPattern.MatchString(name) || isReservedTLAIdentifier(name) {
		return fmt.Errorf("specgen: generated TLA+ operator %q is not a valid identifier", name)
	}
	if vars[name] {
		return fmt.Errorf("specgen: generated TLA+ operator %q conflicts with a variable", name)
	}
	if ops[name] {
		return fmt.Errorf("specgen: duplicate generated TLA+ operator %q", name)
	}
	ops[name] = true
	return nil
}

func claimBoundName(boundNames, vars, ops map[string]bool, name string) error {
	if !tlaIdentifierPattern.MatchString(name) || isReservedTLAIdentifier(name) {
		return fmt.Errorf("specgen: generated bound variable %q is not a valid TLA+ identifier", name)
	}
	if vars[name] || ops[name] || boundNames[name] {
		return fmt.Errorf("specgen: generated bound variable %q conflicts with another TLA+ declaration", name)
	}
	boundNames[name] = true
	return nil
}

func (g *tlaGenerator) buildAction(action ActionIR) (tlaAction, error) {
	segments := buildTLASegments(action)
	info := tlaAction{
		action:   action,
		segments: segments,
		hasCuts:  len(segments) > 1,
	}
	if err := g.buildReqFields(&info); err != nil {
		return tlaAction{}, err
	}
	if info.hasCuts {
		pins, err := g.buildTLAPins(segments, info)
		if err != nil {
			return tlaAction{}, err
		}
		info.pins = pins
	}
	if err := g.buildEffectsBindings(&info); err != nil {
		return tlaAction{}, err
	}
	return info, nil
}

func buildTLASegments(action ActionIR) []tlaSegment {
	segments := make([]tlaSegment, 0, len(action.Stages)+1)
	for i, stage := range action.Stages {
		if i > 0 && segments[len(segments)-1].endCutReason != CutEffectsCall && isPureReturnStage(stage) {
			continue
		}
		segments = append(segments, tlaSegment{
			index:        len(segments),
			stages:       []StageIR{stage},
			endCutReason: stage.CutReason,
			cutStmt:      stage.CutStmt,
		})
	}
	if len(segments) == 0 {
		segments = append(segments, tlaSegment{index: 0, endCutReason: CutEndOfTurn})
	}
	if segments[len(segments)-1].endCutReason == CutEffectsCall {
		segments = append(segments, tlaSegment{
			index:        len(segments),
			endCutReason: CutEndOfTurn,
		})
	}
	for i := range segments {
		if len(segments) == 1 {
			segments[i].name = action.Name
		} else {
			segments[i].name = fmt.Sprintf("%s_S%d", action.Name, i)
		}
	}
	for i := range segments {
		if i > 0 {
			segments[i].isContinuation = true
			segments[i].prevName = segments[i-1].name
			segments[i].prevCutReason = segments[i-1].endCutReason
			segments[i].prevCutStmt = segments[i-1].cutStmt
		}
		segments[i].hasNext = i+1 < len(segments)
	}
	return segments
}

func isPureReturnStage(stage StageIR) bool {
	if stage.CutStmt != nil || stage.CutReason != CutEndOfTurn || len(stage.Stmts) != 1 {
		return false
	}
	return stage.Stmts[0].Kind == StmtReturn
}

func (g *tlaGenerator) buildReqFields(info *tlaAction) error {
	localHints := make(map[string]tlaTypeHint)
	reqHints := make(map[string]tlaTypeHint)
	reqValues := make(map[string][]string)
	reqNames := make(map[string]bool)
	if err := g.analyzeReqHints(info, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	info.reqHints = reqHints
	info.localHints = localHints
	info.reqState = make(map[string]string, len(reqNames))
	info.reqChoice = make(map[string]string, len(reqNames))
	return g.finalizeReqFields(info, reqHints, reqValues, reqNames)
}

func (g *tlaGenerator) analyzeReqHints(info *tlaAction, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	for pass := 0; pass < 4; pass++ {
		for _, stage := range info.action.Stages {
			if err := g.walkStmtHints(stage.Stmts, localHints, reqHints, reqValues, reqNames); err != nil {
				return fmt.Errorf("specgen: analyze request fields for action %q: %w", info.action.Name, err)
			}
		}
		for _, stage := range info.action.Stages {
			if err := g.mergeReqLocalHints(stage.Stmts, localHints, reqHints); err != nil {
				return fmt.Errorf("specgen: analyze request fields for action %q: %w", info.action.Name, err)
			}
		}
	}
	return nil
}

func (g *tlaGenerator) mergeReqLocalHints(stmts []StmtIR, localHints, reqHints map[string]tlaTypeHint) error {
	var mergeErr error
	walkRenderedStmts(stmts, func(stmt StmtIR) {
		if mergeErr != nil || stmt.Kind != StmtLocalVar {
			return
		}
		mergeErr = mergeReqLocalVarHint(stmt, localHints, reqHints)
	})
	return mergeErr
}

func mergeReqLocalVarHint(stmt StmtIR, localHints, reqHints map[string]tlaTypeHint) error {
	arg := stmt.Value
	if arg.Kind == ExprCall && arg.FuncName == "PinID" && len(arg.Args) == 1 {
		arg = arg.Args[0]
	}
	switch arg.Kind {
	case ExprReqField:
		if h := localHints[stmt.VarName]; h.kind != tlaKindUnknown {
			dst := reqHints[arg.Name]
			if err := mergeHint(&dst, h); err != nil {
				return err
			}
			reqHints[arg.Name] = dst
		}
		if h := reqHints[arg.Name]; h.kind != tlaKindUnknown {
			dst := localHints[stmt.VarName]
			if err := mergeHint(&dst, h); err != nil {
				return err
			}
			localHints[stmt.VarName] = dst
		}
	case ExprLocalVar:
		if h := localHints[stmt.VarName]; h.kind != tlaKindUnknown {
			dst := localHints[arg.Name]
			if err := mergeHint(&dst, h); err != nil {
				return err
			}
			localHints[arg.Name] = dst
		}
		if h := localHints[arg.Name]; h.kind != tlaKindUnknown {
			dst := localHints[stmt.VarName]
			if err := mergeHint(&dst, h); err != nil {
				return err
			}
			localHints[stmt.VarName] = dst
		}
	}
	return nil
}

func (g *tlaGenerator) finalizeReqFields(info *tlaAction, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	names := make([]string, 0, len(reqNames))
	for name := range reqNames {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		hint := reqHints[name]
		if hint.kind == tlaKindUnknown {
			return fmt.Errorf("specgen: cannot infer a finite type for request field %q in action %q", name, info.action.Name)
		}
		if hint.kind == tlaKindSet || hint.kind == tlaKindSeq || hint.kind == tlaKindMap {
			return fmt.Errorf("specgen: request field %q in action %q has unsupported collection type", name, info.action.Name)
		}
		domainExpr, zeroExpr, vt, err := g.domainFromHint(hint, reqValues[name])
		if err != nil {
			return fmt.Errorf("specgen: request field %q in action %q: %w", name, info.action.Name, err)
		}
		varName := "req_" + info.action.Name + "_" + name
		choiceName := varName + "_v"
		info.reqFields = append(info.reqFields, tlaReqField{
			name:       name,
			varName:    varName,
			choiceName: choiceName,
			domainExpr: domainExpr,
			zeroExpr:   zeroExpr,
			valueType:  vt,
			useState:   info.hasCuts,
		})
		info.reqChoice[name] = choiceName
		if info.hasCuts {
			info.reqState[name] = varName
		}
	}
	return nil
}

func (g *tlaGenerator) walkStmtHints(stmts []StmtIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	for _, stmt := range stmts {
		if err := g.walkSingleStmtHints(stmt, localHints, reqHints, reqValues, reqNames); err != nil {
			return err
		}
	}
	return nil
}

func (g *tlaGenerator) walkSingleStmtHints(stmt StmtIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	switch stmt.Kind {
	case StmtRequire, StmtBranchRequire, StmtIf:
		return g.walkControlStmtHints(stmt, localHints, reqHints, reqValues, reqNames)
	case StmtAssignCtrl:
		expected := tlaTypeHint{}
		if field, ok := g.fieldsByName[stmt.Field]; ok {
			expected = g.fieldTypeHint(field)
		}
		return g.walkExprHints(&stmt.Value, expected, localHints, reqHints, reqValues, reqNames)
	case StmtSetAdd, StmtSetDel:
		expected := tlaTypeHint{}
		if field, ok := g.fieldsByName[stmt.Field]; ok {
			expected = g.fieldElemHint(field)
		}
		return g.walkExprHints(&stmt.Value, expected, localHints, reqHints, reqValues, reqNames)
	case StmtMapSet:
		field, ok := g.fieldsByName[stmt.Field]
		if !ok {
			return nil
		}
		if err := g.walkExprHints(&stmt.Key, g.typeRefHint(field.KeyType), localHints, reqHints, reqValues, reqNames); err != nil {
			return err
		}
		return g.walkExprHints(&stmt.Value, g.fieldElemHint(field), localHints, reqHints, reqValues, reqNames)
	case StmtMapDel:
		field, ok := g.fieldsByName[stmt.Field]
		if !ok {
			return nil
		}
		return g.walkExprHints(&stmt.Key, g.typeRefHint(field.KeyType), localHints, reqHints, reqValues, reqNames)
	case StmtLocalVar:
		return g.walkLocalVarStmtHints(stmt, localHints, reqHints, reqValues, reqNames)
	case StmtDomainEvalSwitch:
		for _, c := range stmt.Cases {
			if err := g.walkStmtHints(c.Body, localHints, reqHints, reqValues, reqNames); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *tlaGenerator) walkControlStmtHints(stmt StmtIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	if err := g.walkExprHints(&stmt.Cond, tlaTypeHint{kind: tlaKindBool}, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	if stmt.Kind != StmtIf {
		return nil
	}
	if err := g.walkStmtHints(stmt.Then, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	return g.walkStmtHints(stmt.Else, localHints, reqHints, reqValues, reqNames)
}

func (g *tlaGenerator) walkLocalVarStmtHints(stmt StmtIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	if err := g.walkExprHints(&stmt.Value, tlaTypeHint{}, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	if h := g.exprHint(&stmt.Value, localHints, reqHints); h.kind != tlaKindUnknown {
		dst := localHints[stmt.VarName]
		if err := mergeHint(&dst, h); err != nil {
			return err
		}
		localHints[stmt.VarName] = dst
	}
	return nil
}

func (g *tlaGenerator) walkExprHints(expr *ExprIR, expected tlaTypeHint, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	if expr == nil {
		return nil
	}
	switch expr.Kind {
	case ExprReqField:
		return walkReqFieldHint(expr, expected, reqHints, reqValues, reqNames)
	case ExprLocalVar:
		return walkLocalVarHint(expr, expected, localHints)
	case ExprUnary:
		return g.walkUnaryHints(expr, localHints, reqHints, reqValues, reqNames)
	case ExprBinary:
		return g.walkBinaryHints(expr, localHints, reqHints, reqValues, reqNames)
	case ExprCall:
		return g.walkCallHints(expr, expected, localHints, reqHints, reqValues, reqNames)
	}
	return nil
}

func walkReqFieldHint(expr *ExprIR, expected tlaTypeHint, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	if expr.Name == "" {
		return nil
	}
	reqNames[expr.Name] = true
	if expected.kind == tlaKindUnknown {
		return nil
	}
	dst := reqHints[expr.Name]
	if err := mergeHint(&dst, expected); err != nil {
		return err
	}
	reqHints[expr.Name] = dst
	if expected.kind == tlaKindString {
		reqValues[expr.Name] = append(reqValues[expr.Name], expected.values...)
	}
	return nil
}

func walkLocalVarHint(expr *ExprIR, expected tlaTypeHint, localHints map[string]tlaTypeHint) error {
	if expected.kind == tlaKindUnknown {
		return nil
	}
	dst := localHints[expr.Name]
	if err := mergeHint(&dst, expected); err != nil {
		return err
	}
	localHints[expr.Name] = dst
	return nil
}

func (g *tlaGenerator) walkUnaryHints(expr *ExprIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	switch expr.Op {
	case "!":
		return g.walkExprHints(expr.Left, tlaTypeHint{kind: tlaKindBool}, localHints, reqHints, reqValues, reqNames)
	case "-":
		return g.walkExprHints(expr.Left, tlaTypeHint{kind: tlaKindInt}, localHints, reqHints, reqValues, reqNames)
	default:
		return g.walkExprHints(expr.Left, tlaTypeHint{}, localHints, reqHints, reqValues, reqNames)
	}
}

func (g *tlaGenerator) walkBinaryHints(expr *ExprIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	switch expr.Op {
	case "==", "!=", "<", ">", "<=", ">=":
		return g.walkComparisonHints(expr, localHints, reqHints, reqValues, reqNames)
	case "&&", "||", "=>":
		return g.walkBinaryPairHints(expr, tlaKindBool, localHints, reqHints, reqValues, reqNames)
	case "+", "-", "*", "/", "%":
		return g.walkBinaryPairHints(expr, tlaKindInt, localHints, reqHints, reqValues, reqNames)
	default:
		return g.walkBinaryPairHints(expr, tlaKindUnknown, localHints, reqHints, reqValues, reqNames)
	}
}

func (g *tlaGenerator) walkComparisonHints(expr *ExprIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	leftHint := g.exprHint(expr.Left, localHints, reqHints)
	rightHint := g.exprHint(expr.Right, localHints, reqHints)
	if err := g.walkExprHints(expr.Right, leftHint, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	return g.walkExprHints(expr.Left, rightHint, localHints, reqHints, reqValues, reqNames)
}

func (g *tlaGenerator) walkBinaryPairHints(expr *ExprIR, kind tlaKind, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	expected := tlaTypeHint{kind: kind}
	if err := g.walkExprHints(expr.Left, expected, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	return g.walkExprHints(expr.Right, expected, localHints, reqHints, reqValues, reqNames)
}

func (g *tlaGenerator) walkCallHints(expr *ExprIR, expected tlaTypeHint, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	switch expr.FuncName {
	case "PinID":
		if len(expr.Args) == 1 {
			return g.walkExprHints(&expr.Args[0], expected, localHints, reqHints, reqValues, reqNames)
		}
	case "SetHas":
		return g.walkContainerItemHints(expr, 0, 1, localHints, reqHints, reqValues, reqNames)
	case "SeqHas", "SeqAppend", "SeqRemove":
		return g.walkContainerItemHints(expr, 0, 1, localHints, reqHints, reqValues, reqNames)
	case "SeqPrepend":
		return g.walkContainerItemHints(expr, 1, 0, localHints, reqHints, reqValues, reqNames)
	case "MapGet":
		return g.walkMapGetHints(expr, localHints, reqHints, reqValues, reqNames)
	case "Implies":
		if len(expr.Args) == 2 {
			return g.walkBinaryPairHints(&ExprIR{Left: &expr.Args[0], Right: &expr.Args[1]}, tlaKindBool, localHints, reqHints, reqValues, reqNames)
		}
	}
	for i := range expr.Args {
		if err := g.walkExprHints(&expr.Args[i], tlaTypeHint{}, localHints, reqHints, reqValues, reqNames); err != nil {
			return err
		}
	}
	return nil
}

func (g *tlaGenerator) walkContainerItemHints(expr *ExprIR, containerIndex, itemIndex int, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	if len(expr.Args) != 2 {
		return nil
	}
	containerHint := g.exprHint(&expr.Args[containerIndex], localHints, reqHints)
	if err := g.walkExprHints(&expr.Args[containerIndex], tlaTypeHint{}, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	itemHint := tlaTypeHint{}
	if containerHint.elem != nil {
		itemHint = *containerHint.elem
	}
	return g.walkExprHints(&expr.Args[itemIndex], itemHint, localHints, reqHints, reqValues, reqNames)
}

func (g *tlaGenerator) walkMapGetHints(expr *ExprIR, localHints, reqHints map[string]tlaTypeHint, reqValues map[string][]string, reqNames map[string]bool) error {
	if len(expr.Args) != 2 {
		return nil
	}
	mapHint := g.exprHint(&expr.Args[0], localHints, reqHints)
	if err := g.walkExprHints(&expr.Args[0], tlaTypeHint{}, localHints, reqHints, reqValues, reqNames); err != nil {
		return err
	}
	keyHint := tlaTypeHint{}
	if mapHint.key != nil {
		keyHint = *mapHint.key
	}
	return g.walkExprHints(&expr.Args[1], keyHint, localHints, reqHints, reqValues, reqNames)
}

func (g *tlaGenerator) exprHint(expr *ExprIR, localHints, reqHints map[string]tlaTypeHint) tlaTypeHint {
	if expr == nil {
		return tlaTypeHint{}
	}
	switch expr.Kind {
	case ExprLitString:
		return tlaTypeHint{kind: tlaKindString, bound: 1, values: []string{expr.StrVal}}
	case ExprLitBool:
		return tlaTypeHint{kind: tlaKindBool}
	case ExprLitInt:
		return tlaTypeHint{kind: tlaKindInt, min: expr.IntVal, max: expr.IntVal, hasRange: true}
	case ExprLitNil:
		return tlaTypeHint{kind: tlaKindString, values: []string{tlaNoneSentinel}}
	case ExprEnumConst:
		return tlaTypeHint{kind: tlaKindEnum, enumType: expr.EnumType, values: []string{expr.EnumValue}}
	case ExprCtrlField:
		if field, ok := g.fieldsByName[expr.Name]; ok {
			return g.fieldTypeHint(field)
		}
	case ExprReqField:
		return reqHints[expr.Name]
	case ExprLocalVar:
		return localHints[expr.Name]
	case ExprUnary:
		if expr.Op == "!" {
			return tlaTypeHint{kind: tlaKindBool}
		}
		if expr.Op == "-" {
			return tlaTypeHint{kind: tlaKindInt}
		}
	case ExprBinary:
		if tlaBinaryProducesBool(expr.Op) {
			return tlaTypeHint{kind: tlaKindBool}
		}
		if expr.Op == "+" || expr.Op == "-" || expr.Op == "*" || expr.Op == "/" || expr.Op == "%" {
			return tlaTypeHint{kind: tlaKindInt}
		}
	case ExprCall:
		return g.builtinReturnHint(expr, localHints, reqHints)
	case ExprDomainResp:
		return g.typeRefHint(expr.TypeArg)
	}
	return tlaTypeHint{}
}

func (g *tlaGenerator) builtinReturnHint(expr *ExprIR, localHints, reqHints map[string]tlaTypeHint) tlaTypeHint {
	switch expr.FuncName {
	case "PinID":
		if len(expr.Args) == 1 {
			return g.exprHint(&expr.Args[0], localHints, reqHints)
		}
	case "SetHas", "SeqHas", "OutboxEmpty", "Implies":
		return tlaTypeHint{kind: tlaKindBool}
	case "SetLen", "SeqLen":
		return tlaTypeHint{kind: tlaKindInt}
	case "SetPeek":
		return g.builtinElemReturnHint(expr, true, localHints, reqHints)
	case "SeqHead":
		return g.builtinElemReturnHint(expr, false, localHints, reqHints)
	case "SeqTail", "SeqRemove":
		if len(expr.Args) >= 1 {
			return g.exprHint(&expr.Args[0], localHints, reqHints)
		}
	case "SeqAppend":
		return g.builtinSeqGrowReturnHint(expr, 0, localHints, reqHints)
	case "SeqPrepend":
		return g.builtinSeqGrowReturnHint(expr, 1, localHints, reqHints)
	case "MapGet":
		return g.builtinMapGetReturnHint(expr, localHints, reqHints)
	}
	return tlaTypeHint{}
}

func (g *tlaGenerator) builtinElemReturnHint(expr *ExprIR, requireContainer bool, localHints, reqHints map[string]tlaTypeHint) tlaTypeHint {
	if len(expr.Args) != 1 {
		return tlaTypeHint{}
	}
	h := g.exprHint(&expr.Args[0], localHints, reqHints)
	if requireContainer && h.kind != tlaKindSet && h.kind != tlaKindSeq {
		return tlaTypeHint{}
	}
	if h.elem == nil {
		return tlaTypeHint{}
	}
	return *h.elem
}

func (g *tlaGenerator) builtinSeqGrowReturnHint(expr *ExprIR, seqIndex int, localHints, reqHints map[string]tlaTypeHint) tlaTypeHint {
	if len(expr.Args) != 2 {
		return tlaTypeHint{}
	}
	h := g.exprHint(&expr.Args[seqIndex], localHints, reqHints)
	if h.kind == tlaKindSeq {
		h.bound++
		return h
	}
	return tlaTypeHint{}
}

func (g *tlaGenerator) builtinMapGetReturnHint(expr *ExprIR, localHints, reqHints map[string]tlaTypeHint) tlaTypeHint {
	if len(expr.Args) != 2 {
		return tlaTypeHint{}
	}
	if h := g.exprHint(&expr.Args[0], localHints, reqHints); h.elem != nil {
		return *h.elem
	}
	return tlaTypeHint{}
}

func (g *tlaGenerator) fieldTypeHint(field FieldIR) tlaTypeHint {
	switch field.Kind {
	case FieldSet:
		elem := g.fieldElemHint(field)
		return tlaTypeHint{kind: tlaKindSet, bound: fieldBound(field), elem: &elem}
	case FieldSeq:
		elem := g.fieldElemHint(field)
		return tlaTypeHint{kind: tlaKindSeq, bound: fieldBound(field), elem: &elem}
	case FieldMap:
		key := g.boundedRefHint(field.KeyType, fieldBound(field))
		val := g.fieldElemHint(field)
		return tlaTypeHint{kind: tlaKindMap, bound: fieldBound(field), key: &key, elem: &val}
	}
	if fieldIsBool(field) {
		return tlaTypeHint{kind: tlaKindBool}
	}
	if fieldIsInt(field) {
		return tlaTypeHint{kind: tlaKindInt, min: 0, max: int64(fieldBound(field)), hasRange: true}
	}
	if enum, ok := g.findEnumField(field); ok {
		return tlaTypeHint{kind: tlaKindEnum, enumType: enum.Type}
	}
	return tlaTypeHint{kind: tlaKindString, bound: fieldBound(field)}
}

func (g *tlaGenerator) fieldElemHint(field FieldIR) tlaTypeHint {
	return g.boundedRefHint(field.ElemType, fieldBound(field))
}

func (g *tlaGenerator) boundedRefHint(ref TypeRef, bound int) tlaTypeHint {
	h := g.typeRefHint(ref)
	switch h.kind {
	case tlaKindInt:
		h.min = 0
		h.max = max(h.max, int64(max(bound, 1)))
		h.hasRange = true
	case tlaKindString:
		h.bound = max(h.bound, bound)
	}
	return h
}

func (g *tlaGenerator) typeRefHint(ref TypeRef) tlaTypeHint {
	if typeIsBool(ref) {
		return tlaTypeHint{kind: tlaKindBool}
	}
	if typeIsInt(ref) {
		return tlaTypeHint{kind: tlaKindInt, min: 0, max: 1, hasRange: true}
	}
	if _, ok := findEnum(g.ir.Enums, ref); ok {
		return tlaTypeHint{kind: tlaKindEnum, enumType: ref}
	}
	return tlaTypeHint{kind: tlaKindString, bound: 1}
}

func mergeHint(dst *tlaTypeHint, src tlaTypeHint) error {
	if src.kind == tlaKindUnknown {
		return nil
	}
	if dst.kind == tlaKindUnknown {
		*dst = cloneHint(src)
		return nil
	}
	if dst.kind != src.kind {
		return fmt.Errorf("incompatible inferred types %v and %v", dst.kind, src.kind)
	}
	if src.bound > dst.bound {
		dst.bound = src.bound
	}
	dst.values = sortedUnique(append(append([]string{}, dst.values...), src.values...))
	if src.hasRange {
		if !dst.hasRange {
			dst.min, dst.max, dst.hasRange = src.min, src.max, true
		} else {
			if src.min < dst.min {
				dst.min = src.min
			}
			if src.max > dst.max {
				dst.max = src.max
			}
		}
	}
	if src.enumType.Name != "" && dst.enumType.Name == "" {
		dst.enumType = src.enumType
	}
	if src.elem != nil {
		if dst.elem == nil {
			dst.elem = cloneHintPtr(src.elem)
		} else if err := mergeHint(dst.elem, *src.elem); err != nil {
			return err
		}
	}
	if src.key != nil {
		if dst.key == nil {
			dst.key = cloneHintPtr(src.key)
		} else if err := mergeHint(dst.key, *src.key); err != nil {
			return err
		}
	}
	return nil
}

func cloneHint(h tlaTypeHint) tlaTypeHint {
	out := h
	out.values = append([]string{}, h.values...)
	out.elem = cloneHintPtr(h.elem)
	out.key = cloneHintPtr(h.key)
	return out
}

func cloneHintPtr(h *tlaTypeHint) *tlaTypeHint {
	if h == nil {
		return nil
	}
	c := cloneHint(*h)
	return &c
}

func (g *tlaGenerator) domainFromHint(hint tlaTypeHint, extraValues []string) (domainExpr, zeroExpr string, vt tlaValueType, err error) {
	switch hint.kind {
	case tlaKindBool:
		return "BOOLEAN", "FALSE", tlaValueType{kind: tlaKindBool}, nil
	case tlaKindInt:
		minVal, maxVal := int64(0), int64(1)
		if hint.hasRange {
			minVal, maxVal = hint.min, hint.max
		}
		minVal, maxVal = clampIntInterval(minVal, maxVal)
		return tlaIntIntervalDomain(minVal, maxVal), "0", tlaValueType{kind: tlaKindInt, bound: int(maxVal)}, nil
	case tlaKindString:
		bound := hint.bound
		if bound < 1 {
			bound = 1
		}
		values := stringScalarDomain(bound)
		values = append(values, hint.values...)
		values = append(values, extraValues...)
		return tlaStringSet(values), `""`, tlaValueType{kind: tlaKindString, bound: bound}, nil
	case tlaKindEnum:
		enum, ok := findEnum(g.ir.Enums, hint.enumType)
		if !ok {
			return "", "", tlaValueType{}, fmt.Errorf("unknown enum type %q", hint.enumType.Name)
		}
		values := append([]string{""}, enumLiterals(enum)...)
		values = append(values, hint.values...)
		return tlaStringSet(values), `""`, tlaValueType{kind: tlaKindEnum, enumType: hint.enumType}, nil
	default:
		return "", "", tlaValueType{}, fmt.Errorf("unsupported request/result type kind %d", hint.kind)
	}
}

func clampIntInterval(minVal, maxVal int64) (int64, int64) {
	if minVal > 0 {
		minVal = 0
	}
	if maxVal < 0 {
		maxVal = 0
	}
	if maxVal < minVal {
		maxVal = minVal
	}
	return minVal, maxVal
}

func tlaIntIntervalDomain(minVal, maxVal int64) string {
	minVal, maxVal = clampIntInterval(minVal, maxVal)
	if minVal == maxVal {
		return fmt.Sprintf("{%d}", minVal)
	}
	return fmt.Sprintf("%d..%d", minVal, maxVal)
}

func (g *tlaGenerator) buildEffectsBindings(info *tlaAction) error {
	for i := range info.segments {
		seg := &info.segments[i]
		if !seg.isContinuation || seg.prevCutReason != CutEffectsCall || seg.prevCutStmt == nil {
			continue
		}
		cut := seg.prevCutStmt
		seg.bindings = nil
		if cut.HasError {
			binding := tlaResultBinding{
				localName:  "err",
				tlaName:    "res_" + seg.name + "_err",
				domainExpr: fmt.Sprintf("{%s, %s}", tlaQuote(tlaNoneSentinel), tlaQuote(tlaErrSentinel)),
				zeroExpr:   tlaQuote(tlaNoneSentinel),
				valueType:  tlaValueType{kind: tlaKindString},
				isError:    true,
			}
			if lastSeg := lastLocalUse(info, "err", seg.index); lastSeg > seg.index {
				binding.stateVar = "res_" + info.action.Name + "_S" + strconv.Itoa(seg.index) + "_err"
				binding.stateSeg = seg.index
				info.resultStates = append(info.resultStates, tlaResultState{
					name:       binding.stateVar,
					domainExpr: binding.domainExpr,
					zeroExpr:   binding.zeroExpr,
					segIndex:   seg.index,
				})
			}
			seg.bindings = append(seg.bindings, binding)
		}
		if cut.VarName != "" && cut.VarName != "_" {
			lastSeg := lastLocalUse(info, cut.VarName, seg.index)
			if lastSeg >= seg.index {
				hint := info.localHints[cut.VarName]
				if hint.kind == tlaKindUnknown {
					return fmt.Errorf("specgen: cannot infer a finite type for effects result %q in action %q", cut.VarName, info.action.Name)
				}
				domainExpr, zeroExpr, vt, err := g.domainFromHint(hint, nil)
				if err != nil {
					return fmt.Errorf("specgen: effects result %q in action %q: %w", cut.VarName, info.action.Name, err)
				}
				binding := tlaResultBinding{
					localName:  cut.VarName,
					tlaName:    "res_" + seg.name + "_val_" + cut.VarName,
					domainExpr: domainExpr,
					zeroExpr:   zeroExpr,
					valueType:  vt,
				}
				if lastSeg > seg.index {
					binding.stateVar = "res_" + info.action.Name + "_S" + strconv.Itoa(seg.index) + "_" + cut.VarName
					binding.stateSeg = seg.index
					info.resultStates = append(info.resultStates, tlaResultState{
						name:       binding.stateVar,
						domainExpr: binding.domainExpr,
						zeroExpr:   binding.zeroExpr,
						segIndex:   seg.index,
					})
				}
				seg.bindings = append(seg.bindings, binding)
			}
		}
	}
	return nil
}

func lastLocalUse(info *tlaAction, name string, fromSeg int) int {
	last := fromSeg - 1
	for _, seg := range info.segments {
		if seg.index < fromSeg {
			continue
		}
		for _, stage := range seg.stages {
			walkRenderedExprs(stage.Stmts, func(expr ExprIR) {
				if expr.Kind == ExprLocalVar && expr.Name == name {
					if seg.index > last {
						last = seg.index
					}
				}
			})
		}
	}
	return last
}

func (g *tlaGenerator) buildTLAPins(segments []tlaSegment, info tlaAction) ([]tlaPin, error) {
	defSeg := make(map[string]int)
	defExprs := make(map[string][]ExprIR)
	order := make([]string, 0)
	for si := range segments {
		for _, stage := range segments[si].stages {
			walkRenderedStmts(stage.Stmts, func(stmt StmtIR) {
				if stmt.Kind != StmtLocalVar || !stmt.IsPinned {
					return
				}
				if _, exists := defSeg[stmt.VarName]; !exists {
					order = append(order, stmt.VarName)
					defSeg[stmt.VarName] = si
				}
				defExprs[stmt.VarName] = append(defExprs[stmt.VarName], stmt.Value)
			})
		}
	}
	lastSeg := make(map[string]int, len(order))
	for _, name := range order {
		lastSeg[name] = defSeg[name]
	}
	for si := range segments {
		for _, stage := range segments[si].stages {
			walkRenderedExprs(stage.Stmts, func(expr ExprIR) {
				if expr.Kind != ExprLocalVar {
					return
				}
				if _, ok := defSeg[expr.Name]; ok && si > lastSeg[expr.Name] {
					lastSeg[expr.Name] = si
				}
			})
		}
	}
	sort.Strings(order)
	pins := make([]tlaPin, 0, len(order))
	for _, local := range order {
		domain, err := g.pinDomain(defExprs[local], info)
		if err != nil {
			return nil, fmt.Errorf("specgen: pinned local %q in action %q: %w", local, info.action.Name, err)
		}
		pins = append(pins, tlaPin{
			local:      local,
			name:       "pin_" + segments[0].actionName() + "_" + local,
			defSeg:     defSeg[local],
			lastSeg:    lastSeg[local],
			domainExpr: domain.expr,
			sentinel:   domain.sentinel,
			valueType:  tlaValueType{kind: domain.kind, bound: domain.bound, enumType: domain.enumType},
		})
	}
	return pins, nil
}

func (g *tlaGenerator) pinDomain(exprs []ExprIR, info tlaAction) (tlaDomain, error) {
	if len(exprs) == 0 {
		return tlaDomain{kind: tlaKindString, expr: `{"", "s1"}`, zero: `""`, sentinel: `""`}, nil
	}
	var merged tlaValueType
	for i := range exprs {
		vt := g.inferExprType(&exprs[i], nil, info)
		if vt.kind == tlaKindUnknown {
			continue
		}
		switch {
		case merged.kind == tlaKindUnknown:
			merged = vt
		case merged.kind != vt.kind:
			return tlaDomain{}, fmt.Errorf("incompatible pinned value types %v and %v", merged.kind, vt.kind)
		case vt.bound > merged.bound:
			merged.bound = vt.bound
		}
	}
	if merged.kind == tlaKindUnknown {
		merged = tlaValueType{kind: tlaKindString, bound: 1}
	}
	switch merged.kind {
	case tlaKindInt:
		minVal, maxVal, found := int64(0), int64(0), false
		for i := range exprs {
			lo, hi, ok := g.intInterval(&exprs[i], info)
			if !ok {
				continue
			}
			if !found {
				minVal, maxVal, found = lo, hi, true
				continue
			}
			minVal, maxVal = min(minVal, lo), max(maxVal, hi)
		}
		if !found {
			minVal, maxVal = 0, int64(max(merged.bound, 1))
		}
		minVal, maxVal = clampIntInterval(minVal, maxVal)
		return tlaDomain{
			kind: tlaKindInt, expr: tlaIntIntervalDomain(minVal, maxVal), zero: "0", sentinel: "0",
			min: minVal, max: maxVal, hasRange: true,
		}, nil
	case tlaKindString:
		bound := max(merged.bound, 1)
		values := stringScalarDomain(bound)
		for i := range exprs {
			values = append(values, g.collectStringLiterals(&exprs[i], info)...)
		}
		values = sortedUnique(values)
		return tlaDomain{
			kind: tlaKindString, expr: tlaStringSet(values), zero: `""`, sentinel: `""`,
			bound: bound, values: values,
		}, nil
	case tlaKindEnum:
		values := []string{""}
		if enum, ok := findEnum(g.ir.Enums, merged.enumType); ok {
			values = append(values, enumLiterals(enum)...)
		}
		values = sortedUnique(values)
		return tlaDomain{
			kind: tlaKindEnum, expr: tlaStringSet(values), zero: `""`, sentinel: `""`,
			enumType: merged.enumType, values: values,
		}, nil
	}
	domain := g.domainForValueType(merged, nil, info)
	if domain.expr == "" {
		return tlaDomain{kind: tlaKindString, expr: `{"", "s1"}`, zero: `""`, sentinel: `""`}, nil
	}
	return domain, nil
}

func (g *tlaGenerator) domainForValueType(vt tlaValueType, expr *ExprIR, info tlaAction) tlaDomain {
	switch vt.kind {
	case tlaKindBool:
		return tlaDomain{kind: tlaKindBool, expr: "BOOLEAN", zero: "FALSE", sentinel: "FALSE"}
	case tlaKindInt:
		minVal, maxVal, ok := g.intInterval(expr, info)
		if !ok {
			minVal, maxVal = 0, int64(max(vt.bound, 1))
		}
		minVal, maxVal = clampIntInterval(minVal, maxVal)
		return tlaDomain{
			kind: tlaKindInt, expr: tlaIntIntervalDomain(minVal, maxVal), zero: "0", sentinel: "0",
			min: minVal, max: maxVal, hasRange: true,
		}
	case tlaKindString:
		bound := vt.bound
		if bound < 1 {
			bound = 1
		}
		values := stringScalarDomain(bound)
		values = append(values, g.collectStringLiterals(expr, info)...)
		return tlaDomain{
			kind: tlaKindString, expr: tlaStringSet(values), zero: `""`, sentinel: `""`,
			bound: bound, values: values,
		}
	case tlaKindEnum:
		values := []string{""}
		if enum, ok := findEnum(g.ir.Enums, vt.enumType); ok {
			values = append(values, enumLiterals(enum)...)
		}
		return tlaDomain{
			kind: tlaKindEnum, expr: tlaStringSet(values), zero: `""`, sentinel: `""`,
			enumType: vt.enumType, values: values,
		}
	case tlaKindSet:
		elem := g.domainForValueType(tlaElemType(vt), nil, info)
		return tlaDomain{kind: tlaKindSet, expr: fmt.Sprintf("SUBSET %s", elem.expr), zero: "{}", sentinel: "{}"}
	case tlaKindSeq:
		elem := g.domainForValueType(tlaElemType(vt), nil, info)
		return tlaDomain{kind: tlaKindSeq, expr: fmt.Sprintf("Seq(%s)", elem.expr), zero: "<<>>", sentinel: "<<>>"}
	case tlaKindMap:
		key := g.domainForValueType(tlaKeyType(vt), nil, info)
		val := g.domainForValueType(tlaElemType(vt), nil, info)
		zero := fmt.Sprintf("[k \\in %s |-> %s]", key.expr, val.sentinel)
		return tlaDomain{kind: tlaKindMap, expr: fmt.Sprintf("[%s -> %s]", key.expr, val.expr), zero: zero, sentinel: zero}
	default:
		return tlaDomain{kind: tlaKindString, expr: `{"", "s1"}`, zero: `""`, sentinel: `""`}
	}
}

func (g *tlaGenerator) intInterval(expr *ExprIR, info tlaAction) (int64, int64, bool) {
	if expr == nil {
		return 0, 1, false
	}
	switch expr.Kind {
	case ExprLitInt:
		return min(int64(0), expr.IntVal), max(int64(0), expr.IntVal), true
	case ExprCtrlField:
		if field, ok := g.fieldsByName[expr.Name]; ok && fieldIsInt(field) {
			return 0, int64(fieldBound(field)), true
		}
	case ExprReqField:
		hint, ok := info.reqHints[expr.Name]
		return intIntervalFromHint(hint, ok)
	case ExprLocalVar:
		hint, ok := info.localHints[expr.Name]
		return intIntervalFromHint(hint, ok)
	case ExprUnary:
		if expr.Op == "-" {
			lmin, lmax, ok := g.intInterval(expr.Left, info)
			if !ok {
				return 0, 1, false
			}
			minVal, maxVal := clampIntInterval(-lmax, -lmin)
			return minVal, maxVal, true
		}
	case ExprBinary:
		return g.intIntervalBinary(expr, info)
	case ExprCall:
		return g.intIntervalCall(expr, info)
	}
	return 0, 1, false
}

func intIntervalFromHint(hint tlaTypeHint, ok bool) (int64, int64, bool) {
	if !ok || hint.kind != tlaKindInt {
		return 0, 1, false
	}
	if hint.hasRange {
		minVal, maxVal := clampIntInterval(hint.min, hint.max)
		return minVal, maxVal, true
	}
	return 0, 1, true
}

func (g *tlaGenerator) intIntervalBinary(expr *ExprIR, info tlaAction) (int64, int64, bool) {
	switch expr.Op {
	case "+", "-", "*", "/", "%":
	default:
		return 0, 1, false
	}
	lmin, lmax, lok := g.intInterval(expr.Left, info)
	rmin, rmax, rok := g.intInterval(expr.Right, info)
	if !lok || !rok {
		return 0, 1, false
	}
	switch expr.Op {
	case "+":
		minVal, maxVal := clampIntInterval(lmin+rmin, lmax+rmax)
		return minVal, maxVal, true
	case "-":
		minVal, maxVal := clampIntInterval(lmin-rmax, lmax-rmin)
		return minVal, maxVal, true
	case "*":
		return intIntervalMul(lmin, lmax, rmin, rmax)
	case "/":
		minVal, maxVal := clampIntInterval(0, max(lmax, int64(1)))
		return minVal, maxVal, true
	case "%":
		if rmax <= 0 {
			minVal, maxVal := clampIntInterval(0, max(lmax, int64(1)))
			return minVal, maxVal, true
		}
		minVal, maxVal := clampIntInterval(0, max(int64(0), rmax-1))
		return minVal, maxVal, true
	}
	return 0, 1, false
}

func intIntervalMul(lmin, lmax, rmin, rmax int64) (int64, int64, bool) {
	products := []int64{lmin * rmin, lmin * rmax, lmax * rmin, lmax * rmax}
	minVal, maxVal := products[0], products[0]
	for _, product := range products[1:] {
		if product < minVal {
			minVal = product
		}
		if product > maxVal {
			maxVal = product
		}
	}
	minVal, maxVal = clampIntInterval(minVal, maxVal)
	return minVal, maxVal, true
}

func (g *tlaGenerator) intIntervalCall(expr *ExprIR, info tlaAction) (int64, int64, bool) {
	switch expr.FuncName {
	case "PinID":
		if len(expr.Args) == 1 {
			return g.intInterval(&expr.Args[0], info)
		}
	case "SetLen", "SeqLen":
		if len(expr.Args) == 1 {
			vt := g.inferExprType(&expr.Args[0], nil, info)
			if vt.bound > 0 {
				return 0, int64(vt.bound), true
			}
			return 0, 1, true
		}
	case "SetPeek", "SeqHead":
		return g.intIntervalContainerElem(expr, 1, info)
	case "MapGet":
		return g.intIntervalContainerElem(expr, 2, info)
	}
	return 0, 1, false
}

func (g *tlaGenerator) intIntervalContainerElem(expr *ExprIR, argCount int, info tlaAction) (int64, int64, bool) {
	if len(expr.Args) != argCount {
		return 0, 1, false
	}
	vt := g.inferExprType(&expr.Args[0], nil, info)
	elem := tlaElemType(vt)
	if elem.kind == tlaKindInt && elem.bound > 0 {
		return 0, int64(elem.bound), true
	}
	return 0, 1, false
}

func (g *tlaGenerator) inferExprType(expr *ExprIR, path *tlaPath, info tlaAction) tlaValueType {
	if expr == nil {
		return tlaValueType{}
	}
	switch expr.Kind {
	case ExprLitString, ExprLitNil:
		return tlaValueType{kind: tlaKindString, bound: 1}
	case ExprLitBool:
		return tlaValueType{kind: tlaKindBool}
	case ExprLitInt:
		return tlaValueType{kind: tlaKindInt, bound: 1}
	case ExprEnumConst:
		return tlaValueType{kind: tlaKindEnum, enumType: expr.EnumType}
	case ExprCtrlField:
		if field, ok := g.fieldsByName[expr.Name]; ok {
			return g.fieldValueType(field)
		}
	case ExprReqField:
		if hint, ok := info.reqHints[expr.Name]; ok {
			return valueTypeFromHint(hint)
		}
	case ExprLocalVar:
		if path != nil {
			if binding, ok := path.resultBindings[expr.Name]; ok {
				return binding.valueType
			}
			if vt, ok := path.localTypes[expr.Name]; ok {
				return vt
			}
		}
		if hint, ok := info.localHints[expr.Name]; ok {
			return valueTypeFromHint(hint)
		}
		if pin, ok := info.pinForLocal(expr.Name); ok {
			return pin.valueType
		}
	case ExprUnary:
		if expr.Op == "!" {
			return tlaValueType{kind: tlaKindBool}
		}
		if expr.Op == "-" {
			return tlaValueType{kind: tlaKindInt, bound: 1}
		}
	case ExprBinary:
		if tlaBinaryProducesBool(expr.Op) {
			return tlaValueType{kind: tlaKindBool}
		}
		if expr.Op == "+" || expr.Op == "-" || expr.Op == "*" || expr.Op == "/" || expr.Op == "%" {
			return tlaValueType{kind: tlaKindInt, bound: 1}
		}
	case ExprCall:
		return g.inferCallType(expr, path, info)
	case ExprDomainResp:
		return g.typeRefValueType(expr.TypeArg)
	}
	return tlaValueType{}
}

func (g *tlaGenerator) inferCallType(expr *ExprIR, path *tlaPath, info tlaAction) tlaValueType {
	switch expr.FuncName {
	case "PinID":
		if len(expr.Args) == 1 {
			return g.inferExprType(&expr.Args[0], path, info)
		}
	case "SetHas", "SeqHas", "OutboxEmpty", "Implies":
		return tlaValueType{kind: tlaKindBool}
	case "SetLen", "SeqLen":
		return tlaValueType{kind: tlaKindInt, bound: 1}
	case "SetPeek":
		return g.inferContainerElemType(expr, true, path, info)
	case "SeqHead":
		return g.inferContainerElemType(expr, false, path, info)
	case "SeqTail", "SeqRemove":
		if len(expr.Args) >= 1 {
			vt := g.inferExprType(&expr.Args[0], path, info)
			if vt.kind == tlaKindSeq {
				return vt
			}
		}
	case "SeqAppend":
		return g.inferSeqGrowType(expr, 0, path, info)
	case "SeqPrepend":
		return g.inferSeqGrowType(expr, 1, path, info)
	case "MapGet":
		if len(expr.Args) == 2 {
			vt := g.inferExprType(&expr.Args[0], path, info)
			if vt.kind == tlaKindMap {
				return tlaElemType(vt)
			}
		}
	}
	return tlaValueType{}
}

func (g *tlaGenerator) inferContainerElemType(expr *ExprIR, allowSet bool, path *tlaPath, info tlaAction) tlaValueType {
	if len(expr.Args) != 1 {
		return tlaValueType{}
	}
	vt := g.inferExprType(&expr.Args[0], path, info)
	if allowSet && vt.kind == tlaKindSet || vt.kind == tlaKindSeq {
		return tlaElemType(vt)
	}
	return tlaValueType{}
}

func (g *tlaGenerator) inferSeqGrowType(expr *ExprIR, seqIndex int, path *tlaPath, info tlaAction) tlaValueType {
	if len(expr.Args) != 2 {
		return tlaValueType{}
	}
	vt := g.inferExprType(&expr.Args[seqIndex], path, info)
	if vt.kind == tlaKindSeq {
		vt.bound++
		return vt
	}
	return tlaValueType{}
}

func (g *tlaGenerator) fieldValueType(field FieldIR) tlaValueType {
	switch field.Kind {
	case FieldSet:
		elem := g.boundedRefValueType(field.ElemType, fieldBound(field))
		return tlaValueType{kind: tlaKindSet, bound: fieldBound(field), elem: tlaValueTypePtr(elem)}
	case FieldSeq:
		elem := g.boundedRefValueType(field.ElemType, fieldBound(field))
		return tlaValueType{kind: tlaKindSeq, bound: fieldBound(field), elem: tlaValueTypePtr(elem)}
	case FieldMap:
		key := g.boundedRefValueType(field.KeyType, fieldBound(field))
		val := g.boundedRefValueType(field.ElemType, fieldBound(field))
		return tlaValueType{
			kind: tlaKindMap, bound: fieldBound(field),
			key: tlaValueTypePtr(key), elem: tlaValueTypePtr(val),
		}
	}
	if fieldIsBool(field) {
		return tlaValueType{kind: tlaKindBool}
	}
	if fieldIsInt(field) {
		return tlaValueType{kind: tlaKindInt, bound: fieldBound(field)}
	}
	if enum, ok := g.findEnumField(field); ok {
		return tlaValueType{kind: tlaKindEnum, enumType: enum.Type}
	}
	return tlaValueType{kind: tlaKindString, bound: fieldBound(field)}
}

func (g *tlaGenerator) boundedRefValueType(ref TypeRef, bound int) tlaValueType {
	vt := g.typeRefValueType(ref)
	switch vt.kind {
	case tlaKindInt:
		vt.bound = max(bound, 1)
	case tlaKindString:
		vt.bound = max(vt.bound, bound)
	}
	return vt
}

func (g *tlaGenerator) typeRefValueType(ref TypeRef) tlaValueType {
	if typeIsBool(ref) {
		return tlaValueType{kind: tlaKindBool}
	}
	if typeIsInt(ref) {
		return tlaValueType{kind: tlaKindInt, bound: 1}
	}
	if _, ok := findEnum(g.ir.Enums, ref); ok {
		return tlaValueType{kind: tlaKindEnum, enumType: ref}
	}
	return tlaValueType{kind: tlaKindString, bound: 1}
}

func valueTypeFromHint(h tlaTypeHint) tlaValueType {
	switch h.kind {
	case tlaKindBool:
		return tlaValueType{kind: tlaKindBool}
	case tlaKindInt:
		return tlaValueType{kind: tlaKindInt, bound: int(max(h.max, int64(1)))}
	case tlaKindString:
		return tlaValueType{kind: tlaKindString, bound: h.bound}
	case tlaKindEnum:
		return tlaValueType{kind: tlaKindEnum, enumType: h.enumType}
	case tlaKindSet, tlaKindSeq:
		var elem *tlaValueType
		if h.elem != nil {
			elem = tlaValueTypePtr(valueTypeFromHint(*h.elem))
		}
		return tlaValueType{kind: h.kind, bound: h.bound, elem: elem}
	case tlaKindMap:
		var key, elem *tlaValueType
		if h.key != nil {
			key = tlaValueTypePtr(valueTypeFromHint(*h.key))
		}
		if h.elem != nil {
			elem = tlaValueTypePtr(valueTypeFromHint(*h.elem))
		}
		return tlaValueType{kind: tlaKindMap, bound: h.bound, key: key, elem: elem}
	}
	return tlaValueType{}
}

func (g *tlaGenerator) collectStringLiterals(expr *ExprIR, info tlaAction) []string {
	values := []string{}
	walkExpr(expr, func(e ExprIR) {
		switch e.Kind {
		case ExprLitString:
			values = append(values, e.StrVal)
		case ExprCtrlField:
			if field, ok := g.fieldsByName[e.Name]; ok && field.Kind == FieldScalar && !fieldIsBool(field) && !fieldIsInt(field) {
				if def, err := g.fieldStringDefault(field); err == nil && def != "" {
					values = append(values, def)
				}
			}
		}
	})
	return values
}

func collectWakeTargets(ir *ActorSpecIR) []string {
	targets := make([]string, 0)
	seen := make(map[string]bool)
	add := func(target string) {
		if target != "" && !seen[target] {
			seen[target] = true
			targets = append(targets, target)
		}
	}
	for _, action := range ir.Actions {
		for _, stage := range action.Stages {
			walkRenderedStmts(stage.Stmts, func(stmt StmtIR) {
				if stmt.Kind == StmtWakeSelf {
					add(stmt.TargetMethod)
				}
			})
			if stage.CutStmt != nil && stage.CutStmt.Kind == StmtWakeSelf {
				add(stage.CutStmt.TargetMethod)
			}
		}
	}
	return targets
}

func collectReminderActions(ir *ActorSpecIR, ackName string) []ActionIR {
	actions := make([]ActionIR, 0)
	for _, action := range ir.Actions {
		if action.ReminderName != "" && action.ReminderName != ackName {
			actions = append(actions, action)
		}
	}
	return actions
}

func collectReminderDomain(ir *ActorSpecIR, ackName string) []string {
	names := []string{ackName}
	for _, action := range ir.Actions {
		if action.ReminderName != "" {
			names = append(names, action.ReminderName)
		}
		for _, stage := range action.Stages {
			walkRenderedStmts(stage.Stmts, func(stmt StmtIR) {
				if (stmt.Kind == StmtScheduleReminder || stmt.Kind == StmtCancelReminder) && stmt.ReminderName != "" {
					names = append(names, stmt.ReminderName)
				}
			})
			if stage.CutStmt != nil {
				cut := *stage.CutStmt
				if (cut.Kind == StmtScheduleReminder || cut.Kind == StmtCancelReminder) && cut.ReminderName != "" {
					names = append(names, cut.ReminderName)
				}
			}
		}
	}
	return sortedUnique(names)
}

func collectInflightValues(actions []tlaAction) []string {
	values := []string{tlaNoneSentinel}
	seen := map[string]bool{tlaNoneSentinel: true}
	for _, info := range actions {
		for _, seg := range info.segments {
			if seg.endCutReason == CutEffectsCall && !seen[seg.name] {
				seen[seg.name] = true
				values = append(values, seg.name)
			}
		}
	}
	return sortedUnique(values)
}

func collectContValues(actions []tlaAction) []string {
	values := make([]string, 0)
	seen := make(map[string]bool)
	for _, info := range actions {
		for _, seg := range info.segments {
			if seg.hasNext && seg.endCutReason != CutEffectsCall && seg.endCutReason != CutEndOfTurn {
				next := info.segments[seg.index+1].name
				if !seen[next] {
					seen[next] = true
					values = append(values, next)
				}
			}
		}
	}
	return sortedUnique(values)
}

func buildTLAVars(ir *ActorSpecIR, gen *tlaGenerator) []string {
	vars := make([]string, 0, len(ir.ControlFields)+8+len(gen.allPins))
	for _, field := range ir.ControlFields {
		vars = append(vars, field.Name)
	}
	reqVars := make([]string, 0)
	resultVars := make([]string, 0)
	for _, info := range gen.actions {
		for _, rf := range info.reqFields {
			if rf.useState {
				reqVars = append(reqVars, rf.varName)
			}
		}
		for _, rs := range info.resultStates {
			resultVars = append(resultVars, rs.name)
		}
	}
	sort.Strings(reqVars)
	sort.Strings(resultVars)
	vars = append(vars, reqVars...)
	vars = append(vars, resultVars...)
	vars = append(vars, "outbox", "reminders", "sf_wake")
	if gen.hasCont {
		vars = append(vars, "cont")
	}
	if gen.hasEffectsCut {
		vars = append(vars, "inflight")
	}
	pinNames := make([]string, 0, len(gen.allPins))
	for _, pin := range gen.allPins {
		pinNames = append(pinNames, pin.name)
	}
	sort.Strings(pinNames)
	vars = append(vars, pinNames...)
	return vars
}

func (g *tlaGenerator) collectUsedHelpers() {
	visit := func(expr ExprIR) {
		if expr.Kind != ExprCall {
			return
		}
		if tlaHelperOperatorNames[expr.FuncName] {
			g.helpers[expr.FuncName] = true
		}
	}
	for _, info := range g.actions {
		for _, stage := range info.action.Stages {
			walkRenderedExprs(stage.Stmts, visit)
		}
	}
	for _, prop := range g.ir.Invariants {
		walkExpr(&prop.Expr, visit)
	}
	for _, prop := range g.ir.Liveness {
		walkExpr(&prop.Expr, visit)
	}
}

func (g *tlaGenerator) validateBuiltins() error {
	for _, info := range g.actions {
		for _, stage := range info.action.Stages {
			var firstErr error
			walkRenderedExprs(stage.Stmts, func(expr ExprIR) {
				if firstErr != nil || expr.Kind != ExprCall {
					return
				}
				firstErr = g.validateBuiltinCall(expr, info)
			})
			if firstErr != nil {
				return fmt.Errorf("specgen: action %q: %w", info.action.Name, firstErr)
			}
		}
	}
	for _, prop := range g.ir.Invariants {
		var firstErr error
		walkExpr(&prop.Expr, func(expr ExprIR) {
			if firstErr != nil || expr.Kind != ExprCall {
				return
			}
			firstErr = g.validateBuiltinCall(expr, tlaAction{})
		})
		if firstErr != nil {
			return fmt.Errorf("specgen: invariant %q: %w", prop.Name, firstErr)
		}
	}
	for _, prop := range g.ir.Liveness {
		var firstErr error
		walkExpr(&prop.Expr, func(expr ExprIR) {
			if firstErr != nil || expr.Kind != ExprCall {
				return
			}
			firstErr = g.validateBuiltinCall(expr, tlaAction{})
		})
		if firstErr != nil {
			return fmt.Errorf("specgen: liveness property %q: %w", prop.Name, firstErr)
		}
	}
	return nil
}

func (g *tlaGenerator) validateBuiltinCall(expr ExprIR, info tlaAction) error {
	arity, known := tlaBuiltinArity(expr.FuncName)
	if !known {
		return fmt.Errorf("unsupported TLA+ expression builtin %q", expr.FuncName)
	}
	if len(expr.Args) != arity {
		return fmt.Errorf("builtin %s requires %d argument(s), got %d", expr.FuncName, arity, len(expr.Args))
	}
	switch expr.FuncName {
	case "SetHas", "SetLen", "SetPeek":
		vt := g.inferExprType(&expr.Args[0], nil, info)
		if (vt.kind != tlaKindSet && vt.kind != tlaKindSeq) || tlaElemType(vt).kind == tlaKindUnknown {
			return fmt.Errorf("builtin %s requires a bounded set or sequence expression", expr.FuncName)
		}
	case "SeqLen", "SeqHas", "SeqHead", "SeqTail", "SeqRemove":
		vt := g.inferExprType(&expr.Args[0], nil, info)
		if vt.kind != tlaKindSeq || tlaElemType(vt).kind == tlaKindUnknown {
			return fmt.Errorf("builtin %s requires a bounded sequence expression", expr.FuncName)
		}
	case "SeqAppend":
		vt := g.inferExprType(&expr.Args[0], nil, info)
		if vt.kind != tlaKindSeq || tlaElemType(vt).kind == tlaKindUnknown {
			return fmt.Errorf("builtin SeqAppend requires a bounded sequence expression")
		}
	case "SeqPrepend":
		vt := g.inferExprType(&expr.Args[1], nil, info)
		if vt.kind != tlaKindSeq || tlaElemType(vt).kind == tlaKindUnknown {
			return fmt.Errorf("builtin SeqPrepend requires a bounded sequence expression")
		}
	case "MapGet":
		vt := g.inferExprType(&expr.Args[0], nil, info)
		if vt.kind != tlaKindMap || tlaKeyType(vt).kind == tlaKindUnknown || tlaElemType(vt).kind == tlaKindUnknown {
			return fmt.Errorf("builtin MapGet requires a bounded map expression")
		}
	case "Implies":
		for i := range expr.Args {
			vt := g.inferExprType(&expr.Args[i], nil, info)
			if vt.kind != tlaKindUnknown && vt.kind != tlaKindBool {
				return fmt.Errorf("builtin Implies requires boolean arguments")
			}
		}
	}
	return nil
}

func tlaBuiltinArity(name string) (int, bool) {
	switch name {
	case "SetHas":
		return 2, true
	case "SetLen", "SetPeek", "SeqLen", "SeqHead", "SeqTail", "PinID":
		return 1, true
	case "SeqHas", "SeqAppend", "SeqPrepend", "SeqRemove", "MapGet", "Implies":
		return 2, true
	case "OutboxEmpty":
		return 0, true
	default:
		return 0, false
	}
}

func (g *tlaGenerator) renderTLA() string {
	var b strings.Builder
	fmt.Fprintf(&b, "---- MODULE %s ----\n", g.ir.ActorName)
	b.WriteString("EXTENDS Integers, Sequences, FiniteSets, TLC\n\n")
	g.renderVariables(&b)
	g.renderHelpers(&b)
	g.renderInit(&b)
	for _, info := range g.actions {
		for _, seg := range info.segments {
			g.renderSegmentOperator(&b, info, seg)
		}
	}
	g.renderDeliverOutboxHead(&b)
	g.renderRunWake(&b)
	if g.hasCustomReminders {
		g.renderFireReminder(&b)
	}
	g.renderNext(&b)
	g.renderTypeOK(&b)
	g.renderOutboxAckInvariant(&b)
	g.renderUserInvariants(&b)
	g.renderUserLiveness(&b)
	g.renderSpec(&b)
	b.WriteString("====\n")
	return normalizeTLAOutput(b.String())
}

func (g *tlaGenerator) renderCFG() string {
	var b strings.Builder
	b.WriteString("SPECIFICATION Spec\n")
	b.WriteString("INVARIANT TypeOK\n")
	b.WriteString("INVARIANT OutboxAckReminderInvariant\n")
	for _, inv := range g.ir.Invariants {
		fmt.Fprintf(&b, "INVARIANT %s\n", inv.Name)
	}
	for _, live := range g.ir.Liveness {
		fmt.Fprintf(&b, "PROPERTY %s\n", live.Name)
	}
	return normalizeTLAOutput(b.String())
}

func normalizeTLAOutput(text string) string {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	text = strings.TrimRight(text, "\n")
	return text + "\n"
}

func (g *tlaGenerator) renderVariables(b *strings.Builder) {
	fmt.Fprintf(b, "VARIABLES %s\n\n", strings.Join(g.vars, ", "))
	b.WriteString("OutboxMsgDom == {\"msg\"}\n\n")
	fmt.Fprintf(b, "vars == <<%s>>\n\n", strings.Join(g.vars, ", "))
}

func (g *tlaGenerator) renderHelpers(b *strings.Builder) {
	if g.helpers["SetPeek"] {
		b.WriteString("SetPeek(S, Dom, Zero) ==\n")
		b.WriteString("    IF S = {}\n")
		b.WriteString("    THEN Zero\n")
		b.WriteString("    ELSE Dom[CHOOSE i \\in 1..Len(Dom) : (Dom[i] \\in S) /\\ (\\A j \\in 1..Len(Dom) : (Dom[j] \\in S) => (i <= j))]\n\n")
	}
	if g.helpers["SeqHas"] {
		b.WriteString("SeqHas(seq, item) ==\n")
		b.WriteString("    \\E i \\in 1..Len(seq) : seq[i] = item\n\n")
	}
	if g.helpers["SeqHead"] {
		b.WriteString("SeqHead(seq, Zero) ==\n")
		b.WriteString("    IF Len(seq) = 0 THEN Zero ELSE seq[1]\n\n")
	}
	if g.helpers["SeqTail"] {
		b.WriteString("SeqTail(seq) ==\n")
		b.WriteString("    IF Len(seq) <= 1 THEN <<>> ELSE SubSeq(seq, 2, Len(seq))\n\n")
	}
	if g.helpers["SeqPrepend"] {
		b.WriteString("SeqPrepend(item, seq) == <<item>> \\o seq\n\n")
	}
	if g.helpers["SeqRemove"] {
		b.WriteString("RECURSIVE SeqRemove(_, _)\n")
		b.WriteString("SeqRemove(seq, item) ==\n")
		b.WriteString("    IF Len(seq) = 0\n")
		b.WriteString("    THEN <<>>\n")
		b.WriteString("    ELSE IF seq[1] = item\n")
		b.WriteString("    THEN Tail(seq)\n")
		b.WriteString("    ELSE <<seq[1]>> \\o SeqRemove(Tail(seq), item)\n\n")
	}
	if g.helpers["MapGet"] {
		b.WriteString("MapGet(m, key, Zero, Sentinel) ==\n")
		b.WriteString("    IF key \\in DOMAIN m\n")
		b.WriteString("    THEN (IF m[key] /= Sentinel THEN m[key] ELSE Zero)\n")
		b.WriteString("    ELSE Zero\n\n")
	}
}

func (g *tlaGenerator) renderInit(b *strings.Builder) {
	b.WriteString("Init ==\n")
	for _, clause := range g.initClauses() {
		fmt.Fprintf(b, "%s/\\ %s\n", tlaIndent, clause)
	}
	b.WriteString("\n")
}

func (g *tlaGenerator) initClauses() []string {
	clauses := make([]string, 0, len(g.vars))
	for _, field := range g.ir.ControlFields {
		clauses = append(clauses, fmt.Sprintf("%s = %s", field.Name, g.fieldInits[field.Name]))
	}
	for _, info := range g.actions {
		for _, rf := range info.reqFields {
			if rf.useState {
				clauses = append(clauses, fmt.Sprintf("%s = %s", rf.varName, rf.zeroExpr))
			}
		}
		for _, rs := range info.resultStates {
			clauses = append(clauses, fmt.Sprintf("%s = %s", rs.name, rs.zeroExpr))
		}
	}
	clauses = append(clauses, "outbox = <<>>", "reminders = {}", "sf_wake = {}")
	if g.hasCont {
		clauses = append(clauses, "cont = {}")
	}
	if g.hasEffectsCut {
		clauses = append(clauses, fmt.Sprintf("inflight = %s", tlaQuote(tlaNoneSentinel)))
	}
	for _, pin := range g.sortedPins() {
		clauses = append(clauses, fmt.Sprintf("%s = %s", pin.name, pin.sentinel))
	}
	return clauses
}

func (g *tlaGenerator) renderTypeOK(b *strings.Builder) {
	b.WriteString("TypeOK ==\n")
	for _, clause := range g.typeOKClauses() {
		fmt.Fprintf(b, "%s/\\ %s\n", tlaIndent, clause)
	}
	b.WriteString("\n")
}

func (g *tlaGenerator) typeOKClauses() []string {
	clauses := make([]string, 0, len(g.vars)*2)
	for _, field := range g.ir.ControlFields {
		clauses = append(clauses, g.fieldTypeOKClause(field))
	}
	for _, info := range g.actions {
		for _, rf := range info.reqFields {
			if rf.useState {
				clauses = append(clauses, fmt.Sprintf("%s \\in %s", rf.varName, rf.domainExpr))
			}
		}
		for _, rs := range info.resultStates {
			clauses = append(clauses, fmt.Sprintf("%s \\in %s", rs.name, rs.domainExpr))
		}
	}
	clauses = append(clauses,
		fmt.Sprintf("outbox \\in Seq(OutboxMsgDom) /\\ Len(outbox) <= %d", tlaMaxOutboxLen),
		fmt.Sprintf("reminders \\in SUBSET %s", tlaStringSet(g.reminderDomain)),
		fmt.Sprintf("sf_wake \\in SUBSET %s", tlaStringSet(g.wakeDomain)),
	)
	if g.hasCont {
		clauses = append(clauses, fmt.Sprintf("cont \\in SUBSET %s", tlaStringSet(g.contValues)))
	}
	if g.hasEffectsCut {
		clauses = append(clauses, fmt.Sprintf("inflight \\in %s", tlaStringSet(g.inflightValues)))
	}
	for _, pin := range g.sortedPins() {
		clauses = append(clauses, fmt.Sprintf("%s \\in %s", pin.name, pin.domainExpr))
	}
	return clauses
}

func (g *tlaGenerator) sortedPins() []tlaPin {
	pins := append([]tlaPin{}, g.allPins...)
	sort.Slice(pins, func(i, j int) bool { return pins[i].name < pins[j].name })
	return pins
}

func (g *tlaGenerator) renderOutboxAckInvariant(b *strings.Builder) {
	fmt.Fprintf(b, "OutboxAckReminderInvariant == Len(outbox) > 0 => %s \\in reminders\n\n", tlaQuote(g.ackName))
}

func (g *tlaGenerator) renderUserInvariants(b *strings.Builder) {
	for _, prop := range g.ir.Invariants {
		fmt.Fprintf(b, "%s == %s\n\n", prop.Name, g.renderStateExpr(prop.Expr))
	}
}

func (g *tlaGenerator) renderUserLiveness(b *strings.Builder) {
	for _, prop := range g.ir.Liveness {
		fmt.Fprintf(b, "%s == %s\n\n", prop.Name, g.renderLivenessExpr(prop.Expr))
	}
}

func (g *tlaGenerator) renderLivenessExpr(expr ExprIR) string {
	if expr.Kind == ExprCall && expr.FuncName == "Implies" && len(expr.Args) == 2 {
		left := g.renderStateExpr(expr.Args[0])
		right := g.renderStateExpr(expr.Args[1])
		return fmt.Sprintf("(%s) ~> (%s)", left, right)
	}
	return fmt.Sprintf("[]<>(%s)", g.renderStateExpr(expr))
}

func (g *tlaGenerator) renderSpec(b *strings.Builder) {
	b.WriteString("Spec ==\n")
	fmt.Fprintf(b, "%s/\\ Init\n", tlaIndent)
	fmt.Fprintf(b, "%s/\\ [][Next]_vars\n", tlaIndent)
	if len(g.ir.Liveness) > 0 {
		fmt.Fprintf(b, "%s/\\ WF_vars(DeliverOutboxHead)\n", tlaIndent)
		fmt.Fprintf(b, "%s/\\ WF_vars(RunWake)\n", tlaIndent)
		if g.hasCustomReminders {
			fmt.Fprintf(b, "%s/\\ WF_vars(FireReminder)\n", tlaIndent)
		}
		for _, name := range g.continuationNames() {
			fmt.Fprintf(b, "%s/\\ WF_vars(%s)\n", tlaIndent, name)
		}
	}
	b.WriteString("\n")
}

func (g *tlaGenerator) continuationNames() []string {
	names := make([]string, 0)
	seen := make(map[string]bool)
	for _, info := range g.actions {
		for _, seg := range info.segments {
			if seg.isContinuation && !seen[seg.name] {
				seen[seg.name] = true
				names = append(names, seg.name)
			}
		}
	}
	return names
}

func (g *tlaGenerator) renderNext(b *strings.Builder) {
	body := make([]string, 0)
	seen := make(map[string]bool)
	add := func(name string) {
		if !seen[name] {
			seen[name] = true
			body = append(body, name)
		}
	}
	for _, info := range g.actions {
		for _, seg := range info.segments {
			if info.action.Trigger == TriggerRPC || seg.isContinuation {
				add(seg.name)
			}
		}
	}
	add("DeliverOutboxHead")
	add("RunWake")
	if g.hasCustomReminders {
		add("FireReminder")
	}
	b.WriteString("Next ==\n")
	for _, name := range body {
		fmt.Fprintf(b, "%s\\/ %s\n", tlaIndent, name)
	}
	b.WriteString("\n")
}

func (g *tlaGenerator) renderDeliverOutboxHead(b *strings.Builder) {
	b.WriteString("DeliverOutboxHead ==\n")
	b.WriteString("    /\\ Len(outbox) > 0\n")
	b.WriteString("    /\\ outbox' = Tail(outbox)\n")
	fmt.Fprintf(b, "    /\\ reminders' = IF Len(Tail(outbox)) = 0 THEN reminders \\ {%s} ELSE reminders\n", tlaQuote(g.ackName))
	fmt.Fprintf(b, "    /\\ UNCHANGED <<%s>>\n\n", strings.Join(g.varsExcept("outbox", "reminders"), ", "))
}

func (g *tlaGenerator) renderRunWake(b *strings.Builder) {
	if len(g.wakeTargets) == 0 {
		b.WriteString("RunWake == FALSE\n\n")
		return
	}
	results := make([]tlaPathResult, 0)
	for _, target := range g.wakeTargets {
		info, ok := g.actionByName(target)
		if !ok || len(info.segments) == 0 {
			continue
		}
		guard := fmt.Sprintf("%s \\in sf_wake", tlaQuote(target))
		subst := map[string]string{"sf_wake": tlaSetDiff("sf_wake", tlaQuote(target))}
		results = append(results, g.compileSegment(info, info.segments[0], subst, []string{guard})...)
	}
	renderTLAOperator(b, "RunWake", results)
}

func (g *tlaGenerator) renderFireReminder(b *strings.Builder) {
	results := make([]tlaPathResult, 0)
	for _, action := range g.reminderActions {
		info, ok := g.actionByName(action.Name)
		if !ok || len(info.segments) == 0 {
			continue
		}
		guard := fmt.Sprintf("%s \\in reminders", tlaQuote(action.ReminderName))
		subst := map[string]string{"reminders": tlaSetDiff("reminders", tlaQuote(action.ReminderName))}
		results = append(results, g.compileSegment(info, info.segments[0], subst, []string{guard})...)
	}
	renderTLAOperator(b, "FireReminder", results)
}

func (g *tlaGenerator) actionByName(name string) (tlaAction, bool) {
	for _, info := range g.actions {
		if info.action.Name == name {
			return info, true
		}
	}
	return tlaAction{}, false
}

func (g *tlaGenerator) renderSegmentOperator(b *strings.Builder, info tlaAction, seg tlaSegment) {
	renderTLAOperator(b, seg.name, g.compileSegment(info, seg, nil, nil))
}

func renderTLAOperator(b *strings.Builder, name string, results []tlaPathResult) {
	if len(results) == 0 {
		fmt.Fprintf(b, "%s == FALSE\n\n", name)
		return
	}
	if len(results) == 1 {
		fmt.Fprintf(b, "%s ==\n", name)
		renderPathBody(b, tlaIndent, results[0])
		b.WriteString("\n")
		return
	}
	fmt.Fprintf(b, "%s ==\n", name)
	for _, result := range results {
		renderDisjunct(b, tlaIndent, result)
	}
	b.WriteString("\n")
}

func renderPathBody(b *strings.Builder, indent string, result tlaPathResult) {
	if len(result.bindings) == 0 {
		for _, clause := range result.clauses {
			fmt.Fprintf(b, "%s/\\ %s\n", indent, clause)
		}
		return
	}
	for _, binding := range result.bindings {
		fmt.Fprintf(b, "%s\\E %s \\in %s :\n", indent, binding.name, binding.domainExpr)
	}
	renderParenthesizedClauses(b, indent+"    ", result.clauses)
}

func renderDisjunct(b *strings.Builder, indent string, result tlaPathResult) {
	if len(result.bindings) == 0 {
		if len(result.clauses) == 1 {
			fmt.Fprintf(b, "%s\\/ (%s)\n", indent, result.clauses[0])
			return
		}
		for i, clause := range result.clauses {
			prefix := indent + "\\/ ( /\\ "
			if i > 0 {
				prefix = indent + "     /\\ "
			}
			fmt.Fprintf(b, "%s%s\n", prefix, clause)
		}
		fmt.Fprintf(b, "%s     )\n", indent)
		return
	}
	fmt.Fprintf(b, "%s\\/ (", indent)
	for i, binding := range result.bindings {
		if i == 0 {
			fmt.Fprintf(b, "\\E %s \\in %s :\n", binding.name, binding.domainExpr)
		} else {
			fmt.Fprintf(b, "%s    \\E %s \\in %s :\n", indent, binding.name, binding.domainExpr)
		}
	}
	renderParenthesizedClauses(b, indent+"        ", result.clauses)
	fmt.Fprintf(b, "%s        )\n", indent)
}

func renderParenthesizedClauses(b *strings.Builder, indent string, clauses []string) {
	if len(clauses) == 0 {
		fmt.Fprintf(b, "%s( TRUE )\n", indent)
		return
	}
	for i, clause := range clauses {
		if i == 0 {
			fmt.Fprintf(b, "%s( /\\ %s\n", indent, clause)
		} else {
			fmt.Fprintf(b, "%s  /\\ %s\n", indent, clause)
		}
	}
	fmt.Fprintf(b, "%s)\n", indent)
}

func (g *tlaGenerator) compileSegment(info tlaAction, seg tlaSegment, entrySubst map[string]string, extraGuards []string) []tlaPathResult {
	initial := newSegmentPath(info, seg, entrySubst, extraGuards)
	paths := prepareSegmentPaths(info, seg, initial)
	for _, stage := range seg.stages {
		paths = g.processStmts(paths, stage.Stmts, info, seg.isContinuation)
		if stage.CutStmt != nil && stage.CutReason != CutEffectsCall {
			g.applyStageCutEffect(paths, *stage.CutStmt)
		}
	}
	out := make([]tlaPathResult, 0, len(paths))
	for _, path := range paths {
		out = append(out, g.finalizeSegmentPath(info, seg, path))
	}
	return out
}

func newSegmentPath(info tlaAction, seg tlaSegment, entrySubst map[string]string, extraGuards []string) *tlaPath {
	initial := &tlaPath{
		guards:         append([]string{}, extraGuards...),
		subst:          copyStringMap(entrySubst),
		entrySubst:     copyStringMap(entrySubst),
		locals:         map[string]string{},
		localTypes:     map[string]tlaValueType{},
		pins:           map[string]string{},
		resultBindings: map[string]tlaResultBinding{},
		reqChoice:      map[string]string{},
		reqState:       copyStringMap(info.reqState),
	}
	for _, prior := range info.segments {
		if prior.index >= seg.index {
			continue
		}
		for _, binding := range prior.bindings {
			if binding.stateVar == "" {
				continue
			}
			initial.resultBindings[binding.localName] = tlaResultBinding{
				localName:  binding.localName,
				tlaName:    binding.stateVar,
				domainExpr: binding.domainExpr,
				zeroExpr:   binding.zeroExpr,
				valueType:  binding.valueType,
				isError:    binding.isError,
				stateVar:   binding.stateVar,
				stateSeg:   binding.stateSeg,
			}
		}
	}
	if !seg.isContinuation && len(info.reqFields) > 0 {
		for _, rf := range info.reqFields {
			initial.reqChoice[rf.name] = rf.choiceName
			initial.bindings = append(initial.bindings, tlaBinding{name: rf.choiceName, domainExpr: rf.domainExpr})
		}
	}
	return initial
}

func prepareSegmentPaths(info tlaAction, seg tlaSegment, initial *tlaPath) []*tlaPath {
	resumesEffects := seg.isContinuation && seg.prevCutReason == CutEffectsCall
	if resumesEffects {
		initial.guards = append(initial.guards, fmt.Sprintf("inflight = %s", tlaQuote(seg.prevName)))
		for _, binding := range seg.bindings {
			initial.resultBindings[binding.localName] = binding
			initial.bindings = append(initial.bindings, tlaBinding{name: binding.tlaName, domainExpr: binding.domainExpr})
		}
	} else if seg.isContinuation {
		initial.guards = append(initial.guards, fmt.Sprintf("%s \\in cont", tlaQuote(seg.name)))
		initial.subst["cont"] = tlaSetDiff(currentVar(initial, "cont"), tlaQuote(seg.name))
		initial.entrySubst = copyStringMap(initial.subst)
	}
	if seg.endCutReason == CutEffectsCall && !resumesEffects {
		initial.guards = append(initial.guards, fmt.Sprintf("inflight = %s", tlaQuote(tlaNoneSentinel)))
	}
	if !seg.isContinuation {
		initial.guards = append(initial.guards, actionEntryOwnershipGuards(info, seg)...)
	}
	if resumesEffects && seg.prevCutStmt != nil && seg.prevCutStmt.HasError {
		return splitSegmentErrorPaths(seg, initial)
	}
	return []*tlaPath{initial}
}

func actionEntryOwnershipGuards(info tlaAction, seg tlaSegment) []string {
	guards := make([]string, 0)
	for _, candidate := range info.segments {
		if candidate.isContinuation && candidate.prevCutReason != CutEffectsCall {
			guards = append(guards, fmt.Sprintf("~(%s \\in cont)", tlaQuote(candidate.name)))
		}
	}
	if seg.endCutReason == CutEffectsCall {
		return guards
	}
	for _, candidate := range info.segments {
		if candidate.endCutReason == CutEffectsCall {
			guards = append(guards, fmt.Sprintf("inflight /= %s", tlaQuote(candidate.name)))
		}
	}
	return guards
}

func splitSegmentErrorPaths(seg tlaSegment, initial *tlaPath) []*tlaPath {
	for _, binding := range seg.bindings {
		if !binding.isError {
			continue
		}
		okPath := initial.clone()
		okPath.guards = append(okPath.guards, fmt.Sprintf("%s = %s", binding.tlaName, tlaQuote(tlaNoneSentinel)))
		failPath := initial.clone()
		failPath.guards = append(failPath.guards, fmt.Sprintf("~(%s = %s)", binding.tlaName, tlaQuote(tlaNoneSentinel)))
		failPath.subst = copyStringMap(initial.entrySubst)
		failPath.returned = true
		failPath.failed = true
		failPath.bindings = []tlaBinding{{name: binding.tlaName, domainExpr: binding.domainExpr}}
		return []*tlaPath{okPath, failPath}
	}
	return []*tlaPath{initial}
}

func (g *tlaGenerator) applyStageCutEffect(paths []*tlaPath, cutStmt StmtIR) {
	for _, path := range paths {
		if !path.returned && !path.failed {
			g.applyCutEffect(path, cutStmt)
		}
	}
}

func (g *tlaGenerator) finalizeSegmentPath(info tlaAction, seg tlaSegment, path *tlaPath) tlaPathResult {
	post := copyStringMap(path.subst)
	if path.failed {
		post = copyStringMap(path.entrySubst)
	}
	g.applySegmentInflightPost(seg, path, post)
	g.applySegmentReqPost(info, seg, post)
	g.applySegmentResultPost(seg, path, post)
	if seg.hasNext && seg.endCutReason != CutEffectsCall && seg.endCutReason != CutEndOfTurn && !path.returned && !path.failed {
		nextName := info.segments[seg.index+1].name
		post["cont"] = tlaSetUnion(path.currentVar("cont"), tlaQuote(nextName))
	}
	g.applyPinPostState(post, path, info, seg)
	return tlaPathResult{
		bindings: append([]tlaBinding{}, path.bindings...),
		clauses:  g.pathClauses(path, post),
	}
}

func (g *tlaGenerator) applySegmentInflightPost(seg tlaSegment, path *tlaPath, post map[string]string) {
	resumesEffects := seg.isContinuation && seg.prevCutReason == CutEffectsCall
	reachesEffectsCut := seg.endCutReason == CutEffectsCall && !path.returned && !path.failed
	switch {
	case reachesEffectsCut:
		post["inflight"] = tlaQuote(seg.name)
	case resumesEffects:
		post["inflight"] = tlaQuote(tlaNoneSentinel)
	case seg.endCutReason == CutEffectsCall && path.returned:
		post["inflight"] = tlaQuote(tlaNoneSentinel)
	}
}

func (g *tlaGenerator) applySegmentReqPost(info tlaAction, seg tlaSegment, post map[string]string) {
	if seg.isContinuation || len(info.reqFields) == 0 {
		return
	}
	for _, rf := range info.reqFields {
		if rf.useState {
			post[rf.varName] = rf.choiceName
		}
	}
}

func (g *tlaGenerator) applySegmentResultPost(seg tlaSegment, path *tlaPath, post map[string]string) {
	if !seg.isContinuation || seg.prevCutReason != CutEffectsCall {
		return
	}
	for _, binding := range seg.bindings {
		if binding.stateVar == "" {
			continue
		}
		if path.failed {
			post[binding.stateVar] = binding.zeroExpr
			continue
		}
		post[binding.stateVar] = binding.tlaName
	}
}

func (g *tlaGenerator) applyPinPostState(post map[string]string, path *tlaPath, info tlaAction, seg tlaSegment) {
	if path.failed || path.returned {
		for _, pin := range info.pins {
			post[pin.name] = pin.sentinel
		}
		return
	}
	for _, pin := range info.pins {
		if value, defined := path.pins[pin.name]; defined {
			if seg.hasNext && pin.lastSeg > seg.index {
				post[pin.name] = value
			} else if seg.index >= pin.lastSeg {
				post[pin.name] = pin.sentinel
			}
			continue
		}
		if seg.index >= pin.lastSeg {
			post[pin.name] = pin.sentinel
		}
	}
}

func (g *tlaGenerator) processStmts(paths []*tlaPath, stmts []StmtIR, info tlaAction, postCut bool) []*tlaPath {
	for _, stmt := range stmts {
		paths = g.processStmt(paths, stmt, info, postCut)
	}
	return paths
}

func (g *tlaGenerator) processStmt(paths []*tlaPath, stmt StmtIR, info tlaAction, postCut bool) []*tlaPath {
	out := make([]*tlaPath, 0, len(paths))
	for _, path := range paths {
		if path.returned || path.failed {
			out = append(out, path)
			continue
		}
		switch stmt.Kind {
		case StmtRequire, StmtBranchRequire:
			cond := g.renderExpr(&stmt.Cond, path, info)
			if postCut {
				okPath := path.clone()
				okPath.guards = append(okPath.guards, cond)
				failPath := path.clone()
				failPath.guards = append(failPath.guards, fmt.Sprintf("~(%s)", cond))
				failPath.subst = copyStringMap(path.entrySubst)
				failPath.returned = true
				failPath.failed = true
				out = append(out, okPath, failPath)
				continue
			}
			path.guards = append(path.guards, cond)
		case StmtAssignCtrl:
			g.applyAssignCtrl(path, stmt, info)
		case StmtSetAdd, StmtSetDel:
			g.applySetStmt(path, stmt, info)
		case StmtMapSet, StmtMapDel:
			g.applyMapStmt(path, stmt, info)
		case StmtLocalVar:
			g.applyLocalStmt(path, stmt, info)
		case StmtIf:
			out = append(out, g.processIf(path, stmt, info, postCut)...)
			continue
		case StmtDomainEvalSwitch:
			out = append(out, g.processSwitch(path, stmt, info, postCut)...)
			continue
		case StmtEmit:
			g.applyEmitStmt(path)
		case StmtReturn:
			path.returned = true
		default:
			g.applyCutEffect(path, stmt)
		}
		out = append(out, path)
	}
	return out
}

func (g *tlaGenerator) processIf(path *tlaPath, stmt StmtIR, info tlaAction, postCut bool) []*tlaPath {
	cond := g.renderExpr(&stmt.Cond, path, info)
	incomingLocals := copyStringMap(path.locals)
	incomingTypes := copyTypeMap(path.localTypes)
	incomingPins := copyStringMap(path.pins)
	thenPath := path.clone()
	thenPath.guards = append(thenPath.guards, cond)
	thenPaths := g.processStmts([]*tlaPath{thenPath}, stmt.Then, info, postCut)
	elsePath := path.clone()
	elsePath.guards = append(elsePath.guards, fmt.Sprintf("~(%s)", cond))
	elsePaths := g.processStmts([]*tlaPath{elsePath}, stmt.Else, info, postCut)
	out := append([]*tlaPath{}, thenPaths...)
	out = append(out, elsePaths...)
	for _, branch := range out {
		branch.locals = copyStringMap(incomingLocals)
		branch.localTypes = copyTypeMap(incomingTypes)
		branch.pins = copyStringMap(incomingPins)
	}
	return out
}

func (g *tlaGenerator) processSwitch(path *tlaPath, stmt StmtIR, info tlaAction, postCut bool) []*tlaPath {
	if len(stmt.Cases) == 0 {
		return []*tlaPath{path}
	}
	incomingLocals := copyStringMap(path.locals)
	incomingTypes := copyTypeMap(path.localTypes)
	incomingPins := copyStringMap(path.pins)
	out := make([]*tlaPath, 0, len(stmt.Cases))
	for _, c := range stmt.Cases {
		branch := path.clone()
		if len(c.Body) > 0 {
			out = append(out, g.processStmts([]*tlaPath{branch}, c.Body, info, postCut)...)
		} else {
			out = append(out, branch)
		}
	}
	for _, branch := range out {
		branch.locals = copyStringMap(incomingLocals)
		branch.localTypes = copyTypeMap(incomingTypes)
		branch.pins = copyStringMap(incomingPins)
	}
	return out
}

func (g *tlaGenerator) applyAssignCtrl(path *tlaPath, stmt StmtIR, info tlaAction) {
	value := g.renderExpr(&stmt.Value, path, info)
	g.guardFieldAssignment(path, stmt.Field, value)
	path.subst[stmt.Field] = value
}

func (g *tlaGenerator) guardFieldAssignment(path *tlaPath, fieldName, value string) {
	field, ok := g.fieldsByName[fieldName]
	if !ok {
		return
	}
	arg := tlaCallArg(value)
	switch field.Kind {
	case FieldSet:
		path.guards = append(path.guards,
			fmt.Sprintf("Cardinality(%s) <= %d", arg, fieldBound(field)),
			fmt.Sprintf("%s \\in SUBSET %s", arg, g.fieldElemDomain(field)),
		)
	case FieldSeq:
		path.guards = append(path.guards,
			fmt.Sprintf("Len(%s) <= %d", arg, fieldBound(field)),
			fmt.Sprintf("\\A i \\in 1..Len(%s) : %s[i] \\in %s", arg, arg, g.fieldElemDomain(field)),
		)
	case FieldMap:
		path.guards = append(path.guards, fmt.Sprintf("%s \\in [%s -> %s]", arg, g.fieldKeyDomain(field), g.fieldValueDomain(field)))
	default:
		if !fieldIsBool(field) {
			path.guards = append(path.guards, fmt.Sprintf("%s \\in %s", arg, g.fieldScalarDomain(field)))
		}
	}
}

func (g *tlaGenerator) applySetStmt(path *tlaPath, stmt StmtIR, info tlaAction) {
	cur := path.currentVar(stmt.Field)
	value := g.renderExpr(&stmt.Value, path, info)
	if stmt.Kind == StmtSetAdd {
		next := tlaSetUnion(cur, value)
		if field, ok := g.fieldsByName[stmt.Field]; ok {
			path.guards = append(path.guards,
				fmt.Sprintf("%s \\in %s", tlaCallArg(value), g.fieldElemDomain(field)),
				fmt.Sprintf("Cardinality(%s) <= %d", tlaCallArg(next), fieldBound(field)),
			)
		}
		path.subst[stmt.Field] = next
		return
	}
	path.subst[stmt.Field] = tlaSetDiff(cur, value)
}

func (g *tlaGenerator) applyMapStmt(path *tlaPath, stmt StmtIR, info tlaAction) {
	field, ok := g.fieldsByName[stmt.Field]
	if !ok {
		return
	}
	key := g.renderExpr(&stmt.Key, path, info)
	path.guards = append(path.guards, fmt.Sprintf("%s \\in %s", key, g.fieldKeyDomain(field)))
	value := g.fieldSentinel(field)
	if stmt.Kind == StmtMapSet {
		value = g.renderExpr(&stmt.Value, path, info)
		path.guards = append(path.guards, fmt.Sprintf("%s \\in %s", tlaCallArg(value), g.fieldValueDomain(field)))
	}
	cur := path.currentVar(stmt.Field)
	if !tlaIsSimple(cur) {
		cur = "(" + cur + ")"
	}
	path.subst[stmt.Field] = fmt.Sprintf("[%s EXCEPT ![%s] = %s]", cur, key, value)
}

func (g *tlaGenerator) applyLocalStmt(path *tlaPath, stmt StmtIR, info tlaAction) {
	value := g.renderExpr(&stmt.Value, path, info)
	path.locals[stmt.VarName] = value
	vt := g.inferExprType(&stmt.Value, path, info)
	if vt.kind == tlaKindUnknown {
		if hint, ok := info.localHints[stmt.VarName]; ok {
			vt = valueTypeFromHint(hint)
		}
	}
	path.localTypes[stmt.VarName] = vt
	if !stmt.IsPinned {
		return
	}
	if pin, ok := info.pinForLocal(stmt.VarName); ok {
		path.pins[pin.name] = value
	}
}

func (g *tlaGenerator) applyEmitStmt(path *tlaPath) {
	curOutbox := path.currentVar("outbox")
	path.guards = append(path.guards, fmt.Sprintf("Len(%s) < %d", tlaCallArg(curOutbox), tlaMaxOutboxLen))
	path.subst["outbox"] = fmt.Sprintf("Append(%s, %s)", tlaCallArg(curOutbox), tlaOutboxMsgLit)
	curReminders := path.currentVar("reminders")
	path.subst["reminders"] = tlaSetUnion(curReminders, tlaQuote(g.ackName))
}

func (g *tlaGenerator) applyCutEffect(path *tlaPath, stmt StmtIR) {
	switch stmt.Kind {
	case StmtWakeSelf:
		path.subst["sf_wake"] = tlaSetUnion(path.currentVar("sf_wake"), tlaQuote(stmt.TargetMethod))
	case StmtScheduleReminder:
		path.subst["reminders"] = tlaSetUnion(path.currentVar("reminders"), tlaQuote(stmt.ReminderName))
	case StmtCancelReminder:
		path.subst["reminders"] = tlaSetDiff(path.currentVar("reminders"), tlaQuote(stmt.ReminderName))
	}
}

func (g *tlaGenerator) pathClauses(path *tlaPath, post map[string]string) []string {
	clauses := append([]string{}, path.guards...)
	unchanged := make([]string, 0, len(g.vars))
	for _, name := range g.vars {
		expr, ok := post[name]
		if !ok || expr == name {
			unchanged = append(unchanged, name)
			continue
		}
		clauses = append(clauses, fmt.Sprintf("%s' = %s", name, expr))
	}
	if len(unchanged) > 0 {
		clauses = append(clauses, fmt.Sprintf("UNCHANGED <<%s>>", strings.Join(unchanged, ", ")))
	}
	if len(clauses) == 0 {
		clauses = append(clauses, "TRUE")
	}
	return clauses
}

func (p *tlaPath) currentVar(name string) string {
	if p != nil {
		if value, ok := p.subst[name]; ok {
			return value
		}
	}
	return name
}

func (p *tlaPath) clone() *tlaPath {
	return &tlaPath{
		guards:         append([]string{}, p.guards...),
		bindings:       append([]tlaBinding{}, p.bindings...),
		subst:          copyStringMap(p.subst),
		entrySubst:     copyStringMap(p.entrySubst),
		locals:         copyStringMap(p.locals),
		localTypes:     copyTypeMap(p.localTypes),
		pins:           copyStringMap(p.pins),
		resultBindings: copyResultBindingMap(p.resultBindings),
		reqChoice:      copyStringMap(p.reqChoice),
		reqState:       copyStringMap(p.reqState),
		returned:       p.returned,
		failed:         p.failed,
	}
}

func copyStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func copyTypeMap(src map[string]tlaValueType) map[string]tlaValueType {
	dst := make(map[string]tlaValueType, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func copyResultBindingMap(src map[string]tlaResultBinding) map[string]tlaResultBinding {
	dst := make(map[string]tlaResultBinding, len(src))
	for key, value := range src {
		dst[key] = value
	}
	return dst
}

func (info tlaAction) pinForLocal(local string) (tlaPin, bool) {
	for _, pin := range info.pins {
		if pin.local == local {
			return pin, true
		}
	}
	return tlaPin{}, false
}

func (g *tlaGenerator) varsExcept(excluded ...string) []string {
	skip := make(map[string]bool, len(excluded))
	for _, name := range excluded {
		skip[name] = true
	}
	out := make([]string, 0, len(g.vars))
	for _, name := range g.vars {
		if !skip[name] {
			out = append(out, name)
		}
	}
	return out
}

func (g *tlaGenerator) renderStateExpr(expr ExprIR) string {
	return g.renderExpr(&expr, nil, tlaAction{})
}

func (g *tlaGenerator) renderExpr(expr *ExprIR, path *tlaPath, info tlaAction) string {
	if expr == nil {
		return "FALSE"
	}
	switch expr.Kind {
	case ExprLitString:
		return tlaQuote(expr.StrVal)
	case ExprLitBool:
		if expr.BoolVal {
			return "TRUE"
		}
		return "FALSE"
	case ExprLitInt:
		return strconv.FormatInt(expr.IntVal, 10)
	case ExprLitNil:
		return tlaQuote(tlaNoneSentinel)
	case ExprEnumConst:
		if literal, ok := enumConstLiteral(g.ir.Enums, expr.EnumType, expr.EnumValue); ok {
			return literal
		}
		return tlaQuote(expr.EnumValue)
	case ExprCtrlField:
		return currentVar(path, expr.Name)
	case ExprReqField:
		if expr.Name == "" {
			return tlaQuote(tlaNonEmptyID)
		}
		if path != nil {
			if choice, ok := path.reqChoice[expr.Name]; ok {
				return choice
			}
			if state, ok := path.reqState[expr.Name]; ok && state != "" {
				return state
			}
		}
		if state, ok := info.reqState[expr.Name]; ok && state != "" {
			return state
		}
		if choice, ok := info.reqChoice[expr.Name]; ok {
			return choice
		}
		return tlaQuote(tlaNonEmptyID)
	case ExprLocalVar:
		return g.renderLocalRef(expr.Name, path, info)
	case ExprUnary:
		return renderUnaryExpr(expr, g.renderExpr(expr.Left, path, info))
	case ExprBinary:
		left := g.renderExpr(expr.Left, path, info)
		right := g.renderExpr(expr.Right, path, info)
		return renderBinaryExpr(expr, left, right)
	case ExprCall:
		return g.renderCallExpr(expr, path, info)
	case ExprDomainResp:
		return g.domainRespValue(expr.TypeArg)
	default:
		return "FALSE"
	}
}

func (g *tlaGenerator) renderLocalRef(name string, path *tlaPath, info tlaAction) string {
	if path != nil {
		if binding, ok := path.resultBindings[name]; ok {
			return binding.tlaName
		}
		if value, ok := path.locals[name]; ok {
			return value
		}
	}
	if pin, ok := info.pinForLocal(name); ok {
		return pin.name
	}
	return name
}

func renderUnaryExpr(expr *ExprIR, child string) string {
	if expr.Left == nil {
		return "FALSE"
	}
	op := expr.Op
	if op == "!" {
		op = "~"
	}
	return fmt.Sprintf("%s(%s)", op, child)
}

func renderBinaryExpr(expr *ExprIR, left, right string) string {
	if expr.Left == nil || expr.Right == nil {
		return "FALSE"
	}
	return fmt.Sprintf("(%s %s %s)", left, tlaBinaryOp(expr.Op), right)
}

func tlaBinaryOp(op string) string {
	switch op {
	case "&&":
		return `/\`
	case "||":
		return `\/`
	case "==":
		return "="
	case "!=":
		return "/="
	case "/":
		return `\div`
	default:
		return op
	}
}

func (g *tlaGenerator) renderCallExpr(expr *ExprIR, path *tlaPath, info tlaAction) string {
	switch expr.FuncName {
	case "PinID":
		return g.renderPinIDExpr(expr, path, info)
	case "SetHas", "SetLen", "SetPeek":
		return g.renderSetCallExpr(expr, path, info)
	case "SeqLen", "SeqHas", "SeqHead", "SeqTail", "SeqAppend", "SeqPrepend", "SeqRemove":
		return g.renderSeqCallExpr(expr, path, info)
	case "MapGet":
		return g.renderMapGetExpr(expr, path, info)
	case "OutboxEmpty":
		return fmt.Sprintf("Len(%s) = 0", tlaCallArg(currentVar(path, "outbox")))
	case "Implies":
		return g.renderImpliesExpr(expr, path, info, false)
	default:
		return g.renderGenericCall(expr, path, info)
	}
}

func (g *tlaGenerator) renderPinIDExpr(expr *ExprIR, path *tlaPath, info tlaAction) string {
	if len(expr.Args) == 1 {
		return g.renderExpr(&expr.Args[0], path, info)
	}
	return tlaQuote(tlaNonEmptyID)
}

func (g *tlaGenerator) renderSetCallExpr(expr *ExprIR, path *tlaPath, info tlaAction) string {
	switch expr.FuncName {
	case "SetHas":
		if len(expr.Args) != 2 {
			return "FALSE"
		}
		set := g.renderExpr(&expr.Args[0], path, info)
		item := g.renderExpr(&expr.Args[1], path, info)
		if g.inferExprType(&expr.Args[0], path, info).kind == tlaKindSeq {
			seq := tlaCallArg(set)
			return fmt.Sprintf("(\\E i \\in 1..Len(%s) : %s[i] = %s)", seq, seq, tlaCallArg(item))
		}
		return fmt.Sprintf("(%s \\in %s)", item, set)
	case "SetLen":
		if len(expr.Args) != 1 {
			return "0"
		}
		set := g.renderExpr(&expr.Args[0], path, info)
		if g.inferExprType(&expr.Args[0], path, info).kind == tlaKindSeq {
			return fmt.Sprintf("Len(%s)", tlaCallArg(set))
		}
		return fmt.Sprintf("Cardinality(%s)", tlaCallArg(set))
	case "SetPeek":
		return g.renderSetPeek(expr, path, info)
	default:
		return "FALSE"
	}
}

func (g *tlaGenerator) renderSeqCallExpr(expr *ExprIR, path *tlaPath, info tlaAction) string {
	switch expr.FuncName {
	case "SeqLen":
		if len(expr.Args) != 1 {
			return "0"
		}
		return fmt.Sprintf("Len(%s)", tlaCallArg(g.renderExpr(&expr.Args[0], path, info)))
	case "SeqHas":
		if len(expr.Args) != 2 {
			return "FALSE"
		}
		seq := g.renderExpr(&expr.Args[0], path, info)
		item := g.renderExpr(&expr.Args[1], path, info)
		return fmt.Sprintf("SeqHas(%s, %s)", tlaCallArg(seq), tlaCallArg(item))
	case "SeqHead":
		if len(expr.Args) != 1 {
			return `""`
		}
		seq := g.renderExpr(&expr.Args[0], path, info)
		vt := g.inferExprType(&expr.Args[0], path, info)
		return fmt.Sprintf("SeqHead(%s, %s)", tlaCallArg(seq), tlaZeroValue(tlaElemType(vt)))
	case "SeqTail":
		if len(expr.Args) != 1 {
			return "<<>>"
		}
		return fmt.Sprintf("SeqTail(%s)", tlaCallArg(g.renderExpr(&expr.Args[0], path, info)))
	case "SeqAppend":
		if len(expr.Args) != 2 {
			return "FALSE"
		}
		seq := g.renderExpr(&expr.Args[0], path, info)
		item := g.renderExpr(&expr.Args[1], path, info)
		return fmt.Sprintf("Append(%s, %s)", seq, item)
	case "SeqPrepend":
		if len(expr.Args) != 2 {
			return "FALSE"
		}
		item := g.renderExpr(&expr.Args[0], path, info)
		seq := g.renderExpr(&expr.Args[1], path, info)
		return fmt.Sprintf("SeqPrepend(%s, %s)", tlaCallArg(item), tlaCallArg(seq))
	case "SeqRemove":
		if len(expr.Args) != 2 {
			return "FALSE"
		}
		seq := g.renderExpr(&expr.Args[0], path, info)
		item := g.renderExpr(&expr.Args[1], path, info)
		return fmt.Sprintf("SeqRemove(%s, %s)", tlaCallArg(seq), tlaCallArg(item))
	default:
		return "FALSE"
	}
}

func (g *tlaGenerator) renderMapGetExpr(expr *ExprIR, path *tlaPath, info tlaAction) string {
	if len(expr.Args) != 2 {
		return `""`
	}
	m := g.renderExpr(&expr.Args[0], path, info)
	key := g.renderExpr(&expr.Args[1], path, info)
	vt := g.inferExprType(&expr.Args[0], path, info)
	elem := tlaElemType(vt)
	return fmt.Sprintf("MapGet(%s, %s, %s, %s)", tlaCallArg(m), tlaCallArg(key), tlaZeroValue(elem), tlaMapSentinel(elem))
}

func (g *tlaGenerator) renderSetPeek(expr *ExprIR, path *tlaPath, info tlaAction) string {
	if len(expr.Args) != 1 {
		return `""`
	}
	set := g.renderExpr(&expr.Args[0], path, info)
	vt := g.inferExprType(&expr.Args[0], path, info)
	if vt.kind == tlaKindSeq {
		seq := tlaCallArg(set)
		set = fmt.Sprintf("({%s[i] : i \\in 1..Len(%s)})", seq, seq)
	}
	elem := tlaElemType(vt)
	switch elem.kind {
	case tlaKindBool:
		return fmt.Sprintf("(IF %s = {} THEN FALSE ELSE IF FALSE \\in %s THEN FALSE ELSE TRUE)", set, set)
	case tlaKindInt:
		return fmt.Sprintf("(IF %s = {} THEN 0 ELSE CHOOSE x \\in %s : \\A y \\in %s : x <= y)", set, set, set)
	case tlaKindString:
		bound := elem.bound
		if bound < 1 {
			bound = 1
		}
		values := append(stringScalarDomain(bound), g.collectStringLiterals(&expr.Args[0], info)...)
		values = sortedUnique(values)
		return fmt.Sprintf("SetPeek(%s, %s, %s)", set, tlaStringSequence(values), `""`)
	case tlaKindEnum:
		values := []string{""}
		if enum, ok := findEnum(g.ir.Enums, elem.enumType); ok {
			values = append(values, enumLiterals(enum)...)
		}
		values = sortedUnique(values)
		return fmt.Sprintf("SetPeek(%s, %s, %s)", set, tlaStringSequence(values), `""`)
	default:
		return fmt.Sprintf("SetPeek(%s, %s, %s)", set, tlaStringSequence([]string{"", tlaNonEmptyID}), `""`)
	}
}

func (g *tlaGenerator) renderImpliesExpr(expr *ExprIR, path *tlaPath, info tlaAction, temporal bool) string {
	if len(expr.Args) != 2 {
		return "FALSE"
	}
	left := g.renderExpr(&expr.Args[0], path, info)
	right := g.renderExpr(&expr.Args[1], path, info)
	if temporal {
		return fmt.Sprintf("(%s) ~> (%s)", left, right)
	}
	return fmt.Sprintf("(%s) => (%s)", left, right)
}

func (g *tlaGenerator) renderGenericCall(expr *ExprIR, path *tlaPath, info tlaAction) string {
	if len(expr.Args) == 0 {
		return expr.FuncName
	}
	args := make([]string, 0, len(expr.Args))
	for i := range expr.Args {
		args = append(args, g.renderExpr(&expr.Args[i], path, info))
	}
	return fmt.Sprintf("%s(%s)", expr.FuncName, strings.Join(args, ", "))
}

func currentVar(path *tlaPath, name string) string {
	if path != nil {
		return path.currentVar(name)
	}
	return name
}

func tlaCallArg(expr string) string {
	if tlaIsSimple(expr) || strings.HasPrefix(expr, `"`) || strings.HasPrefix(expr, "<<") || strings.HasPrefix(expr, "[") {
		return expr
	}
	return "(" + expr + ")"
}

func tlaIsSimple(text string) bool {
	if text == "" {
		return false
	}
	for i, r := range text {
		letter := (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || r == '_'
		digit := i > 0 && r >= '0' && r <= '9'
		if !letter && !digit {
			return false
		}
	}
	return true
}

func tlaSetUnion(current, value string) string {
	if tlaIsSimple(current) {
		return fmt.Sprintf("%s \\cup {%s}", current, value)
	}
	return fmt.Sprintf("(%s) \\cup {%s}", current, value)
}

func tlaSetDiff(current, value string) string {
	if tlaIsSimple(current) {
		return fmt.Sprintf("%s \\ {%s}", current, value)
	}
	return fmt.Sprintf("(%s) \\ {%s}", current, value)
}

func tlaStringSequence(values []string) string {
	quoted := make([]string, 0, len(values))
	for _, value := range values {
		quoted = append(quoted, tlaQuote(value))
	}
	return "<<" + strings.Join(quoted, ", ") + ">>"
}

func tlaZeroValue(vt tlaValueType) string {
	switch vt.kind {
	case tlaKindBool:
		return "FALSE"
	case tlaKindInt:
		return "0"
	case tlaKindSet:
		return "{}"
	case tlaKindSeq:
		return "<<>>"
	default:
		return `""`
	}
}

func tlaMapSentinel(vt tlaValueType) string {
	switch vt.kind {
	case tlaKindBool:
		return "FALSE"
	case tlaKindInt:
		return "0"
	default:
		return tlaQuote(tlaNoneSentinel)
	}
}

func (g *tlaGenerator) domainRespValue(ref TypeRef) string {
	if enum, ok := findEnum(g.ir.Enums, ref); ok && len(enum.Values) > 0 {
		values := make([]string, 0, len(enum.Values))
		for _, v := range enum.Values {
			values = append(values, enumRawLiteral(v))
		}
		sort.Strings(values)
		return tlaQuote(values[0])
	}
	switch ref.Name {
	case "bool":
		return "FALSE"
	case "int", "int8", "int16", "int32", "int64", "uint", "uint8", "uint16", "uint32", "uint64":
		return "0"
	default:
		return tlaQuote(tlaNonEmptyID)
	}
}

func (g *tlaGenerator) fieldInitExpr(field FieldIR) (string, error) {
	switch field.Kind {
	case FieldSet, FieldSeq, FieldMap:
		return g.collectionInitExpr(field)
	}
	if fieldIsBool(field) {
		return boolFieldInitExpr(field)
	}
	if enum, ok := g.findEnumField(field); ok {
		return enumDefaultLiteral(enum, field.DefaultVal)
	}
	if fieldIsInt(field) {
		return intFieldInitExpr(field)
	}
	value, err := g.fieldStringDefault(field)
	if err != nil {
		return "", err
	}
	return tlaQuote(value), nil
}

func (g *tlaGenerator) collectionInitExpr(field FieldIR) (string, error) {
	if field.Kind == FieldMap {
		raw := strings.TrimSpace(field.DefaultVal)
		if raw != "" && raw != "nil" {
			return "", fmt.Errorf("specgen: control field %q has unsupported map default %q", field.Name, field.DefaultVal)
		}
		return fmt.Sprintf("[k \\in %s |-> %s]", g.fieldKeyDomain(field), g.fieldSentinel(field)), nil
	}
	values, err := g.parseCollectionDefault(field)
	if err != nil {
		return "", err
	}
	if len(values) == 0 {
		if field.Kind == FieldSet {
			return "{}", nil
		}
		return "<<>>", nil
	}
	if field.Kind == FieldSet {
		values = sortedUnique(values)
	}
	if len(values) > fieldBound(field) {
		kind := "set"
		if field.Kind == FieldSeq {
			kind = "sequence"
		}
		return "", fmt.Errorf("specgen: control field %q %s default has %d elements, exceeding bound %d", field.Name, kind, len(values), fieldBound(field))
	}
	if field.Kind == FieldSet {
		return "{" + strings.Join(values, ", ") + "}", nil
	}
	return "<<" + strings.Join(values, ", ") + ">>", nil
}

func boolFieldInitExpr(field FieldIR) (string, error) {
	raw := strings.TrimSpace(field.DefaultVal)
	if raw == "" {
		return "FALSE", nil
	}
	switch strings.ToLower(raw) {
	case "true":
		return "TRUE", nil
	case "false":
		return "FALSE", nil
	default:
		return "", fmt.Errorf("specgen: control field %q has invalid boolean default %q", field.Name, field.DefaultVal)
	}
}

func intFieldInitExpr(field FieldIR) (string, error) {
	raw := strings.TrimSpace(field.DefaultVal)
	if raw == "" {
		return "0", nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return "", fmt.Errorf("specgen: control field %q has invalid integer default %q", field.Name, field.DefaultVal)
	}
	if value < 0 || value > int64(fieldBound(field)) {
		return "", fmt.Errorf("specgen: control field %q integer default %d is outside domain 0..%d", field.Name, value, fieldBound(field))
	}
	return strconv.FormatInt(value, 10), nil
}

func (g *tlaGenerator) parseCollectionDefault(field FieldIR) ([]string, error) {
	raw := strings.TrimSpace(field.DefaultVal)
	if raw == "" || raw == "nil" {
		return nil, nil
	}
	expr, err := goparser.ParseExpr(raw)
	if err != nil {
		return nil, fmt.Errorf("specgen: control field %q has invalid default %q: %w", field.Name, field.DefaultVal, err)
	}
	lit, ok := expr.(*ast.CompositeLit)
	if !ok {
		return nil, fmt.Errorf("specgen: control field %q default %q must be a composite literal", field.Name, field.DefaultVal)
	}
	values := make([]string, 0, len(lit.Elts))
	for _, elt := range lit.Elts {
		value, err := g.evalDefaultElement(field, elt)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}
	return values, nil
}

func (g *tlaGenerator) evalDefaultElement(field FieldIR, elt ast.Expr) (string, error) {
	if enum, ok := findEnum(g.ir.Enums, field.ElemType); ok {
		return evalEnumDefaultElement(field, enum, elt)
	}
	if typeIsBool(field.ElemType) {
		return evalBoolDefaultElement(field, elt)
	}
	if typeIsInt(field.ElemType) {
		return evalIntDefaultElement(field, elt)
	}
	return evalStringDefaultElement(field, elt)
}

func evalEnumDefaultElement(field FieldIR, enum EnumIR, elt ast.Expr) (string, error) {
	name, err := enumDefaultElementName(field, elt)
	if err != nil {
		return "", err
	}
	if name != "" {
		for _, v := range enum.Values {
			if v.Name == name || enumRawLiteral(v) == name {
				return enumValueLiteral(v), nil
			}
		}
	}
	return "", fmt.Errorf("specgen: control field %q default element %q is not in enum %s", field.Name, name, enum.Type.Name)
}

func enumDefaultElementName(field FieldIR, elt ast.Expr) (string, error) {
	switch node := elt.(type) {
	case *ast.Ident:
		return node.Name, nil
	case *ast.SelectorExpr:
		return node.Sel.Name, nil
	case *ast.BasicLit:
		if node.Kind == token.STRING {
			unquoted, err := strconv.Unquote(node.Value)
			if err != nil {
				return "", fmt.Errorf("specgen: control field %q has invalid string default element %q", field.Name, node.Value)
			}
			return unquoted, nil
		}
	}
	return "", nil
}

func evalBoolDefaultElement(field FieldIR, elt ast.Expr) (string, error) {
	if node, ok := elt.(*ast.Ident); ok {
		if node.Name == "true" {
			return "TRUE", nil
		}
		if node.Name == "false" {
			return "FALSE", nil
		}
	}
	return "", fmt.Errorf("specgen: control field %q has invalid boolean default element", field.Name)
}

func evalIntDefaultElement(field FieldIR, elt ast.Expr) (string, error) {
	value, err := evalIntLiteral(elt)
	if err != nil {
		return "", fmt.Errorf("specgen: control field %q has invalid integer default element: %w", field.Name, err)
	}
	if value < 0 || value > int64(fieldBound(field)) {
		return "", fmt.Errorf("specgen: control field %q default element %d is outside domain 0..%d", field.Name, value, fieldBound(field))
	}
	return strconv.FormatInt(value, 10), nil
}

func evalStringDefaultElement(field FieldIR, elt ast.Expr) (string, error) {
	value, err := evalStringLiteral(elt)
	if err != nil {
		return "", fmt.Errorf("specgen: control field %q has invalid string default element: %w", field.Name, err)
	}
	for _, allowed := range stringScalarDomain(fieldBound(field)) {
		if value == allowed {
			return tlaQuote(value), nil
		}
	}
	return "", fmt.Errorf("specgen: control field %q default element %q is outside string domain", field.Name, value)
}

func evalIntLiteral(elt ast.Expr) (int64, error) {
	switch node := elt.(type) {
	case *ast.BasicLit:
		if node.Kind == token.INT {
			return strconv.ParseInt(node.Value, 0, 64)
		}
	case *ast.UnaryExpr:
		if node.Op == token.SUB || node.Op == token.ADD {
			value, err := evalIntLiteral(node.X)
			if err != nil {
				return 0, err
			}
			if node.Op == token.SUB {
				return -value, nil
			}
			return value, nil
		}
	}
	return 0, errors.New("expected integer literal")
}

func evalStringLiteral(elt ast.Expr) (string, error) {
	lit, ok := elt.(*ast.BasicLit)
	if !ok || (lit.Kind != token.STRING && lit.Kind != token.CHAR) {
		return "", errors.New("expected string literal")
	}
	return strconv.Unquote(lit.Value)
}

func (g *tlaGenerator) fieldStringDefault(field FieldIR) (string, error) {
	raw := strings.TrimSpace(field.DefaultVal)
	if raw == "" || raw == "nil" {
		return "", nil
	}
	if unquoted, err := strconv.Unquote(raw); err == nil {
		return unquoted, nil
	}
	return raw, nil
}

func enumDefaultLiteral(enum EnumIR, rawDefault string) (string, error) {
	values := enumLiterals(enum)
	if len(values) == 0 {
		return "", fmt.Errorf("specgen: enum %s has no values", enum.Type.Name)
	}
	raw := strings.TrimSpace(rawDefault)
	if raw == "" || raw == "nil" || raw == `""` {
		return tlaQuote(values[0]), nil
	}
	name := raw
	if idx := strings.LastIndex(name, "."); idx >= 0 {
		name = name[idx+1:]
	}
	name = strings.TrimSpace(name)
	if unquoted, err := strconv.Unquote(name); err == nil {
		name = unquoted
	}
	for _, v := range enum.Values {
		if v.Name == name || enumRawLiteral(v) == name {
			return enumValueLiteral(v), nil
		}
	}
	return "", fmt.Errorf("specgen: enum default %q is not a value of %s", rawDefault, enum.Type.Name)
}

func (g *tlaGenerator) fieldTypeOKClause(field FieldIR) string {
	switch field.Kind {
	case FieldSet:
		return fmt.Sprintf("%s \\in SUBSET %s /\\ Cardinality(%s) <= %d", field.Name, g.fieldElemDomain(field), field.Name, fieldBound(field))
	case FieldSeq:
		return fmt.Sprintf("%s \\in Seq(%s) /\\ Len(%s) <= %d", field.Name, g.fieldElemDomain(field), field.Name, fieldBound(field))
	case FieldMap:
		return fmt.Sprintf("%s \\in [%s -> %s]", field.Name, g.fieldKeyDomain(field), g.fieldValueDomain(field))
	}
	return fmt.Sprintf("%s \\in %s", field.Name, g.fieldScalarDomain(field))
}

func fieldBound(field FieldIR) int {
	if field.Bound > 0 {
		return field.Bound
	}
	return 1
}

func (g *tlaGenerator) fieldScalarDomain(field FieldIR) string {
	if fieldIsBool(field) {
		return "BOOLEAN"
	}
	if enum, ok := g.findEnumField(field); ok {
		return tlaStringSet(enumLiterals(enum))
	}
	if fieldIsInt(field) {
		return fmt.Sprintf("0..%d", fieldBound(field))
	}
	values := stringScalarDomain(fieldBound(field))
	if def, err := g.fieldStringDefault(field); err == nil && def != "" {
		values = append(values, def)
	}
	return tlaStringSet(values)
}

func (g *tlaGenerator) fieldElemDomain(field FieldIR) string {
	if typeIsBool(field.ElemType) {
		return "BOOLEAN"
	}
	if enum, ok := findEnum(g.ir.Enums, field.ElemType); ok {
		return tlaStringSet(enumLiterals(enum))
	}
	if typeIsInt(field.ElemType) {
		return fmt.Sprintf("0..%d", fieldBound(field))
	}
	return tlaStringSet(stringScalarDomain(fieldBound(field)))
}

func (g *tlaGenerator) fieldKeyDomain(field FieldIR) string {
	if enum, ok := findEnum(g.ir.Enums, field.KeyType); ok {
		return tlaStringSet(enumLiterals(enum))
	}
	if typeIsBool(field.KeyType) {
		return "BOOLEAN"
	}
	if typeIsInt(field.KeyType) {
		return fmt.Sprintf("0..%d", fieldBound(field))
	}
	return tlaStringSet(stringScalarDomain(fieldBound(field)))
}

func (g *tlaGenerator) fieldValueDomain(field FieldIR) string {
	if enum, ok := findEnum(g.ir.Enums, field.ElemType); ok {
		values := append([]string{tlaNoneSentinel}, enumLiterals(enum)...)
		return tlaStringSet(values)
	}
	if typeIsBool(field.ElemType) {
		return "BOOLEAN"
	}
	if typeIsInt(field.ElemType) {
		return fmt.Sprintf("0..%d", fieldBound(field))
	}
	values := append([]string{tlaNoneSentinel}, stringScalarDomain(fieldBound(field))...)
	return tlaStringSet(values)
}

func (g *tlaGenerator) fieldSentinel(field FieldIR) string {
	if typeIsBool(field.ElemType) {
		return "FALSE"
	}
	if typeIsInt(field.ElemType) {
		return "0"
	}
	return tlaQuote(tlaNoneSentinel)
}

func fieldIsBool(field FieldIR) bool {
	return field.underlyingBool || field.GoType.Name == "bool"
}

func fieldIsInt(field FieldIR) bool {
	return typeIsInt(field.GoType)
}

func (g *tlaGenerator) findEnumField(field FieldIR) (EnumIR, bool) {
	return findEnum(g.ir.Enums, field.GoType)
}

func typeIsBool(ref TypeRef) bool {
	return ref.Name == "bool"
}

func typeIsInt(ref TypeRef) bool {
	switch ref.Name {
	case "int", "int8", "int16", "int32", "int64", "uint", "uint8", "uint16", "uint32", "uint64", "byte", "rune", "uintptr":
		return true
	default:
		return false
	}
}

func stringScalarDomain(bound int) []string {
	if bound < 1 {
		bound = 1
	}
	values := make([]string, 0, min(bound, tlaStringDomainPreallocCap)+1)
	for i := 0; i <= bound; i++ {
		if i == 0 {
			values = append(values, "")
			continue
		}
		values = append(values, fmt.Sprintf("s%d", i))
	}
	return values
}

func enumLiterals(enum EnumIR) []string {
	values := make([]string, 0, len(enum.Values))
	for _, v := range enum.Values {
		values = append(values, enumRawLiteral(v))
	}
	return sortedUnique(values)
}

func enumValueLiteral(value EnumValueIR) string {
	return tlaQuote(enumRawLiteral(value))
}

func enumRawLiteral(value EnumValueIR) string {
	if unquoted, err := strconv.Unquote(value.Literal); err == nil {
		return unquoted
	}
	return value.Literal
}

func enumConstLiteral(enums []EnumIR, ref TypeRef, name string) (string, bool) {
	enum, ok := findEnum(enums, ref)
	if !ok {
		return "", false
	}
	for _, value := range enum.Values {
		if value.Name == name || enumRawLiteral(value) == name {
			return enumValueLiteral(value), true
		}
	}
	return "", false
}

func tlaQuote(value string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range value {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func tlaStringSet(values []string) string {
	quoted := make([]string, 0, len(values))
	for _, value := range values {
		quoted = append(quoted, tlaQuote(value))
	}
	quoted = sortedUnique(quoted)
	return "{" + strings.Join(quoted, ", ") + "}"
}

func sortedUnique(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

func tlaBinaryProducesBool(op string) bool {
	switch op {
	case "==", "!=", "<", ">", "<=", ">=", "&&", "||", "=>":
		return true
	default:
		return false
	}
}

func (s tlaSegment) actionName() string {
	if idx := strings.LastIndex(s.name, "_S"); idx > 0 {
		return s.name[:idx]
	}
	return s.name
}

func walkRenderedStmts(stmts []StmtIR, visit func(StmtIR)) {
	for _, stmt := range stmts {
		visit(stmt)
		walkRenderedStmts(stmt.Then, visit)
		walkRenderedStmts(stmt.Else, visit)
		for _, c := range stmt.Cases {
			walkRenderedStmts(c.Body, visit)
		}
	}
}

func walkRenderedExprs(stmts []StmtIR, visit func(ExprIR)) {
	var walkStmt func(StmtIR)
	walkStmt = func(stmt StmtIR) {
		exprs := make([]*ExprIR, 0, 2)
		switch stmt.Kind {
		case StmtRequire, StmtBranchRequire:
			exprs = append(exprs, &stmt.Cond)
		case StmtAssignCtrl, StmtSetAdd, StmtSetDel, StmtLocalVar:
			exprs = append(exprs, &stmt.Value)
		case StmtMapSet:
			exprs = append(exprs, &stmt.Key, &stmt.Value)
		case StmtMapDel:
			exprs = append(exprs, &stmt.Key)
		case StmtIf:
			exprs = append(exprs, &stmt.Cond)
		}
		for _, expr := range exprs {
			walkExpr(expr, visit)
		}
		switch stmt.Kind {
		case StmtIf:
			for _, child := range stmt.Then {
				walkStmt(child)
			}
			for _, child := range stmt.Else {
				walkStmt(child)
			}
		case StmtDomainEvalSwitch:
			for _, c := range stmt.Cases {
				for _, child := range c.Body {
					walkStmt(child)
				}
			}
		}
	}
	for _, stmt := range stmts {
		walkStmt(stmt)
	}
}

func walkExpr(expr *ExprIR, visit func(ExprIR)) {
	if expr == nil {
		return
	}
	visit(*expr)
	walkExpr(expr.Left, visit)
	walkExpr(expr.Right, visit)
	for i := range expr.Args {
		walkExpr(&expr.Args[i], visit)
	}
}
