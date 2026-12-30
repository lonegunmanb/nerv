package specgen

import (
	"errors"
	"fmt"
	"strings"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

// ValidateIR checks the static rules for an actor specification.
func ValidateIR(ir *ActorSpecIR) error {
	if ir == nil {
		return &ValidationError{Diagnostics: []Diagnostic{{
			Code: "SPEC007", Pos: SourcePos{File: "<spec>", Line: 1, Col: 1}, Message: "actor specification is nil",
		}}}
	}
	var diags []Diagnostic
	diags = append(diags, validateSyntax(ir)...)
	diags = append(diags, validateBareRequests(ir)...)
	diags = append(diags, validateDomainRespCaptures(ir)...)
	diags = append(diags, validateBounds(ir)...)
	diags = append(diags, validateEvalSwitches(ir)...)
	diags = append(diags, validateSingleFlight(ir)...)
	diags = append(diags, validateReferences(ir)...)
	diags = append(diags, validateGuardsAndCuts(ir)...)
	diags = append(diags, validateNamesAndReachability(ir)...)
	if len(diags) == 0 {
		return nil
	}
	return &ValidationError{Diagnostics: diags}
}

func validateBareRequests(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	for _, action := range ir.Actions {
		for _, stage := range action.Stages {
			diags = append(diags, validateBareRequestStmts(ir, stage.Stmts)...)
			if stage.CutStmt != nil {
				diags = append(diags, validateBareRequestStmts(ir, []StmtIR{*stage.CutStmt})...)
			}
		}
	}
	return diags
}

func validateDomainRespCaptures(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	for _, action := range ir.Actions {
		if _, err := planActionDomainResp(action); err != nil {
			var planErr *domRespPlanError
			if errors.As(err, &planErr) {
				diags = append(diags, newDiagnostic("SPEC001", normalizePos(ir, planErr.pos), "%s", planErr.msg))
				continue
			}
			diags = append(diags, newDiagnostic("SPEC001", normalizePos(ir, action.Pos), "%s", err.Error()))
		}
	}
	return diags
}

func validateBareRequestStmts(ir *ActorSpecIR, stmts []StmtIR) []Diagnostic {
	var diags []Diagnostic
	for _, stmt := range stmts {
		if stmt.Kind == StmtDomainEvalSwitch {
			for _, arg := range stmt.Args {
				diags = append(diags, validateBareRequestExpr(ir, arg, true)...)
			}
			for _, c := range stmt.Cases {
				diags = append(diags, validateBareRequestStmts(ir, c.Body)...)
			}
			continue
		}
		for _, expr := range stmtExpressions(stmt) {
			diags = append(diags, validateBareRequestExpr(ir, expr, false)...)
		}
		diags = append(diags, validateBareRequestStmts(ir, stmt.Then)...)
		diags = append(diags, validateBareRequestStmts(ir, stmt.Else)...)
	}
	return diags
}

func validateBareRequestExpr(ir *ActorSpecIR, expr ExprIR, allowBare bool) []Diagnostic {
	if expr.Kind == ExprReqField && expr.Name == "" && !allowBare {
		return []Diagnostic{newDiagnostic("SPEC001", normalizePos(ir, expr.Pos),
			"bare request is only supported as a domain evaluation argument; use request fields for scalar conditions")}
	}
	var diags []Diagnostic
	if expr.Left != nil {
		diags = append(diags, validateBareRequestExpr(ir, *expr.Left, allowBare)...)
	}
	if expr.Right != nil {
		diags = append(diags, validateBareRequestExpr(ir, *expr.Right, allowBare)...)
	}
	for _, arg := range expr.Args {
		diags = append(diags, validateBareRequestExpr(ir, arg, allowBare)...)
	}
	return diags
}

func validateSyntax(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	for _, action := range ir.Actions {
		for _, stage := range action.Stages {
			diags = append(diags, validateStmtSyntax(ir, stage.Stmts)...)
			if stage.CutStmt != nil {
				diags = append(diags, validateStmtSyntax(ir, []StmtIR{*stage.CutStmt})...)
			}
		}
	}
	for _, prop := range ir.Invariants {
		diags = append(diags, validateExprSyntax(ir, prop.Expr)...)
	}
	for _, prop := range ir.Liveness {
		diags = append(diags, validateExprSyntax(ir, prop.Expr)...)
	}
	return diags
}

func validateStmtSyntax(ir *ActorSpecIR, stmts []StmtIR) []Diagnostic {
	var diags []Diagnostic
	for _, stmt := range stmts {
		if stmt.Kind < StmtRequire || stmt.Kind > StmtReturn {
			diags = append(diags, newDiagnostic("SPEC001", normalizePos(ir, stmt.Pos), "unsupported statement kind %d", stmt.Kind))
			continue
		}
		diags = append(diags, validateStmtExprs(ir, stmt)...)
		if stmt.Kind == StmtIf {
			diags = append(diags, validateStmtSyntax(ir, stmt.Then)...)
			diags = append(diags, validateStmtSyntax(ir, stmt.Else)...)
		}
		if stmt.Kind == StmtDomainEvalSwitch {
			for _, c := range stmt.Cases {
				diags = append(diags, validateStmtSyntax(ir, c.Body)...)
			}
		}
	}
	return diags
}

func validateStmtExprs(ir *ActorSpecIR, stmt StmtIR) []Diagnostic {
	exprs := stmtExpressions(stmt)
	var diags []Diagnostic
	for _, expr := range exprs {
		diags = append(diags, validateExprSyntax(ir, expr)...)
	}
	return diags
}

func stmtExpressions(stmt StmtIR) []ExprIR {
	exprs := []ExprIR{stmt.Cond, stmt.Value, stmt.Key, stmt.TTL, stmt.TargetID, stmt.Resp, stmt.Err}
	exprs = append(exprs, stmt.Args...)
	for _, pair := range stmt.KV {
		exprs = append(exprs, pair.Value)
	}
	return exprs
}

func validateExprSyntax(ir *ActorSpecIR, expr ExprIR) []Diagnostic {
	var diags []Diagnostic
	if expr.Kind < ExprLitString || expr.Kind > ExprDomainResp {
		return append(diags, newDiagnostic("SPEC001", normalizePos(ir, expr.Pos), "unsupported expression kind %d", expr.Kind))
	}
	if expr.Kind == ExprCall && !isExpressionBuiltin(expr.FuncName) {
		diags = append(diags, newDiagnostic("SPEC001", normalizePos(ir, expr.Pos), "non-whitelist builtin call %q", expr.FuncName))
	}
	if expr.Left != nil {
		diags = append(diags, validateExprSyntax(ir, *expr.Left)...)
	}
	if expr.Right != nil {
		diags = append(diags, validateExprSyntax(ir, *expr.Right)...)
	}
	for _, arg := range expr.Args {
		diags = append(diags, validateExprSyntax(ir, arg)...)
	}
	return diags
}

func validateBounds(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	for _, field := range ir.ControlFields {
		if fieldNeedsBound(field, ir.Enums) && field.Bound <= 0 {
			diags = append(diags, newDiagnostic("SPEC002", normalizePos(ir, field.Pos),
				"control field %q requires a positive //tla:bound", field.Name))
		}
	}
	return diags
}

func fieldNeedsBound(field FieldIR, enums []EnumIR) bool {
	switch field.Kind {
	case FieldSet, FieldSeq, FieldMap:
		return true
	}
	if field.underlyingBool || field.GoType.Name == "bool" {
		return false
	}
	return !isEnumType(field.GoType, enums)
}

func isEnumType(ref TypeRef, enums []EnumIR) bool {
	for _, enum := range enums {
		if enum.Type.Name == ref.Name && enum.Type.PkgPath == ref.PkgPath {
			return true
		}
	}
	return false
}

func validateEvalSwitches(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	for _, action := range ir.Actions {
		for _, stage := range action.Stages {
			diags = append(diags, validateSwitchesInStmts(ir, stage.Stmts)...)
			if stage.CutStmt != nil {
				diags = append(diags, validateSwitchesInStmts(ir, []StmtIR{*stage.CutStmt})...)
			}
		}
	}
	return diags
}

func validateSwitchesInStmts(ir *ActorSpecIR, stmts []StmtIR) []Diagnostic {
	var diags []Diagnostic
	for _, stmt := range stmts {
		switch stmt.Kind {
		case StmtDomainEvalSwitch:
			diags = append(diags, validateSwitch(ir, stmt)...)
			for _, c := range stmt.Cases {
				diags = append(diags, validateSwitchesInStmts(ir, c.Body)...)
			}
		case StmtIf:
			diags = append(diags, validateSwitchesInStmts(ir, stmt.Then)...)
			diags = append(diags, validateSwitchesInStmts(ir, stmt.Else)...)
		}
	}
	return diags
}

func validateSwitch(ir *ActorSpecIR, stmt StmtIR) []Diagnostic {
	var diags []Diagnostic
	if !hasInvalidSwitchCaseLabel(stmt.Cases) {
		diags = append(diags, validateSwitchCoverage(ir, stmt)...)
	}
	for _, c := range stmt.Cases {
		if c.invalidBody {
			continue
		}
		if len(c.Body) == 0 {
			diags = append(diags, newDiagnostic("SPEC003", normalizePos(ir, c.Pos), "switch case body must not be empty"))
			continue
		}
		if !hasEffectfulStmt(c.Body) {
			diags = append(diags, newDiagnostic("SPEC003", normalizePos(ir, c.Pos),
				"switch case body must modify state, emit, or return"))
		}
	}
	return diags
}

func hasInvalidSwitchCaseLabel(cases []SwitchCaseIR) bool {
	for _, c := range cases {
		if c.invalidLabel {
			return true
		}
	}
	return false
}

func validateSwitchCoverage(ir *ActorSpecIR, stmt StmtIR) []Diagnostic {
	enum, ok := findEnum(ir.Enums, stmt.ResultEnumType)
	if hasDefaultCase(stmt.Cases) {
		return nil
	}
	if !ok || len(enum.Values) == 0 {
		return []Diagnostic{newDiagnostic("SPEC003", normalizePos(ir, stmt.Pos),
			"switch on %s requires a finite enum or explicit default", typeRefName(stmt.ResultEnumType))}
	}
	missing := missingEnumValues(enum, stmt.Cases)
	if len(missing) == 0 {
		return nil
	}
	return []Diagnostic{newDiagnostic("SPEC003", normalizePos(ir, stmt.Pos),
		"switch on %s is missing enum values %s", enum.Type.Name, strings.Join(missing, ", "))}
}

func hasDefaultCase(cases []SwitchCaseIR) bool {
	for _, c := range cases {
		if c.IsDefault {
			return true
		}
	}
	return false
}

func missingEnumValues(enum EnumIR, cases []SwitchCaseIR) []string {
	valueKey := make(map[string]string, len(enum.Values))
	canonical := make([]EnumValueIR, 0, len(enum.Values))
	distinct := make(map[string]bool, len(enum.Values))
	for _, value := range enum.Values {
		key := enumValueKey(value)
		valueKey[value.Name] = key
		if distinct[key] {
			continue
		}
		distinct[key] = true
		canonical = append(canonical, value)
	}
	seen := make(map[string]bool, len(canonical))
	for _, c := range cases {
		for _, name := range c.EnumValues {
			if key, exists := valueKey[name]; exists {
				seen[key] = true
			}
		}
	}
	var missing []string
	for _, value := range canonical {
		if !seen[enumValueKey(value)] {
			missing = append(missing, value.Name)
		}
	}
	return missing
}

func enumValueKey(value EnumValueIR) string {
	if value.Literal != "" {
		return value.Literal
	}
	return value.Name
}

func typeRefName(ref TypeRef) string {
	if ref.Name == "" {
		return "<unknown>"
	}
	return ref.Name
}

func findEnum(enums []EnumIR, ref TypeRef) (EnumIR, bool) {
	for _, enum := range enums {
		if enum.Type.Name == ref.Name && enum.Type.PkgPath == ref.PkgPath {
			return enum, true
		}
	}
	return EnumIR{}, false
}

func hasEffectfulStmt(stmts []StmtIR) bool {
	for _, stmt := range stmts {
		if isEffectfulStmt(stmt) {
			return true
		}
	}
	return false
}

func isEffectfulStmt(stmt StmtIR) bool {
	switch stmt.Kind {
	case StmtAssignCtrl, StmtSetAdd, StmtSetDel, StmtMapSet, StmtMapDel, StmtEmit, StmtReturn:
		return true
	case StmtIf:
		return hasEffectfulStmt(stmt.Then) || hasEffectfulStmt(stmt.Else)
	case StmtDomainEvalSwitch:
		for _, c := range stmt.Cases {
			if hasEffectfulStmt(c.Body) {
				return true
			}
		}
	}
	return false
}

func validateSingleFlight(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	for _, action := range ir.Actions {
		diags = append(diags, validateActionSingleFlight(ir, action)...)
	}
	return diags
}

type localBinding struct {
	id     int
	pinned bool
}

type localScope struct {
	parent *localScope
	vars   map[string]localBinding
}

func newLocalScope(parent *localScope) *localScope {
	return &localScope{parent: parent, vars: make(map[string]localBinding)}
}

func (s *localScope) lookup(name string) (localBinding, bool) {
	for scope := s; scope != nil; scope = scope.parent {
		if binding, ok := scope.vars[name]; ok {
			return binding, true
		}
	}
	return localBinding{}, false
}

func (s *localScope) declare(name string, binding localBinding) {
	if name == "" || name == "_" {
		return
	}
	s.vars[name] = binding
}

func validateActionSingleFlight(ir *ActorSpecIR, action ActionIR) []Diagnostic {
	var diags []Diagnostic
	scope := newLocalScope(nil)
	nextID := 1
	for cutIdx, stage := range action.Stages {
		collectTopLevelLocals(stage.Stmts, scope, &nextID)
		if stage.CutReason != CutEffectsCall {
			continue
		}
		candidates := unpinnedCandidates(scope)
		diags = append(diags, findCutCrossingRefs(ir, action, cutIdx, scope, candidates)...)
		if action.SingleFlight {
			diags = append(diags, validatePostEffectsGuards(ir, action, cutIdx)...)
		}
		declareEffectsResult(scope, stage.CutStmt, &nextID)
	}
	return diags
}

func collectTopLevelLocals(stmts []StmtIR, scope *localScope, nextID *int) {
	for _, stmt := range stmts {
		if stmt.Kind != StmtLocalVar {
			continue
		}
		scope.declare(stmt.VarName, localBinding{id: *nextID, pinned: stmt.IsPinned})
		*nextID++
	}
}

func unpinnedCandidates(scope *localScope) map[int]bool {
	candidates := make(map[int]bool)
	for _, binding := range scope.vars {
		if !binding.pinned {
			candidates[binding.id] = true
		}
	}
	return candidates
}

func declareEffectsResult(scope *localScope, cut *StmtIR, nextID *int) {
	if cut == nil || cut.Kind != StmtEffectsCall {
		return
	}
	declareEffectsBinding(scope, cut.VarName, nextID)
	if cut.HasError {
		declareEffectsBinding(scope, "err", nextID)
	}
}

func declareEffectsBinding(scope *localScope, name string, nextID *int) {
	if name == "" || name == "_" {
		return
	}
	if _, exists := scope.vars[name]; exists {
		return
	}
	scope.vars[name] = localBinding{id: *nextID}
	*nextID++
}

func findCutCrossingRefs(ir *ActorSpecIR, action ActionIR, cutIdx int, scope *localScope, candidates map[int]bool) []Diagnostic {
	if len(candidates) == 0 {
		return nil
	}
	scan := newLocalScope(nil)
	for name, binding := range scope.vars {
		scan.vars[name] = binding
	}
	var refs []ExprIR
	for i := cutIdx + 1; i < len(action.Stages); i++ {
		stage := action.Stages[i]
		scanStmtsForRefs(stage.Stmts, scan, candidates, &refs)
		if stage.CutStmt != nil {
			scanStmtForRefs(*stage.CutStmt, scan, candidates, &refs)
			declareScanCutResult(scan, stage.CutStmt)
		}
	}
	var diags []Diagnostic
	for _, ref := range refs {
		diags = append(diags, newDiagnostic("SPEC004", normalizePos(ir, ref.Pos),
			"unpinned local variable %q crosses a CutEffectsCall boundary", ref.Name))
	}
	return diags
}

func scanStmtsForRefs(stmts []StmtIR, scope *localScope, candidates map[int]bool, refs *[]ExprIR) {
	for _, stmt := range stmts {
		scanStmtForRefs(stmt, scope, candidates, refs)
	}
}

func scanStmtForRefs(stmt StmtIR, scope *localScope, candidates map[int]bool, refs *[]ExprIR) {
	for _, expr := range stmtExpressions(stmt) {
		scanExprForRefs(expr, scope, candidates, refs)
	}
	switch stmt.Kind {
	case StmtLocalVar:
		scope.declare(stmt.VarName, localBinding{id: -1, pinned: stmt.IsPinned})
	case StmtIf:
		scanStmtsForRefs(stmt.Then, newLocalScope(scope), candidates, refs)
		scanStmtsForRefs(stmt.Else, newLocalScope(scope), candidates, refs)
	case StmtDomainEvalSwitch:
		for _, c := range stmt.Cases {
			scanStmtsForRefs(c.Body, newLocalScope(scope), candidates, refs)
		}
	}
}

func scanExprForRefs(expr ExprIR, scope *localScope, candidates map[int]bool, refs *[]ExprIR) {
	if expr.Kind == ExprLocalVar {
		if binding, ok := scope.lookup(expr.Name); ok && candidates[binding.id] && !binding.pinned {
			*refs = append(*refs, expr)
		}
	}
	if expr.Left != nil {
		scanExprForRefs(*expr.Left, scope, candidates, refs)
	}
	if expr.Right != nil {
		scanExprForRefs(*expr.Right, scope, candidates, refs)
	}
	for _, arg := range expr.Args {
		scanExprForRefs(arg, scope, candidates, refs)
	}
}

func declareScanCutResult(scope *localScope, cut *StmtIR) {
	if cut.Kind != StmtEffectsCall {
		return
	}
	declareScanBinding(scope, cut.VarName)
	if cut.HasError {
		declareScanBinding(scope, "err")
	}
}

func declareScanBinding(scope *localScope, name string) {
	if name == "" || name == "_" {
		return
	}
	if _, exists := scope.vars[name]; !exists {
		scope.vars[name] = localBinding{id: -1}
	}
}

func validatePostEffectsGuards(ir *ActorSpecIR, action ActionIR, cutIdx int) []Diagnostic {
	var diags []Diagnostic
	for i := cutIdx + 1; i < len(action.Stages); i++ {
		stage := action.Stages[i]
		if !hasControlWrite(stage.Stmts) {
			continue
		}
		if len(stage.Stmts) > 0 && stage.Stmts[0].Kind == StmtRequire {
			continue
		}
		pos := action.Pos
		if len(stage.Stmts) > 0 {
			pos = stage.Stmts[0].Pos
		}
		diags = append(diags, newDiagnostic("SPEC004", normalizePos(ir, pos),
			"single-flight action %q must start post-effects stages with Require", action.Name))
	}
	return diags
}

func hasControlWrite(stmts []StmtIR) bool {
	for _, stmt := range stmts {
		switch stmt.Kind {
		case StmtAssignCtrl, StmtSetAdd, StmtSetDel, StmtMapSet, StmtMapDel:
			return true
		case StmtIf:
			if hasControlWrite(stmt.Then) || hasControlWrite(stmt.Else) {
				return true
			}
		case StmtDomainEvalSwitch:
			for _, c := range stmt.Cases {
				if hasControlWrite(c.Body) {
					return true
				}
			}
		}
	}
	return false
}

func validateReferences(ir *ActorSpecIR) []Diagnostic {
	actionNames := make(map[string]bool, len(ir.Actions))
	for _, action := range ir.Actions {
		actionNames[action.Name] = true
	}
	ackName := ir.AckReminderName
	if ackName == "" {
		ackName = actorrt.DefaultAckReminderName
	}
	var diags []Diagnostic
	forEachStmt(ir, func(stmt StmtIR) {
		switch stmt.Kind {
		case StmtWakeSelf:
			if !actionNames[stmt.TargetMethod] {
				diags = append(diags, newDiagnostic("SPEC005", normalizePos(ir, stmt.Pos),
					"WakeSelf targets unknown action %q", stmt.TargetMethod))
			}
		case StmtScheduleReminder, StmtCancelReminder:
			switch stmt.ReminderName {
			case "":
				diags = append(diags, newDiagnostic("SPEC005", normalizePos(ir, stmt.Pos),
					"reminder name must not be empty"))
			case ackName:
				diags = append(diags, newDiagnostic("SPEC005", normalizePos(ir, stmt.Pos),
					"reminder name %q conflicts with the ack reminder", stmt.ReminderName))
			}
		}
	})
	return diags
}

func validateGuardsAndCuts(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	for _, action := range ir.Actions {
		for _, stage := range action.Stages {
			diags = append(diags, validateStageShape(ir, stage)...)
			seenNonGuard := false
			for _, stmt := range stage.Stmts {
				if stmt.Kind == StmtRequire {
					if seenNonGuard {
						diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, stmt.Pos),
							"Require must appear only in the leading guard section of a stage"))
					}
					continue
				}
				seenNonGuard = true
				if stmt.Kind == StmtBranchRequire {
					diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, stmt.Pos),
						"BranchRequire is only allowed inside a branch"))
				}
				if stmt.Kind == StmtIf || stmt.Kind == StmtDomainEvalSwitch {
					diags = append(diags, validateNestedStmts(ir, stmt)...)
				}
			}
		}
	}
	return diags
}

func validateStageShape(ir *ActorSpecIR, stage StageIR) []Diagnostic {
	var diags []Diagnostic
	for _, stmt := range stage.Stmts {
		if isCutStmt(stmt.Kind) {
			diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, stmt.Pos),
				"cut point statements must appear only in CutStmt"))
		}
	}
	if stage.CutStmt == nil {
		if stage.CutReason != CutEndOfTurn {
			diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, SourcePos{}),
				"stage cut reason requires a cut statement"))
		}
		return diags
	}
	reason, isCut := cutReasonFor(stage.CutStmt.Kind)
	if !isCut {
		diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, stage.CutStmt.Pos),
			"CutStmt must be a cut point statement"))
	} else if stage.CutReason != reason {
		diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, stage.CutStmt.Pos),
			"CutReason does not match CutStmt"))
	}
	return diags
}

func validateNestedStmts(ir *ActorSpecIR, parent StmtIR) []Diagnostic {
	children := parent.Then
	if parent.Kind == StmtIf {
		children = append(append([]StmtIR{}, parent.Then...), parent.Else...)
	}
	if parent.Kind == StmtDomainEvalSwitch {
		for _, c := range parent.Cases {
			children = append(children, c.Body...)
		}
	}
	var diags []Diagnostic
	for _, stmt := range children {
		if stmt.Kind == StmtRequire {
			diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, stmt.Pos),
				"Require is not allowed inside a branch"))
			continue
		}
		if isCutStmt(stmt.Kind) {
			diags = append(diags, newDiagnostic("SPEC006", normalizePos(ir, stmt.Pos),
				"cut point statements must not be nested inside branches"))
			continue
		}
		if stmt.Kind == StmtIf || stmt.Kind == StmtDomainEvalSwitch {
			diags = append(diags, validateNestedStmts(ir, stmt)...)
		}
	}
	return diags
}

func isCutStmt(kind StmtKind) bool {
	switch kind {
	case StmtEffectsCall, StmtWakeSelf, StmtScheduleReminder, StmtCancelReminder:
		return true
	default:
		return false
	}
}

func validateNamesAndReachability(ir *ActorSpecIR) []Diagnostic {
	var diags []Diagnostic
	if ir.ActorName == "" && ir.ActorType == "" {
		diags = append(diags, newDiagnostic("SPEC007", normalizePos(ir, SourcePos{}),
			"exactly one //nerv:actor struct is required"))
	} else if len(ir.Actions) == 0 {
		diags = append(diags, newDiagnostic("SPEC007", normalizePos(ir, SourcePos{}),
			"at least one //nerv:rpc action is required"))
	}
	diags = append(diags, validateUniqueActionNames(ir)...)
	diags = append(diags, validateUniqueControlFields(ir)...)
	diags = append(diags, validateUniqueProperties(ir)...)
	diags = append(diags, validateWakeReachability(ir)...)
	return diags
}

func validateUniqueActionNames(ir *ActorSpecIR) []Diagnostic {
	seen := make(map[string]bool, len(ir.Actions))
	var diags []Diagnostic
	for _, action := range ir.Actions {
		if seen[action.Name] {
			diags = append(diags, newDiagnostic("SPEC007", normalizePos(ir, action.Pos), "duplicate action name %q", action.Name))
			continue
		}
		seen[action.Name] = true
	}
	return diags
}

func validateUniqueControlFields(ir *ActorSpecIR) []Diagnostic {
	seen := make(map[string]bool, len(ir.ControlFields))
	var diags []Diagnostic
	for _, field := range ir.ControlFields {
		if seen[field.Name] {
			diags = append(diags, newDiagnostic("SPEC007", normalizePos(ir, field.Pos), "duplicate control field %q", field.Name))
			continue
		}
		seen[field.Name] = true
	}
	return diags
}

func validateUniqueProperties(ir *ActorSpecIR) []Diagnostic {
	seen := make(map[string]bool, len(ir.Invariants)+len(ir.Liveness))
	var diags []Diagnostic
	for _, prop := range ir.Invariants {
		if seen[prop.Name] {
			diags = append(diags, newDiagnostic("SPEC007", normalizePos(ir, prop.Pos), "duplicate property name %q", prop.Name))
			continue
		}
		seen[prop.Name] = true
	}
	for _, prop := range ir.Liveness {
		if seen[prop.Name] {
			diags = append(diags, newDiagnostic("SPEC007", normalizePos(ir, prop.Pos), "duplicate property name %q", prop.Name))
			continue
		}
		seen[prop.Name] = true
	}
	return diags
}

func validateWakeReachability(ir *ActorSpecIR) []Diagnostic {
	edges := make(map[string]map[string]bool, len(ir.Actions))
	var queue []string
	for _, action := range ir.Actions {
		edges[action.Name] = make(map[string]bool)
		if action.Trigger == TriggerRPC || action.ReminderName != "" {
			queue = append(queue, action.Name)
		}
	}
	for _, action := range ir.Actions {
		forEachActionStmt(action, func(stmt StmtIR) {
			if stmt.Kind == StmtWakeSelf {
				edges[action.Name][stmt.TargetMethod] = true
			}
		})
	}
	reachable := reachableActions(queue, edges)
	var diags []Diagnostic
	for _, action := range ir.Actions {
		if action.Trigger != TriggerWake || reachable[action.Name] {
			continue
		}
		diags = append(diags, newDiagnostic("SPEC007", normalizePos(ir, action.Pos),
			"wake action %q is not reachable from any RPC or reminder", action.Name))
	}
	return diags
}

func reachableActions(queue []string, edges map[string]map[string]bool) map[string]bool {
	reachable := make(map[string]bool, len(edges))
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if reachable[name] {
			continue
		}
		reachable[name] = true
		for target := range edges[name] {
			queue = append(queue, target)
		}
	}
	return reachable
}

func forEachStmt(ir *ActorSpecIR, visit func(StmtIR)) {
	for _, action := range ir.Actions {
		forEachActionStmt(action, visit)
	}
}

func forEachActionStmt(action ActionIR, visit func(StmtIR)) {
	for _, stage := range action.Stages {
		visitStmtList(stage.Stmts, visit)
		if stage.CutStmt != nil {
			visitStmtList([]StmtIR{*stage.CutStmt}, visit)
		}
	}
}

func visitStmtList(stmts []StmtIR, visit func(StmtIR)) {
	for _, stmt := range stmts {
		visit(stmt)
		if stmt.Kind == StmtIf {
			visitStmtList(stmt.Then, visit)
			visitStmtList(stmt.Else, visit)
		}
		if stmt.Kind == StmtDomainEvalSwitch {
			for _, c := range stmt.Cases {
				visitStmtList(c.Body, visit)
			}
		}
	}
}

func normalizePos(ir *ActorSpecIR, pos SourcePos) SourcePos {
	if pos.File == "" && ir != nil {
		pos.File = ir.SourceFile
	}
	if pos.File == "" {
		pos.File = "<spec>"
	}
	if pos.Line < 1 {
		pos.Line = 1
	}
	if pos.Col < 1 {
		pos.Col = 1
	}
	return pos
}

func newDiagnostic(code string, pos SourcePos, format string, args ...any) Diagnostic {
	return Diagnostic{Code: code, Pos: pos, Message: fmt.Sprintf(format, args...)}
}
