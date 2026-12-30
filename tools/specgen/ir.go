// Package specgen defines the shared IR for actor specification tools.
package specgen

import (
	"fmt"
	"strings"
)

type TypeRef struct {
	PkgPath string // 空串表示内建或同包类型
	PkgName string
	Name    string
}

type SourcePos struct {
	File string
	Line int
	Col  int
}

type Diagnostic struct {
	Code    string
	Pos     SourcePos
	Message string
}

func (d Diagnostic) Error() string {
	return fmt.Sprintf("%s:%d:%d: [%s] %s", d.Pos.File, d.Pos.Line, d.Pos.Col, d.Code, d.Message)
}

type ValidationError struct {
	Diagnostics []Diagnostic
}

func (e *ValidationError) Error() string {
	lines := make([]string, 0, len(e.Diagnostics))
	for _, diagnostic := range e.Diagnostics {
		lines = append(lines, diagnostic.Error())
	}
	return strings.Join(lines, "\n")
}

func (e *ValidationError) Unwrap() []error {
	errs := make([]error, 0, len(e.Diagnostics))
	for _, diagnostic := range e.Diagnostics {
		errs = append(errs, diagnostic)
	}
	return errs
}

type FieldKind int

const (
	FieldScalar FieldKind = iota
	FieldSet
	FieldSeq
	FieldMap
)

type ActionTrigger int

const (
	TriggerRPC ActionTrigger = iota
	TriggerWake
)

type CutReason int

const (
	CutEndOfTurn CutReason = iota
	CutEffectsCall
	CutWakeSelf
	CutScheduleReminder
	CutCancelReminder
)

type StmtKind int

const (
	StmtRequire StmtKind = iota
	StmtBranchRequire
	StmtAssignCtrl
	StmtSetAdd
	StmtSetDel
	StmtMapSet
	StmtMapDel
	StmtLocalVar
	StmtIf
	StmtDomainEvalSwitch
	StmtEmit
	StmtEffectsCall
	StmtWakeSelf
	StmtScheduleReminder
	StmtCancelReminder
	StmtReturn
)

type ExprKind int

const (
	ExprLitString ExprKind = iota
	ExprLitBool
	ExprLitInt
	ExprLitNil
	ExprEnumConst
	ExprCtrlField
	ExprReqField
	ExprLocalVar
	ExprUnary
	ExprBinary
	ExprCall
	ExprDomainResp
)

type FieldIR struct {
	Name           string
	GoType         TypeRef
	Kind           FieldKind
	ElemType       TypeRef
	KeyType        TypeRef
	Bound          int
	DefaultVal     string
	Pos            SourcePos
	underlyingBool bool
}

type EnumIR struct {
	Type   TypeRef
	Values []EnumValueIR
}

type EnumValueIR struct {
	Name    string
	Literal string
}

type ActionIR struct {
	Name          string
	Trigger       ActionTrigger
	ReminderName  string
	SingleFlight  bool
	RetrySchedule bool
	ReqType       TypeRef
	RespType      TypeRef
	Stages        []StageIR
	Pos           SourcePos
}

type StageIR struct {
	Index     int
	Stmts     []StmtIR
	CutStmt   *StmtIR
	CutReason CutReason
}

type SwitchCaseIR struct {
	EnumValues   []string
	IsDefault    bool
	Body         []StmtIR
	Pos          SourcePos
	invalidLabel bool
	invalidBody  bool
}

type EmitKVPair struct {
	Key   string
	Value ExprIR
}

type StmtIR struct {
	Kind           StmtKind
	Pos            SourcePos
	Cond           ExprIR
	Field          string
	Key            ExprIR
	Value          ExprIR
	VarName        string
	IsPinned       bool
	Then           []StmtIR
	Else           []StmtIR
	DomainMethod   string
	EffectsMethod  string
	Args           []ExprIR
	ResultEnumType TypeRef
	HasResp        bool
	HasError       bool
	Cases          []SwitchCaseIR
	Boundary       string
	TargetActor    string
	TargetID       ExprIR
	TargetMethod   string
	KV             []EmitKVPair
	Reason         string
	ReminderName   string
	TTL            ExprIR
	Resp           ExprIR
	Err            ExprIR
}

type ExprIR struct {
	Kind      ExprKind
	Pos       SourcePos
	StrVal    string
	BoolVal   bool
	IntVal    int64
	EnumType  TypeRef
	EnumValue string
	Name      string
	Op        string
	Left      *ExprIR
	Right     *ExprIR
	FuncName  string
	Args      []ExprIR
	TypeArg   TypeRef
}

// PropertyIR is a named invariant or liveness predicate.
type PropertyIR struct {
	Name string
	Expr ExprIR
	Pos  SourcePos
}

type ActorSpecIR struct {
	PackageName     string
	PackagePath     string
	SourceFile      string
	ActorName       string
	ActorType       string
	DomainType      TypeRef
	EffectsType     TypeRef
	ControlType     TypeRef
	AckReminderName string
	ControlFields   []FieldIR
	Enums           []EnumIR
	Actions         []ActionIR
	Invariants      []PropertyIR
	Liveness        []PropertyIR
}
