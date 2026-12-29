package lang

import (
	"github.com/hashicorp/hcl/v2"
	"github.com/lonegunmanb/golden"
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

func (ProviderBlock) Address() string { return "" }

func DecodeNervBlocks(_ []*golden.HclBlock) (*NervBlock, hcl.Diagnostics) {
	return nil, pendingHeaderDiagnostics()
}

func DecodeProviderBlocks(_ []*golden.HclBlock) ([]ProviderBlock, hcl.Diagnostics) {
	return nil, pendingHeaderDiagnostics()
}

func pendingHeaderDiagnostics() hcl.Diagnostics {
	return hcl.Diagnostics{{Severity: hcl.DiagError, Summary: errPendingImplementation.Error()}}
}
