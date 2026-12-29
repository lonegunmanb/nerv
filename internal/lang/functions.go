package lang

import (
	"github.com/hashicorp/hcl/v2"
	"github.com/zclconf/go-cty/cty/function"
)

// OverrideFunctions is the registration seam for the language built-ins.
func OverrideFunctions() map[string]function.Function {
	return nil // Test-author stub; registration is pending.
}

// CheckTypeAndAnswerGates is the static validation seam for NERV002 and NERV003.
func CheckTypeAndAnswerGates(_ *SymbolTable, _ *NervBlock, _ ExternalBlocks, _ KernelBlocks, _ map[string]hcl.Expression) hcl.Diagnostics {
	return nil // Test-author stub; validation is pending.
}
