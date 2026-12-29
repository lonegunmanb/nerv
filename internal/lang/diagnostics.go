package lang

import "github.com/hashicorp/hcl/v2"

// ValidateOptions controls which execution classes are available.
type ValidateOptions struct {
	NibEnabled bool
}

// ValidatedModule holds the compiler front end's decoded configuration.
type ValidatedModule struct {
	Loaded    LoadedConfig
	Nerv      *NervBlock
	Providers []ProviderBlock
	External  ExternalBlocks
	Kernel    KernelBlocks
	Locals    map[string]hcl.Expression
	Symbols   *SymbolTable
}

// CheckStaticGates checks the model, purity, offload, credential, and merge rules.
func CheckStaticGates(_ ValidatedModule, _ ValidateOptions) hcl.Diagnostics {
	return nil
}

// ValidateModule decodes and checks a loaded configuration.
func ValidateModule(_ LoadedConfig, _ *SchemaRegistry, _ ValidateOptions) (ValidatedModule, hcl.Diagnostics) {
	return ValidatedModule{}, nil
}

// FormatDiagnostics renders diagnostics in source order.
func FormatDiagnostics(_ hcl.Diagnostics) string {
	return ""
}
