package lang

import (
	"context"
	"errors"

	"github.com/hashicorp/hcl/v2"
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

// Resolve is a placeholder for local source resolution.
func (LocalModuleResolver) Resolve(context.Context, string, string) (ResolvedModule, error) {
	return ResolvedModule{}, errors.New("lang: module resolution is not implemented")
}

// ExpandModules is a placeholder for expanding a loaded module before validation.
func ExpandModules(loaded LoadedConfig, _ ValidateOptions) (LoadedConfig, map[string]string, []PlanSourceFile, hcl.Diagnostics) {
	return loaded, nil, nil, nil
}
