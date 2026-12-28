// Package qualityscope defines the scope of incremental Go quality checks.
package qualityscope

type Selection struct {
	Full           bool
	LintAll        bool
	NonDocChanged  bool
	RunFormalCheck bool
	AddDirs        []string
}

type PackageMeta struct {
	Dir          string
	ImportPath   string
	Imports      []string
	TestImports  []string
	XTestImports []string
}

type OverlapChecks struct {
	Deadcode    bool
	HooksPurity bool
	FormalLock  bool
}

// The functions below are signature stubs for the Slice 001a test handoff.
func PureGoEnv(env []string) []string { return nil }

func IsDocOnly(path string) bool { return false }

func Select(changed []string) Selection { return Selection{} }

func ExpandReverseDeps(pkgs []PackageMeta, seedDirs []string) (relTargets []string, fullFallback bool) {
	return nil, false
}

func PlanOverlapChecks(hasHooksPurity bool) OverlapChecks { return OverlapChecks{} }
