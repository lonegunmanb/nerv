// Package qualityscope defines the scope of incremental Go quality checks.
package qualityscope

import (
	"path"
	"sort"
	"strings"
)

var (
	docPrefixes    = []string{"docs/", "specs/", ".specify/", ".agents/"}
	fullExact      = map[string]bool{"go.mod": true, "go.sum": true, ".custom-gcl.yml": true, "scripts/slow-test-allowlist.txt": true, "scripts/check-go-quality.go": true}
	fullPrefixes   = []string{"internal/protocol/", "internal/spi/"}
	formalExact    = map[string]bool{"scripts/verify-tla.go": true}
	formalPrefixes = []string{"contracts/actors/", "tools/specgen/", "internal/tlcrunner/", "verification/tla/"}
)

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

func PureGoEnv(env []string) []string {
	clean := make([]string, 0, len(env)+1)
	for _, entry := range env {
		key, _, ok := strings.Cut(entry, "=")
		if ok && strings.EqualFold(key, "CGO_ENABLED") {
			continue
		}
		clean = append(clean, entry)
	}
	return append(clean, "CGO_ENABLED=0")
}

func IsDocOnly(filePath string) bool {
	return isDocOnlyNormalized(normalizePath(filePath))
}

func Select(changed []string) Selection {
	if len(changed) == 0 {
		return Selection{Full: true, LintAll: true, NonDocChanged: true}
	}
	selection := Selection{}
	dirs := make(map[string]bool)
	for _, rawPath := range changed {
		normalized := normalizePath(rawPath)
		if isFullTrigger(normalized) {
			selection.Full = true
		}
		if normalized == ".golangci.yml" {
			selection.LintAll = true
		}
		if isFormalTrigger(normalized) {
			selection.RunFormalCheck = true
		}
		if isDocOnlyNormalized(normalized) {
			continue
		}
		selection.NonDocChanged = true
		dirs[packageDir(normalized)] = true
	}
	selection.AddDirs = sortedKeys(dirs)
	return selection
}

func ExpandReverseDeps(pkgs []PackageMeta, seedDirs []string) (relTargets []string, fullFallback bool) {
	byDir := make(map[string]PackageMeta, len(pkgs))
	byImport := make(map[string]string, len(pkgs))
	for _, pkg := range pkgs {
		dir := normalizeDir(pkg.Dir)
		byDir[dir] = pkg
		if pkg.ImportPath != "" {
			byImport[pkg.ImportPath] = dir
		}
	}
	seeds := make([]string, 0, len(seedDirs))
	for _, seed := range seedDirs {
		dir := normalizeDir(seed)
		if _, ok := byDir[dir]; !ok {
			return nil, true
		}
		seeds = append(seeds, dir)
	}
	reverse := buildReverseGraph(pkgs, byImport)
	visited := make(map[string]bool, len(pkgs))
	queue := make([]string, 0, len(seeds))
	for _, seed := range seeds {
		if !visited[seed] {
			visited[seed] = true
			queue = append(queue, seed)
		}
	}
	for head := 0; head < len(queue); head++ {
		for _, dependent := range reverse[queue[head]] {
			if visited[dependent] {
				continue
			}
			visited[dependent] = true
			queue = append(queue, dependent)
		}
	}
	targets := make([]string, 0, len(visited))
	for dir := range visited {
		if dir == "." {
			targets = append(targets, ".")
			continue
		}
		targets = append(targets, "./"+dir)
	}
	sort.Strings(targets)
	return targets, false
}

func PlanOverlapChecks(hasHooksPurity bool) OverlapChecks {
	return OverlapChecks{Deadcode: true, HooksPurity: hasHooksPurity, FormalLock: true}
}

func normalizePath(filePath string) string {
	normalized := strings.ReplaceAll(filePath, "\\", "/")
	return strings.TrimPrefix(normalized, "./")
}

func normalizeDir(dir string) string {
	normalized := strings.ReplaceAll(dir, "\\", "/")
	normalized = strings.TrimPrefix(normalized, "./")
	normalized = strings.TrimSuffix(normalized, "/")
	if normalized == "" {
		return "."
	}
	return normalized
}

func isDocOnlyNormalized(normalized string) bool {
	if strings.HasSuffix(normalized, ".md") {
		return true
	}
	return hasAnyPrefix(normalized, docPrefixes)
}

func isFullTrigger(normalized string) bool {
	return fullExact[normalized] || hasAnyPrefix(normalized, fullPrefixes)
}

func isFormalTrigger(normalized string) bool {
	return formalExact[normalized] || hasAnyPrefix(normalized, formalPrefixes)
}

func hasAnyPrefix(value string, prefixes []string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(value, prefix) {
			return true
		}
	}
	return false
}

func packageDir(normalized string) string {
	if strings.HasPrefix(normalized, "testdata/") {
		return "."
	}
	if idx := strings.Index(normalized, "/testdata/"); idx >= 0 {
		return normalized[:idx]
	}
	return path.Dir(normalized)
}

func sortedKeys(set map[string]bool) []string {
	if len(set) == 0 {
		return nil
	}
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func buildReverseGraph(pkgs []PackageMeta, importToDir map[string]string) map[string][]string {
	reverse := make(map[string][]string, len(pkgs))
	seen := make(map[string]map[string]bool, len(pkgs))
	for _, pkg := range pkgs {
		importer := normalizeDir(pkg.Dir)
		for _, imports := range [][]string{pkg.Imports, pkg.TestImports, pkg.XTestImports} {
			for _, importedPath := range imports {
				importedDir, ok := importToDir[importedPath]
				if !ok {
					continue
				}
				if seen[importedDir] == nil {
					seen[importedDir] = make(map[string]bool)
				}
				if seen[importedDir][importer] {
					continue
				}
				seen[importedDir][importer] = true
				reverse[importedDir] = append(reverse[importedDir], importer)
			}
		}
	}
	return reverse
}
