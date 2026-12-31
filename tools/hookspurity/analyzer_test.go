package hookspurity_test

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/tools/hookspurity"
	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/analysis/analysistest"
)

func TestHookspurity(t *testing.T) {
	t.Parallel()
	dir := analysistest.TestData()
	t.Run("pure value state and service", func(t *testing.T) {
		t.Parallel()
		analysistest.Run(t, dir, hookspurity.Analyzer, "nerv/internal/domain")
	})
	t.Run("non-domain is ignored", func(t *testing.T) {
		t.Parallel()
		analysistest.Run(t, dir, hookspurity.Analyzer, "nerv/internal/other")
	})
	t.Run("HP001-HP005 diagnostics", func(t *testing.T) {
		t.Parallel()
		var checks analysisChecks
		const target = "nerv/internal/actor/sample/domain"
		results := analysistest.Run(&checks, dir, hookspurity.Analyzer, target)
		if len(results) != 1 || results[0].Action.Package.PkgPath != target || results[0].Action.Err != nil {
			t.Fatalf("could not analyze %s: %v", target, checks)
		}
		t.Logf("fixture expectation mismatches: %d", len(checks))
		for _, message := range checks {
			t.Error(message)
		}
	})
}

type analysisChecks []string

func (c *analysisChecks) Errorf(format string, args ...any) {
	*c = append(*c, fmt.Sprintf(format, args...))
}

func TestReceiverShadowingRegression(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/repro.go": `package domain

type Service struct{ limit int }

func (s *Service) Local(delta int) int {
	n := s.limit
	if delta > 0 {
		s := struct{ limit int }{n}
		s.limit += delta
		n = s.limit
	}
	return n
}

func (s *Service) Update(delta int) {
	s.limit += delta // want "\\[HP005\\]"
}
`,
	}
	runAnalyzerOnFiles(t, files, "github.com/lonegunmanb/nerv/internal/actor/gate/domain")
}

func TestReceiverStorageRegression(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/repro.go": `package domain

type Service struct {
	histogram [3]int
	limit     int
}

func (s *Service) Observe(bucket int) {
	s.histogram[bucket]++ // want "\\[HP005\\]"
}

func (s *Service) Replace(next Service) {
	*s = next // want "\\[HP005\\]"
}

func (s *Service) KeepLast(counts []int) {
	for _, s.limit = range counts { // want "\\[HP005\\]"
	}
}

func (s *Service) CopyHistogram() {
	local := s.histogram
	local[0]++
}
`,
	}
	runAnalyzerOnFiles(t, files, "github.com/lonegunmanb/nerv/internal/actor/gate/domain")
}

func TestAuditTimestampRegression(t *testing.T) {
	t.Parallel()
	protocolSource, err := os.ReadFile(filepath.Join("..", "..", "internal", "protocol", "event.go"))
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"github.com/lonegunmanb/nerv/internal/protocol/event.go": string(protocolSource),
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/repro.go": `package domain

import (
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

func DecisionTime(e protocol.EventEnvelope) time.Time {
	return e.IngestedAt // want "\\[HP004\\]"
}

func ReplayTime(e protocol.EventEnvelope) time.Time {
	return e.ObservedAt
}

func OccurredTime(e protocol.EventEnvelope) *time.Time {
	return e.OccurredAt
}

type LocalFixture struct{ IngestedAt time.Time }

func FixtureTime(e LocalFixture) time.Time {
	return e.IngestedAt
}
`,
	}
	runAnalyzerOnFiles(t, files, "github.com/lonegunmanb/nerv/internal/actor/gate/domain")
}

func TestParenthesizedClockCallRegression(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/repro.go": `package domain

import t "time"

func Tick() t.Time {
	return (t.Now)() // want "\\[HP004\\]"
}

func Add(at t.Time) t.Time {
	return (at.Add)(t.Second)
}
`,
	}
	runAnalyzerOnFiles(t, files, "github.com/lonegunmanb/nerv/internal/actor/gate/domain")
}

func TestLoggerAliasRegression(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/repro.go": `package domain

import "log/slog"

type LoggerPointer = *slog.Logger
type DefinedPointer *slog.Logger

type Service struct {
	logger  LoggerPointer
	defined DefinedPointer // want "\\[HP005\\]"
}

func (s *Service) Enabled() bool { return s.logger != nil }
`,
	}
	runAnalyzerOnFiles(t, files, "github.com/lonegunmanb/nerv/internal/actor/gate/domain")
}

func TestPkgVarExemptionsRegression(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/repro.go": `package domain

import . "errors"

var ErrInvalid = New("invalid input")

var ErrMissing = (New)("missing input")

const message = "computed at the call site"

var ErrComputed = New(message) // want "\\[HP003\\]"

var _, _ = 1, 2

var _, mutable = 0, 1 // want "\\[HP003\\]"
`,
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/alias.go": `package domain

import errpkg "errors"

var ErrAliased = (errpkg.New)("literal")
`,
	}
	runAnalyzerOnFiles(t, files, "github.com/lonegunmanb/nerv/internal/actor/gate/domain")
}

func TestPointerReceiverTypeRegression(t *testing.T) {
	t.Parallel()
	files := map[string]string{
		"github.com/lonegunmanb/nerv/internal/actor/gate/domain/repro.go": `package domain

type Service struct {
	cached map[string]int // want "\\[HP005\\]"
	limit  int
}

type Receiver = *Service

func (s Receiver) Reserve() {
	s.limit++ // want "\\[HP005\\]"
}

type Second struct {
	cached map[string]int // want "\\[HP005\\]"
	limit  int
}

func (s (*Second)) Reserve() {
	s.limit++ // want "\\[HP005\\]"
}

type Value struct {
	entries map[string]int
}

type ValueAlias = Value

func (v ValueAlias) Size() int {
	return len(v.entries)
}
`,
	}
	runAnalyzerOnFiles(t, files, "github.com/lonegunmanb/nerv/internal/actor/gate/domain")
}

func runAnalyzerOnFiles(t *testing.T, files map[string]string, patterns ...string) []*analysistest.Result {
	t.Helper()
	dir, cleanup, err := analysistest.WriteFiles(files)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cleanup)
	return analysistest.Run(t, dir, hookspurity.Analyzer, patterns...)
}

func TestDomainImportTargets(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		path, pkg string
		wantHP001 bool
	}{
		{"nerv/internal/domain/nested", "nested", true},
		{"github.com/lonegunmanb/nerv/internal/domain/nested", "nested", true},
		{"github.com/lonegunmanb/nerv/internal/actor/sample/domain", "domain", true},
		{"github.com/lonegunmanb/nerv/internal/other", "other", false},
	} {
		t.Run(tc.path, func(t *testing.T) {
			t.Parallel()
			messages := analyzeImport(t, tc.path, tc.pkg, "domain.go", "sync")
			if !tc.wantHP001 {
				if len(messages) != 0 {
					t.Fatalf("non-domain package diagnosed: %v", messages)
				}
				return
			}
			t.Logf("domain import diagnostics: %v", messages)
			if len(messages) != 1 || !strings.Contains(messages[0], "[HP001]") {
				t.Fatalf("sync import: got %v, want exactly one [HP001] diagnostic", messages)
			}
		})
	}
}

func TestImportPathRules(t *testing.T) {
	t.Parallel()
	blocked := map[string][]string{
		"[HP001]": {"sync", "sync/atomic", "golang.org/x/sync", "golang.org/x/sync/errgroup"},
		"[HP002]": {
			"context", "os", "os/exec", "syscall", "unsafe", "reflect", "net", "net/http",
			"io/ioutil", "io/fs", "path/filepath", "database/sql", "database/sql/driver",
			"plugin", "runtime", "runtime/debug", "hash/maphash", "log",
			"math/rand", "math/rand/v2", "crypto/rand", "github.com/dapr/go-sdk",
			"internal/actorrt", "github.com/lonegunmanb/nerv/internal/actorrt", "nerv/internal/relay",
			"internal/runtime", "nerv/internal/runtime/local", "nerv/internal/spi",
			"nerv/internal/tlcrunner", "nerv/adapters/nib",
		},
		"": {
			"net/url", "net/netip", "log/slog", "path", "io", "time",
			"github.com/daprish/go-sdk", "golang.org/x/syncish/errgroup",
			"nerv/internal/spiffy", "nerv/internal/runtimehelpers", "nerv/adapters2/nib",
		},
	}
	for code, paths := range blocked {
		for _, path := range paths {
			t.Run(path, func(t *testing.T) {
				t.Parallel()
				messages := analyzeImport(t, "nerv/internal/domain/nested", "nested", "domain.go", path)
				t.Logf("import %q diagnostics: %v", path, messages)
				if code == "" {
					if len(messages) != 0 {
						t.Fatalf("allowed import %q diagnosed: %v", path, messages)
					}
					return
				}
				if len(messages) != 1 || !strings.Contains(messages[0], code) {
					t.Fatalf("import %q: got %v, want one %s diagnostic", path, messages, code)
				}
			})
		}
	}
}

func TestPurityIgnoresTestCode(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, pkg, file string }{
		{"same_package", "domain", "domain_test.go"},
		{"external_package", "domain_test", "domain.go"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := analyzeImport(t, "nerv/internal/domain", tc.pkg, tc.file, "sync"); len(got) != 0 {
				t.Fatalf("test code diagnosed: %v", got)
			}
		})
	}
}

// Exercise the import matcher through its analyzer entry point without installing
// the packages named by the policy or adding an exported test hook.
func analyzeImport(t *testing.T, pkgPath, pkgName, filename, imported string) []string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, "package "+pkgName+"; import _ "+strconv.Quote(imported), 0)
	if err != nil {
		t.Fatal(err)
	}
	files := []*ast.File{file}
	info := &types.Info{Defs: make(map[*ast.Ident]types.Object), Uses: make(map[*ast.Ident]types.Object)}
	config := types.Config{Importer: syntheticImporter{}}
	pkg, err := config.Check(pkgPath, fset, files, info)
	if err != nil {
		t.Fatal(err)
	}
	var messages []string
	_, err = hookspurity.Analyzer.Run(&analysis.Pass{
		Analyzer: hookspurity.Analyzer, Fset: fset, Files: files, Pkg: pkg, TypesInfo: info,
		Report: func(d analysis.Diagnostic) { messages = append(messages, d.Message) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return messages
}

type syntheticImporter struct{}

func (syntheticImporter) Import(path string) (*types.Package, error) {
	pkg := types.NewPackage(path, "fixture")
	pkg.MarkComplete()
	return pkg, nil
}
