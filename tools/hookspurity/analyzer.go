// Package hookspurity defines the Speed 0 domain purity analyzer.
package hookspurity

import "golang.org/x/tools/go/analysis"

// Analyzer is the entry point for the domain purity gate.
var Analyzer = &analysis.Analyzer{
	Name: "hookspurity",
	Doc:  "check Speed 0 domain packages for impurity",
	Run: func(_ *analysis.Pass) (any, error) {
		// TODO: Implement HP001–HP005.
		return nil, nil
	},
}
