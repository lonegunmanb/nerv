// Package slowtest defines the test timing and failure diagnostics API.
package slowtest

import (
	"io"
	"time"
)

const (
	DefaultBudget         = 15 * time.Second
	AllowlistPath         = "scripts/slow-test-allowlist.txt"
	MaxFailureOutputBytes = 64 * 1024
)

type Timing struct {
	Package string
	Test    string
	Elapsed time.Duration
}

type JSONSummary struct {
	Timings        []Timing
	FailedPackages []string
	FailureOutput  string
}

type AllowlistEntry struct {
	Package string
	Test    string
	Reason  string
}

type Report struct {
	Top        []Timing
	Violations []Timing
}

// The functions and methods below are signature stubs for the Slice 001a test handoff.
func ParseJSON(r io.Reader) (JSONSummary, error) { return JSONSummary{}, nil }

func ParseAllowlist(r io.Reader) (map[string]AllowlistEntry, error) { return nil, nil }

func ResolveBudget(envVal string, defaultBudget time.Duration) (time.Duration, error) {
	return 0, nil
}

func Evaluate(timings []Timing, budget time.Duration, allowlist map[string]AllowlistEntry) Report {
	return Report{}
}

func (r Report) FormatTop(n int) string { return "" }

func (r Report) Error() string { return "" }
