// Package formallock defines the static check for formal test proof caching.
package formallock

type Violation struct {
	File   string
	Line   int
	Func   string
	Reason string
}

// The functions below are signature stubs for the Slice 001a test handoff.
func CheckRepo(root string) ([]Violation, error) { return nil, nil }

func FormatViolations(violations []Violation) string { return "" }
