package domain

import "time"

// TriBool is a Kleene three-valued boolean.
type TriBool int8

const (
	TriUnknown TriBool = 0
	TriFalse   TriBool = -1
	TriTrue    TriBool = 1
)

// Not returns the Kleene negation of a.
func Not(a TriBool) TriBool {
	switch a {
	case TriTrue:
		return TriFalse
	case TriFalse:
		return TriTrue
	default:
		return TriUnknown
	}
}

// And returns the Kleene conjunction of a and b.
func And(a, b TriBool) TriBool {
	if a == TriFalse || b == TriFalse {
		return TriFalse
	}
	if a == TriTrue && b == TriTrue {
		return TriTrue
	}
	return TriUnknown
}

// Or returns the Kleene disjunction of a and b.
func Or(a, b TriBool) TriBool {
	if a == TriTrue || b == TriTrue {
		return TriTrue
	}
	if a == TriFalse && b == TriFalse {
		return TriFalse
	}
	return TriUnknown
}

// TimeGTE reports whether a is greater than or equal to b.
func TimeGTE(a, b *time.Time) TriBool {
	if a == nil || b == nil {
		return TriUnknown
	}
	if a.Before(*b) {
		return TriFalse
	}
	return TriTrue
}

// TimeLT reports whether a is strictly earlier than b.
func TimeLT(a, b *time.Time) TriBool {
	if a == nil || b == nil {
		return TriUnknown
	}
	if a.Before(*b) {
		return TriTrue
	}
	return TriFalse
}

// StrEq reports whether a and b contain equal strings.
func StrEq(a, b *string) TriBool {
	if a == nil || b == nil {
		return TriUnknown
	}
	if *a == *b {
		return TriTrue
	}
	return TriFalse
}
