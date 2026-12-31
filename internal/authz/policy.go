// Package authz defines pure directory access decisions.
package authz

import (
	"errors"

	"github.com/lonegunmanb/nerv/internal/store"
)

// Principal identifies a user or an agent requesting access.
type Principal struct {
	Type            store.PrincipalType `json:"type"`
	ID              string              `json:"id"`
	IsLocalDevOwner bool                `json:"is_local_dev_owner"`
}

// AccessDecision reports the effective visibility, role, and permissions.
type AccessDecision struct {
	EffectiveVisibility store.Visibility `json:"effective_visibility"`
	EffectiveRole       store.Role       `json:"effective_role,omitempty"`
	CanRead             bool             `json:"can_read"`
	CanOperate          bool             `json:"can_operate"`
	CanGovern           bool             `json:"can_govern"`
}

// NormalizeDirPath uses the same canonical path contract as the store.
func NormalizeDirPath(raw string) (string, error) { return store.NormalizeDirPath(raw) }

// AncestorsOf returns the ordered directory path chain from the root to the leaf.
func AncestorsOf(string) ([]string, error) {
	return nil, errors.New("authz: ancestors pending implementation")
}

// EffectiveVisibility returns the narrowest directory or unit visibility.
func EffectiveVisibility([]store.DirectoryRecord, store.Visibility) store.Visibility { return "" }

// EvaluateAccess determines which operations are allowed for a principal.
func EvaluateAccess(Principal, []store.DirectoryRecord, map[string][]store.DirectoryGrant, store.Visibility) AccessDecision {
	return AccessDecision{}
}

// CanMoveUnit reports whether the principal can govern both directories.
func CanMoveUnit(Principal, AccessDecision, AccessDecision) bool { return false }
