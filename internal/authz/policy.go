// Package authz defines pure directory access decisions.
package authz

import (
	"strings"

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
func AncestorsOf(dirPath string) ([]string, error) {
	normalized, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return nil, err
	}
	if normalized == "/" {
		return []string{"/"}, nil
	}
	parts := strings.Split(strings.TrimPrefix(normalized, "/"), "/")
	ancestors := make([]string, 0, len(parts)+1)
	ancestors = append(ancestors, "/")
	current := ""
	for _, part := range parts {
		current += "/" + part
		ancestors = append(ancestors, current)
	}
	return ancestors, nil
}

// EffectiveVisibility returns the narrowest directory or unit visibility.
func EffectiveVisibility(dirChain []store.DirectoryRecord, unitVis store.Visibility) store.Visibility {
	if len(dirChain) == 0 {
		return store.VisibilityPrivate
	}
	effective := store.VisibilityPublic
	for _, dir := range dirChain {
		if !knownVisibility(dir.Visibility) {
			return store.VisibilityPrivate
		}
		effective = narrowerVisibility(effective, dir.Visibility)
	}
	if unitVis != "" {
		if !knownVisibility(unitVis) {
			return store.VisibilityPrivate
		}
		effective = narrowerVisibility(effective, unitVis)
	}
	return effective
}

// EvaluateAccess determines which operations are allowed for a principal.
func EvaluateAccess(p Principal, dirChain []store.DirectoryRecord, grantsByDir map[string][]store.DirectoryGrant, unitVis store.Visibility) AccessDecision {
	visibility := EffectiveVisibility(dirChain, unitVis)
	if p.IsLocalDevOwner && (p.Type == store.PrincipalUser || p.Type == "") {
		return AccessDecision{
			EffectiveVisibility: visibility,
			EffectiveRole:       store.RoleOwner,
			CanRead:             true,
			CanOperate:          true,
			CanGovern:           true,
		}
	}
	if strings.TrimSpace(p.ID) == "" || len(dirChain) == 0 ||
		(p.Type != store.PrincipalUser && p.Type != store.PrincipalAgent) {
		return AccessDecision{EffectiveVisibility: visibility}
	}

	hasVaultFence := false
	for _, dir := range dirChain {
		if dir.VaultFence {
			hasVaultFence = true
			break
		}
	}

	effectiveRole := store.Role("")
	for i := len(dirChain) - 1; i >= 0; i-- {
		dir := dirChain[i]
		for _, grant := range grantsByDir[dir.Path] {
			if grant.PrincipalType == p.Type && grant.PrincipalID == p.ID && roleRank(grant.Role) > roleRank(effectiveRole) {
				effectiveRole = grant.Role
			}
		}
		if dir.VaultFence {
			break
		}
	}

	canRead := false
	switch visibility {
	case store.VisibilityPublic:
		canRead = true
	case store.VisibilityInternal:
		canRead = roleRank(effectiveRole) >= roleRank(store.RoleViewer) ||
			(p.Type == store.PrincipalUser && !hasVaultFence)
	case store.VisibilityPrivate:
		canRead = roleRank(effectiveRole) >= roleRank(store.RoleViewer)
	}
	canOperate := canRead && roleRank(effectiveRole) >= roleRank(store.RoleOperator)
	canGovern := canRead && effectiveRole == store.RoleOwner && p.Type == store.PrincipalUser
	return AccessDecision{
		EffectiveVisibility: visibility,
		EffectiveRole:       effectiveRole,
		CanRead:             canRead,
		CanOperate:          canOperate,
		CanGovern:           canGovern,
	}
}

// CanMoveUnit reports whether the principal can govern both directories.
func CanMoveUnit(_ Principal, srcDecision, dstDecision AccessDecision) bool {
	return srcDecision.CanGovern && dstDecision.CanGovern
}

func knownVisibility(v store.Visibility) bool {
	switch v {
	case store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate:
		return true
	default:
		return false
	}
}

func visibilityRank(v store.Visibility) int {
	switch v {
	case store.VisibilityPrivate:
		return 0
	case store.VisibilityInternal:
		return 1
	case store.VisibilityPublic:
		return 2
	default:
		return -1
	}
}

func narrowerVisibility(a, b store.Visibility) store.Visibility {
	if visibilityRank(a) <= visibilityRank(b) {
		return a
	}
	return b
}

func roleRank(role store.Role) int {
	switch role {
	case store.RoleViewer:
		return 1
	case store.RoleOperator:
		return 2
	case store.RoleOwner:
		return 3
	default:
		return 0
	}
}
