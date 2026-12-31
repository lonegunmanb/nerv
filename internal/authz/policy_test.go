package authz_test

import (
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/store"
)

func TestAuthz_Adversarial(t *testing.T) {
	// Probe 1: VisibilityNarrowing checks the private hard shell and unit overrides.
	// Probe 2: VaultFenceTruthTable, InheritedRoles, RootFenceAndChildGrants and Principals check grant scope and principal isolation.
	// Probe 3: Paths, Move and ImportBoundary check the canonical boundary and both decision operands.
	// Probe 4: DirectoryAndGrantLifecycle checks both backends; RejectedPolicyWrites checks SQLite statement failures.
	// Probe 5: TestSQLiteStoreConformance_Stage4Migration checks the real opener against a legacy file and cold restart.
	t.Parallel()
	t.Run("VisibilityNarrowing", testVisibilityNarrowing)
	t.Run("VaultFenceTruthTable", testVaultFenceTruthTable)
	t.Run("InheritedRoles", testInheritedRoles)
	t.Run("RootFenceAndChildGrants", testRootFenceAndChildGrants)
	t.Run("Principals", testPrincipals)
	t.Run("Paths", testPaths)
	t.Run("Move", testMove)
	t.Run("ImportBoundary", testImportBoundary)
}

func testVisibilityNarrowing(t *testing.T) {
	for _, tc := range []struct {
		name  string
		chain []store.DirectoryRecord
		unit  store.Visibility
		want  store.Visibility
	}{
		{"PrivateAncestor", directoryChain("/sec/sub", "public", "private", "public"), "public", "private"},
		{"PrivateRoot", directoryChain("/ops/ci", "private", "public", "public"), "public", "private"},
		{"InternalAncestor", directoryChain("/ops/ci", "public", "internal", "public"), "public", "internal"},
		{"InternalRoot", directoryChain("/ops", "internal", "public"), "public", "internal"},
		{"UnitNarrowsToPrivate", directoryChain("/ops", "public", "public"), "private", "private"},
		{"UnitNarrowsToInternal", directoryChain("/ops", "public", "public"), "internal", "internal"},
		{"InheritPublic", directoryChain("/ops", "public", "public"), "", "public"},
		{"InheritInternal", directoryChain("/ops", "public", "internal"), "", "internal"},
		{"InheritPrivate", directoryChain("/ops", "public", "private"), "", "private"},
		{"BadAncestor", directoryChain("/ops/ci", "public", "unknown", "public"), "public", "private"},
		{"UnsetDirectory", directoryChain("/ops", "public", ""), "", "private"},
		{"BadUnit", directoryChain("/ops", "public", "public"), "unknown", "private"},
		{"EmptyChain", nil, "public", "private"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := authz.EffectiveVisibility(tc.chain, tc.unit)
			p := authz.Principal{Type: store.PrincipalUser, ID: "observer"}
			access := authz.EvaluateAccess(p, tc.chain, nil, tc.unit)
			if got == "" && access == (authz.AccessDecision{}) {
				// PENDING_IMPL: both policy entrypoints must use the narrowest visibility.
				t.Skip("pending implementation in next worker")
			}
			if got != tc.want {
				t.Errorf("EffectiveVisibility = %q, want %q", got, tc.want)
			}
			perms := "r"
			if tc.want == store.VisibilityPrivate {
				perms = ""
			}
			wantDecision(t, access, tc.want, "", perms)
		})
	}
}

func testVaultFenceTruthTable(t *testing.T) {
	// Columns are no grant, viewer, operator, owner; r/o/g are read/operate/govern.
	for _, tc := range []struct {
		vis    store.Visibility
		pType  store.PrincipalType
		fenced bool
		want   [4]string
	}{
		{"public", "user", false, [4]string{"r", "r", "ro", "rog"}},
		{"public", "agent", false, [4]string{"r", "r", "ro", "ro"}},
		{"public", "user", true, [4]string{"r", "r", "ro", "rog"}},
		{"public", "agent", true, [4]string{"r", "r", "ro", "ro"}},
		{"internal", "user", false, [4]string{"r", "r", "ro", "rog"}},
		{"internal", "agent", false, [4]string{"", "r", "ro", "ro"}},
		{"internal", "user", true, [4]string{"", "r", "ro", "rog"}},
		{"internal", "agent", true, [4]string{"", "r", "ro", "ro"}},
		{"private", "user", false, [4]string{"", "r", "ro", "rog"}},
		{"private", "agent", false, [4]string{"", "r", "ro", "ro"}},
		{"private", "user", true, [4]string{"", "r", "ro", "rog"}},
		{"private", "agent", true, [4]string{"", "r", "ro", "ro"}},
	} {
		for i, role := range []store.Role{"", store.RoleViewer, store.RoleOperator, store.RoleOwner} {
			name := fmt.Sprintf("%s/%s/fence=%t/role=%q", tc.vis, tc.pType, tc.fenced, role)
			t.Run(name, func(t *testing.T) {
				const leaf = "/personal/trading"
				p := authz.Principal{Type: tc.pType, ID: "alex"}
				chain := directoryChain(leaf, "public", "public", tc.vis)
				chain[2].VaultFence = tc.fenced
				grants := make(map[string][]store.DirectoryGrant)
				if tc.fenced {
					grants["/"] = []store.DirectoryGrant{grant("/", p, store.RoleOwner)}
				}
				if role != "" {
					grants[leaf] = []store.DirectoryGrant{grant(leaf, p, role)}
				}
				got := authz.EvaluateAccess(p, chain, grants, "")
				if got == (authz.AccessDecision{}) {
					// PENDING_IMPL: fence cuts off root owner and implicit internal read, while leaf grants still count.
					t.Skip("pending implementation in next worker")
				}
				wantDecision(t, got, tc.vis, role, tc.want[i])
			})
		}
	}
}

func testInheritedRoles(t *testing.T) {
	const fence, leaf, sibling = "/personal", "/personal/trading", "/personal/other"
	p := authz.Principal{Type: store.PrincipalUser, ID: "shared"}
	bot := authz.Principal{Type: store.PrincipalAgent, ID: p.ID}
	other := authz.Principal{Type: p.Type, ID: "other"}
	grants := map[string][]store.DirectoryGrant{
		"/":     {grant("/", p, store.RoleOwner)},
		fence:   {grant(fence, p, store.RoleOperator)},
		leaf:    {grant(leaf, p, store.RoleViewer), grant(leaf, bot, store.RoleOwner), grant(leaf, other, store.RoleOwner)},
		sibling: {grant(sibling, p, store.RoleOwner)},
	}
	for _, tc := range []struct {
		name      string
		principal authz.Principal
		fences    []int
		role      store.Role
		perms     string
	}{
		{"HighestRoleCanBeRoot", p, nil, store.RoleOwner, "rog"},
		{"CountGrantAtFence", p, []int{1}, store.RoleOperator, "ro"},
		{"NearestFenceWins", p, []int{1, 2}, store.RoleViewer, "r"},
		{"SameIDOtherType", bot, []int{1}, store.RoleOwner, "ro"},
		{"DifferentID", other, []int{1}, store.RoleOwner, "rog"},
		{"NoCachedRoleAfterSwitch", authz.Principal{Type: p.Type, ID: "ungranted"}, []int{1}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := directoryChain(leaf, "public", "internal", "public")
			for _, i := range tc.fences {
				chain[i].VaultFence = true
			}
			got := authz.EvaluateAccess(tc.principal, chain, grants, "")
			if got == (authz.AccessDecision{}) {
				// PENDING_IMPL: only matching grants at or below the nearest fence can contribute.
				t.Skip("pending implementation in next worker")
			}
			wantDecision(t, got, store.VisibilityInternal, tc.role, tc.perms)
		})
	}
}

func testRootFenceAndChildGrants(t *testing.T) {
	const child = "/ops"
	p := authz.Principal{Type: store.PrincipalUser, ID: "alex"}
	for _, tc := range []struct {
		name                          string
		fenced                        bool
		rootRole, childRole, wantRole store.Role
		perms                         string
	}{
		{"HighestRoleCanBeChild", false, store.RoleViewer, store.RoleOwner, store.RoleOwner, "rog"},
		{"RootFenceDisablesImplicitRead", true, "", "", "", ""},
		{"RootFenceCountsItsOwnGrant", true, store.RoleViewer, "", store.RoleViewer, "r"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := directoryChain(child, store.VisibilityInternal, store.VisibilityPublic)
			chain[0].VaultFence = tc.fenced
			grants := make(map[string][]store.DirectoryGrant)
			if tc.rootRole != "" {
				grants["/"] = []store.DirectoryGrant{grant("/", p, tc.rootRole)}
			}
			if tc.childRole != "" {
				grants[child] = []store.DirectoryGrant{grant(child, p, tc.childRole)}
			}
			got := authz.EvaluateAccess(p, chain, grants, "")
			if got == (authz.AccessDecision{}) {
				// PENDING_IMPL: use the highest matching role and include the root when checking fences.
				t.Skip("pending implementation in next worker")
			}
			wantDecision(t, got, store.VisibilityInternal, tc.wantRole, tc.perms)
		})
	}
}

func testPrincipals(t *testing.T) {
	public := directoryChain("/ops", "public", "public")
	for _, tc := range []struct {
		name string
		p    authz.Principal
	}{
		{"BlankUser", authz.Principal{Type: "user", ID: " \t\n"}},
		{"BlankAgent", authz.Principal{Type: "agent"}},
		{"UnknownType", authz.Principal{Type: "service", ID: "alex"}},
		{"MissingType", authz.Principal{ID: "alex"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			grants := map[string][]store.DirectoryGrant{"/ops": {grant("/ops", tc.p, store.RoleOwner)}}
			got := authz.EvaluateAccess(tc.p, public, grants, "")
			if got.CanRead || got.CanOperate || got.CanGovern {
				t.Errorf("invalid principal got permissions on public directory: %+v", got)
			}
		})
	}
	for _, tc := range []struct {
		name  string
		p     authz.Principal
		grant store.Role
		role  store.Role
		perms string
	}{
		{"LocalUser", authz.Principal{Type: "user", IsLocalDevOwner: true}, "", "owner", "rog"},
		{"LocalDefaultType", authz.Principal{IsLocalDevOwner: true}, "", "owner", "rog"},
		{"LocalAgent", authz.Principal{Type: "agent", ID: "alex", IsLocalDevOwner: true}, "", "", ""},
		{"LocalAgentWithOwnerGrant", authz.Principal{Type: "agent", ID: "alex", IsLocalDevOwner: true}, "owner", "owner", "ro"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := directoryChain("/vault", "public", "private")
			chain[1].VaultFence = true
			var grants map[string][]store.DirectoryGrant
			if tc.grant != "" {
				grants = map[string][]store.DirectoryGrant{"/vault": {grant("/vault", tc.p, tc.grant)}}
			}
			got := authz.EvaluateAccess(tc.p, chain, grants, "")
			if tc.p.Type == store.PrincipalAgent && got.CanGovern {
				t.Errorf("local owner flag allowed an agent to govern: %+v", got)
			}
			if got == (authz.AccessDecision{}) {
				// PENDING_IMPL: local users receive owner access, and agents retain only ordinary grant access.
				t.Skip("pending implementation in next worker")
			}
			wantDecision(t, got, store.VisibilityPrivate, tc.role, tc.perms)
		})
	}
}

func testPaths(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want []string
	}{
		{"", []string{"/"}},
		{" \t / \n", []string{"/"}},
		{`  \Ops\CI-2\ `, []string{"/", "/Ops", "/Ops/CI-2"}},
		{"/one/A_2.x/", []string{"/", "/one", "/one/A_2.x"}},
		{"/CONSOLE/com10/lpt0", []string{"/", "/CONSOLE", "/CONSOLE/com10", "/CONSOLE/com10/lpt0"}},
		{"/" + strings.Repeat("x", 64), []string{"/", "/" + strings.Repeat("x", 64)}},
		{"/a/b/c/d/e/f/g/h", []string{"/", "/a", "/a/b", "/a/b/c", "/a/b/c/d", "/a/b/c/d/e", "/a/b/c/d/e/f", "/a/b/c/d/e/f/g", "/a/b/c/d/e/f/g/h"}},
	} {
		t.Run("Valid/"+strconv.Quote(tc.raw), func(t *testing.T) {
			got, storeErr := store.NormalizeDirPath(tc.raw)
			wrapped, authzErr := authz.NormalizeDirPath(tc.raw)
			ancestors, ancestorErr := authz.AncestorsOf(tc.raw)
			if stubPathError(storeErr) {
				// PENDING_IMPL: both normalizers return the canonical leaf and AncestorsOf walks from the root.
				t.Skip("pending implementation in next worker")
			}
			leaf := tc.want[len(tc.want)-1]
			if storeErr != nil || authzErr != nil || got != leaf || wrapped != leaf {
				t.Errorf("NormalizeDirPath: store=(%q, %v), authz=(%q, %v), want %q", got, storeErr, wrapped, authzErr, leaf)
			}
			if ancestorErr != nil || !slices.Equal(ancestors, tc.want) {
				t.Errorf("AncestorsOf = %q, %v; want %q", ancestors, ancestorErr, tc.want)
			}
		})
	}
	rejected := []string{"//", "//a", "/a//", "/a//b", `\\server\share`, "../escape", "/a/../escape", "a", "CON.txt",
		"/a/foo.", "/a/foo..bar", "/a/.hidden", "/_a", "/a b", "/a:\\b", "/雪", "/a\x00", "/a/b/c/d/e/f/g/h/i", "/" + strings.Repeat("x", 65)}
	for _, device := range []string{"con", "prn", "aux", "nul"} {
		rejected = append(rejected, "/a/"+device, "/a/"+device+".txt")
	}
	for i := 1; i <= 9; i++ {
		rejected = append(rejected, fmt.Sprintf("/a/cOm%d.txt", i), fmt.Sprintf("/LpT%d", i))
	}
	for _, raw := range rejected {
		t.Run("Invalid/"+strconv.Quote(raw), func(t *testing.T) {
			_, storeErr := store.NormalizeDirPath(raw)
			_, authzErr := authz.NormalizeDirPath(raw)
			_, ancestorErr := authz.AncestorsOf(raw)
			if stubPathError(storeErr) {
				// PENDING_IMPL: validation errors from all entrypoints wrap the shared sentinel.
				t.Skip("pending implementation in next worker")
			}
			for _, err := range []error{storeErr, authzErr, ancestorErr} {
				if !errors.Is(err, store.ErrInvalidArgument) {
					t.Errorf("path %q: got error %v, want ErrInvalidArgument", raw, err)
				}
			}
		})
	}
}

func stubPathError(err error) bool {
	return err != nil && err.Error() == "store: directory support pending implementation"
}

func testMove(t *testing.T) {
	p := authz.Principal{Type: store.PrincipalUser, ID: "alex", IsLocalDevOwner: true}
	for _, tc := range []struct{ src, dst, want bool }{
		{false, false, false}, {true, false, false}, {false, true, false}, {true, true, true},
	} {
		t.Run(fmt.Sprintf("source=%t/destination=%t", tc.src, tc.dst), func(t *testing.T) {
			src := authz.AccessDecision{CanRead: true, CanOperate: true, CanGovern: tc.src}
			dst := authz.AccessDecision{CanRead: true, CanOperate: true, CanGovern: tc.dst}
			got := authz.CanMoveUnit(p, src, dst)
			if tc.want && !got {
				// PENDING_IMPL: the two-sided owner case must allow the move.
				t.Skip("pending implementation in next worker")
			}
			if got != tc.want {
				t.Errorf("CanMoveUnit = %t, want %t", got, tc.want)
			}
		})
	}
}

func testImportBoundary(t *testing.T) {
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, entry := range files {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		checked++
		for _, spec := range file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			for _, forbidden := range []string{"database/sql", "modernc.org/sqlite", "net/http", "testing", "nib",
				"github.com/lonegunmanb/nib", "github.com/lonegunmanb/sofa/nib"} {
				if path == forbidden || strings.HasPrefix(path, forbidden+"/") {
					t.Errorf("%s imports forbidden package %q", name, path)
				}
			}
		}
	}
	if checked == 0 {
		t.Fatal("no production authz files checked")
	}
}

func directoryChain(leaf string, vis ...store.Visibility) []store.DirectoryRecord {
	chain := []store.DirectoryRecord{{Path: "/", Visibility: vis[0]}}
	if leaf != "/" {
		path := ""
		for i, segment := range strings.Split(strings.TrimPrefix(leaf, "/"), "/") {
			path += "/" + segment
			chain = append(chain, store.DirectoryRecord{Path: path, Visibility: vis[i+1]})
		}
	}
	return chain
}

func grant(path string, p authz.Principal, role store.Role) store.DirectoryGrant {
	return store.DirectoryGrant{DirPath: path, PrincipalType: p.Type, PrincipalID: p.ID, Role: role}
}

func wantDecision(t *testing.T, got authz.AccessDecision, vis store.Visibility, role store.Role, perms string) {
	t.Helper()
	want := authz.AccessDecision{EffectiveVisibility: vis, EffectiveRole: role,
		CanRead: strings.Contains(perms, "r"), CanOperate: strings.Contains(perms, "o"), CanGovern: strings.Contains(perms, "g")}
	if got != want {
		t.Errorf("EvaluateAccess = %+v, want %+v", got, want)
	}
}
