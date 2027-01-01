package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/store"
)

type fakeMover struct{ calls int }

func (m *fakeMover) MoveUnit(_ context.Context, id, dir string) (watch.WatchEntry, error) {
	m.calls++
	_ = dir
	return watch.WatchEntry{UnitID: id}, nil
}

type funcMover func(ctx context.Context, unitID, targetDir string) (watch.WatchEntry, error)

func (f funcMover) MoveUnit(ctx context.Context, unitID, targetDir string) (watch.WatchEntry, error) {
	return f(ctx, unitID, targetDir)
}

type whoamiEnvelope struct {
	Principal            authz.Principal `json:"principal"`
	DevMode              bool            `json:"dev_mode"`
	AllowViewpointSwitch bool            `json:"allow_viewpoint_switch"`
	DBDriver             string          `json:"db_driver"`
}

func newHarness(t *testing.T, cfg server.DirHandlerConfig) (*store.MemStore, http.Handler) {
	t.Helper()
	st := store.NewMemStore()
	cfg.Store = st
	mux := http.NewServeMux()
	server.NewDirHandler(cfg).RegisterRoutes(mux)
	return st, mux
}

func serve(t *testing.T, h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	return serveRequest(h, method, path, body, headers)
}

func serveRequest(h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func serveWithAuthValues(h http.Handler, method, path, body string, values []string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for _, value := range values {
		req.Header.Add("Authorization", value)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func mustDecodeWhoami(t *testing.T, rr *httptest.ResponseRecorder) whoamiEnvelope {
	t.Helper()
	if rr.Code != http.StatusOK {
		t.Fatalf("whoami status = %d, body=%s", rr.Code, rr.Body)
	}
	var envelope whoamiEnvelope
	if err := json.Unmarshal(rr.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope
}

func decodeErrorEnvelope(t *testing.T, rr *httptest.ResponseRecorder) server.ErrorEnvelope {
	t.Helper()
	var envelope server.ErrorEnvelope
	if err := json.Unmarshal(rr.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	return envelope
}

func headerContainsToken(value, want string) bool {
	for _, part := range strings.Split(value, ",") {
		if strings.EqualFold(strings.TrimSpace(part), want) {
			return true
		}
	}
	return false
}

func putDir(t *testing.T, st *store.MemStore, path string, vis store.Visibility, fence bool) {
	t.Helper()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := st.UpsertDirectory(context.Background(), store.DirectoryRecord{Path: path, Visibility: vis, VaultFence: fence, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
}

func putGrant(t *testing.T, st *store.MemStore, path string, typ store.PrincipalType, id string, role store.Role) {
	t.Helper()
	if err := st.UpsertGrant(context.Background(), store.DirectoryGrant{
		DirPath: path, PrincipalType: typ, PrincipalID: id, Role: role,
		CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}); err != nil {
		t.Fatal(err)
	}
}

func putUnit(t *testing.T, st *store.MemStore, id, dir string, vis store.Visibility, status store.UnitStatus) {
	t.Helper()
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	rec := store.UnitRecord{UnitID: id, PlanRevision: "r1", SourcePath: "specs/x", Status: status, AuthzEpoch: 1, CreatedAt: now, UpdatedAt: now, DirPath: dir, Visibility: vis}
	if status == store.UnitStatusArchived {
		archived := now
		rec.ArchivedAt = &archived
	}
	if err := st.UpsertUnit(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
}

type coordinatingStore struct {
	*store.MemStore
	targetPath string
	mu         sync.Mutex
	reads      int
	firstRead  chan struct{}
	secondRead chan struct{}
}

func newCoordinatingStore(base *store.MemStore, targetPath string) *coordinatingStore {
	return &coordinatingStore{
		MemStore:   base,
		targetPath: targetPath,
		firstRead:  make(chan struct{}),
		secondRead: make(chan struct{}),
	}
}

func (s *coordinatingStore) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	normalized, err := store.NormalizeDirPath(path)
	if err != nil || normalized != s.targetPath {
		return s.MemStore.GetDirectory(ctx, path)
	}
	s.mu.Lock()
	s.reads++
	read := s.reads
	var rec store.DirectoryRecord
	var found bool
	var getErr error
	if read == 1 || read == 2 {
		rec, found, getErr = s.MemStore.GetDirectory(ctx, path)
	}
	s.mu.Unlock()
	switch read {
	case 1:
		close(s.firstRead)
		select {
		case <-s.secondRead:
		case <-time.After(200 * time.Millisecond):
		}
		return rec, found, getErr
	case 2:
		close(s.secondRead)
		return rec, found, getErr
	default:
		return s.MemStore.GetDirectory(ctx, path)
	}
}

type transientReadStore struct {
	*store.MemStore
	mu                  sync.Mutex
	listGrantsErrPath   string
	getDirectoryErrPath string
	listGrantsCalls     map[string]int
	getDirectoryCalls   map[string]int
}

func newTransientReadStore(base *store.MemStore) *transientReadStore {
	return &transientReadStore{
		MemStore:          base,
		listGrantsCalls:   make(map[string]int),
		getDirectoryCalls: make(map[string]int),
	}
}

func (s *transientReadStore) ListGrants(ctx context.Context, dirPath string) ([]store.DirectoryGrant, error) {
	normalized, err := store.NormalizeDirPath(dirPath)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.listGrantsCalls[normalized]++
	fail := normalized == s.listGrantsErrPath
	s.mu.Unlock()
	if fail {
		return nil, errors.New("transient list grants failure")
	}
	return s.MemStore.ListGrants(ctx, dirPath)
}

func (s *transientReadStore) GetDirectory(ctx context.Context, path string) (store.DirectoryRecord, bool, error) {
	normalized, err := store.NormalizeDirPath(path)
	if err != nil {
		return store.DirectoryRecord{}, false, err
	}
	s.mu.Lock()
	s.getDirectoryCalls[normalized]++
	fail := normalized == s.getDirectoryErrPath
	s.mu.Unlock()
	if fail {
		return store.DirectoryRecord{}, false, errors.New("transient get directory failure")
	}
	return s.MemStore.GetDirectory(ctx, path)
}

func (s *transientReadStore) listGrantsCount(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listGrantsCalls[path]
}

func (s *transientReadStore) getDirectoryCount(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getDirectoryCalls[path]
}

type statefulCoordinatedMover struct {
	st            *store.MemStore
	mu            sync.Mutex
	calls         int
	firstEntered  chan struct{}
	secondEntered chan struct{}
	release       chan struct{}
	firstOnce     sync.Once
	secondOnce    sync.Once
}

func newStatefulCoordinatedMover(st *store.MemStore) *statefulCoordinatedMover {
	return &statefulCoordinatedMover{
		st:            st,
		firstEntered:  make(chan struct{}),
		secondEntered: make(chan struct{}),
		release:       make(chan struct{}),
	}
}

func (m *statefulCoordinatedMover) MoveUnit(ctx context.Context, unitID, targetDir string) (watch.WatchEntry, error) {
	m.mu.Lock()
	m.calls++
	call := m.calls
	m.mu.Unlock()
	switch call {
	case 1:
		m.firstOnce.Do(func() { close(m.firstEntered) })
	case 2:
		m.secondOnce.Do(func() { close(m.secondEntered) })
	}
	<-m.release
	rec, found, err := m.st.GetUnit(ctx, unitID)
	if err != nil {
		return watch.WatchEntry{}, err
	}
	if !found {
		return watch.WatchEntry{}, watch.ErrWatchNotFound
	}
	rec.DirPath = targetDir
	if err := m.st.UpsertUnit(ctx, rec); err != nil {
		return watch.WatchEntry{}, err
	}
	return watch.WatchEntry{UnitID: unitID, Status: rec.Status}, nil
}

func (m *statefulCoordinatedMover) Calls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

func TestServerDirAuth_Adversarial(t *testing.T) {
	// Probe 1: TestAuthFailClosedAndViewpointSwitch observes effective principals after middleware.
	// Probe 2: TestDirectory404ConcealmentAndVisibilityNarrowing checks list/count filtering and governance denial.
	// Probe 3: TestGrantValidationVaultFenceAndCreateConflicts checks grant validation and fence inheritance.
	// Probe 4: TestMoveRequiresBilateralOwnershipAndHidesTargets checks authorization and mover calls.
	// Probe 5: TestServerSourceDependencyBoundaryAndRecorderOnlyHTTP and TestServerSourceHasNoForbiddenPersistenceOrNibImports check imports and recorder-only wiring.
	t.Run("TestAuthFailClosedAndViewpointSwitch", func(t *testing.T) {
		_, mux := newHarness(t, server.DirHandlerConfig{DBDriver: "memory", DevMode: true, AllowViewpointSwitch: true})
		viewpointCfg := server.AuthConfig{
			DevMode:              true,
			AllowViewpointSwitch: true,
			Tokens: []server.TokenEntry{
				{Token: "viewer-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "viewer"}},
				{Token: "bad-owner-config", Principal: authz.Principal{Type: store.PrincipalUser, ID: "configured-owner", IsLocalDevOwner: true}},
			},
		}
		dev := server.AuthMiddleware(viewpointCfg)(mux)
		unauth := serve(t, server.AuthMiddleware(server.AuthConfig{})(mux), http.MethodGet, "/api/v1/whoami", "", nil)
		badToken := serve(t, dev, http.MethodGet, "/api/v1/whoami", "", map[string]string{"Authorization": "Bearer wrong"})
		devFallback := serve(t, dev, http.MethodGet, "/api/v1/whoami", "", nil)
		ownerSwitch := serve(t, dev, http.MethodGet, "/api/v1/whoami", "", map[string]string{"X-Nerv-Act-As-Type": "agent", "X-Nerv-Act-As-ID": "bot-1"})
		viewerSpoof := serve(t, dev, http.MethodGet, "/api/v1/whoami", "", map[string]string{"Authorization": "Bearer viewer-token", "X-Nerv-Act-As-Type": "user", "X-Nerv-Act-As-ID": "local-dev-owner"})
		misconfiguredOwner := serve(t, dev, http.MethodGet, "/api/v1/whoami", "", map[string]string{"Authorization": "Bearer bad-owner-config", "X-Nerv-Act-As-Type": "user", "X-Nerv-Act-As-ID": "local-dev-owner"})
		partialActAs := serve(t, dev, http.MethodGet, "/api/v1/whoami", "", map[string]string{"X-Nerv-Act-As-Type": "agent"})
		invalidActAs := serve(t, dev, http.MethodGet, "/api/v1/whoami", "", map[string]string{"X-Nerv-Act-As-Type": "service", "X-Nerv-Act-As-ID": "x"})
		assertWhoami := func(rr *httptest.ResponseRecorder, want authz.Principal) {
			t.Helper()
			envelope := mustDecodeWhoami(t, rr)
			if envelope.Principal != want {
				t.Fatalf("principal = %#v, want %#v", envelope.Principal, want)
			}
			if !envelope.DevMode || !envelope.AllowViewpointSwitch || envelope.DBDriver != "memory" {
				t.Fatalf("whoami flags = dev:%t switch:%t driver:%q", envelope.DevMode, envelope.AllowViewpointSwitch, envelope.DBDriver)
			}
		}
		if unauth.Code != http.StatusUnauthorized || badToken.Code != http.StatusUnauthorized || partialActAs.Code != http.StatusBadRequest || invalidActAs.Code != http.StatusBadRequest {
			t.Fatal("auth status contract mismatch")
		}
		assertWhoami(devFallback, authz.Principal{Type: store.PrincipalUser, ID: "local-dev-owner", IsLocalDevOwner: true})
		assertWhoami(ownerSwitch, authz.Principal{Type: store.PrincipalAgent, ID: "bot-1"})
		assertWhoami(viewerSpoof, authz.Principal{Type: store.PrincipalUser, ID: "viewer"})
		assertWhoami(misconfiguredOwner, authz.Principal{Type: store.PrincipalUser, ID: "configured-owner"})
	})

	t.Run("TestDirectory404ConcealmentAndVisibilityNarrowing", func(t *testing.T) {
		st, routes := newHarness(t, server.DirHandlerConfig{})
		putDir(t, st, "/", store.VisibilityPublic, false)
		putDir(t, st, "/ops", store.VisibilityPublic, false)
		putDir(t, st, "/ops/ci", store.VisibilityPublic, false)
		putDir(t, st, "/ops/internal", store.VisibilityInternal, false)
		putDir(t, st, "/ops/internal/pub-child", store.VisibilityPublic, false)
		putDir(t, st, "/personal", store.VisibilityPublic, false)
		putDir(t, st, "/personal/trading", store.VisibilityInternal, true)
		putDir(t, st, "/sec", store.VisibilityPrivate, false)
		putDir(t, st, "/sec/vault", store.VisibilityPublic, false)
		putUnit(t, st, "visible", "/ops/ci", store.VisibilityPublic, store.UnitStatusActive)
		putUnit(t, st, "private-unit", "/ops/ci", store.VisibilityPrivate, store.UnitStatusActive)
		putGrant(t, st, "/ops/ci", store.PrincipalUser, "viewer", store.RoleViewer)
		agent := server.AuthMiddleware(server.AuthConfig{Tokens: []server.TokenEntry{{Token: "agent", Principal: authz.Principal{Type: store.PrincipalAgent, ID: "bot-1"}}}})(routes)
		viewer := server.AuthMiddleware(server.AuthConfig{Tokens: []server.TokenEntry{{Token: "viewer", Principal: authz.Principal{Type: store.PrincipalUser, ID: "viewer"}}}})(routes)
		ungrantedUser := server.AuthMiddleware(server.AuthConfig{Tokens: []server.TokenEntry{{Token: "stranger", Principal: authz.Principal{Type: store.PrincipalUser, ID: "stranger"}}}})(routes)
		private := serve(t, agent, http.MethodGet, "/api/v1/directories/detail?path=%2Fpersonal%2Ftrading", "", map[string]string{"Authorization": "Bearer agent"})
		missing := serve(t, agent, http.MethodGet, "/api/v1/directories/detail?path=%2Fdoes%2Fnot%2Fexist", "", map[string]string{"Authorization": "Bearer agent"})
		secure := serve(t, agent, http.MethodGet, "/api/v1/directories/detail?path=%2Fsec%2Fvault", "", map[string]string{"Authorization": "Bearer agent"})
		userFenced := serve(t, ungrantedUser, http.MethodGet, "/api/v1/directories/detail?path=%2Fpersonal%2Ftrading", "", map[string]string{"Authorization": "Bearer stranger"})
		userMissing := serve(t, ungrantedUser, http.MethodGet, "/api/v1/directories/detail?path=%2Fdoes%2Fnot%2Fexist", "", map[string]string{"Authorization": "Bearer stranger"})
		userPrivate := serve(t, ungrantedUser, http.MethodGet, "/api/v1/directories/detail?path=%2Fsec%2Fvault", "", map[string]string{"Authorization": "Bearer stranger"})
		list := serve(t, agent, http.MethodGet, "/api/v1/directories", "", map[string]string{"Authorization": "Bearer agent"})
		grants := serve(t, viewer, http.MethodGet, "/api/v1/directories/grants?path=%2Fops%2Fci", "", map[string]string{"Authorization": "Bearer viewer"})
		settings := serve(t, viewer, http.MethodPatch, "/api/v1/directories/settings?path=%2Fops%2Fci", `{"visibility":"private"}`, map[string]string{"Authorization": "Bearer viewer"})
		grantMutation := serve(t, viewer, http.MethodPut, "/api/v1/directories/grants?path=%2Fops%2Fci", `{"principal_type":"user","principal_id":"other","role":"viewer"}`, map[string]string{"Authorization": "Bearer viewer"})
		if private.Code != http.StatusNotFound || missing.Code != http.StatusNotFound || secure.Code != http.StatusNotFound || !bytes.Equal(private.Body.Bytes(), missing.Body.Bytes()) || !bytes.Equal(private.Body.Bytes(), secure.Body.Bytes()) {
			t.Fatal("directory existence leaked")
		}
		if userFenced.Code != http.StatusNotFound || userPrivate.Code != http.StatusNotFound || userMissing.Code != http.StatusNotFound || !bytes.Equal(userFenced.Body.Bytes(), userMissing.Body.Bytes()) || !bytes.Equal(userPrivate.Body.Bytes(), userMissing.Body.Bytes()) {
			t.Fatal("human user existence leaked or VaultFence failed")
		}
		if list.Code != http.StatusOK || !bytes.Contains(list.Body.Bytes(), []byte(`"/ops/ci"`)) || bytes.Contains(list.Body.Bytes(), []byte(`"/ops/internal/pub-child"`)) || bytes.Contains(list.Body.Bytes(), []byte(`"private-unit"`)) {
			t.Fatalf("agent directory list leaked or omitted expected data: %s", list.Body)
		}
		var listView struct {
			Directories []struct {
				Path            string `json:"path"`
				ActiveUnitCount int    `json:"active_unit_count"`
			} `json:"directories"`
		}
		if err := json.Unmarshal(list.Body.Bytes(), &listView); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, dir := range listView.Directories {
			if dir.Path == "/ops/ci" {
				found = true
				if dir.ActiveUnitCount != 1 {
					t.Fatalf("visible active unit count = %d, want 1", dir.ActiveUnitCount)
				}
			}
		}
		if !found {
			t.Fatal("agent list omitted public /ops/ci")
		}
		if grants.Code != http.StatusForbidden || settings.Code != http.StatusForbidden || grantMutation.Code != http.StatusForbidden {
			t.Fatal("read-only viewer governed directory")
		}
	})

	t.Run("TestGrantValidationVaultFenceAndCreateConflicts", func(t *testing.T) {
		st, routes := newHarness(t, server.DirHandlerConfig{})
		putDir(t, st, "/", store.VisibilityPublic, false)
		putDir(t, st, "/personal", store.VisibilityPublic, false)
		putDir(t, st, "/personal/trading", store.VisibilityInternal, true)
		putDir(t, st, "/personal/trading/sub", store.VisibilityInternal, false)
		putGrant(t, st, "/", store.PrincipalUser, "root-owner", store.RoleOwner)
		putGrant(t, st, "/personal/trading", store.PrincipalUser, "fence-owner", store.RoleOwner)
		archivedAt := time.Date(2026, 1, 3, 3, 4, 5, 0, time.UTC)
		archived := store.DirectoryRecord{Path: "/retired", Visibility: store.VisibilityInternal, CreatedAt: archivedAt, UpdatedAt: archivedAt, ArchivedAt: &archivedAt}
		if err := st.UpsertDirectory(context.Background(), archived); err != nil {
			t.Fatal(err)
		}
		owner := server.AuthMiddleware(server.AuthConfig{DevMode: true})(routes)
		h := map[string]string{}
		fenceGet := serve(t, owner, http.MethodGet, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading", "", h)
		childGet := serve(t, owner, http.MethodGet, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading%2Fsub", "", h)
		badAgentOwner := serve(t, owner, http.MethodPut, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading", `{"principal_type":"agent","principal_id":"bot","role":"owner"}`, nil)
		badRole := serve(t, owner, http.MethodPut, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading", `{"principal_type":"user","principal_id":"x","role":"admin"}`, nil)
		blankID := serve(t, owner, http.MethodPut, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading", `{"principal_type":"user","principal_id":"  ","role":"viewer"}`, nil)
		deleteMissingType := serve(t, owner, http.MethodDelete, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading&principal_id=x", "", nil)
		deleteBadType := serve(t, owner, http.MethodDelete, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading&principal_type=robot&principal_id=x", "", nil)
		deleteBlankID := serve(t, owner, http.MethodDelete, "/api/v1/directories/grants?path=%2Fpersonal%2Ftrading&principal_type=user&principal_id=+", "", nil)
		defaultVisibility := serve(t, owner, http.MethodPost, "/api/v1/directories", `{"path":"/new-default","visibility":""}`, nil)
		invalidVisibility := serve(t, owner, http.MethodPost, "/api/v1/directories", `{"path":"/new-invalid","visibility":"secret"}`, nil)
		rootCreate := serve(t, owner, http.MethodPost, "/api/v1/directories", `{"path":"/","visibility":"public"}`, nil)
		traversalCreate := serve(t, owner, http.MethodPost, "/api/v1/directories", `{"path":"/../bad","visibility":"public"}`, nil)
		duplicateShape := serve(t, owner, http.MethodPost, "/api/v1/directories", `{"path":"/a//b","visibility":"public"}`, nil)
		duplicateActive := serve(t, owner, http.MethodPost, "/api/v1/directories", `{"path":"/personal/trading","visibility":"internal"}`, nil)
		duplicateArchived := serve(t, owner, http.MethodPost, "/api/v1/directories", `{"path":"/retired","visibility":"internal"}`, nil)
		type grantView struct {
			FencedAt string `json:"fenced_at"`
			Direct   []struct {
				PrincipalID string `json:"principal_id"`
			} `json:"direct"`
			Inherited []struct {
				SourceDir   string `json:"source_dir"`
				PrincipalID string `json:"principal_id"`
			} `json:"inherited"`
		}
		var fence, child grantView
		if err := json.Unmarshal(fenceGet.Body.Bytes(), &fence); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(childGet.Body.Bytes(), &child); err != nil {
			t.Fatal(err)
		}
		if fence.FencedAt != "/personal/trading" || fence.Inherited == nil || len(fence.Inherited) != 0 || len(fence.Direct) != 1 || fence.Direct[0].PrincipalID != "fence-owner" || !bytes.Contains(fenceGet.Body.Bytes(), []byte(`"inherited":[]`)) {
			t.Fatalf("target fence view = %#v", fence)
		}
		if child.FencedAt != "/personal/trading" || len(child.Inherited) != 1 || child.Inherited[0].SourceDir != "/personal/trading" || child.Inherited[0].PrincipalID != "fence-owner" {
			t.Fatalf("intermediate fence view = %#v", child)
		}
		if bytes.Contains(childGet.Body.Bytes(), []byte("root-owner")) {
			t.Fatalf("root grant leaked through fence: %s", childGet.Body)
		}
		for _, rr := range []*httptest.ResponseRecorder{badAgentOwner, badRole, blankID, deleteMissingType, deleteBadType, deleteBlankID, invalidVisibility, rootCreate, traversalCreate, duplicateShape} {
			if rr.Code != http.StatusBadRequest {
				t.Errorf("status = %d, body=%s", rr.Code, rr.Body)
			}
		}
		if defaultVisibility.Code != http.StatusCreated || !bytes.Contains(defaultVisibility.Body.Bytes(), []byte(`"visibility":"internal"`)) {
			t.Fatalf("default visibility response = %d %s", defaultVisibility.Code, defaultVisibility.Body)
		}
		if duplicateActive.Code != http.StatusConflict || duplicateArchived.Code != http.StatusConflict {
			t.Fatal("duplicate directory paths were accepted")
		}
	})

	t.Run("TestMoveRequiresBilateralOwnershipAndHidesTargets", func(t *testing.T) {
		st, _ := newHarness(t, server.DirHandlerConfig{})
		putDir(t, st, "/src", store.VisibilityInternal, false)
		putDir(t, st, "/dst", store.VisibilityInternal, false)
		putDir(t, st, "/viewer-target", store.VisibilityInternal, false)
		putDir(t, st, "/hidden", store.VisibilityPrivate, false)
		putDir(t, st, "/archived-target", store.VisibilityInternal, false)
		archivedAt := time.Date(2026, 1, 3, 3, 4, 5, 0, time.UTC)
		archivedDir := store.DirectoryRecord{Path: "/archived-dir", Visibility: store.VisibilityInternal, CreatedAt: archivedAt, UpdatedAt: archivedAt, ArchivedAt: &archivedAt}
		if err := st.UpsertDirectory(context.Background(), archivedDir); err != nil {
			t.Fatal(err)
		}
		putGrant(t, st, "/src", store.PrincipalUser, "source-owner", store.RoleOwner)
		putGrant(t, st, "/viewer-target", store.PrincipalUser, "source-owner", store.RoleViewer)
		putGrant(t, st, "/src", store.PrincipalUser, "dual-owner", store.RoleOwner)
		putGrant(t, st, "/dst", store.PrincipalUser, "dual-owner", store.RoleOwner)
		putUnit(t, st, "active-cross", "/src", store.VisibilityPublic, store.UnitStatusActive)
		putUnit(t, st, "active-same", "/src", store.VisibilityPublic, store.UnitStatusActive)
		putUnit(t, st, "archived-unit", "/src", store.VisibilityPublic, store.UnitStatusArchived)
		mover := &fakeMover{}
		// Exercise a configured handler with the spy mover through the HTTP routes.
		mux := http.NewServeMux()
		server.NewDirHandler(server.DirHandlerConfig{Store: st, Mover: mover}).RegisterRoutes(mux)
		sourceOwner := server.AuthMiddleware(server.AuthConfig{Tokens: []server.TokenEntry{{Token: "source", Principal: authz.Principal{Type: store.PrincipalUser, ID: "source-owner"}}}})(mux)
		dualOwner := server.AuthMiddleware(server.AuthConfig{Tokens: []server.TokenEntry{{Token: "dual", Principal: authz.Principal{Type: store.PrincipalUser, ID: "dual-owner"}}}})(mux)
		devOwner := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)
		viewerAttempt := serve(t, sourceOwner, http.MethodPost, "/api/v1/units/move", `{"unit_id":"active-cross","target_dir":"/viewer-target"}`, map[string]string{"Authorization": "Bearer source"})
		privateTarget := serve(t, sourceOwner, http.MethodPost, "/api/v1/units/move", `{"unit_id":"active-cross","target_dir":"/hidden"}`, map[string]string{"Authorization": "Bearer source"})
		missingTarget := serve(t, devOwner, http.MethodPost, "/api/v1/units/move", `{"unit_id":"active-cross","target_dir":"/missing"}`, nil)
		archivedTarget := serve(t, devOwner, http.MethodPost, "/api/v1/units/move", `{"unit_id":"active-cross","target_dir":"/archived-dir"}`, nil)
		sameDirectory := serve(t, dualOwner, http.MethodPost, "/api/v1/units/move", `{"unit_id":"active-same","target_dir":"/src"}`, map[string]string{"Authorization": "Bearer dual"})
		if mover.calls != 0 {
			t.Fatalf("denied moves called mover %d times", mover.calls)
		}
		crossDirectory := serve(t, dualOwner, http.MethodPost, "/api/v1/units/move", `{"unit_id":"active-cross","target_dir":"/dst"}`, map[string]string{"Authorization": "Bearer dual"})
		archivedUnit := serve(t, devOwner, http.MethodPost, "/api/v1/units/move", `{"unit_id":"archived-unit","target_dir":"/dst"}`, nil)
		if viewerAttempt.Code != http.StatusForbidden || privateTarget.Code != http.StatusNotFound || missingTarget.Code != http.StatusNotFound || archivedTarget.Code != http.StatusNotFound || sameDirectory.Code != http.StatusOK || crossDirectory.Code != http.StatusOK || archivedUnit.Code != http.StatusConflict {
			t.Fatal("move authorization matrix mismatch")
		}
		if mover.calls != 1 {
			t.Fatalf("mover calls = %d, want 1", mover.calls)
		}
	})

	t.Run("TestServerSourceDependencyBoundaryAndRecorderOnlyHTTP", func(t *testing.T) {
		_, routes := newHarness(t, server.DirHandlerConfig{})
		rec := serve(t, routes, http.MethodGet, "/api/v1/directories", "", nil)
		if rec.Code == 0 {
			t.Fatal("handler did not write a response")
		}
		surface := http.NewServeMux()
		server.RegisterDirRoutes(surface)
		surfaceRec := serve(t, surface, http.MethodGet, "/api/v1/whoami", "", nil)
		if surfaceRec.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated route surface status = %d, want 401", surfaceRec.Code)
		}
	})
}

func TestRequiredDirectoryTargetsAndRootDefaults(t *testing.T) {
	st := store.NewMemStore()
	putDir(t, st, "/", store.VisibilityPublic, false)
	putDir(t, st, "/src", store.VisibilityInternal, false)
	putGrant(t, st, "/", store.PrincipalUser, "root-owner", store.RoleOwner)
	putUnit(t, st, "u", "/src", store.VisibilityPublic, store.UnitStatusActive)
	mover := &fakeMover{}
	mux := http.NewServeMux()
	server.NewDirHandler(server.DirHandlerConfig{Store: st, Mover: mover, DevMode: true}).RegisterRoutes(mux)
	h := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)

	rootBefore, found, err := st.GetDirectory(context.Background(), "/")
	if err != nil || !found {
		t.Fatalf("root lookup = %v, found=%t", err, found)
	}
	grantsBefore, err := st.ListGrants(context.Background(), "/")
	if err != nil {
		t.Fatal(err)
	}

	for _, body := range []string{
		`{"unit_id":"u"}`,
		`{"unit_id":"u","target_dir":""}`,
		`{"unit_id":"u","target_dir":"   "}`,
	} {
		rr := serve(t, h, http.MethodPost, "/api/v1/units/move", body, nil)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("move with blank target status = %d, body=%s", rr.Code, rr.Body)
		}
		env := decodeErrorEnvelope(t, rr)
		if env.Error.Code != "invalid_argument" {
			t.Fatalf("move error code = %q, want invalid_argument", env.Error.Code)
		}
	}
	if mover.calls != 0 {
		t.Fatalf("blank target_dir invoked mover %d times", mover.calls)
	}
	unit, found, err := st.GetUnit(context.Background(), "u")
	if err != nil || !found || unit.DirPath != "/src" {
		t.Fatalf("unit after rejected moves = %#v found=%t err=%v", unit, found, err)
	}

	settingsBody := `{"visibility":"private","vault_fence":true}`
	for _, path := range []string{
		"/api/v1/directories/settings",
		"/api/v1/directories/settings?path=",
		"/api/v1/directories/settings?path=%20%20",
	} {
		rr := serve(t, h, http.MethodPatch, path, settingsBody, nil)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("settings %q status = %d, body=%s", path, rr.Code, rr.Body)
		}
		env := decodeErrorEnvelope(t, rr)
		if env.Error.Code != "invalid_argument" {
			t.Fatalf("settings error code = %q, want invalid_argument", env.Error.Code)
		}
	}

	grantBody := `{"principal_type":"user","principal_id":"intruder","role":"owner"}`
	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/api/v1/directories/grants", ""},
		{http.MethodGet, "/api/v1/directories/grants?path=", ""},
		{http.MethodGet, "/api/v1/directories/grants?path=%20", ""},
		{http.MethodPut, "/api/v1/directories/grants", grantBody},
		{http.MethodPut, "/api/v1/directories/grants?path=", grantBody},
		{http.MethodPut, "/api/v1/directories/grants?path=%20%20", grantBody},
		{http.MethodDelete, "/api/v1/directories/grants?principal_type=user&principal_id=root-owner", ""},
		{http.MethodDelete, "/api/v1/directories/grants?path=&principal_type=user&principal_id=root-owner", ""},
		{http.MethodDelete, "/api/v1/directories/grants?path=%20&principal_type=user&principal_id=root-owner", ""},
	} {
		rr := serve(t, h, tc.method, tc.path, tc.body, nil)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("%s %q status = %d, body=%s", tc.method, tc.path, rr.Code, rr.Body)
		}
		env := decodeErrorEnvelope(t, rr)
		if env.Error.Code != "invalid_argument" {
			t.Fatalf("%s error code = %q, want invalid_argument", tc.method, env.Error.Code)
		}
	}

	rootAfter, found, err := st.GetDirectory(context.Background(), "/")
	if err != nil || !found {
		t.Fatalf("root lookup after invalid requests = %v, found=%t", err, found)
	}
	if !rootAfter.UpdatedAt.Equal(rootBefore.UpdatedAt) || rootAfter.Visibility != rootBefore.Visibility || rootAfter.VaultFence != rootBefore.VaultFence {
		t.Fatalf("invalid requests mutated root: before=%#v after=%#v", rootBefore, rootAfter)
	}
	grantsAfter, err := st.ListGrants(context.Background(), "/")
	if err != nil {
		t.Fatal(err)
	}
	if len(grantsAfter) != len(grantsBefore) || len(grantsAfter) != 1 || grantsAfter[0].PrincipalID != "root-owner" {
		t.Fatalf("invalid grant requests mutated root grants: before=%#v after=%#v", grantsBefore, grantsAfter)
	}

	missingDetail := serve(t, h, http.MethodGet, "/api/v1/directories/detail", "", nil)
	if missingDetail.Code != http.StatusOK {
		t.Fatalf("detail without path status = %d, body=%s", missingDetail.Code, missingDetail.Body)
	}
	var detail struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(missingDetail.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Path != "/" {
		t.Fatalf("detail without path resolved %q, want /", detail.Path)
	}

	explicitRootSettings := serve(t, h, http.MethodPatch, "/api/v1/directories/settings?path=%2F", `{"vault_fence":true}`, nil)
	if explicitRootSettings.Code != http.StatusOK {
		t.Fatalf("explicit root settings status = %d, body=%s", explicitRootSettings.Code, explicitRootSettings.Body)
	}
	explicitRootGrant := serve(t, h, http.MethodPut, "/api/v1/directories/grants?path=%2F", `{"principal_type":"user","principal_id":"root-viewer","role":"viewer"}`, nil)
	if explicitRootGrant.Code != http.StatusOK {
		t.Fatalf("explicit root grant status = %d, body=%s", explicitRootGrant.Code, explicitRootGrant.Body)
	}
	explicitRootGrants := serve(t, h, http.MethodGet, "/api/v1/directories/grants?path=%2F", "", nil)
	if explicitRootGrants.Code != http.StatusOK {
		t.Fatalf("explicit root grants status = %d, body=%s", explicitRootGrants.Code, explicitRootGrants.Body)
	}
	explicitRootDelete := serve(t, h, http.MethodDelete, "/api/v1/directories/grants?path=%2F&principal_type=user&principal_id=root-viewer", "", nil)
	if explicitRootDelete.Code != http.StatusNoContent {
		t.Fatalf("explicit root grant delete status = %d, body=%s", explicitRootDelete.Code, explicitRootDelete.Body)
	}
	explicitRootMove := serve(t, h, http.MethodPost, "/api/v1/units/move", `{"unit_id":"u","target_dir":"/"}`, nil)
	if explicitRootMove.Code != http.StatusOK {
		t.Fatalf("explicit root move status = %d, body=%s", explicitRootMove.Code, explicitRootMove.Body)
	}
	if mover.calls != 1 {
		t.Fatalf("mover calls after explicit root move = %d, want 1", mover.calls)
	}
}

func TestDirectorySettingsRejectsNonObjectJSON(t *testing.T) {
	st, mux := newHarness(t, server.DirHandlerConfig{DevMode: true})
	putDir(t, st, "/", store.VisibilityPublic, false)
	h := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)
	before, found, err := st.GetDirectory(context.Background(), "/")
	if err != nil || !found {
		t.Fatalf("root lookup = %v, found=%t", err, found)
	}
	for _, body := range []string{"null", "[]", `"private"`, "true", "42"} {
		rr := serve(t, h, http.MethodPatch, "/api/v1/directories/settings?path=%2F", body, nil)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("non-object body %q status = %d, body=%s", body, rr.Code, rr.Body)
		}
	}
	after, found, err := st.GetDirectory(context.Background(), "/")
	if err != nil || !found {
		t.Fatalf("root lookup after requests = %v, found=%t", err, found)
	}
	if !after.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatalf("non-object settings requests updated root timestamp: before=%v after=%v", before.UpdatedAt, after.UpdatedAt)
	}
}

func TestDirectoryWritesAreSerialized(t *testing.T) {
	t.Run("create conflict is atomic", func(t *testing.T) {
		base := store.NewMemStore()
		putDir(t, base, "/", store.VisibilityPublic, false)
		putDir(t, base, "/ops", store.VisibilityPublic, false)
		coord := newCoordinatingStore(base, "/ops/race")
		mux := http.NewServeMux()
		server.NewDirHandler(server.DirHandlerConfig{Store: coord, DevMode: true}).RegisterRoutes(mux)
		h := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)

		bodies := []string{
			`{"path":"/ops/race","visibility":"private","vault_fence":false}`,
			`{"path":"/ops/race","visibility":"internal","vault_fence":true}`,
		}
		results := make([]*httptest.ResponseRecorder, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			results[0] = serveRequest(h, http.MethodPost, "/api/v1/directories", bodies[0], nil)
		}()
		select {
		case <-coord.firstRead:
		case <-time.After(2 * time.Second):
			t.Fatal("first create did not reach duplicate lookup")
		}
		go func() {
			defer wg.Done()
			results[1] = serveRequest(h, http.MethodPost, "/api/v1/directories", bodies[1], nil)
		}()
		wg.Wait()

		created := 0
		conflicts := 0
		winner := -1
		for i, rr := range results {
			switch rr.Code {
			case http.StatusCreated:
				created++
				winner = i
			case http.StatusConflict:
				conflicts++
			default:
				t.Fatalf("create %d status = %d, body=%s", i, rr.Code, rr.Body)
			}
		}
		if created != 1 || conflicts != 1 || winner < 0 {
			t.Fatalf("create results = [%d %d], want one 201 and one 409", results[0].Code, results[1].Code)
		}
		rec, found, err := base.GetDirectory(context.Background(), "/ops/race")
		if err != nil || !found {
			t.Fatalf("persisted directory lookup = %v, found=%t", err, found)
		}
		wantVisibility := store.VisibilityPrivate
		wantFence := false
		if winner == 1 {
			wantVisibility = store.VisibilityInternal
			wantFence = true
		}
		if rec.Visibility != wantVisibility || rec.VaultFence != wantFence {
			t.Fatalf("persisted settings = visibility:%q fence:%t, want visibility:%q fence:%t", rec.Visibility, rec.VaultFence, wantVisibility, wantFence)
		}
	})

	t.Run("settings patches preserve disjoint fields", func(t *testing.T) {
		base := store.NewMemStore()
		putDir(t, base, "/", store.VisibilityPublic, false)
		putDir(t, base, "/patch-race", store.VisibilityInternal, false)
		coord := newCoordinatingStore(base, "/patch-race")
		mux := http.NewServeMux()
		server.NewDirHandler(server.DirHandlerConfig{Store: coord, DevMode: true}).RegisterRoutes(mux)
		h := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)

		results := make([]*httptest.ResponseRecorder, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			results[0] = serveRequest(h, http.MethodPatch, "/api/v1/directories/settings?path=%2Fpatch-race", `{"visibility":"private"}`, nil)
		}()
		select {
		case <-coord.firstRead:
		case <-time.After(2 * time.Second):
			t.Fatal("first patch did not reach settings read")
		}
		go func() {
			defer wg.Done()
			results[1] = serveRequest(h, http.MethodPatch, "/api/v1/directories/settings?path=%2Fpatch-race", `{"vault_fence":true}`, nil)
		}()
		wg.Wait()
		for i, rr := range results {
			if rr.Code != http.StatusOK {
				t.Fatalf("patch %d status = %d, body=%s", i, rr.Code, rr.Body)
			}
		}
		rec, found, err := base.GetDirectory(context.Background(), "/patch-race")
		if err != nil || !found {
			t.Fatalf("persisted directory lookup = %v, found=%t", err, found)
		}
		if rec.Visibility != store.VisibilityPrivate || !rec.VaultFence {
			t.Fatalf("disjoint patch lost update: visibility=%q fence=%t", rec.Visibility, rec.VaultFence)
		}
	})
}

func TestConcurrentMoveReauthorizesCurrentSource(t *testing.T) {
	base := store.NewMemStore()
	putDir(t, base, "/", store.VisibilityPublic, false)
	putDir(t, base, "/src", store.VisibilityInternal, false)
	putDir(t, base, "/vault", store.VisibilityPrivate, false)
	putDir(t, base, "/dst", store.VisibilityInternal, false)
	putGrant(t, base, "/src", store.PrincipalUser, "owner-a", store.RoleOwner)
	putGrant(t, base, "/src", store.PrincipalUser, "owner-b", store.RoleOwner)
	putGrant(t, base, "/vault", store.PrincipalUser, "owner-a", store.RoleOwner)
	putGrant(t, base, "/dst", store.PrincipalUser, "owner-b", store.RoleOwner)
	putUnit(t, base, "u", "/src", store.VisibilityPublic, store.UnitStatusActive)

	mover := newStatefulCoordinatedMover(base)
	mux := http.NewServeMux()
	server.NewDirHandler(server.DirHandlerConfig{Store: base, Mover: mover}).RegisterRoutes(mux)
	h := server.AuthMiddleware(server.AuthConfig{Tokens: []server.TokenEntry{
		{Token: "token-a", Principal: authz.Principal{Type: store.PrincipalUser, ID: "owner-a"}},
		{Token: "token-b", Principal: authz.Principal{Type: store.PrincipalUser, ID: "owner-b"}},
	}})(mux)

	missingMove := serve(t, h, http.MethodPost, "/api/v1/units/move", `{"unit_id":"missing","target_dir":"/dst"}`, map[string]string{"Authorization": "Bearer token-a"})
	if missingMove.Code != http.StatusNotFound {
		t.Fatalf("missing move baseline status = %d, body=%s", missingMove.Code, missingMove.Body)
	}

	var releaseOnce sync.Once
	releaseMove := func() { releaseOnce.Do(func() { close(mover.release) }) }
	defer releaseMove()

	resultA := make(chan *httptest.ResponseRecorder, 1)
	resultB := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		resultA <- serveRequest(h, http.MethodPost, "/api/v1/units/move", `{"unit_id":"u","target_dir":"/vault"}`, map[string]string{"Authorization": "Bearer token-a"})
	}()
	select {
	case <-mover.firstEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("owner A did not enter mover")
	}
	go func() {
		resultB <- serveRequest(h, http.MethodPost, "/api/v1/units/move", `{"unit_id":"u","target_dir":"/dst"}`, map[string]string{"Authorization": "Bearer token-b"})
	}()
	select {
	case <-mover.secondEntered:
	case <-time.After(200 * time.Millisecond):
	}
	releaseMove()
	recA := <-resultA
	recB := <-resultB

	if recA.Code != http.StatusOK {
		t.Fatalf("move A status = %d, body=%s", recA.Code, recA.Body)
	}
	if recB.Code != http.StatusNotFound {
		t.Fatalf("move B status = %d, body=%s", recB.Code, recB.Body)
	}
	if !bytes.Equal(recB.Body.Bytes(), missingMove.Body.Bytes()) {
		t.Fatalf("move B 404 mismatch: got %s want %s", recB.Body, missingMove.Body)
	}
	if mover.Calls() != 1 {
		t.Fatalf("mover calls = %d, want 1", mover.Calls())
	}
	unit, found, err := base.GetUnit(context.Background(), "u")
	if err != nil || !found {
		t.Fatalf("unit lookup = %v, found=%t", err, found)
	}
	if unit.DirPath != "/vault" || unit.Status != store.UnitStatusActive {
		t.Fatalf("unit after concurrent moves = %#v, want /vault ACTIVE", unit)
	}
}

func TestGrantPrincipalIDPreservedByteForByte(t *testing.T) {
	st, mux := newHarness(t, server.DirHandlerConfig{DevMode: true})
	putDir(t, st, "/", store.VisibilityPublic, false)
	putDir(t, st, "/vault", store.VisibilityPrivate, false)
	h := server.AuthMiddleware(server.AuthConfig{
		DevMode: true,
		Tokens: []server.TokenEntry{
			{Token: "alice-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "alice"}},
			{Token: "spaced-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: " alice "}},
		},
	})(mux)
	alice := map[string]string{"Authorization": "Bearer alice-token"}
	spacedAlice := map[string]string{"Authorization": "Bearer spaced-token"}
	decodeGrantIDs := func(rr *httptest.ResponseRecorder) []string {
		t.Helper()
		if rr.Code != http.StatusOK {
			t.Fatalf("GET grants status = %d, body=%s", rr.Code, rr.Body)
		}
		var view struct {
			Direct []struct {
				PrincipalID string `json:"principal_id"`
			} `json:"direct"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &view); err != nil {
			t.Fatal(err)
		}
		ids := make([]string, 0, len(view.Direct))
		for _, grant := range view.Direct {
			ids = append(ids, grant.PrincipalID)
		}
		return ids
	}

	putSpaced := serve(t, h, http.MethodPut, "/api/v1/directories/grants?path=%2Fvault", `{"principal_type":"user","principal_id":" alice ","role":"viewer"}`, nil)
	if putSpaced.Code != http.StatusOK {
		t.Fatalf("PUT spaced grant status = %d, body=%s", putSpaced.Code, putSpaced.Body)
	}
	var putSpacedGrant struct {
		PrincipalID string `json:"principal_id"`
	}
	if err := json.Unmarshal(putSpaced.Body.Bytes(), &putSpacedGrant); err != nil {
		t.Fatal(err)
	}
	if putSpacedGrant.PrincipalID != " alice " {
		t.Fatalf("PUT spaced grant stored principal_id %q, want %q", putSpacedGrant.PrincipalID, " alice ")
	}
	if rr := serve(t, h, http.MethodGet, "/api/v1/directories/detail?path=%2Fvault", "", spacedAlice); rr.Code != http.StatusOK {
		t.Fatalf("spaced alice detail status = %d, body=%s", rr.Code, rr.Body)
	}
	if rr := serve(t, h, http.MethodGet, "/api/v1/directories/detail?path=%2Fvault", "", alice); rr.Code != http.StatusNotFound {
		t.Fatalf("alice detail before own grant status = %d, body=%s", rr.Code, rr.Body)
	}
	ids := decodeGrantIDs(serve(t, h, http.MethodGet, "/api/v1/directories/grants?path=%2Fvault", "", nil))
	if len(ids) != 1 || ids[0] != " alice " {
		t.Fatalf("grants after spaced PUT = %#v, want [\" alice \"]", ids)
	}

	putAlice := serve(t, h, http.MethodPut, "/api/v1/directories/grants?path=%2Fvault", `{"principal_type":"user","principal_id":"alice","role":"viewer"}`, nil)
	if putAlice.Code != http.StatusOK {
		t.Fatalf("PUT alice grant status = %d, body=%s", putAlice.Code, putAlice.Body)
	}
	ids = decodeGrantIDs(serve(t, h, http.MethodGet, "/api/v1/directories/grants?path=%2Fvault", "", nil))
	if len(ids) != 2 || ids[0] != " alice " || ids[1] != "alice" {
		t.Fatalf("grants after both PUTs = %#v, want [\" alice \",\"alice\"]", ids)
	}

	deleted := serve(t, h, http.MethodDelete, "/api/v1/directories/grants?path=%2Fvault&principal_type=user&principal_id=%20alice%20", "", nil)
	if deleted.Code != http.StatusNoContent {
		t.Fatalf("DELETE spaced grant status = %d, body=%s", deleted.Code, deleted.Body)
	}
	if rr := serve(t, h, http.MethodGet, "/api/v1/directories/detail?path=%2Fvault", "", spacedAlice); rr.Code != http.StatusNotFound {
		t.Fatalf("spaced alice detail after DELETE status = %d, body=%s", rr.Code, rr.Body)
	}
	if rr := serve(t, h, http.MethodGet, "/api/v1/directories/detail?path=%2Fvault", "", alice); rr.Code != http.StatusOK {
		t.Fatalf("alice detail after spaced DELETE status = %d, body=%s", rr.Code, rr.Body)
	}
	ids = decodeGrantIDs(serve(t, h, http.MethodGet, "/api/v1/directories/grants?path=%2Fvault", "", nil))
	if len(ids) != 1 || ids[0] != "alice" {
		t.Fatalf("grants after spaced DELETE = %#v, want [\"alice\"]", ids)
	}
}

func TestHiddenDirectoriesShortCircuitReads(t *testing.T) {
	t.Run("archived leaf does not read grants", func(t *testing.T) {
		base := store.NewMemStore()
		archivedAt := time.Date(2026, 1, 3, 3, 4, 5, 0, time.UTC)
		if err := base.UpsertDirectory(context.Background(), store.DirectoryRecord{
			Path: "/retired", Visibility: store.VisibilityInternal,
			CreatedAt: archivedAt, UpdatedAt: archivedAt, ArchivedAt: &archivedAt,
		}); err != nil {
			t.Fatal(err)
		}
		st := newTransientReadStore(base)
		st.listGrantsErrPath = "/retired"
		mux := http.NewServeMux()
		server.NewDirHandler(server.DirHandlerConfig{Store: st, DevMode: true}).RegisterRoutes(mux)
		h := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)

		missing := serve(t, h, http.MethodGet, "/api/v1/directories/detail?path=%2Fdoes%2Fnot%2Fexist", "", nil)
		if missing.Code != http.StatusNotFound {
			t.Fatalf("missing baseline status = %d, body=%s", missing.Code, missing.Body)
		}
		detail := serve(t, h, http.MethodGet, "/api/v1/directories/detail?path=%2Fretired", "", nil)
		grants := serve(t, h, http.MethodGet, "/api/v1/directories/grants?path=%2Fretired", "", nil)
		if detail.Code != http.StatusNotFound || !bytes.Equal(detail.Body.Bytes(), missing.Body.Bytes()) {
			t.Fatalf("archived detail = %d %s, want missing 404 %s", detail.Code, detail.Body, missing.Body)
		}
		if grants.Code != http.StatusNotFound || !bytes.Equal(grants.Body.Bytes(), missing.Body.Bytes()) {
			t.Fatalf("archived grants = %d %s, want missing 404 %s", grants.Code, grants.Body, missing.Body)
		}
		if calls := st.listGrantsCount("/retired"); calls != 0 {
			t.Fatalf("archived leaf ListGrants calls = %d, want 0", calls)
		}
	})

	t.Run("unreadable source skips destination read", func(t *testing.T) {
		base := store.NewMemStore()
		putDir(t, base, "/", store.VisibilityPublic, false)
		putDir(t, base, "/private", store.VisibilityPrivate, false)
		putDir(t, base, "/dst", store.VisibilityInternal, false)
		putUnit(t, base, "u", "/private", store.VisibilityPublic, store.UnitStatusActive)
		st := newTransientReadStore(base)
		st.getDirectoryErrPath = "/dst"
		mover := &fakeMover{}
		mux := http.NewServeMux()
		server.NewDirHandler(server.DirHandlerConfig{Store: st, Mover: mover}).RegisterRoutes(mux)
		h := server.AuthMiddleware(server.AuthConfig{Tokens: []server.TokenEntry{
			{Token: "stranger-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "stranger"}},
		}})(mux)
		headers := map[string]string{"Authorization": "Bearer stranger-token"}
		missing := serve(t, h, http.MethodGet, "/api/v1/directories/detail?path=%2Fdoes%2Fnot%2Fexist", "", headers)
		if missing.Code != http.StatusNotFound {
			t.Fatalf("missing baseline status = %d, body=%s", missing.Code, missing.Body)
		}
		moved := serve(t, h, http.MethodPost, "/api/v1/units/move", `{"unit_id":"u","target_dir":"/dst"}`, headers)
		if moved.Code != http.StatusNotFound || !bytes.Equal(moved.Body.Bytes(), missing.Body.Bytes()) {
			t.Fatalf("move from unreadable source = %d %s, want missing 404 %s", moved.Code, moved.Body, missing.Body)
		}
		if calls := st.getDirectoryCount("/dst"); calls != 0 {
			t.Fatalf("destination GetDirectory calls = %d, want 0", calls)
		}
		if mover.calls != 0 {
			t.Fatalf("mover calls = %d, want 0", mover.calls)
		}
	})
}

func TestMoveErrorClassificationUsesPersistedArchiveStatus(t *testing.T) {
	t.Run("active unit rename error mentioning archived is internal error", func(t *testing.T) {
		base := store.NewMemStore()
		putDir(t, base, "/", store.VisibilityPublic, false)
		putDir(t, base, "/src", store.VisibilityInternal, false)
		putDir(t, base, "/dst", store.VisibilityInternal, false)
		putUnit(t, base, "archived-report", "/src", store.VisibilityPublic, store.UnitStatusActive)
		mover := funcMover(func(_ context.Context, _, _ string) (watch.WatchEntry, error) {
			return watch.WatchEntry{}, &os.PathError{Op: "rename", Path: "/dst/archived-report.nerv.hcl", Err: os.ErrPermission}
		})
		mux := http.NewServeMux()
		server.NewDirHandler(server.DirHandlerConfig{Store: base, Mover: mover}).RegisterRoutes(mux)
		h := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)

		rr := serve(t, h, http.MethodPost, "/api/v1/units/move", `{"unit_id":"archived-report","target_dir":"/dst"}`, nil)
		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("active archive-named move status = %d, body=%s", rr.Code, rr.Body)
		}
		env := decodeErrorEnvelope(t, rr)
		if env.Error.Code != "internal_error" || env.Error.Message != "failed to move unit" {
			t.Fatalf("move error envelope = %#v, want generic internal_error", env.Error)
		}
		unit, found, err := base.GetUnit(context.Background(), "archived-report")
		if err != nil || !found || unit.Status != store.UnitStatusActive {
			t.Fatalf("unit after failed move = %#v found=%t err=%v, want ACTIVE", unit, found, err)
		}
	})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "not found after archive race", err: watch.ErrWatchNotFound},
		{name: "generic mover failure after archive race", err: errors.New("rename failed")},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			base := store.NewMemStore()
			putDir(t, base, "/", store.VisibilityPublic, false)
			putDir(t, base, "/src", store.VisibilityInternal, false)
			putDir(t, base, "/dst", store.VisibilityInternal, false)
			putUnit(t, base, "race-unit", "/src", store.VisibilityPublic, store.UnitStatusActive)
			archivedAt := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
			mover := funcMover(func(ctx context.Context, unitID, _ string) (watch.WatchEntry, error) {
				if err := base.ArchiveUnit(ctx, unitID, "archived during move", archivedAt); err != nil {
					return watch.WatchEntry{}, err
				}
				return watch.WatchEntry{}, tc.err
			})
			mux := http.NewServeMux()
			server.NewDirHandler(server.DirHandlerConfig{Store: base, Mover: mover}).RegisterRoutes(mux)
			h := server.AuthMiddleware(server.AuthConfig{DevMode: true})(mux)

			rr := serve(t, h, http.MethodPost, "/api/v1/units/move", `{"unit_id":"race-unit","target_dir":"/dst"}`, nil)
			if rr.Code != http.StatusConflict {
				t.Fatalf("archive race move status = %d, body=%s", rr.Code, rr.Body)
			}
			env := decodeErrorEnvelope(t, rr)
			if env.Error.Code != "conflict" {
				t.Fatalf("archive race error code = %q, want conflict", env.Error.Code)
			}
			unit, found, err := base.GetUnit(context.Background(), "race-unit")
			if err != nil || !found || unit.Status != store.UnitStatusArchived || unit.ArchivedAt == nil {
				t.Fatalf("unit after archive race = %#v found=%t err=%v, want ARCHIVED", unit, found, err)
			}
		})
	}
}

func TestAuthRejectsMultipleAuthorizationHeaders(t *testing.T) {
	build := func(cfg server.AuthConfig, devMode bool) http.Handler {
		_, mux := newHarness(t, server.DirHandlerConfig{DevMode: devMode, AllowViewpointSwitch: devMode, DBDriver: "memory"})
		return server.AuthMiddleware(cfg)(mux)
	}
	dev := build(server.AuthConfig{
		DevMode:              true,
		AllowViewpointSwitch: true,
		Tokens:               []server.TokenEntry{{Token: "good", Principal: authz.Principal{Type: store.PrincipalUser, ID: "viewer"}}},
	}, true)
	prod := build(server.AuthConfig{
		Tokens: []server.TokenEntry{{Token: "good", Principal: authz.Principal{Type: store.PrincipalUser, ID: "viewer"}}},
	}, false)

	for _, tc := range []struct {
		name string
		h    http.Handler
		vals []string
	}{
		{name: "dev valid then invalid", h: dev, vals: []string{"Bearer good", "Bearer bad"}},
		{name: "dev invalid then valid", h: dev, vals: []string{"Bearer bad", "Bearer good"}},
		{name: "dev duplicate valid", h: dev, vals: []string{"Bearer good", "Bearer good"}},
		{name: "prod valid then invalid", h: prod, vals: []string{"Bearer good", "Bearer bad"}},
		{name: "prod invalid then valid", h: prod, vals: []string{"Bearer bad", "Bearer good"}},
		{name: "prod duplicate valid", h: prod, vals: []string{"Bearer good", "Bearer good"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveWithAuthValues(tc.h, http.MethodGet, "/api/v1/whoami", "", tc.vals)
			if rr.Code != http.StatusUnauthorized {
				t.Fatalf("ambiguous Authorization status = %d, body=%s", rr.Code, rr.Body)
			}
		})
	}

	singleDev := serveWithAuthValues(dev, http.MethodGet, "/api/v1/whoami", "", []string{"Bearer good"})
	got := mustDecodeWhoami(t, singleDev)
	if got.Principal != (authz.Principal{Type: store.PrincipalUser, ID: "viewer"}) {
		t.Fatalf("single dev bearer principal = %#v, want viewer", got.Principal)
	}
	singleProd := serveWithAuthValues(prod, http.MethodGet, "/api/v1/whoami", "", []string{"Bearer good"})
	if singleProd.Code != http.StatusOK {
		t.Fatalf("single prod bearer status = %d, body=%s", singleProd.Code, singleProd.Body)
	}
	devFallback := serveWithAuthValues(dev, http.MethodGet, "/api/v1/whoami", "", nil)
	fallback := mustDecodeWhoami(t, devFallback)
	if fallback.Principal != (authz.Principal{Type: store.PrincipalUser, ID: "local-dev-owner", IsLocalDevOwner: true}) {
		t.Fatalf("dev fallback principal = %#v", fallback.Principal)
	}
	prodNoHeader := serveWithAuthValues(prod, http.MethodGet, "/api/v1/whoami", "", nil)
	if prodNoHeader.Code != http.StatusUnauthorized {
		t.Fatalf("prod no-header status = %d, want 401", prodNoHeader.Code)
	}
	emptyDevHeader := serveWithAuthValues(dev, http.MethodGet, "/api/v1/whoami", "", []string{""})
	if emptyDevHeader.Code != http.StatusUnauthorized {
		t.Fatalf("blank Authorization header status = %d, want 401", emptyDevHeader.Code)
	}
}

func TestViewpointResponsesAreNotCacheable(t *testing.T) {
	st, mux := newHarness(t, server.DirHandlerConfig{DevMode: true, AllowViewpointSwitch: true, DBDriver: "memory"})
	putDir(t, st, "/", store.VisibilityPublic, false)
	putDir(t, st, "/sec", store.VisibilityPublic, false)
	putDir(t, st, "/sec/vault", store.VisibilityPrivate, false)
	h := server.AuthMiddleware(server.AuthConfig{DevMode: true, AllowViewpointSwitch: true})(mux)

	assertNoStoreAndVary := func(rr *httptest.ResponseRecorder) {
		t.Helper()
		cacheControl := rr.Header().Get("Cache-Control")
		if !headerContainsToken(cacheControl, "no-store") {
			t.Fatalf("Cache-Control = %q, want no-store", cacheControl)
		}
		vary := rr.Header().Get("Vary")
		for _, header := range []string{"Authorization", "X-Nerv-Act-As-Type", "X-Nerv-Act-As-ID"} {
			if !headerContainsToken(vary, header) {
				t.Fatalf("Vary = %q, missing %s", vary, header)
			}
		}
	}

	endpoint := "/api/v1/directories/detail?path=%2Fsec%2Fvault"
	owner := serve(t, h, http.MethodGet, endpoint, "", nil)
	agent := serve(t, h, http.MethodGet, endpoint, "", map[string]string{
		"X-Nerv-Act-As-Type": "agent",
		"X-Nerv-Act-As-ID":   "bot-1",
	})
	if owner.Code != http.StatusOK || agent.Code != http.StatusNotFound {
		t.Fatalf("viewpoint detail statuses = owner:%d agent:%d, want 200/404", owner.Code, agent.Code)
	}
	assertNoStoreAndVary(owner)
	assertNoStoreAndVary(agent)

	whoamiOwner := serve(t, h, http.MethodGet, "/api/v1/whoami", "", nil)
	whoamiAgent := serve(t, h, http.MethodGet, "/api/v1/whoami", "", map[string]string{
		"X-Nerv-Act-As-Type": "agent",
		"X-Nerv-Act-As-ID":   "bot-1",
	})
	if whoamiOwner.Code != http.StatusOK || whoamiAgent.Code != http.StatusOK {
		t.Fatalf("whoami statuses = %d/%d, want 200/200", whoamiOwner.Code, whoamiAgent.Code)
	}
	assertNoStoreAndVary(whoamiOwner)
	assertNoStoreAndVary(whoamiAgent)
	ownerIdentity := mustDecodeWhoami(t, whoamiOwner)
	agentIdentity := mustDecodeWhoami(t, whoamiAgent)
	if ownerIdentity.Principal == agentIdentity.Principal || !ownerIdentity.Principal.IsLocalDevOwner || agentIdentity.Principal.IsLocalDevOwner {
		t.Fatalf("whoami identities not separated: owner=%#v agent=%#v", ownerIdentity.Principal, agentIdentity.Principal)
	}

	unauth := serve(t, server.AuthMiddleware(server.AuthConfig{})(mux), http.MethodGet, "/api/v1/whoami", "", nil)
	if unauth.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated whoami status = %d, want 401", unauth.Code)
	}
	assertNoStoreAndVary(unauth)
}

func TestServerSourceHasNoForbiddenPersistenceOrNibImports(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if forbiddenServerImport(path) {
				t.Errorf("%s imports forbidden dependency %q", name, path)
			}
		}
	}
	if !forbiddenServerImport("github.com/lonegunmanb/nerv/internal/runtime/local") {
		t.Fatal("forbidden import filter missed fully qualified internal/runtime/local")
	}
	if forbiddenServerImport("github.com/lonegunmanb/nerv/internal/server") {
		t.Fatal("forbidden import filter rejected allowed server package")
	}
	if _, err := os.Stat("middleware.go"); err != nil {
		t.Fatal(err)
	}
}

func forbiddenServerImport(path string) bool {
	padded := "/" + path + "/"
	for _, forbidden := range []string{
		"/database/sql/",
		"/modernc.org/sqlite/",
		"/internal/runtime/local/",
		"/nib/",
	} {
		if strings.Contains(padded, forbidden) {
			return true
		}
	}
	return false
}

type unitUpdateCall struct {
	unitID string
	src    []byte
}

type fakeUnitUpdater struct {
	mu    sync.Mutex
	calls []unitUpdateCall
	entry watch.WatchEntry
	err   error
}

func (u *fakeUnitUpdater) UpdateUnit(_ context.Context, unitID string, src []byte) (watch.WatchEntry, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.calls = append(u.calls, unitUpdateCall{unitID: unitID, src: append([]byte(nil), src...)})
	if u.err != nil {
		return watch.WatchEntry{}, u.err
	}
	entry := u.entry
	if entry.UnitID == "" {
		entry.UnitID = unitID
	}
	return entry, nil
}

func (u *fakeUnitUpdater) snapshot() []unitUpdateCall {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]unitUpdateCall(nil), u.calls...)
}

type combinedUnitMoverUpdater struct {
	mu      sync.Mutex
	updates int
}

func (m *combinedUnitMoverUpdater) MoveUnit(_ context.Context, unitID, _ string) (watch.WatchEntry, error) {
	return watch.WatchEntry{UnitID: unitID, Status: store.UnitStatusActive}, nil
}

func (m *combinedUnitMoverUpdater) UpdateUnit(_ context.Context, unitID string, _ []byte) (watch.WatchEntry, error) {
	m.mu.Lock()
	m.updates++
	m.mu.Unlock()
	return watch.WatchEntry{UnitID: unitID, Status: store.UnitStatusActive, PlanRevision: "r2"}, nil
}

func TestUpdateUnitSource_Adversarial(t *testing.T) {
	t.Parallel()
	authCfg := server.AuthConfig{Tokens: []server.TokenEntry{
		{Token: "alice-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "alice"}},
		{Token: "bob-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "bob"}},
		{Token: "stranger-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "stranger"}},
		{Token: "operator-token", Principal: authz.Principal{Type: store.PrincipalUser, ID: "operator"}},
	}}
	alice := map[string]string{"Authorization": "Bearer alice-token"}
	bob := map[string]string{"Authorization": "Bearer bob-token"}
	stranger := map[string]string{"Authorization": "Bearer stranger-token"}
	operator := map[string]string{"Authorization": "Bearer operator-token"}
	seed := func(t *testing.T, st *store.MemStore) {
		t.Helper()
		putDir(t, st, "/", store.VisibilityPublic, false)
		putDir(t, st, "/ops", store.VisibilityInternal, false)
		putDir(t, st, "/secret", store.VisibilityPrivate, false)
		putGrant(t, st, "/ops", store.PrincipalUser, "alice", store.RoleOwner)
		putGrant(t, st, "/ops", store.PrincipalUser, "bob", store.RoleViewer)
		putGrant(t, st, "/ops", store.PrincipalUser, "operator", store.RoleOperator)
		putGrant(t, st, "/secret", store.PrincipalUser, "alice", store.RoleOwner)
		putUnit(t, st, "ops-unit", "/ops", store.VisibilityPrivate, store.UnitStatusActive)
		putUnit(t, st, "private-unit", "/secret", store.VisibilityPrivate, store.UnitStatusActive)
		putUnit(t, st, "archived-unit", "/ops", store.VisibilityPrivate, store.UnitStatusArchived)
		putUnit(t, st, "orphan-unit", "/missing", store.VisibilityPrivate, store.UnitStatusActive)
	}
	validBody := func(unitID string) string {
		return `{"confirm_unit_id":"` + unitID + `","reason":"rotate policy","source_hcl":"nerv {}"}`
	}

	t.Run("auth_and_zero_leak", func(t *testing.T) {
		t.Parallel()
		updater := &fakeUnitUpdater{}
		st, mux := newHarness(t, server.DirHandlerConfig{Updater: updater})
		seed(t, st)
		h := server.AuthMiddleware(authCfg)(mux)

		unauth := serve(t, h, http.MethodPut, "/api/v1/units/ops-unit/source", validBody("ops-unit"), nil)
		if unauth.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated PUT status = %d, body=%s", unauth.Code, unauth.Body)
		}
		missing := serve(t, h, http.MethodPut, "/api/v1/units/missing/source", validBody("missing"), alice)
		if missing.Code != http.StatusNotFound {
			t.Fatalf("missing unit PUT status = %d, body=%s", missing.Code, missing.Body)
		}
		readDenied := serve(t, h, http.MethodPut, "/api/v1/units/private-unit/source", validBody("private-unit"), stranger)
		if readDenied.Code != http.StatusNotFound {
			t.Fatalf("read-denied PUT status = %d, body=%s", readDenied.Code, readDenied.Body)
		}
		orphan := serve(t, h, http.MethodPut, "/api/v1/units/orphan-unit/source", validBody("orphan-unit"), alice)
		if orphan.Code != http.StatusNotFound {
			t.Fatalf("missing-dir unit PUT status = %d, body=%s", orphan.Code, orphan.Body)
		}
		if !bytes.Equal(readDenied.Body.Bytes(), missing.Body.Bytes()) || !bytes.Equal(orphan.Body.Bytes(), missing.Body.Bytes()) {
			t.Fatalf("404 bodies leak existence: missing=%s read_denied=%s orphan=%s", missing.Body, readDenied.Body, orphan.Body)
		}

		viewer := serve(t, h, http.MethodPut, "/api/v1/units/ops-unit/source", validBody("ops-unit"), bob)
		if viewer.Code != http.StatusForbidden {
			t.Fatalf("viewer PUT status = %d, body=%s", viewer.Code, viewer.Body)
		}
		if env := decodeErrorEnvelope(t, viewer); env.Error.Code != "forbidden" {
			t.Fatalf("viewer error = %+v, want forbidden", env)
		}
		if calls := updater.snapshot(); len(calls) != 0 {
			t.Fatalf("unauthorized PUT reached updater: %+v", calls)
		}
	})

	t.Run("validation", func(t *testing.T) {
		t.Parallel()
		updater := &fakeUnitUpdater{}
		st, mux := newHarness(t, server.DirHandlerConfig{Updater: updater})
		seed(t, st)
		h := server.AuthMiddleware(authCfg)(mux)
		oversized := `{"confirm_unit_id":"ops-unit","reason":"rotate policy","source_hcl":"` + strings.Repeat("a", (256<<10)+1) + `"}`
		for name, body := range map[string]string{
			"missing_confirm": `{"reason":"rotate policy","source_hcl":"nerv {}"}`,
			"wrong_confirm":   `{"confirm_unit_id":"other","reason":"rotate policy","source_hcl":"nerv {}"}`,
			"trimmed_confirm": `{"confirm_unit_id":" ops-unit ","reason":"rotate policy","source_hcl":"nerv {}"}`,
			"short_reason":    `{"confirm_unit_id":"ops-unit","reason":"abc","source_hcl":"nerv {}"}`,
			"blank_reason":    `{"confirm_unit_id":"ops-unit","reason":"   ","source_hcl":"nerv {}"}`,
			"blank_source":    `{"confirm_unit_id":"ops-unit","reason":"rotate policy","source_hcl":"  "}`,
			"malformed_json":  `{"confirm_unit_id":`,
			"trailing_json":   `{"confirm_unit_id":"ops-unit","reason":"rotate policy","source_hcl":"nerv {}"}{}`,
			"oversized_body":  oversized,
		} {
			t.Run(name, func(t *testing.T) {
				rr := serve(t, h, http.MethodPut, "/api/v1/units/ops-unit/source", body, alice)
				if rr.Code != http.StatusBadRequest {
					t.Fatalf("invalid body %s: status=%d body=%s", name, rr.Code, rr.Body)
				}
				if env := decodeErrorEnvelope(t, rr); env.Error.Code != "invalid_argument" {
					t.Fatalf("invalid body %s: error=%+v", name, env)
				}
			})
		}
		if calls := updater.snapshot(); len(calls) != 0 {
			t.Fatalf("invalid PUT reached updater: %+v", calls)
		}
	})

	t.Run("archived_conflict", func(t *testing.T) {
		t.Parallel()
		updater := &fakeUnitUpdater{}
		st, mux := newHarness(t, server.DirHandlerConfig{Updater: updater})
		seed(t, st)
		h := server.AuthMiddleware(authCfg)(mux)
		rr := serve(t, h, http.MethodPut, "/api/v1/units/archived-unit/source", validBody("archived-unit"), alice)
		if rr.Code != http.StatusConflict {
			t.Fatalf("archived PUT status = %d, body=%s", rr.Code, rr.Body)
		}
		if env := decodeErrorEnvelope(t, rr); env.Error.Code != "conflict" {
			t.Fatalf("archived error = %+v, want conflict", env)
		}
		if calls := updater.snapshot(); len(calls) != 0 {
			t.Fatalf("archived PUT reached updater: %+v", calls)
		}
	})

	t.Run("updater_unavailable", func(t *testing.T) {
		t.Parallel()
		st, mux := newHarness(t, server.DirHandlerConfig{})
		seed(t, st)
		h := server.AuthMiddleware(authCfg)(mux)
		rr := serve(t, h, http.MethodPut, "/api/v1/units/ops-unit/source", validBody("ops-unit"), alice)
		if rr.Code != http.StatusServiceUnavailable {
			t.Fatalf("nil updater PUT status = %d, body=%s", rr.Code, rr.Body)
		}
	})

	t.Run("operator_success", func(t *testing.T) {
		t.Parallel()
		updater := &fakeUnitUpdater{entry: watch.WatchEntry{
			UnitID: "ops-unit", PlanRevision: "r2", Status: store.UnitStatusActive,
			SourcePath: "/state/watches/active/ops/ops-unit.nerv.hcl", AuthzEpoch: 2,
		}}
		st, mux := newHarness(t, server.DirHandlerConfig{Updater: updater})
		seed(t, st)
		h := server.AuthMiddleware(authCfg)(mux)
		rr := serve(t, h, http.MethodPut, "/api/v1/units/ops-unit/source", validBody("ops-unit"), operator)
		if rr.Code != http.StatusOK {
			t.Fatalf("operator PUT status = %d, body=%s", rr.Code, rr.Body)
		}
		var entry watch.WatchEntry
		if err := json.Unmarshal(rr.Body.Bytes(), &entry); err != nil {
			t.Fatal(err)
		}
		if entry.UnitID != "ops-unit" || entry.PlanRevision != "r2" || entry.AuthzEpoch != 2 || entry.Status != store.UnitStatusActive {
			t.Fatalf("operator PUT entry = %+v", entry)
		}
		calls := updater.snapshot()
		if len(calls) != 1 || calls[0].unitID != "ops-unit" || string(calls[0].src) != "nerv {}" {
			t.Fatalf("updater calls = %+v", calls)
		}
	})

	t.Run("updater_error_mapping", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name     string
			err      error
			status   int
			errorKey string
		}{
			{"archived", watch.ErrWatchArchived, http.StatusConflict, "conflict"},
			{"compile", errors.New("watch: compile unit: invalid"), http.StatusBadRequest, "invalid_argument"},
			{"not_found", watch.ErrWatchNotFound, http.StatusNotFound, "not_found"},
			{"invalid_id", watch.ErrInvalidUnitID, http.StatusBadRequest, "invalid_argument"},
			{"internal", errors.New("store exploded"), http.StatusInternalServerError, "internal_error"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				updater := &fakeUnitUpdater{err: tc.err}
				st, mux := newHarness(t, server.DirHandlerConfig{Updater: updater})
				seed(t, st)
				h := server.AuthMiddleware(authCfg)(mux)
				rr := serve(t, h, http.MethodPut, "/api/v1/units/ops-unit/source", validBody("ops-unit"), alice)
				if rr.Code != tc.status {
					t.Fatalf("updater error %q status = %d, want %d, body=%s", tc.name, rr.Code, tc.status, rr.Body)
				}
				if env := decodeErrorEnvelope(t, rr); env.Error.Code != tc.errorKey {
					t.Fatalf("updater error %q envelope = %+v, want code %q", tc.name, env, tc.errorKey)
				}
				if calls := updater.snapshot(); len(calls) != 1 {
					t.Fatalf("updater error %q calls = %d, want 1", tc.name, len(calls))
				}
			})
		}
	})

	t.Run("mover_auto_detected_as_updater", func(t *testing.T) {
		t.Parallel()
		combo := &combinedUnitMoverUpdater{}
		st, mux := newHarness(t, server.DirHandlerConfig{Mover: combo})
		seed(t, st)
		h := server.AuthMiddleware(authCfg)(mux)
		rr := serve(t, h, http.MethodPut, "/api/v1/units/ops-unit/source", validBody("ops-unit"), alice)
		if rr.Code != http.StatusOK {
			t.Fatalf("mover/updater combined PUT status = %d, body=%s", rr.Code, rr.Body)
		}
		combo.mu.Lock()
		updates := combo.updates
		combo.mu.Unlock()
		if updates != 1 {
			t.Fatalf("combined mover/updater calls = %d, want 1", updates)
		}
	})
}
