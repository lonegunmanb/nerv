package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/store"
)

const maxJSONBodyBytes = 64 << 10

type UnitMover interface {
	MoveUnit(ctx context.Context, unitID, targetDirPath string) (watch.WatchEntry, error)
}

type UnitUpdater interface {
	UpdateUnit(ctx context.Context, unitID string, srcBytes []byte) (watch.WatchEntry, error)
}

type DirHandlerConfig struct {
	Store                store.Store
	Mover                UnitMover
	Updater              UnitUpdater
	DBDriver             string
	DevMode              bool
	AllowViewpointSwitch bool
	Now                  func() time.Time
}

type DirHandler struct {
	cfg         DirHandlerConfig
	mutationSem chan struct{}
}

func NewDirHandler(cfg DirHandlerConfig) *DirHandler {
	if cfg.Updater == nil {
		if updater, ok := cfg.Mover.(UnitUpdater); ok {
			cfg.Updater = updater
		}
	}
	return &DirHandler{cfg: cfg, mutationSem: make(chan struct{}, 1)}
}

// RegisterRoutes registers this configured handler's Slice 040 routes.
func (h *DirHandler) RegisterRoutes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	mux.HandleFunc("GET /api/v1/whoami", h.handleWhoami)
	mux.HandleFunc("GET /api/v1/directories", h.handleListDirectories)
	mux.HandleFunc("POST /api/v1/directories", h.handleCreateDirectory)
	mux.HandleFunc("GET /api/v1/directories/detail", h.handleGetDirectoryDetail)
	mux.HandleFunc("PATCH /api/v1/directories/settings", h.handleUpdateDirectorySettings)
	mux.HandleFunc("GET /api/v1/directories/grants", h.handleGetDirectoryGrants)
	mux.HandleFunc("PUT /api/v1/directories/grants", h.handlePutDirectoryGrant)
	mux.HandleFunc("DELETE /api/v1/directories/grants", h.handleDeleteDirectoryGrant)
	mux.HandleFunc("POST /api/v1/units/move", h.handleMoveUnit)
	mux.HandleFunc("PUT /api/v1/units/{id}/source", h.handleUpdateUnitSource)
}

// RegisterDirRoutes registers the Slice 040 route surface with an empty config.
func RegisterDirRoutes(mux *http.ServeMux) {
	NewDirHandler(DirHandlerConfig{}).RegisterRoutes(mux)
}

type whoamiResponse struct {
	Principal            authz.Principal `json:"principal"`
	DevMode              bool            `json:"dev_mode"`
	AllowViewpointSwitch bool            `json:"allow_viewpoint_switch"`
	DBDriver             string          `json:"db_driver"`
}

type directorySummary struct {
	Path                string           `json:"path"`
	Visibility          store.Visibility `json:"visibility"`
	EffectiveVisibility store.Visibility `json:"effective_visibility"`
	VaultFence          bool             `json:"vault_fence"`
	CanOperate          bool             `json:"can_operate"`
	CanGovern           bool             `json:"can_govern"`
	ActiveUnitCount     int              `json:"active_unit_count"`
}

type directoryListResponse struct {
	Directories       []directorySummary `json:"directories"`
	ArchivedUnitCount int                `json:"archived_unit_count"`
}

type directoryDetailResponse struct {
	Path                string             `json:"path"`
	Visibility          store.Visibility   `json:"visibility"`
	EffectiveVisibility store.Visibility   `json:"effective_visibility"`
	VaultFence          bool               `json:"vault_fence"`
	CanRead             bool               `json:"can_read"`
	CanOperate          bool               `json:"can_operate"`
	CanGovern           bool               `json:"can_govern"`
	EffectiveRole       store.Role         `json:"effective_role,omitempty"`
	CreatedAt           time.Time          `json:"created_at"`
	UpdatedAt           time.Time          `json:"updated_at"`
	Units               []store.UnitRecord `json:"units"`
}

type createDirectoryRequest struct {
	Path       string           `json:"path"`
	Visibility store.Visibility `json:"visibility"`
	VaultFence bool             `json:"vault_fence"`
}

type updateSettingsRequest struct {
	Visibility *store.Visibility `json:"visibility"`
	VaultFence *bool             `json:"vault_fence"`
}

type upsertGrantRequest struct {
	PrincipalType store.PrincipalType `json:"principal_type"`
	PrincipalID   string              `json:"principal_id"`
	Role          store.Role          `json:"role"`
}

type grantView struct {
	DirPath       string              `json:"dir_path"`
	PrincipalType store.PrincipalType `json:"principal_type"`
	PrincipalID   string              `json:"principal_id"`
	Role          store.Role          `json:"role"`
	SourceDir     string              `json:"source_dir,omitempty"`
	CreatedAt     time.Time           `json:"created_at"`
}

type grantsResponse struct {
	Path       string      `json:"path"`
	VaultFence bool        `json:"vault_fence"`
	FencedAt   string      `json:"fenced_at"`
	Direct     []grantView `json:"direct"`
	Inherited  []grantView `json:"inherited"`
}

type moveUnitRequest struct {
	UnitID    string `json:"unit_id"`
	TargetDir string `json:"target_dir"`
}

type updateUnitSourceRequest struct {
	ConfirmUnitID string `json:"confirm_unit_id"`
	Reason        string `json:"reason"`
	SourceHCL     string `json:"source_hcl"`
}

type moveUnitResponse struct {
	UnitID  string `json:"unit_id"`
	DirPath string `json:"dir_path"`
	Moved   bool   `json:"moved"`
}

func (h *DirHandler) now() time.Time {
	if h.cfg.Now != nil {
		return h.cfg.Now().UTC()
	}
	return time.Now().UTC()
}

func (h *DirHandler) lockMutation(ctx context.Context) bool {
	select {
	case h.mutationSem <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (h *DirHandler) unlockMutation() {
	<-h.mutationSem
}

func (h *DirHandler) requireStore(w http.ResponseWriter) (store.Store, bool) {
	if h == nil || h.cfg.Store == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "store unavailable")
		return nil, false
	}
	return h.cfg.Store, true
}

func requestPrincipal(w http.ResponseWriter, r *http.Request) (authz.Principal, bool) {
	principal, ok := RequestPrincipal(r)
	if !ok {
		WriteError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
		return authz.Principal{}, false
	}
	return principal, true
}

func resolveDirAccess(ctx context.Context, st store.Store, p authz.Principal, rawPath string, unitVis store.Visibility) (string, []store.DirectoryRecord, map[string][]store.DirectoryGrant, authz.AccessDecision, bool, error) {
	normPath, err := store.NormalizeDirPath(rawPath)
	if err != nil {
		return "", nil, nil, authz.AccessDecision{}, false, err
	}
	ancestors, err := authz.AncestorsOf(normPath)
	if err != nil {
		return "", nil, nil, authz.AccessDecision{}, false, err
	}
	chain := make([]store.DirectoryRecord, 0, len(ancestors))
	grantsByDir := make(map[string][]store.DirectoryGrant, len(ancestors))
	for _, ancestor := range ancestors {
		rec, found, getErr := st.GetDirectory(ctx, ancestor)
		if getErr != nil {
			return "", nil, nil, authz.AccessDecision{}, false, getErr
		}
		if !found || rec.ArchivedAt != nil {
			return normPath, nil, nil, authz.AccessDecision{}, false, nil
		}
		grants, listErr := st.ListGrants(ctx, ancestor)
		if listErr != nil {
			return "", nil, nil, authz.AccessDecision{}, false, listErr
		}
		chain = append(chain, rec)
		grantsByDir[ancestor] = grants
	}
	dec := authz.EvaluateAccess(p, chain, grantsByDir, unitVis)
	return normPath, chain, grantsByDir, dec, true, nil
}

func parseQuery(w http.ResponseWriter, r *http.Request) (url.Values, bool) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		writeInvalidArgument(w)
		return nil, false
	}
	return values, true
}

func requiredPathFromQuery(w http.ResponseWriter, r *http.Request) (string, bool) {
	values, ok := parseQuery(w, r)
	if !ok {
		return "", false
	}
	raw := values.Get("path")
	if strings.TrimSpace(raw) == "" {
		writeInvalidArgument(w)
		return "", false
	}
	return raw, true
}

func queryPathOrDefault(w http.ResponseWriter, r *http.Request) (string, bool) {
	values, ok := parseQuery(w, r)
	if !ok {
		return "", false
	}
	raw := values.Get("path")
	if strings.TrimSpace(raw) == "" {
		return "/", true
	}
	return raw, true
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	return decodeJSONBodyLimit(w, r, dst, maxJSONBodyBytes)
}

func decodeJSONBodyLimit(w http.ResponseWriter, r *http.Request, dst any, limit int64) error {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var raw json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain a single JSON value")
		}
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errors.New("request body must be a JSON object")
	}
	obj := json.NewDecoder(bytes.NewReader(trimmed))
	obj.DisallowUnknownFields()
	if err := obj.Decode(dst); err != nil {
		return err
	}
	if err := obj.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("request body must contain a single JSON value")
		}
		return err
	}
	return nil
}

func decodeMoveRequest(w http.ResponseWriter, r *http.Request) (string, string, bool) {
	var req moveUnitRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeInvalidArgument(w)
		return "", "", false
	}
	unitID := strings.TrimSpace(req.UnitID)
	if unitID == "" || strings.TrimSpace(req.TargetDir) == "" {
		writeInvalidArgument(w)
		return "", "", false
	}
	targetDir, err := store.NormalizeDirPath(req.TargetDir)
	if err != nil {
		writeInvalidArgument(w)
		return "", "", false
	}
	return unitID, targetDir, true
}

func writeInvalidArgument(w http.ResponseWriter) {
	WriteError(w, http.StatusBadRequest, "invalid_argument", "invalid request")
}

func writeStoreError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrInvalidArgument) {
		writeInvalidArgument(w)
		return
	}
	WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
}

func writeDirAccessError(w http.ResponseWriter, err error) {
	if errors.Is(err, store.ErrInvalidArgument) {
		writeInvalidArgument(w)
		return
	}
	writeStoreError(w, err)
}

func isValidVisibility(v store.Visibility) bool {
	switch v {
	case store.VisibilityPublic, store.VisibilityInternal, store.VisibilityPrivate:
		return true
	default:
		return false
	}
}

func isValidPrincipalType(t store.PrincipalType) bool {
	return t == store.PrincipalUser || t == store.PrincipalAgent
}

func isValidRole(r store.Role) bool {
	switch r {
	case store.RoleViewer, store.RoleOperator, store.RoleOwner:
		return true
	default:
		return false
	}
}

func (h *DirHandler) handleWhoami(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	WriteJSON(w, http.StatusOK, whoamiResponse{
		Principal:            principal,
		DevMode:              h.cfg.DevMode,
		AllowViewpointSwitch: h.cfg.AllowViewpointSwitch,
		DBDriver:             h.cfg.DBDriver,
	})
}

func includeDormantRequested(r *http.Request) bool {
	if r == nil || r.URL == nil {
		return false
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return false
	}
	raw := strings.ToLower(strings.TrimSpace(values.Get("include_dormant")))
	return raw == "1" || raw == "true" || raw == "yes"
}

func (h *DirHandler) handleListDirectories(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	dirs, err := st.ListDirectories(r.Context())
	if err != nil {
		writeStoreError(w, err)
		return
	}
	units, err := st.ListUnits(r.Context())
	if err != nil {
		writeStoreError(w, err)
		return
	}
	activeCounts, archivedCount, err := h.unitCounts(r.Context(), st, principal, units, includeDormantRequested(r))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	summaries := make([]directorySummary, 0, len(dirs))
	for _, rec := range dirs {
		if rec.ArchivedAt != nil {
			continue
		}
		_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), st, principal, rec.Path, "")
		if accessErr != nil {
			if errors.Is(accessErr, store.ErrInvalidArgument) {
				continue
			}
			writeStoreError(w, accessErr)
			return
		}
		if !exists || !dec.CanRead {
			continue
		}
		summaries = append(summaries, directorySummary{
			Path:                rec.Path,
			Visibility:          rec.Visibility,
			EffectiveVisibility: dec.EffectiveVisibility,
			VaultFence:          rec.VaultFence,
			CanOperate:          dec.CanOperate,
			CanGovern:           dec.CanGovern,
			ActiveUnitCount:     activeCounts[rec.Path],
		})
	}
	sort.Slice(summaries, func(i, j int) bool { return summaries[i].Path < summaries[j].Path })
	WriteJSON(w, http.StatusOK, directoryListResponse{
		Directories:       summaries,
		ArchivedUnitCount: archivedCount,
	})
}

func (h *DirHandler) unitCounts(ctx context.Context, st store.Store, p authz.Principal, units []store.UnitRecord, includeDormant bool) (map[string]int, int, error) {
	activeCounts := make(map[string]int)
	archivedCount := 0
	for _, unit := range units {
		if unit.Status != store.UnitStatusActive && unit.Status != store.UnitStatusArchived &&
			(!includeDormant || unit.Status != store.UnitStatusDormant) {
			continue
		}
		normDir, err := store.NormalizeDirPath(unit.DirPath)
		if err != nil {
			continue
		}
		_, _, _, dec, exists, accessErr := resolveDirAccess(ctx, st, p, normDir, unit.Visibility)
		if accessErr != nil {
			if errors.Is(accessErr, store.ErrInvalidArgument) {
				continue
			}
			return nil, 0, accessErr
		}
		if !exists || !dec.CanRead {
			continue
		}
		if unit.Status == store.UnitStatusActive || (includeDormant && unit.Status == store.UnitStatusDormant) {
			activeCounts[normDir]++
		} else {
			archivedCount++
		}
	}
	return activeCounts, archivedCount, nil
}

func (h *DirHandler) handleCreateDirectory(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	var req createDirectoryRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeInvalidArgument(w)
		return
	}
	if strings.TrimSpace(req.Path) == "" {
		writeInvalidArgument(w)
		return
	}
	normPath, err := store.NormalizeDirPath(req.Path)
	if err != nil || normPath == "/" {
		writeInvalidArgument(w)
		return
	}
	visibility := req.Visibility
	if visibility == "" {
		visibility = store.VisibilityInternal
	}
	if !isValidVisibility(visibility) {
		writeInvalidArgument(w)
		return
	}
	ancestors, err := authz.AncestorsOf(normPath)
	if err != nil {
		writeInvalidArgument(w)
		return
	}
	parentPath := ancestors[len(ancestors)-2]
	if !h.lockMutation(r.Context()) {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "request canceled")
		return
	}
	defer h.unlockMutation()
	_, _, _, parentDec, parentExists, accessErr := resolveDirAccess(r.Context(), st, principal, parentPath, "")
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !parentExists || !parentDec.CanRead {
		WriteNotFound(w)
		return
	}
	if !parentDec.CanGovern {
		WriteError(w, http.StatusForbidden, "forbidden", "directory governance required")
		return
	}
	_, found, err := st.GetDirectory(r.Context(), normPath)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if found {
		WriteError(w, http.StatusConflict, "conflict", "directory already exists")
		return
	}
	now := h.now()
	rec := store.DirectoryRecord{
		Path:       normPath,
		Visibility: visibility,
		VaultFence: req.VaultFence,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	if err := st.UpsertDirectory(r.Context(), rec); err != nil {
		writeStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusCreated, rec)
}

func (h *DirHandler) handleGetDirectoryDetail(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	rawPath, ok := queryPathOrDefault(w, r)
	if !ok {
		return
	}
	normPath, chain, _, dec, exists, err := resolveDirAccess(r.Context(), st, principal, rawPath, "")
	if err != nil {
		writeDirAccessError(w, err)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	rec := chain[len(chain)-1]
	units, err := h.readableActiveUnits(r.Context(), st, principal, normPath, includeDormantRequested(r))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, directoryDetailResponse{
		Path:                rec.Path,
		Visibility:          rec.Visibility,
		EffectiveVisibility: dec.EffectiveVisibility,
		VaultFence:          rec.VaultFence,
		CanRead:             dec.CanRead,
		CanOperate:          dec.CanOperate,
		CanGovern:           dec.CanGovern,
		EffectiveRole:       dec.EffectiveRole,
		CreatedAt:           rec.CreatedAt,
		UpdatedAt:           rec.UpdatedAt,
		Units:               units,
	})
}

func (h *DirHandler) readableActiveUnits(ctx context.Context, st store.Store, p authz.Principal, normPath string, includeDormant bool) ([]store.UnitRecord, error) {
	all, err := st.ListUnits(ctx)
	if err != nil {
		return nil, err
	}
	units := make([]store.UnitRecord, 0)
	for _, unit := range all {
		if unit.Status != store.UnitStatusActive && (!includeDormant || unit.Status != store.UnitStatusDormant) {
			continue
		}
		unitDir, normErr := store.NormalizeDirPath(unit.DirPath)
		if normErr != nil || unitDir != normPath {
			continue
		}
		_, _, _, dec, exists, accessErr := resolveDirAccess(ctx, st, p, unitDir, unit.Visibility)
		if accessErr != nil {
			if errors.Is(accessErr, store.ErrInvalidArgument) {
				continue
			}
			return nil, accessErr
		}
		if exists && dec.CanRead {
			units = append(units, unit)
		}
	}
	sort.Slice(units, func(i, j int) bool { return units[i].UnitID < units[j].UnitID })
	return units, nil
}

func (h *DirHandler) handleUpdateDirectorySettings(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	rawPath, ok := requiredPathFromQuery(w, r)
	if !ok {
		return
	}
	if !h.lockMutation(r.Context()) {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "request canceled")
		return
	}
	defer h.unlockMutation()
	_, chain, _, dec, exists, err := resolveDirAccess(r.Context(), st, principal, rawPath, "")
	if err != nil {
		writeDirAccessError(w, err)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if !dec.CanGovern {
		WriteError(w, http.StatusForbidden, "forbidden", "directory governance required")
		return
	}
	var req updateSettingsRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeInvalidArgument(w)
		return
	}
	if req.Visibility != nil && !isValidVisibility(*req.Visibility) {
		writeInvalidArgument(w)
		return
	}
	rec := chain[len(chain)-1]
	if req.Visibility != nil {
		rec.Visibility = *req.Visibility
	}
	if req.VaultFence != nil {
		rec.VaultFence = *req.VaultFence
	}
	rec.UpdatedAt = h.now()
	if err := st.UpsertDirectory(r.Context(), rec); err != nil {
		writeStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, rec)
}

func (h *DirHandler) handleGetDirectoryGrants(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	rawPath, ok := requiredPathFromQuery(w, r)
	if !ok {
		return
	}
	normPath, chain, grantsByDir, dec, exists, err := resolveDirAccess(r.Context(), st, principal, rawPath, "")
	if err != nil {
		writeDirAccessError(w, err)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if !dec.CanGovern {
		WriteError(w, http.StatusForbidden, "forbidden", "directory governance required")
		return
	}
	target := chain[len(chain)-1]
	resp := grantsResponse{
		Path:       normPath,
		VaultFence: target.VaultFence,
		Direct:     toGrantViews(grantsByDir[normPath], ""),
		Inherited:  make([]grantView, 0),
	}
	if target.VaultFence {
		resp.FencedAt = normPath
	} else {
		resp.Inherited, resp.FencedAt = collectInheritedGrants(chain, grantsByDir)
	}
	WriteJSON(w, http.StatusOK, resp)
}

func toGrantViews(grants []store.DirectoryGrant, sourceDir string) []grantView {
	views := make([]grantView, 0, len(grants))
	for _, grant := range grants {
		views = append(views, grantView{
			DirPath:       grant.DirPath,
			PrincipalType: grant.PrincipalType,
			PrincipalID:   grant.PrincipalID,
			Role:          grant.Role,
			SourceDir:     sourceDir,
			CreatedAt:     grant.CreatedAt,
		})
	}
	return views
}

func collectInheritedGrants(chain []store.DirectoryRecord, grantsByDir map[string][]store.DirectoryGrant) ([]grantView, string) {
	inherited := make([]grantView, 0)
	for i := len(chain) - 2; i >= 0; i-- {
		dir := chain[i]
		inherited = append(inherited, toGrantViews(grantsByDir[dir.Path], dir.Path)...)
		if dir.VaultFence {
			return inherited, dir.Path
		}
	}
	return inherited, ""
}

func (h *DirHandler) handlePutDirectoryGrant(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	rawPath, ok := requiredPathFromQuery(w, r)
	if !ok {
		return
	}
	if !h.lockMutation(r.Context()) {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "request canceled")
		return
	}
	defer h.unlockMutation()
	normPath, _, _, dec, exists, err := resolveDirAccess(r.Context(), st, principal, rawPath, "")
	if err != nil {
		writeDirAccessError(w, err)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if !dec.CanGovern {
		WriteError(w, http.StatusForbidden, "forbidden", "directory governance required")
		return
	}
	var req upsertGrantRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeInvalidArgument(w)
		return
	}
	principalID := req.PrincipalID
	if !isValidPrincipalType(req.PrincipalType) || strings.TrimSpace(principalID) == "" || !isValidRole(req.Role) {
		writeInvalidArgument(w)
		return
	}
	if req.PrincipalType == store.PrincipalAgent && req.Role == store.RoleOwner {
		writeInvalidArgument(w)
		return
	}
	grant := store.DirectoryGrant{
		DirPath:       normPath,
		PrincipalType: req.PrincipalType,
		PrincipalID:   principalID,
		Role:          req.Role,
		CreatedAt:     h.now(),
	}
	if err := st.UpsertGrant(r.Context(), grant); err != nil {
		writeStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, grant)
}

func (h *DirHandler) handleDeleteDirectoryGrant(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	query, ok := parseQuery(w, r)
	if !ok {
		return
	}
	rawPath := query.Get("path")
	if strings.TrimSpace(rawPath) == "" {
		writeInvalidArgument(w)
		return
	}
	normPath, err := store.NormalizeDirPath(rawPath)
	if err != nil {
		writeInvalidArgument(w)
		return
	}
	principalType := store.PrincipalType(strings.TrimSpace(query.Get("principal_type")))
	principalID := query.Get("principal_id")
	if !isValidPrincipalType(principalType) || strings.TrimSpace(principalID) == "" {
		writeInvalidArgument(w)
		return
	}
	if !h.lockMutation(r.Context()) {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "request canceled")
		return
	}
	defer h.unlockMutation()
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), st, principal, normPath, "")
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if !dec.CanGovern {
		WriteError(w, http.StatusForbidden, "forbidden", "directory governance required")
		return
	}
	if err := st.DeleteGrant(r.Context(), normPath, principalType, principalID); err != nil {
		writeStoreError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *DirHandler) handleMoveUnit(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	unitID, targetDir, ok := decodeMoveRequest(w, r)
	if !ok {
		return
	}
	if !h.lockMutation(r.Context()) {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "request canceled")
		return
	}
	defer h.unlockMutation()
	unit, found, err := st.GetUnit(r.Context(), unitID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !found {
		WriteNotFound(w)
		return
	}
	srcDir, err := store.NormalizeDirPath(unit.DirPath)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	_, _, _, srcDec, srcExists, err := resolveDirAccess(r.Context(), st, principal, srcDir, unit.Visibility)
	if err != nil {
		writeDirAccessError(w, err)
		return
	}
	if !srcExists || !srcDec.CanRead {
		WriteNotFound(w)
		return
	}
	_, _, _, dstDec, dstExists, err := resolveDirAccess(r.Context(), st, principal, targetDir, "")
	if err != nil {
		writeDirAccessError(w, err)
		return
	}
	if !dstExists || !dstDec.CanRead {
		WriteNotFound(w)
		return
	}
	if !authz.CanMoveUnit(principal, srcDec, dstDec) {
		WriteError(w, http.StatusForbidden, "forbidden", "move requires ownership of source and target")
		return
	}
	if unit.Status == store.UnitStatusArchived {
		WriteError(w, http.StatusConflict, "conflict", "archived unit cannot be moved")
		return
	}
	if srcDir == targetDir {
		WriteJSON(w, http.StatusOK, moveUnitResponse{UnitID: unitID, DirPath: srcDir, Moved: false})
		return
	}
	if h.cfg.Mover == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "unit mover unavailable")
		return
	}
	entry, err := h.cfg.Mover.MoveUnit(r.Context(), unitID, targetDir)
	if err != nil {
		h.writeMoveError(w, r.Context(), st, unitID, err)
		return
	}
	movedID := entry.UnitID
	if movedID == "" {
		movedID = unitID
	}
	WriteJSON(w, http.StatusOK, moveUnitResponse{UnitID: movedID, DirPath: targetDir, Moved: true})
}

func (h *DirHandler) handleUpdateUnitSource(w http.ResponseWriter, r *http.Request) {
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	st, ok := h.requireStore(w)
	if !ok {
		return
	}
	unitID := r.PathValue("id")
	var req updateUnitSourceRequest
	if err := decodeJSONBodyLimit(w, r, &req, 256<<10); err != nil {
		writeInvalidArgument(w)
		return
	}
	if strings.TrimSpace(unitID) == "" || req.ConfirmUnitID != unitID ||
		len(strings.TrimSpace(req.Reason)) < 4 || strings.TrimSpace(req.SourceHCL) == "" {
		writeInvalidArgument(w)
		return
	}
	if !h.lockMutation(r.Context()) {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "request canceled")
		return
	}
	defer h.unlockMutation()
	unit, found, err := st.GetUnit(r.Context(), unitID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !found {
		WriteNotFound(w)
		return
	}
	_, _, _, dec, dirExists, err := resolveDirAccess(r.Context(), st, principal, unit.DirPath, unit.Visibility)
	if err != nil {
		writeDirAccessError(w, err)
		return
	}
	if !dirExists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if !dec.CanOperate {
		WriteError(w, http.StatusForbidden, "forbidden", "unit operation permission required")
		return
	}
	if unit.Status == store.UnitStatusArchived {
		WriteError(w, http.StatusConflict, "conflict", "archived unit cannot be updated")
		return
	}
	if h.cfg.Updater == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "unit updater unavailable")
		return
	}
	entry, err := h.cfg.Updater.UpdateUnit(r.Context(), unitID, []byte(req.SourceHCL))
	if err != nil {
		h.writeUpdateUnitError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, entry)
}

func (h *DirHandler) writeUpdateUnitError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, watch.ErrWatchArchived):
		WriteError(w, http.StatusConflict, "conflict", "archived unit cannot be updated")
	case errors.Is(err, watch.ErrWatchNotFound):
		WriteNotFound(w)
	case errors.Is(err, watch.ErrInvalidUnitID), errors.Is(err, store.ErrInvalidArgument),
		strings.Contains(err.Error(), "watch: compile"), strings.Contains(err.Error(), "watch: load"):
		writeInvalidArgument(w)
	default:
		WriteError(w, http.StatusInternalServerError, "internal_error", "failed to update unit")
	}
}

func (h *DirHandler) writeMoveError(w http.ResponseWriter, ctx context.Context, st store.Store, unitID string, err error) {
	if updated, found, getErr := st.GetUnit(ctx, unitID); getErr == nil && found && updated.Status == store.UnitStatusArchived {
		WriteError(w, http.StatusConflict, "conflict", "archived unit cannot be moved")
		return
	}
	if errors.Is(err, watch.ErrWatchNotFound) || errors.Is(err, store.ErrUnitNotFound) {
		WriteNotFound(w)
		return
	}
	if errors.Is(err, watch.ErrWatchAlreadyExists) {
		WriteError(w, http.StatusConflict, "conflict", "unit already exists in target directory")
		return
	}
	if errors.Is(err, store.ErrInvalidArgument) || errors.Is(err, watch.ErrInvalidUnitID) {
		writeInvalidArgument(w)
		return
	}
	WriteError(w, http.StatusInternalServerError, "internal_error", "failed to move unit")
}
