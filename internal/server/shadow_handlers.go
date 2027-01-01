package server

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/runtime/shadow"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	defaultShadowDiffLimit = 50
	maxShadowDiffLimit     = 100
)

// ShadowReader is the narrow read surface consumed by the shadow REST handlers.
type ShadowReader interface {
	ListSummaries(ctx context.Context, unitIDs []string) ([]shadow.ShadowSummary, error)
	ListDiffs(ctx context.Context, unitID, shadowJudge string, limit int) ([]shadow.ShadowDiffRecord, error)
}

type ShadowHandlerConfig struct {
	Store  store.Store
	Shadow ShadowReader
}

type ShadowHandler struct {
	cfg ShadowHandlerConfig
}

func NewShadowHandler(cfg ShadowHandlerConfig) *ShadowHandler {
	return &ShadowHandler{cfg: cfg}
}

func (h *ShadowHandler) RegisterShadowRoutes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	mux.HandleFunc("GET /api/v1/shadow/summary", h.handleSummary)
	mux.HandleFunc("GET /api/v1/shadow/diffs", h.handleDiffs)
}

func (h *ShadowHandler) ready(w http.ResponseWriter) bool {
	if h == nil || h.cfg.Store == nil || h.cfg.Shadow == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "shadow service unavailable")
		return false
	}
	return true
}

func (h *ShadowHandler) handleSummary(w http.ResponseWriter, r *http.Request) {
	if !h.ready(w) {
		return
	}
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	values, ok := parseQuery(w, r)
	if !ok {
		return
	}
	scopeDir, ok := h.summaryScopeDir(w, r, principal, values)
	if !ok {
		return
	}
	readableUnitIDs, ok := h.summaryUnitIDs(w, r, principal, values, scopeDir)
	if !ok {
		return
	}
	slices.Sort(readableUnitIDs)
	summaries, err := h.cfg.Shadow.ListSummaries(r.Context(), readableUnitIDs)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if summaries == nil {
		summaries = make([]shadow.ShadowSummary, 0)
	}
	WriteJSON(w, http.StatusOK, summaries)
}

func (h *ShadowHandler) summaryScopeDir(w http.ResponseWriter, r *http.Request, principal authz.Principal, values url.Values) (string, bool) {
	rawDir := strings.TrimSpace(values.Get("dir"))
	if rawDir == "" {
		return "/", true
	}
	normalized, err := store.NormalizeDirPath(rawDir)
	if err != nil {
		writeInvalidArgument(w)
		return "", false
	}
	if normalized == "/" {
		return "/", true
	}
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), h.cfg.Store, principal, normalized, "")
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return "", false
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return "", false
	}
	return normalized, true
}

func (h *ShadowHandler) summaryUnitIDs(w http.ResponseWriter, r *http.Request, principal authz.Principal, values url.Values, scopeDir string) ([]string, bool) {
	if values.Has("unit_id") {
		unitFilter := strings.TrimSpace(values.Get("unit_id"))
		if unitFilter == "" {
			WriteNotFound(w)
			return nil, false
		}
		readable, ok := h.readableUnit(w, r, principal, unitFilter)
		if !ok {
			return nil, false
		}
		normDir, err := store.NormalizeDirPath(readable.DirPath)
		if err != nil {
			writeDirAccessError(w, err)
			return nil, false
		}
		if pathMatchesDir(normDir, scopeDir) {
			return []string{readable.UnitID}, true
		}
		return []string{}, true
	}
	return h.listReadableUnitIDs(w, r, principal, scopeDir)
}

func (h *ShadowHandler) listReadableUnitIDs(w http.ResponseWriter, r *http.Request, principal authz.Principal, scopeDir string) ([]string, bool) {
	units, err := h.cfg.Store.ListUnits(r.Context())
	if err != nil {
		writeStoreError(w, err)
		return nil, false
	}
	readableUnitIDs := make([]string, 0, len(units))
	for _, unit := range units {
		normDir, err := store.NormalizeDirPath(unit.DirPath)
		if err != nil || !pathMatchesDir(normDir, scopeDir) {
			continue
		}
		readable, ok := h.unitReadable(w, r, principal, normDir, unit.Visibility)
		if !ok {
			return nil, false
		}
		if readable {
			readableUnitIDs = append(readableUnitIDs, unit.UnitID)
		}
	}
	return readableUnitIDs, true
}

func (h *ShadowHandler) unitReadable(w http.ResponseWriter, r *http.Request, principal authz.Principal, dirPath string, visibility store.Visibility) (bool, bool) {
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), h.cfg.Store, principal, dirPath, visibility)
	if accessErr != nil {
		if errors.Is(accessErr, store.ErrInvalidArgument) {
			return false, true
		}
		writeStoreError(w, accessErr)
		return false, false
	}
	return exists && dec.CanRead, true
}

func (h *ShadowHandler) handleDiffs(w http.ResponseWriter, r *http.Request) {
	if !h.ready(w) {
		return
	}
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	values, ok := parseQuery(w, r)
	if !ok {
		return
	}
	unitID := strings.TrimSpace(values.Get("unit_id"))
	if unitID == "" {
		writeInvalidArgument(w)
		return
	}
	shadowJudge := strings.TrimSpace(values.Get("shadow_judge"))
	limit := defaultShadowDiffLimit
	if values.Has("limit") {
		rawLimit := strings.TrimSpace(values.Get("limit"))
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed <= 0 || parsed > maxShadowDiffLimit {
			writeInvalidArgument(w)
			return
		}
		limit = parsed
	}
	unit, ok := h.readableUnit(w, r, principal, unitID)
	if !ok {
		return
	}
	diffs, err := h.cfg.Shadow.ListDiffs(r.Context(), unit.UnitID, shadowJudge, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if diffs == nil {
		diffs = make([]shadow.ShadowDiffRecord, 0)
	}
	WriteJSON(w, http.StatusOK, diffs)
}

func (h *ShadowHandler) readableUnit(w http.ResponseWriter, r *http.Request, principal authz.Principal, unitID string) (store.UnitRecord, bool) {
	unit, found, err := h.cfg.Store.GetUnit(r.Context(), unitID)
	if err != nil {
		writeStoreError(w, err)
		return store.UnitRecord{}, false
	}
	if !found {
		WriteNotFound(w)
		return store.UnitRecord{}, false
	}
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), h.cfg.Store, principal, unit.DirPath, unit.Visibility)
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return store.UnitRecord{}, false
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return store.UnitRecord{}, false
	}
	return unit, true
}
