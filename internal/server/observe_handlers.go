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
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	defaultObserveLimit = 50
	maxObserveLimit     = 200
)

// RuntimeObserver is the narrow runtime interface for Slice 041.
type RuntimeObserver interface {
	SnapshotUnit(context.Context, string) (engine.UnitSnapshot, error)
	ListActionSnapshots(context.Context, []string) ([]engine.ActionSnapshot, error)
	TriageAction(context.Context, engine.TriageRequest) (engine.ActionSnapshot, error)
	RevokeUnit(context.Context, string, string) error
}

var _ RuntimeObserver = (*engine.Engine)(nil)

type ObserveHandlerConfig struct {
	Store    store.Store
	Observer RuntimeObserver
}

type ObserveHandler struct{ cfg ObserveHandlerConfig }

func NewObserveHandler(cfg ObserveHandlerConfig) *ObserveHandler { return &ObserveHandler{cfg: cfg} }

type overviewKPIs struct {
	ActiveUnits          int `json:"active_units"`
	InFlightInstances    int `json:"in_flight_instances"`
	PendingTriageActions int `json:"pending_triage_actions"`
	ActiveCooldowns      int `json:"active_cooldowns"`
	ExpiredTimeouts      int `json:"expired_timeouts"`
}

type overviewRadarItem struct {
	UnitID     string `json:"unit_id"`
	DirPath    string `json:"dir_path"`
	CanOperate bool   `json:"can_operate"`
	engine.InstanceSnapshot
}

type overviewResponse struct {
	KPIs     overviewKPIs        `json:"kpis"`
	InFlight []overviewRadarItem `json:"in_flight"`
}

type topologyResponse struct {
	Mode        string                      `json:"mode"`
	Nodes       []engine.TopologyNode       `json:"nodes"`
	Edges       []engine.TopologyEdge       `json:"edges"`
	Instances   []engine.InstanceSnapshot   `json:"instances"`
	XRay        *engine.InstanceSnapshot    `json:"xray,omitempty"`
	SourceFiles []engine.SourceFileSnapshot `json:"source_files,omitzero"`
}

type triageRequest struct {
	UnitID             string `json:"unit_id"`
	ReflexAddr         string `json:"reflex_addr"`
	ResourceKey        string `json:"resource_key"`
	OperationID        string `json:"operation_id"`
	ConfirmOperationID string `json:"confirm_operation_id"`
	Decision           string `json:"decision"`
	Reason             string `json:"reason"`
}

type revokeRequest struct {
	ConfirmUnitID string `json:"confirm_unit_id"`
	Reason        string `json:"reason"`
}

type revokeResponse struct {
	UnitID string           `json:"unit_id"`
	Status store.UnitStatus `json:"status"`
	Reason string           `json:"reason"`
}

// RegisterObserveRoutes installs the Slice 041 route surface.
func (h *ObserveHandler) RegisterObserveRoutes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	mux.HandleFunc("GET /api/v1/overview", h.handleOverview)
	mux.HandleFunc("GET /api/v1/units/{id}/topology", h.handleTopology)
	mux.HandleFunc("GET /api/v1/actions", h.handleActions)
	mux.HandleFunc("POST /api/v1/actions/triage", h.handleTriage)
	mux.HandleFunc("POST /api/v1/units/{id}/revoke", h.handleRevoke)
}

func RegisterObserveRoutes(mux *http.ServeMux) {
	NewObserveHandler(ObserveHandlerConfig{}).RegisterObserveRoutes(mux)
}

func (h *ObserveHandler) ready(w http.ResponseWriter) bool {
	if h.cfg.Store == nil || h.cfg.Observer == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "observation service unavailable")
		return false
	}
	return true
}

func parseObserveLimit(w http.ResponseWriter, values url.Values) (int, bool) {
	raw := strings.TrimSpace(values.Get("limit"))
	if raw == "" {
		return defaultObserveLimit, true
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 || limit > maxObserveLimit {
		writeInvalidArgument(w)
		return 0, false
	}
	return limit, true
}

func (h *ObserveHandler) resolveScopedDir(w http.ResponseWriter, r *http.Request, st store.Store, principal authz.Principal, values url.Values) (string, bool) {
	raw := values.Get("dir")
	if strings.TrimSpace(raw) == "" {
		return "/", true
	}
	normalized, err := store.NormalizeDirPath(raw)
	if err != nil {
		writeInvalidArgument(w)
		return "", false
	}
	if normalized == "/" {
		return normalized, true
	}
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), st, principal, normalized, "")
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

func pathMatchesDir(dirPath, scope string) bool {
	return scope == "/" || dirPath == scope || strings.HasPrefix(dirPath, scope+"/")
}

func observeUnitDecision(ctx context.Context, st store.Store, principal authz.Principal, rec store.UnitRecord) (authz.AccessDecision, bool, error) {
	_, _, _, dec, exists, err := resolveDirAccess(ctx, st, principal, rec.DirPath, rec.Visibility)
	if err != nil {
		return authz.AccessDecision{}, false, err
	}
	if !exists {
		return authz.AccessDecision{}, false, nil
	}
	return dec, true, nil
}

func validActionStatus(status string) bool {
	switch status {
	case "manual_review", "unknown", "reconciling", "cooldown", "conflict_aborted", "succeeded", "aborted", "dispatched":
		return true
	default:
		return false
	}
}

func (h *ObserveHandler) handleOverview(w http.ResponseWriter, r *http.Request) {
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
	limit, ok := parseObserveLimit(w, values)
	if !ok {
		return
	}
	scopeDir, ok := h.resolveScopedDir(w, r, h.cfg.Store, principal, values)
	if !ok {
		return
	}
	kpis, radar, err := h.collectOverview(r.Context(), principal, scopeDir)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	sortOverviewRadar(radar)
	if len(radar) > limit {
		radar = radar[:limit]
	}
	WriteJSON(w, http.StatusOK, overviewResponse{KPIs: kpis, InFlight: radar})
}

func (h *ObserveHandler) collectOverview(ctx context.Context, principal authz.Principal, scopeDir string) (overviewKPIs, []overviewRadarItem, error) {
	units, err := h.cfg.Store.ListUnits(ctx)
	if err != nil {
		return overviewKPIs{}, nil, err
	}
	kpis := overviewKPIs{}
	radar := make([]overviewRadarItem, 0)
	for _, rec := range units {
		if rec.Status != store.UnitStatusActive || !pathMatchesDir(rec.DirPath, scopeDir) {
			continue
		}
		dec, exists, err := observeUnitDecision(ctx, h.cfg.Store, principal, rec)
		if err != nil {
			return overviewKPIs{}, nil, err
		}
		if !exists || !dec.CanRead {
			continue
		}
		if err := h.accumulateUnitOverview(ctx, rec, dec.CanOperate, &kpis, &radar); err != nil {
			return overviewKPIs{}, nil, err
		}
	}
	return kpis, radar, nil
}

func (h *ObserveHandler) accumulateUnitOverview(ctx context.Context, rec store.UnitRecord, canOperate bool, kpis *overviewKPIs, radar *[]overviewRadarItem) error {
	snap, err := h.cfg.Observer.SnapshotUnit(ctx, rec.UnitID)
	if err != nil {
		if errors.Is(err, engine.ErrUnitNotFound) {
			return nil
		}
		return err
	}
	kpis.ActiveUnits++
	for _, instance := range snap.Instances {
		accumulateInstanceOverview(rec, canOperate, instance, kpis, radar)
	}
	actions, err := h.cfg.Observer.ListActionSnapshots(ctx, []string{rec.UnitID})
	if err != nil {
		return err
	}
	accumulateActionOverview(actions, kpis)
	return nil
}

func accumulateInstanceOverview(rec store.UnitRecord, canOperate bool, instance engine.InstanceSnapshot, kpis *overviewKPIs, radar *[]overviewRadarItem) {
	if instance.TimeoutState.Phase == "EXPIRED" {
		kpis.ExpiredTimeouts++
	}
	if instance.UrgencyRank < 1 {
		return
	}
	kpis.InFlightInstances++
	*radar = append(*radar, overviewRadarItem{
		UnitID:           rec.UnitID,
		DirPath:          rec.DirPath,
		CanOperate:       canOperate,
		InstanceSnapshot: instance,
	})
}

func accumulateActionOverview(actions []engine.ActionSnapshot, kpis *overviewKPIs) {
	for _, action := range actions {
		switch action.EffectiveStatus {
		case "unknown", "manual_review":
			kpis.PendingTriageActions++
		case "cooldown":
			kpis.ActiveCooldowns++
		}
	}
}

func sortOverviewRadar(radar []overviewRadarItem) {
	slices.SortFunc(radar, func(a, b overviewRadarItem) int {
		if a.UrgencyRank != b.UrgencyRank {
			return b.UrgencyRank - a.UrgencyRank
		}
		if c := strings.Compare(a.UnitID, b.UnitID); c != 0 {
			return c
		}
		if c := strings.Compare(a.ResourceKey, b.ResourceKey); c != 0 {
			return c
		}
		return strings.Compare(a.ReflexState.OperationID, b.ReflexState.OperationID)
	})
}

func (h *ObserveHandler) handleTopology(w http.ResponseWriter, r *http.Request) {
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
	unitID := strings.TrimSpace(r.PathValue("id"))
	rec, found, err := h.cfg.Store.GetUnit(r.Context(), unitID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !found || strings.TrimSpace(unitID) == "" {
		WriteNotFound(w)
		return
	}
	dec, exists, accessErr := observeUnitDecision(r.Context(), h.cfg.Store, principal, rec)
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	snap, snapErr := h.cfg.Observer.SnapshotUnit(r.Context(), unitID)
	if snapErr != nil {
		if errors.Is(snapErr, engine.ErrUnitNotFound) {
			WriteNotFound(w)
			return
		}
		WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	instanceKey := values.Get("instance")
	nodes := snap.Nodes
	if nodes == nil {
		nodes = []engine.TopologyNode{}
	}
	edges := snap.Edges
	if edges == nil {
		edges = []engine.TopologyEdge{}
	}
	if strings.TrimSpace(instanceKey) == "" {
		instances := snap.Instances
		if instances == nil {
			instances = []engine.InstanceSnapshot{}
		}
		WriteJSON(w, http.StatusOK, topologyResponse{
			Mode:        "aggregated",
			Nodes:       nodes,
			Edges:       edges,
			Instances:   instances,
			SourceFiles: snap.SourceFiles,
		})
		return
	}
	for _, instance := range snap.Instances {
		if instance.ResourceKey == instanceKey {
			matched := instance
			WriteJSON(w, http.StatusOK, topologyResponse{
				Mode:        "xray",
				Nodes:       nodes,
				Edges:       edges,
				Instances:   []engine.InstanceSnapshot{},
				XRay:        &matched,
				SourceFiles: snap.SourceFiles,
			})
			return
		}
	}
	WriteNotFound(w)
}

func (h *ObserveHandler) handleActions(w http.ResponseWriter, r *http.Request) {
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
	limit, ok := parseObserveLimit(w, values)
	if !ok {
		return
	}
	scopeDir, ok := h.resolveScopedDir(w, r, h.cfg.Store, principal, values)
	if !ok {
		return
	}
	status := strings.TrimSpace(values.Get("status"))
	if status != "" && !validActionStatus(status) {
		writeInvalidArgument(w)
		return
	}
	readableUnitIDs, found, err := h.readableActionUnitIDs(r.Context(), principal, scopeDir, strings.TrimSpace(values.Get("unit_id")))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !found {
		WriteNotFound(w)
		return
	}
	actions, err := h.cfg.Observer.ListActionSnapshots(r.Context(), readableUnitIDs)
	if err != nil {
		WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		return
	}
	WriteJSON(w, http.StatusOK, filterActionSnapshots(actions, status, limit))
}

func (h *ObserveHandler) readableActionUnitIDs(ctx context.Context, principal authz.Principal, scopeDir, explicitUnit string) ([]string, bool, error) {
	if explicitUnit != "" {
		rec, found, err := h.cfg.Store.GetUnit(ctx, explicitUnit)
		if err != nil {
			return nil, false, err
		}
		if !found {
			return nil, false, nil
		}
		dec, exists, err := observeUnitDecision(ctx, h.cfg.Store, principal, rec)
		if err != nil {
			return nil, false, err
		}
		if !exists || !dec.CanRead {
			return nil, false, nil
		}
		if pathMatchesDir(rec.DirPath, scopeDir) {
			return []string{rec.UnitID}, true, nil
		}
		return []string{}, true, nil
	}
	units, err := h.cfg.Store.ListUnits(ctx)
	if err != nil {
		return nil, false, err
	}
	readable := make([]string, 0)
	for _, rec := range units {
		if !pathMatchesDir(rec.DirPath, scopeDir) {
			continue
		}
		dec, exists, err := observeUnitDecision(ctx, h.cfg.Store, principal, rec)
		if err != nil {
			return nil, false, err
		}
		if !exists || !dec.CanRead {
			continue
		}
		readable = append(readable, rec.UnitID)
	}
	return readable, true, nil
}

func filterActionSnapshots(actions []engine.ActionSnapshot, status string, limit int) []engine.ActionSnapshot {
	filtered := make([]engine.ActionSnapshot, 0, len(actions))
	for _, action := range actions {
		if status != "" && action.EffectiveStatus != status {
			continue
		}
		filtered = append(filtered, action)
	}
	if len(filtered) > limit {
		filtered = filtered[:limit]
	}
	return filtered
}

func (h *ObserveHandler) handleTriage(w http.ResponseWriter, r *http.Request) {
	if !h.ready(w) {
		return
	}
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	var req triageRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeInvalidArgument(w)
		return
	}
	unitID := strings.TrimSpace(req.UnitID)
	reflexAddr := strings.TrimSpace(req.ReflexAddr)
	resourceKey := strings.TrimSpace(req.ResourceKey)
	operationID := strings.TrimSpace(req.OperationID)
	confirmOperationID := strings.TrimSpace(req.ConfirmOperationID)
	decision := strings.TrimSpace(req.Decision)
	reason := strings.TrimSpace(req.Reason)
	if unitID == "" || reflexAddr == "" || resourceKey == "" || operationID == "" || confirmOperationID == "" || decision == "" || reason == "" {
		writeInvalidArgument(w)
		return
	}
	if decision != "confirm_succeeded" && decision != "abort" && decision != "force_retry" {
		writeInvalidArgument(w)
		return
	}
	if confirmOperationID != operationID || len(reason) < 4 {
		writeInvalidArgument(w)
		return
	}
	rec, found, err := h.cfg.Store.GetUnit(r.Context(), unitID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !found {
		WriteNotFound(w)
		return
	}
	dec, exists, accessErr := observeUnitDecision(r.Context(), h.cfg.Store, principal, rec)
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if !dec.CanOperate {
		WriteError(w, http.StatusForbidden, "forbidden", "operation requires operator permission")
		return
	}
	snap, triageErr := h.cfg.Observer.TriageAction(r.Context(), engine.TriageRequest{
		UnitID:       unitID,
		ReflexAddr:   reflexAddr,
		ResourceKey:  resourceKey,
		OperationID:  operationID,
		Decision:     decision,
		Reason:       reason,
		OperatorType: string(principal.Type),
		OperatorID:   principal.ID,
	})
	if triageErr != nil {
		switch {
		case errors.Is(triageErr, engine.ErrActionNotFound), errors.Is(triageErr, engine.ErrUnitNotFound):
			WriteNotFound(w)
		case errors.Is(triageErr, engine.ErrInvalidTriageState), errors.Is(triageErr, engine.ErrActionRevoked):
			WriteError(w, http.StatusConflict, "conflict", "action state conflicts with requested triage")
		default:
			WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
		return
	}
	WriteJSON(w, http.StatusOK, snap)
}

func (h *ObserveHandler) handleRevoke(w http.ResponseWriter, r *http.Request) {
	if !h.ready(w) {
		return
	}
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	var req revokeRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeInvalidArgument(w)
		return
	}
	unitID := strings.TrimSpace(r.PathValue("id"))
	confirmUnitID := strings.TrimSpace(req.ConfirmUnitID)
	reason := strings.TrimSpace(req.Reason)
	if unitID == "" || confirmUnitID != unitID || len(reason) < 4 {
		writeInvalidArgument(w)
		return
	}
	rec, found, err := h.cfg.Store.GetUnit(r.Context(), unitID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !found {
		WriteNotFound(w)
		return
	}
	dec, exists, accessErr := observeUnitDecision(r.Context(), h.cfg.Store, principal, rec)
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if !dec.CanOperate {
		WriteError(w, http.StatusForbidden, "forbidden", "operation requires operator permission")
		return
	}
	if err := h.cfg.Observer.RevokeUnit(r.Context(), unitID, reason); err != nil {
		switch {
		case errors.Is(err, engine.ErrUnitAlreadyArchived):
			WriteError(w, http.StatusConflict, "conflict", "unit is already archived")
		case errors.Is(err, engine.ErrUnitNotFound):
			WriteNotFound(w)
		default:
			WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
		return
	}
	WriteJSON(w, http.StatusOK, revokeResponse{UnitID: unitID, Status: store.UnitStatusArchived, Reason: reason})
}
