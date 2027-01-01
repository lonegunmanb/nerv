package server

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/lonegunmanb/nerv/internal/runtime/blindspot"
	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	defaultBlindspotSampleLimit = 50
	maxBlindspotSampleLimit     = 256
	blindspotGlobalScopeKey     = "global"
)

// NeuronObserver is the narrow runtime interface for neuron snapshot and
// lifecycle REST handlers.
type NeuronObserver interface {
	ListNeuronSnapshots(ctx context.Context, unitID string) ([]engine.NeuronSnapshot, error)
	SleepUnit(ctx context.Context, unitID, reason string) error
	WakeUnit(ctx context.Context, unitID, reason string) error
	ResolveUnit(ctx context.Context, unitID, reason string) error
}

// BlindspotReader is the narrow read surface for blindspot reservoir samples.
type BlindspotReader interface {
	ListSamples(ctx context.Context, scopeKey string, limit int) (samples []blindspot.BlindspotSample, seenCount int64, droppedQuotaCount int64, err error)
}

var _ NeuronObserver = (*engine.Engine)(nil)
var _ BlindspotReader = (*blindspot.Reservoir)(nil)

// NeuronHandlerConfig configures the neuron, lifecycle, and blindspot routes.
type NeuronHandlerConfig struct {
	Store     store.Store
	Neurons   NeuronObserver
	Blindspot BlindspotReader
}

type NeuronHandler struct {
	cfg NeuronHandlerConfig
}

func NewNeuronHandler(cfg NeuronHandlerConfig) *NeuronHandler {
	return &NeuronHandler{cfg: cfg}
}

type lifecycleRequest struct {
	Action        string `json:"action"`
	ConfirmUnitID string `json:"confirm_unit_id"`
	Reason        string `json:"reason"`
}

type lifecycleResponse struct {
	UnitID string           `json:"unit_id"`
	Action string           `json:"action"`
	Status store.UnitStatus `json:"status"`
	Reason string           `json:"reason"`
}

type blindspotSamplesResponse struct {
	Samples           []blindspot.BlindspotSample `json:"samples"`
	SeenCount         int64                       `json:"seen_count"`
	DroppedQuotaCount int64                       `json:"dropped_quota_count"`
}

// RegisterNeuronRoutes installs the Slice 059 route surface.
func (h *NeuronHandler) RegisterNeuronRoutes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	mux.HandleFunc("GET /api/v1/units/{id}/neurons", h.handleNeurons)
	mux.HandleFunc("POST /api/v1/units/{id}/lifecycle", h.handleLifecycle)
	mux.HandleFunc("GET /api/v1/blindspot/samples", h.handleBlindspotSamples)
}

func (h *NeuronHandler) readyNeurons(w http.ResponseWriter) bool {
	if h == nil || h.cfg.Store == nil || h.cfg.Neurons == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "neuron service unavailable")
		return false
	}
	return true
}

func (h *NeuronHandler) readyBlindspot(w http.ResponseWriter) bool {
	if h == nil || h.cfg.Store == nil || h.cfg.Blindspot == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "blindspot service unavailable")
		return false
	}
	return true
}

func (h *NeuronHandler) handleNeurons(w http.ResponseWriter, r *http.Request) {
	if !h.readyNeurons(w) {
		return
	}
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	unitID := strings.TrimSpace(r.PathValue("id"))
	if unitID == "" {
		WriteNotFound(w)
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
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), h.cfg.Store, principal, rec.DirPath, rec.Visibility)
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	snapshots, err := h.cfg.Neurons.ListNeuronSnapshots(r.Context(), unitID)
	if err != nil {
		switch {
		case errors.Is(err, engine.ErrUnitNotFound):
			WriteNotFound(w)
		default:
			WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
		return
	}
	if snapshots == nil {
		snapshots = []engine.NeuronSnapshot{}
	}
	WriteJSON(w, http.StatusOK, snapshots)
}

func (h *NeuronHandler) handleLifecycle(w http.ResponseWriter, r *http.Request) {
	if !h.readyNeurons(w) {
		return
	}
	principal, ok := requestPrincipal(w, r)
	if !ok {
		return
	}
	var req lifecycleRequest
	if err := decodeJSONBodyLimit(w, r, &req, maxJSONBodyBytes); err != nil {
		writeInvalidArgument(w)
		return
	}
	unitID, action, reason, target, ok := parseLifecycleRequest(w, r, req)
	if !ok {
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
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), h.cfg.Store, principal, rec.DirPath, rec.Visibility)
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !exists || !dec.CanRead {
		WriteNotFound(w)
		return
	}
	if principal.Type != store.PrincipalUser || !dec.CanOperate {
		WriteError(w, http.StatusForbidden, "forbidden", "operation requires operator permission")
		return
	}
	if rec.Status == store.UnitStatusArchived || rec.Status == store.UnitStatusResolved {
		WriteError(w, http.StatusConflict, "conflict", "unit is in a terminal state")
		return
	}
	if err := h.applyLifecycle(r.Context(), action, unitID, reason); err != nil {
		writeLifecycleError(w, err)
		return
	}
	persisted, found, err := h.cfg.Store.GetUnit(r.Context(), unitID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if !found {
		WriteNotFound(w)
		return
	}
	if persisted.Status != target {
		WriteError(w, http.StatusConflict, "conflict", "unit is in a terminal state")
		return
	}
	WriteJSON(w, http.StatusOK, lifecycleResponse{
		UnitID: unitID,
		Action: action,
		Status: persisted.Status,
		Reason: reason,
	})
}

func parseLifecycleRequest(w http.ResponseWriter, r *http.Request, req lifecycleRequest) (string, string, string, store.UnitStatus, bool) {
	unitID := strings.TrimSpace(r.PathValue("id"))
	action := strings.TrimSpace(req.Action)
	confirmUnitID := strings.TrimSpace(req.ConfirmUnitID)
	reason := strings.TrimSpace(req.Reason)
	if unitID == "" || confirmUnitID != unitID || len(reason) < 4 {
		writeInvalidArgument(w)
		return "", "", "", "", false
	}
	switch action {
	case "sleep":
		return unitID, action, reason, store.UnitStatusDormant, true
	case "wake":
		return unitID, action, reason, store.UnitStatusActive, true
	case "resolve":
		return unitID, action, reason, store.UnitStatusResolved, true
	default:
		writeInvalidArgument(w)
		return "", "", "", "", false
	}
}

func (h *NeuronHandler) applyLifecycle(ctx context.Context, action, unitID, reason string) error {
	switch action {
	case "sleep":
		return h.cfg.Neurons.SleepUnit(ctx, unitID, reason)
	case "wake":
		return h.cfg.Neurons.WakeUnit(ctx, unitID, reason)
	case "resolve":
		return h.cfg.Neurons.ResolveUnit(ctx, unitID, reason)
	default:
		return nil
	}
}

func writeLifecycleError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, engine.ErrUnitNotFound):
		WriteNotFound(w)
	case errors.Is(err, engine.ErrUnitArchived):
		WriteError(w, http.StatusConflict, "conflict", "unit is in a terminal state")
	default:
		WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func (h *NeuronHandler) handleBlindspotSamples(w http.ResponseWriter, r *http.Request) {
	if !h.readyBlindspot(w) {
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
	limit := defaultBlindspotSampleLimit
	if values.Has("limit") {
		raw := strings.TrimSpace(values.Get("limit"))
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 || parsed > maxBlindspotSampleLimit {
			writeInvalidArgument(w)
			return
		}
		limit = parsed
	}
	_, _, _, dec, exists, accessErr := resolveDirAccess(r.Context(), h.cfg.Store, principal, "/", "")
	if accessErr != nil {
		writeDirAccessError(w, accessErr)
		return
	}
	if !exists || !dec.CanGovern {
		WriteError(w, http.StatusForbidden, "forbidden", "forbidden")
		return
	}
	samples, seenCount, droppedQuotaCount, err := h.cfg.Blindspot.ListSamples(r.Context(), blindspotGlobalScopeKey, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if samples == nil {
		samples = []blindspot.BlindspotSample{}
	}
	WriteJSON(w, http.StatusOK, blindspotSamplesResponse{
		Samples:           samples,
		SeenCount:         seenCount,
		DroppedQuotaCount: droppedQuotaCount,
	})
}
