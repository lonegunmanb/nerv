package server

import (
	"context"
	"net/http"

	"github.com/lonegunmanb/nerv/internal/runtime/engine"
	"github.com/lonegunmanb/nerv/internal/store"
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

// RegisterObserveRoutes installs the Slice 041 route surface.
func (h *ObserveHandler) RegisterObserveRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/overview", h.pending)
	mux.HandleFunc("GET /api/v1/units/{id}/topology", h.pending)
	mux.HandleFunc("GET /api/v1/actions", h.pending)
	mux.HandleFunc("POST /api/v1/actions/triage", h.pending)
	mux.HandleFunc("POST /api/v1/units/{id}/revoke", h.pending)
}

func RegisterObserveRoutes(mux *http.ServeMux) {
	NewObserveHandler(ObserveHandlerConfig{}).RegisterObserveRoutes(mux)
}

func (h *ObserveHandler) pending(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		r.Body = http.MaxBytesReader(w, r.Body, maxJSONBodyBytes)
	}
	if h.cfg.Store == nil || h.cfg.Observer == nil {
		WriteError(w, http.StatusServiceUnavailable, "unavailable", "observation service unavailable")
		return
	}
	WriteError(w, http.StatusNotImplemented, "not_implemented", "observation pending implementation")
}
