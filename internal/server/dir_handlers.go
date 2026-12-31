package server

import (
	"context"
	"net/http"
	"time"

	"github.com/lonegunmanb/nerv/internal/runtime/watch"
	"github.com/lonegunmanb/nerv/internal/store"
)

type UnitMover interface {
	MoveUnit(ctx context.Context, unitID, targetDirPath string) (watch.WatchEntry, error)
}

type DirHandlerConfig struct {
	Store                store.Store
	Mover                UnitMover
	DBDriver             string
	DevMode              bool
	AllowViewpointSwitch bool
	Now                  func() time.Time
}

type DirHandler struct{ cfg DirHandlerConfig }

func NewDirHandler(cfg DirHandlerConfig) *DirHandler { return &DirHandler{cfg: cfg} }

// RegisterRoutes registers this configured handler's Slice 040 routes.
// Route behavior is pending implementation in the next worker.
func (h *DirHandler) RegisterRoutes(mux *http.ServeMux) {
	if mux == nil || h == nil {
		return
	}
	for _, pattern := range []string{
		"GET /api/v1/whoami", "GET /api/v1/directories", "POST /api/v1/directories",
		"GET /api/v1/directories/detail", "PATCH /api/v1/directories/settings",
		"GET /api/v1/directories/grants", "PUT /api/v1/directories/grants",
		"DELETE /api/v1/directories/grants", "POST /api/v1/units/move",
	} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, _ *http.Request) {
			WriteError(w, http.StatusNotImplemented, "pending_implementation", "pending implementation in next worker")
		})
	}
}

// RegisterDirRoutes registers the Slice 040 route surface with an empty config.
func RegisterDirRoutes(mux *http.ServeMux) {
	NewDirHandler(DirHandlerConfig{}).RegisterRoutes(mux)
}
