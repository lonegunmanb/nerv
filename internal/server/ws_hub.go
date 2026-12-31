package server

import (
	"context"
	"net/http"
	"time"

	"github.com/lonegunmanb/nerv/internal/store"
)

// PulseEvent is the wire contract; UnitVis is only used for access checks.
type PulseEvent struct {
	Seq         uint64           `json:"seq"`
	Kind        string           `json:"kind"`
	UnitID      string           `json:"unit_id,omitempty"`
	DirPath     string           `json:"dir_path"`
	UnitVis     store.Visibility `json:"-"`
	ResourceKey string           `json:"resource_key,omitempty"`
	Summary     string           `json:"summary"`
	Timestamp   time.Time        `json:"timestamp"`
}

// WSHub is the pending WebSocket pulse broadcaster.
type WSHub struct{}

func (*WSHub) HandleWS(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "websocket not implemented", http.StatusNotImplemented)
}

func (*WSHub) Publish(context.Context, PulseEvent) {}

func (*WSHub) Close() {}
