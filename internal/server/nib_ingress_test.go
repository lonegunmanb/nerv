package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/store"
)

type recordingNibIngress struct {
	mu     sync.Mutex
	calls  int
	events [][]protocol.EventEnvelope
}

func (r *recordingNibIngress) HandleIngressBatch(_ context.Context, _, _ string, events []protocol.EventEnvelope) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	r.events = append(r.events, append([]protocol.EventEnvelope(nil), events...))
	return nil
}

func (r *recordingNibIngress) snapshot() (int, [][]protocol.EventEnvelope) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]protocol.EventEnvelope, len(r.events))
	copy(out, r.events)
	return r.calls, out
}

func newIngressTestServer(t *testing.T, handler NibIngressHandler) *Server {
	t.Helper()
	return New(ServerConfig{
		Store:      store.NewMemStore(),
		NibIngress: handler,
		Auth: AuthConfig{
			DevMode:              true,
			AllowViewpointSwitch: true,
		},
		Now: func() time.Time { return time.Unix(1700000000, 0).UTC() },
	})
}

func postIngress(t *testing.T, srv *Server, collectorID, bearer, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/nib/ingress/"+collectorID, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func TestNibIngressRejectsMalformedEnvelopesBeforeSink(t *testing.T) {
	sink := &recordingNibIngress{}
	srv := newIngressTestServer(t, sink)

	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "outer null", body: "null"},
		{name: "missing events", body: "{}"},
		{name: "null events", body: `{"events":null}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := postIngress(t, srv, "collector-1", "valid-token", tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d body=%q, want 400", rec.Code, rec.Body.String())
			}
			if calls, _ := sink.snapshot(); calls != 0 {
				t.Fatalf("sink called %d times for malformed envelope, want 0", calls)
			}
		})
	}

	rec := postIngress(t, srv, "collector-1", "valid-token", `{"events":[]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty array status = %d body=%q, want 200", rec.Code, rec.Body.String())
	}
	calls, batches := sink.snapshot()
	if calls != 1 || len(batches[0]) != 0 {
		t.Fatalf("empty array sink calls=%d events=%v, want one empty batch", calls, batches)
	}

	event := protocol.EventEnvelope{
		EventID:      "evt-1",
		RootEventIDs: []string{"evt-1"},
		ObservedAt:   time.Unix(1700000000, 0).UTC(),
		IngestedAt:   time.Unix(1700000000, 0).UTC(),
		SignalType:   "fixture_feed",
		SignalName:   "feed",
		ResourceKey:  "res-1",
		Payload:      []byte(`{"status":"ok"}`),
	}
	raw := `{"events":[` + mustJSON(t, event) + `]}`
	rec = postIngress(t, srv, "collector-1", "valid-token", raw)
	if rec.Code != http.StatusOK {
		t.Fatalf("nonempty batch status = %d body=%q, want 200", rec.Code, rec.Body.String())
	}
	calls, batches = sink.snapshot()
	if calls != 2 || len(batches[1]) != 1 || batches[1][0].EventID != "evt-1" {
		t.Fatalf("nonempty batch sink calls=%d batches=%+v, want one event evt-1", calls, batches)
	}
}

func mustJSON(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(raw)
}
