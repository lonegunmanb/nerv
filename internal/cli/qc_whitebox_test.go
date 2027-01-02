package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/server"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

type qcSnapshotFailStore struct {
	store.Store
	failOnce *atomic.Bool
}

func (s *qcSnapshotFailStore) StateManager(actorType, actorID string) (actorrt.StateManager, error) {
	manager, err := s.Store.StateManager(actorType, actorID)
	if err != nil || actorType != snapshotBaselineActorType {
		return manager, err
	}
	return &qcSnapshotFailStateManager{StateManager: manager, failOnce: s.failOnce}, nil
}

type qcSnapshotFailStateManager struct {
	actorrt.StateManager
	failOnce *atomic.Bool
}

func (m *qcSnapshotFailStateManager) Save(ctx context.Context) error {
	if m.failOnce.CompareAndSwap(true, false) {
		return errors.New("injected snapshot baseline save failure")
	}
	return m.StateManager.Save(ctx)
}

type qcSnapshotIngressHandler struct {
	fake         *step6FakeCollectorHost
	token        string
	signalType   string
	configSubstr string
}

func (h *qcSnapshotIngressHandler) HandleIngressBatch(ctx context.Context, _ string, bearerToken string, events []protocol.EventEnvelope) error {
	if h == nil || bearerToken != h.token {
		return server.ErrNibIngressUnauthorized
	}
	for _, event := range events {
		if err := h.fake.qcEmitWithContext(nibadapter.WithIngressDelivery(ctx), h.signalType, h.configSubstr, event); err != nil {
			return err
		}
	}
	return nil
}

func (f *step6FakeCollectorHost) qcEmitWithContext(ctx context.Context, signalType, configSubstr string, ev protocol.EventEnvelope) error {
	f.mu.Lock()
	var sink spi.EventSink
	for id, spec := range f.specs {
		if spec.SignalType == signalType && strings.Contains(string(spec.ConfigJSON), configSubstr) {
			sink = f.sinks[id]
			break
		}
	}
	f.mu.Unlock()
	if sink == nil {
		return errors.New("qc002: fake collector sink not found")
	}
	return sink(ctx, ev)
}

func qcSnapshotEvent(eventID string) protocol.EventEnvelope {
	now := time.Now().UTC()
	return protocol.EventEnvelope{
		EventID:      eventID,
		RootEventIDs: []string{eventID},
		ObservedAt:   now,
		IngestedAt:   now,
		SignalType:   "snapshot_feed",
		SignalName:   "feed",
		ResourceKey:  eventID,
		Payload:      []byte(`{"k":"v"}`),
	}
}

func qcPostIngress(t *testing.T, srv *server.Server, collectorID, token string, events []protocol.EventEnvelope) (int, string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"events": events})
	if err != nil {
		t.Fatalf("encode ingress batch: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/nib/ingress/"+url.PathEscape(collectorID), bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec.Code, rec.Body.String()
}

func TestQCRegression002SnapshotIngressDurability(t *testing.T) {
	failOnce := &atomic.Bool{}
	failOnce.Store(true)
	base := store.NewMemStore()
	st := &qcSnapshotFailStore{Store: base, failOnce: failOnce}
	stack := step6NewCollectorStack(t, st)

	spec := step6TestSpec("snapshot_feed", `{"k":"v"}`, spi.DeliveryStateSnapshot)
	spec.ID = "unit-a:signal.feed"
	sensorKey := coalescedSensorKey(spec)
	joined := make(chan struct{})
	release := make(chan struct{})
	stack.host.afterSnapshotBaseline = func(string) {
		select {
		case <-joined:
		default:
			close(joined)
		}
		<-release
	}
	var effects atomic.Int32
	startDone := make(chan error, 1)
	go func() {
		startDone <- stack.host.Start(t.Context(), spec, func(context.Context, protocol.EventEnvelope) error {
			effects.Add(1)
			return nil
		})
	}()
	select {
	case <-joined:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for snapshot baseline join hold")
	}

	token := "qc002-token"
	handler := &qcSnapshotIngressHandler{
		fake:         stack.fake,
		token:        token,
		signalType:   "snapshot_feed",
		configSubstr: `"k":"v"`,
	}
	srv := server.New(server.ServerConfig{
		Store:      st,
		Auth:       server.AuthConfig{DevMode: true},
		NibIngress: handler,
	})
	if got := stack.cursors.physicalCursor(t.Context(), sensorKey); got != "" {
		t.Fatalf("physical cursor before ingress = %q, want empty", got)
	}

	first := qcSnapshotEvent("qc002-event-1")
	status, body := qcPostIngress(t, srv, spec.ID, token, []protocol.EventEnvelope{first})
	if status != http.StatusBadGateway {
		t.Fatalf("ingress during failing baseline status = %d body=%s, want 502", status, body)
	}
	if effects.Load() != 0 {
		t.Fatalf("downstream effects after 502 = %d, want 0", effects.Load())
	}
	if got := stack.cursors.physicalCursor(t.Context(), sensorKey); got != "" {
		t.Fatalf("physical cursor after 502 = %q, want empty", got)
	}

	close(release)
	select {
	case err := <-startDone:
		if err != nil {
			t.Fatalf("start snapshot collector: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for snapshot collector start after release")
	}
	step6Until(t, t.Context(), 3*time.Second, "snapshot baseline join completion", func() bool {
		stack.host.mu.Lock()
		delivery := stack.host.deliveries[spec.ID]
		stack.host.mu.Unlock()
		if delivery == nil {
			return false
		}
		delivery.mu.Lock()
		defer delivery.mu.Unlock()
		return !delivery.joining && !delivery.baselinePending
	})

	status, body = qcPostIngress(t, srv, spec.ID, token, []protocol.EventEnvelope{first})
	if status != http.StatusOK {
		t.Fatalf("retry ingress status = %d body=%s, want 200", status, body)
	}
	if effects.Load() != 1 {
		t.Fatalf("downstream effects after retry = %d, want 1", effects.Load())
	}
	status, body = qcPostIngress(t, srv, spec.ID, token, []protocol.EventEnvelope{first})
	if status != http.StatusOK {
		t.Fatalf("duplicate ingress status = %d body=%s, want 200", status, body)
	}
	if effects.Load() != 1 {
		t.Fatalf("duplicate ingress produced effects = %d, want 1", effects.Load())
	}
	actors, err := st.ListActors(t.Context(), snapshotBaselineActorType)
	if err != nil || len(actors) != 1 {
		t.Fatalf("durable snapshot baseline actors = %v err=%v, want 1", actors, err)
	}

	failOnce.Store(true)
	second := qcSnapshotEvent("qc002-event-2")
	status, body = qcPostIngress(t, srv, spec.ID, token, []protocol.EventEnvelope{second})
	if status != http.StatusBadGateway {
		t.Fatalf("ingress with post-join Save failure status = %d body=%s, want 502", status, body)
	}
	if effects.Load() != 1 {
		t.Fatalf("downstream effects after post-join 502 = %d, want 1", effects.Load())
	}
	status, body = qcPostIngress(t, srv, spec.ID, token, []protocol.EventEnvelope{second})
	if status != http.StatusOK {
		t.Fatalf("post-join retry ingress status = %d body=%s, want 200", status, body)
	}
	if effects.Load() != 2 {
		t.Fatalf("downstream effects after post-join retry = %d, want 2", effects.Load())
	}
	status, body = qcPostIngress(t, srv, spec.ID, token, []protocol.EventEnvelope{second})
	if status != http.StatusOK {
		t.Fatalf("post-join duplicate ingress status = %d body=%s, want 200", status, body)
	}
	if effects.Load() != 2 {
		t.Fatalf("post-join duplicate produced effects = %d, want 2", effects.Load())
	}
}
