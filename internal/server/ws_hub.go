package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/lonegunmanb/nerv/internal/authz"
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

const (
	pulseQueueCapacity = 64
	pulseWriteTimeout  = 5 * time.Second
)

// WSHub broadcasts permission-filtered pulse events to live WebSocket clients.
type WSHub struct {
	cfg   AuthConfig
	store store.Store

	mu     sync.Mutex
	closed bool
	seq    uint64
	subs   map[*pulseSubscriber]struct{}
	wg     sync.WaitGroup
}

type pulseSubscriber struct {
	principal authz.Principal
	ch        chan PulseEvent
	ctx       context.Context
	cancel    context.CancelFunc
	evicted   atomic.Bool
	evictOnce sync.Once
}

func newWSHub(st store.Store, auth AuthConfig) WSHub {
	return WSHub{
		cfg:   auth,
		store: st,
		subs:  make(map[*pulseSubscriber]struct{}),
	}
}

func (s *pulseSubscriber) evict() {
	s.evictOnce.Do(func() {
		s.evicted.Store(true)
		s.cancel()
	})
}

// HandleWS authenticates and upgrades a WebSocket subscriber request.
func (h *WSHub) HandleWS(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	principal, ok := h.authenticateWS(w, r)
	if !ok {
		return
	}

	opts := &websocket.AcceptOptions{OriginPatterns: h.originPatterns()}
	conn, err := websocket.Accept(w, r, opts)
	if err != nil {
		return
	}

	baseCtx := context.WithoutCancel(r.Context())
	subCtx, subCancel := context.WithCancel(baseCtx)
	sub := &pulseSubscriber{
		principal: principal,
		ch:        make(chan PulseEvent, pulseQueueCapacity),
		ctx:       subCtx,
		cancel:    subCancel,
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		subCancel()
		_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
		return
	}
	if h.subs == nil {
		h.subs = make(map[*pulseSubscriber]struct{})
	}
	h.subs[sub] = struct{}{}
	h.wg.Add(2)
	h.mu.Unlock()

	go h.writePump(baseCtx, conn, sub)
	go h.readPump(baseCtx, conn, sub)
}

func (h *WSHub) originPatterns() []string {
	if !h.cfg.DevMode {
		return nil
	}
	return []string{
		"localhost",
		"localhost:*",
		"127.0.0.1",
		"127.0.0.1:*",
		`\[::1\]`,
		`\[::1\]:*`,
	}
}

func (h *WSHub) authenticateWS(w http.ResponseWriter, r *http.Request) (authz.Principal, bool) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		WriteError(w, http.StatusBadRequest, "invalid_argument", "invalid query parameters")
		return authz.Principal{}, false
	}

	var principal authz.Principal
	if len(r.Header.Values("Authorization")) > 0 {
		principal, ok := authenticateRequest(w, r, h.cfg)
		if !ok {
			return authz.Principal{}, false
		}
		return h.applyWSViewpoint(w, values, principal)
	}

	switch {
	case values.Has("token"):
		matched, found := matchToken(h.cfg.Tokens, values.Get("token"))
		if !found {
			WriteError(w, http.StatusUnauthorized, "unauthorized", "invalid query token")
			return authz.Principal{}, false
		}
		matched.IsLocalDevOwner = false
		principal = matched
	case h.cfg.DevMode:
		principal = authz.Principal{
			Type:            store.PrincipalUser,
			ID:              "local-dev-owner",
			IsLocalDevOwner: true,
		}
	default:
		WriteError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
		return authz.Principal{}, false
	}
	return h.applyWSViewpoint(w, values, principal)
}

func (h *WSHub) applyWSViewpoint(w http.ResponseWriter, values url.Values, principal authz.Principal) (authz.Principal, bool) {
	if !h.cfg.DevMode || !h.cfg.AllowViewpointSwitch || !principal.IsLocalDevOwner {
		return principal, true
	}
	if !values.Has("act_as_type") && !values.Has("act_as_id") {
		return principal, true
	}
	typ := store.PrincipalType(strings.TrimSpace(values.Get("act_as_type")))
	id := strings.TrimSpace(values.Get("act_as_id"))
	if (typ != store.PrincipalUser && typ != store.PrincipalAgent) || id == "" {
		WriteError(w, http.StatusBadRequest, "invalid_argument", "invalid viewpoint switch parameters")
		return authz.Principal{}, false
	}
	return authz.Principal{Type: typ, ID: id}, true
}

func (h *WSHub) readPump(baseCtx context.Context, conn *websocket.Conn, sub *pulseSubscriber) {
	defer h.wg.Done()
	defer sub.cancel()
	for {
		if _, _, err := conn.Read(baseCtx); err != nil {
			return
		}
	}
}

func (h *WSHub) writePump(baseCtx context.Context, conn *websocket.Conn, sub *pulseSubscriber) {
	defer h.wg.Done()
	defer h.unsubscribe(sub)
	for {
		select {
		case <-sub.ctx.Done():
			h.closeSubscriber(conn, sub)
			return
		default:
		}

		select {
		case <-sub.ctx.Done():
			h.closeSubscriber(conn, sub)
			return
		case ev := <-sub.ch:
			payload, err := json.Marshal(ev)
			if err != nil {
				continue
			}
			writeCtx, cancel := context.WithTimeout(baseCtx, pulseWriteTimeout)
			err = conn.Write(writeCtx, websocket.MessageText, payload)
			cancel()
			if err != nil {
				sub.cancel()
				h.closeSubscriber(conn, sub)
				return
			}
		}
	}
}

func (h *WSHub) closeSubscriber(conn *websocket.Conn, sub *pulseSubscriber) {
	code := websocket.StatusGoingAway
	reason := "server shutting down"
	if sub.evicted.Load() {
		code = websocket.StatusPolicyViolation
		reason = "subscriber queue full"
	}
	_ = conn.Close(code, reason)
}

func (h *WSHub) unsubscribe(sub *pulseSubscriber) {
	h.mu.Lock()
	delete(h.subs, sub)
	h.mu.Unlock()
}

// Publish broadcasts a pulse to every subscriber currently allowed to read its directory.
func (h *WSHub) Publish(ctx context.Context, ev PulseEvent) {
	if h == nil || strings.TrimSpace(ev.DirPath) == "" {
		return
	}
	normDir, err := store.NormalizeDirPath(ev.DirPath)
	if err != nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.seq++
	ev.Seq = h.seq
	ev.DirPath = normDir
	subs := make([]*pulseSubscriber, 0, len(h.subs))
	for sub := range h.subs {
		subs = append(subs, sub)
	}
	h.mu.Unlock()

	if h.store == nil {
		return
	}
	for _, sub := range subs {
		if sub.ctx.Err() != nil {
			continue
		}
		_, _, _, dec, exists, accessErr := resolveDirAccess(ctx, h.store, sub.principal, normDir, ev.UnitVis)
		if accessErr != nil || !exists || !dec.CanRead {
			continue
		}
		select {
		case sub.ch <- ev:
		default:
			sub.evict()
		}
	}
}

// Close idempotently terminates all subscribers and waits for their pumps.
func (h *WSHub) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		h.wg.Wait()
		return
	}
	h.closed = true
	subs := make([]*pulseSubscriber, 0, len(h.subs))
	for sub := range h.subs {
		subs = append(subs, sub)
	}
	h.mu.Unlock()

	for _, sub := range subs {
		sub.cancel()
	}
	h.wg.Wait()
}
