package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

// sensorCursorMirror keeps cursor storage compatible with logical per-unit
// collector IDs while the Thalamus coalescer polls one shared physical sensor
// whose identifier is a content hash ("vs:..."). The physical cursor is
// authoritative: every committed physical cursor is mirrored to the active
// logical collector IDs sharing that sensor, and a newly started physical
// sensor adopts an existing logical cursor so a cold start never rewinds the
// durable watermark.
//
// Compound cursor operations (physical checkpoint publication, alias
// propagation, join copies, and physical cursor seeding) are serialized by
// opGate so a joining logical subscriber can never overwrite a newer committed
// physical checkpoint with an older read. Alias write failures are retained in
// pendingAliases and retried on subsequent cursor operations instead of being
// silently dropped after the physical checkpoint has already advanced.
type sensorCursorMirror struct {
	base store.CursorStore

	opGate chan struct{}

	mu                sync.RWMutex
	logicalBySensor   map[string]map[string]struct{}
	sensorByLogical   map[string]string
	physicalBySensor  map[string]string
	logicalByPhysical map[string]map[string]struct{}
	pendingAliases    map[string]string
	heldLogical       map[string]struct{}
}

func newSensorCursorMirror(base store.CursorStore) *sensorCursorMirror {
	return &sensorCursorMirror{
		base:              base,
		opGate:            make(chan struct{}, 1),
		logicalBySensor:   make(map[string]map[string]struct{}),
		sensorByLogical:   make(map[string]string),
		physicalBySensor:  make(map[string]string),
		logicalByPhysical: make(map[string]map[string]struct{}),
		pendingAliases:    make(map[string]string),
		heldLogical:       make(map[string]struct{}),
	}
}

func (m *sensorCursorMirror) acquireOp() {
	m.opGate <- struct{}{}
}

func (m *sensorCursorMirror) releaseOp() {
	<-m.opGate
}

func (m *sensorCursorMirror) LoadCursor(ctx context.Context, collectorID string) (string, bool, error) {
	if m == nil || m.base == nil {
		return "", false, nil
	}
	m.acquireOp()
	defer m.releaseOp()
	m.flushPendingAliases(ctx)
	return m.base.LoadCursor(ctx, collectorID)
}

func (m *sensorCursorMirror) SaveCursor(ctx context.Context, collectorID, cursor string) error {
	if m == nil || m.base == nil {
		return nil
	}
	m.acquireOp()
	defer m.releaseOp()
	if err := m.base.SaveCursor(ctx, collectorID, cursor); err != nil {
		return err
	}
	m.flushPendingAliases(ctx)
	m.mu.RLock()
	aliases := m.unheldAliasesLocked(collectorID)
	m.mu.RUnlock()
	for _, logicalID := range aliases {
		if err := m.base.SaveCursor(ctx, logicalID, cursor); err != nil {
			m.recordPendingAlias(logicalID, cursor)
			continue
		}
		m.retirePendingAlias(logicalID)
	}
	return nil
}

func (m *sensorCursorMirror) attachLogical(sensorKey, logicalID string) {
	if sensorKey == "" || logicalID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attachLogicalLocked(sensorKey, logicalID)
}

func (m *sensorCursorMirror) attachLogicalLocked(sensorKey, logicalID string) {
	m.sensorByLogical[logicalID] = sensorKey
	if m.logicalBySensor[sensorKey] == nil {
		m.logicalBySensor[sensorKey] = make(map[string]struct{})
	}
	m.logicalBySensor[sensorKey][logicalID] = struct{}{}
	if physicalID := m.physicalBySensor[sensorKey]; physicalID != "" {
		m.addPhysicalAliasLocked(physicalID, logicalID)
	}
}

// attachAndHoldLogical attaches a logical collector ID and prevents physical
// checkpoint mirroring from publishing a cursor to it until the joining
// subscriber has acknowledged its catch-up events.
func (m *sensorCursorMirror) attachAndHoldLogical(sensorKey, logicalID string) {
	if m == nil || sensorKey == "" || logicalID == "" {
		return
	}
	m.acquireOp()
	defer m.releaseOp()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.attachLogicalLocked(sensorKey, logicalID)
	if m.heldLogical == nil {
		m.heldLogical = make(map[string]struct{})
	}
	m.heldLogical[logicalID] = struct{}{}
}

func (m *sensorCursorMirror) isHeldLocked(logicalID string) bool {
	_, ok := m.heldLogical[logicalID]
	return ok
}

func (m *sensorCursorMirror) isHeld(logicalID string) bool {
	if m == nil || logicalID == "" {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.isHeldLocked(logicalID)
}

func (m *sensorCursorMirror) unheldAliasesLocked(physicalID string) []string {
	logicals := m.logicalByPhysical[physicalID]
	if len(logicals) == 0 {
		return nil
	}
	out := make([]string, 0, len(logicals))
	for id := range logicals {
		if m.isHeldLocked(id) {
			continue
		}
		out = append(out, id)
	}
	return out
}

// releaseLogical clears a join hold and mirrors the current physical cursor to
// the logical collector ID.
func (m *sensorCursorMirror) releaseLogical(ctx context.Context, logicalID string) {
	if m == nil || m.base == nil || logicalID == "" {
		return
	}
	m.acquireOp()
	defer m.releaseOp()
	m.flushPendingAliases(ctx)
	m.mu.Lock()
	delete(m.heldLogical, logicalID)
	physicalID := m.physicalForLogicalLocked(logicalID)
	m.mu.Unlock()
	if physicalID != "" {
		m.copyCursor(ctx, physicalID, logicalID)
	}
}

// publishLogicalAndRelease publishes an explicitly acknowledged cursor (falling
// back to the current physical cursor) and clears the join hold atomically.
func (m *sensorCursorMirror) publishLogicalAndRelease(ctx context.Context, logicalID, cursor string) {
	if m == nil || m.base == nil || logicalID == "" {
		return
	}
	m.acquireOp()
	defer m.releaseOp()
	m.flushPendingAliases(ctx)
	m.mu.RLock()
	physicalID := m.physicalForLogicalLocked(logicalID)
	m.mu.RUnlock()
	if cursor == "" && physicalID != "" {
		if stored, found, err := m.base.LoadCursor(ctx, physicalID); err == nil && found {
			cursor = stored
		}
	}
	if cursor != "" {
		if err := m.base.SaveCursor(ctx, logicalID, cursor); err != nil {
			m.recordPendingAlias(logicalID, cursor)
		} else {
			m.retirePendingAlias(logicalID)
		}
	} else {
		m.retirePendingAlias(logicalID)
	}
	m.mu.Lock()
	delete(m.heldLogical, logicalID)
	m.mu.Unlock()
}

func (m *sensorCursorMirror) physicalForLogicalLocked(logicalID string) string {
	sensorKey, ok := m.sensorByLogical[logicalID]
	if !ok {
		return ""
	}
	return m.physicalBySensor[sensorKey]
}

func (m *sensorCursorMirror) physicalCursor(ctx context.Context, sensorKey string) string {
	if m == nil || m.base == nil || sensorKey == "" {
		return ""
	}
	m.acquireOp()
	defer m.releaseOp()
	m.mu.RLock()
	physicalID := m.physicalBySensor[sensorKey]
	m.mu.RUnlock()
	if physicalID == "" {
		return ""
	}
	cursor, found, err := m.base.LoadCursor(ctx, physicalID)
	if err != nil || !found {
		return ""
	}
	return cursor
}

func (m *sensorCursorMirror) detachLogical(logicalID string) {
	if logicalID == "" {
		return
	}
	m.acquireOp()
	defer m.releaseOp()
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.pendingAliases, logicalID)
	delete(m.heldLogical, logicalID)
	sensorKey, ok := m.sensorByLogical[logicalID]
	if !ok {
		return
	}
	delete(m.sensorByLogical, logicalID)
	if logicals := m.logicalBySensor[sensorKey]; logicals != nil {
		delete(logicals, logicalID)
		if len(logicals) == 0 {
			delete(m.logicalBySensor, sensorKey)
		}
	}
	for physicalID, logicals := range m.logicalByPhysical {
		delete(logicals, logicalID)
		if len(logicals) == 0 {
			delete(m.logicalByPhysical, physicalID)
		}
	}
}

func (m *sensorCursorMirror) bindPhysical(ctx context.Context, spec spi.CollectorSpec) {
	if m == nil || m.base == nil || spec.ID == "" {
		return
	}
	sensorKey := coalescedSensorKey(spec)
	m.acquireOp()
	defer m.releaseOp()
	m.flushPendingAliases(ctx)
	m.mu.Lock()
	m.physicalBySensor[sensorKey] = spec.ID
	for logicalID := range m.logicalBySensor[sensorKey] {
		m.addPhysicalAliasLocked(spec.ID, logicalID)
	}
	aliases := copyCollectorIDSet(m.logicalByPhysical[spec.ID])
	m.mu.Unlock()

	m.seedPhysicalCursor(ctx, spec.ID, aliases)
	m.mu.RLock()
	aliases = copyCollectorIDSet(m.logicalByPhysical[spec.ID])
	m.mu.RUnlock()
	for _, logicalID := range aliases {
		m.copyCursor(ctx, spec.ID, logicalID)
	}
}

func (m *sensorCursorMirror) detachPhysical(physicalID string) {
	if physicalID == "" {
		return
	}
	m.acquireOp()
	defer m.releaseOp()
	m.mu.Lock()
	defer m.mu.Unlock()
	for sensorKey, id := range m.physicalBySensor {
		if id == physicalID {
			delete(m.physicalBySensor, sensorKey)
		}
	}
	delete(m.logicalByPhysical, physicalID)
}

func (m *sensorCursorMirror) syncLogical(ctx context.Context, sensorKey, logicalID string) {
	if m == nil || m.base == nil || sensorKey == "" || logicalID == "" {
		return
	}
	m.acquireOp()
	defer m.releaseOp()
	m.flushPendingAliases(ctx)
	m.mu.Lock()
	physicalID := m.physicalBySensor[sensorKey]
	if physicalID != "" {
		m.addPhysicalAliasLocked(physicalID, logicalID)
	}
	m.mu.Unlock()
	if physicalID != "" {
		m.copyCursor(ctx, physicalID, logicalID)
	}
}

func (m *sensorCursorMirror) addPhysicalAliasLocked(physicalID, logicalID string) {
	if m.logicalByPhysical[physicalID] == nil {
		m.logicalByPhysical[physicalID] = make(map[string]struct{})
	}
	m.logicalByPhysical[physicalID][logicalID] = struct{}{}
}

func (m *sensorCursorMirror) seedPhysicalCursor(ctx context.Context, physicalID string, logicalIDs []string) {
	if cursor, found, err := m.base.LoadCursor(ctx, physicalID); err == nil && found && cursor != "" {
		return
	}
	for _, logicalID := range logicalIDs {
		cursor, found, err := m.base.LoadCursor(ctx, logicalID)
		if err != nil || !found || cursor == "" {
			continue
		}
		_ = m.base.SaveCursor(ctx, physicalID, cursor)
		return
	}
}

func (m *sensorCursorMirror) copyCursor(ctx context.Context, fromID, toID string) {
	if fromID == "" || toID == "" || fromID == toID {
		return
	}
	if m.isHeld(toID) {
		return
	}
	cursor, found, err := m.base.LoadCursor(ctx, fromID)
	if err != nil || !found || cursor == "" {
		return
	}
	if existing, ok, loadErr := m.base.LoadCursor(ctx, toID); loadErr == nil && ok && existing == cursor {
		m.retirePendingAlias(toID)
		return
	}
	if err := m.base.SaveCursor(ctx, toID, cursor); err != nil {
		m.recordPendingAlias(toID, cursor)
		return
	}
	m.retirePendingAlias(toID)
}

func (m *sensorCursorMirror) flushPendingAliases(ctx context.Context) {
	m.mu.RLock()
	pending := make(map[string]string, len(m.pendingAliases))
	for id, cursor := range m.pendingAliases {
		pending[id] = cursor
	}
	m.mu.RUnlock()
	for id, cursor := range pending {
		if m.isHeld(id) {
			continue
		}
		if err := m.base.SaveCursor(ctx, id, cursor); err != nil {
			continue
		}
		m.retirePendingAlias(id)
	}
}

func (m *sensorCursorMirror) recordPendingAlias(logicalID, cursor string) {
	if logicalID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pendingAliases == nil {
		m.pendingAliases = make(map[string]string)
	}
	m.pendingAliases[logicalID] = cursor
}

func (m *sensorCursorMirror) retirePendingAlias(logicalID string) {
	if logicalID == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.pendingAliases, logicalID)
}

func copyCollectorIDSet(ids map[string]struct{}) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	for id := range ids {
		out = append(out, id)
	}
	return out
}

func canonicalSensorConfigJSON(raw []byte) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return []byte("{}")
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		return trimmed
	}
	normalized, err := json.Marshal(decoded)
	if err != nil {
		return trimmed
	}
	return normalized
}

// virtualSensorTrackingHost wraps the underlying collector host so the cursor
// mirror learns the content-hashed physical sensor ID before polling begins
// and so physical ingress events pass through the router once before logical
// fan-out.
type virtualSensorTrackingHost struct {
	spi.CollectorHost
	mirror  *sensorCursorMirror
	ingress *physicalIngress
}

func (h *virtualSensorTrackingHost) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if h.mirror != nil {
		h.mirror.bindPhysical(ctx, spec)
	}
	wrapped := sink
	if h.ingress != nil {
		physicalSpec := spec
		wrapped = func(ctx context.Context, ev protocol.EventEnvelope) error {
			if err := h.ingress.handle(ctx, physicalSpec, ev); err != nil {
				return err
			}
			return sink(ctx, ev)
		}
	}
	return h.CollectorHost.Start(ctx, spec, wrapped)
}

func (h *virtualSensorTrackingHost) Stop(ctx context.Context, collectorID string) error {
	err := h.CollectorHost.Stop(ctx, collectorID)
	if h.mirror != nil {
		h.mirror.detachPhysical(collectorID)
	}
	return err
}
