package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
	"github.com/lonegunmanb/nerv/internal/store"
)

const (
	snapshotBaselineActorType = "cli_snapshot_baseline"
	snapshotBaselineStateKey  = "baseline"
	stopAnchorRetention       = time.Hour
	maxStopAnchors            = 1024
)

func snapshotBaselineActorID(sensorKey string) string {
	sum := sha256.Sum256([]byte(sensorKey))
	return "sensor:" + hex.EncodeToString(sum[:16])
}

// physicalIngress runs once per physical polling event before the coalescer
// fans the event out to logical subscribers. It records the event for late
// joins, routes it through the thalamus router (sampling unmatched events into
// the global blindspot reservoir exactly once), and wakes matching dormant
// units that subscribe to this physical sensor.
type physicalIngress struct {
	host *configAwareCollectorHost
}

func (p *physicalIngress) handle(ctx context.Context, spec spi.CollectorSpec, ev protocol.EventEnvelope) error {
	if p == nil || p.host == nil {
		return nil
	}
	sensorKey := coalescedSensorKey(spec)
	if err := p.host.recordPhysicalEvent(ctx, sensorKey, spec.Guarantee, ev); err != nil {
		return err
	}
	if p.host.router == nil {
		return nil
	}
	result, _, routeErr := p.host.router.RouteAndSample(ctx, ev, p.host.reservoir)
	if routeErr == nil {
		for _, unitID := range result.WakeDormantUnitIDs {
			if !p.host.unitSubscribedToSensor(ctx, sensorKey, unitID) {
				continue
			}
			if p.host.wakeUnit != nil {
				_ = p.host.wakeUnit(ctx, unitID, "passive_wake")
			}
		}
	}
	return nil
}

func (h *configAwareCollectorHost) recordPhysicalEvent(
	ctx context.Context,
	sensorKey string,
	guarantee spi.DeliveryGuarantee,
	ev protocol.EventEnvelope,
) error {
	if h == nil || sensorKey == "" {
		return nil
	}
	nowFn := h.now
	if nowFn == nil {
		nowFn = time.Now
	}
	h.sensorBuffer(sensorKey).record(ev, nowFn().UTC())
	if guarantee == spi.DeliveryStateSnapshot {
		return h.recordSnapshotBaseline(ctx, sensorKey, ev)
	}
	return nil
}

func (h *configAwareCollectorHost) registerUnitSensors(unitID string, sensorKeys []string) {
	if h == nil || unitID == "" || len(sensorKeys) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.unitsBySensor == nil {
		h.unitsBySensor = make(map[string]map[string]struct{})
	}
	for _, key := range sensorKeys {
		if key == "" {
			continue
		}
		if h.unitsBySensor[key] == nil {
			h.unitsBySensor[key] = make(map[string]struct{})
		}
		h.unitsBySensor[key][unitID] = struct{}{}
	}
}

func (h *configAwareCollectorHost) registerUnitSensor(unitID, sensorKey string) {
	h.registerUnitSensors(unitID, []string{sensorKey})
}

func (h *configAwareCollectorHost) forgetUnit(unitID string) {
	if h == nil || unitID == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for sensorKey, units := range h.unitsBySensor {
		delete(units, unitID)
		if len(units) == 0 {
			delete(h.unitsBySensor, sensorKey)
		}
	}
	prefix := unitID + ":"
	for key := range h.lastStop {
		if strings.HasPrefix(key, prefix) {
			delete(h.lastStop, key)
		}
	}
}

func (h *configAwareCollectorHost) unitSubscribedToSensor(ctx context.Context, sensorKey, unitID string) bool {
	h.mu.Lock()
	units := h.unitsBySensor[sensorKey]
	_, ok := units[unitID]
	h.mu.Unlock()
	if !ok {
		return false
	}
	if h.store != nil {
		rec, found, err := h.store.GetUnit(ctx, unitID)
		if err == nil && found && (rec.Status == store.UnitStatusResolved || rec.Status == store.UnitStatusArchived) {
			h.forgetUnit(unitID)
			return false
		}
	}
	return true
}

type snapshotBaselineState struct {
	Events map[string]protocol.EventEnvelope `json:"events"`
}

func (h *configAwareCollectorHost) recordSnapshotBaseline(ctx context.Context, sensorKey string, ev protocol.EventEnvelope) error {
	key := strings.TrimSpace(ev.ResourceKey)
	if key == "" {
		key = strings.TrimSpace(ev.EventID)
	}
	if key == "" {
		return nil
	}
	h.mu.Lock()
	if h.baselines == nil {
		h.baselines = make(map[string]map[string]protocol.EventEnvelope)
	}
	if h.baselines[sensorKey] == nil {
		h.baselines[sensorKey] = make(map[string]protocol.EventEnvelope)
	}
	h.baselines[sensorKey][key] = ev
	events := cloneEventEnvelopeMap(h.baselines[sensorKey])
	h.mu.Unlock()
	return h.persistSnapshotBaseline(ctx, sensorKey, events)
}

func (h *configAwareCollectorHost) snapshotBaselineEvents(ctx context.Context, sensorKey string) []protocol.EventEnvelope {
	h.mu.Lock()
	loaded := h.baselineLoaded[sensorKey]
	events := cloneEventEnvelopeMap(h.baselines[sensorKey])
	h.mu.Unlock()
	if !loaded {
		stored := h.loadSnapshotBaseline(ctx, sensorKey)
		h.mu.Lock()
		if h.baselines == nil {
			h.baselines = make(map[string]map[string]protocol.EventEnvelope)
		}
		if h.baselineLoaded == nil {
			h.baselineLoaded = make(map[string]bool)
		}
		if h.baselines[sensorKey] == nil {
			h.baselines[sensorKey] = make(map[string]protocol.EventEnvelope)
		}
		for key, ev := range stored {
			if _, exists := h.baselines[sensorKey][key]; !exists {
				h.baselines[sensorKey][key] = ev
			}
		}
		h.baselineLoaded[sensorKey] = true
		events = cloneEventEnvelopeMap(h.baselines[sensorKey])
		h.mu.Unlock()
	}
	if len(events) == 0 {
		return nil
	}
	keys := make([]string, 0, len(events))
	for key := range events {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	out := make([]protocol.EventEnvelope, 0, len(keys))
	for _, key := range keys {
		out = append(out, events[key])
	}
	return out
}

func (h *configAwareCollectorHost) persistSnapshotBaseline(ctx context.Context, sensorKey string, events map[string]protocol.EventEnvelope) error {
	if h == nil || h.store == nil || len(events) == 0 {
		return nil
	}
	sm, err := h.store.StateManager(snapshotBaselineActorType, snapshotBaselineActorID(sensorKey))
	if err != nil {
		return fmt.Errorf("cli: open snapshot baseline for %q: %w", sensorKey, err)
	}
	if err := sm.Set(ctx, snapshotBaselineStateKey, snapshotBaselineState{Events: events}); err != nil {
		return fmt.Errorf("cli: encode snapshot baseline for %q: %w", sensorKey, err)
	}
	if err := sm.Save(ctx); err != nil {
		return fmt.Errorf("cli: save snapshot baseline for %q: %w", sensorKey, err)
	}
	return nil
}

func (h *configAwareCollectorHost) loadSnapshotBaseline(ctx context.Context, sensorKey string) map[string]protocol.EventEnvelope {
	if h == nil || h.store == nil || sensorKey == "" {
		return nil
	}
	sm, err := h.store.StateManager(snapshotBaselineActorType, snapshotBaselineActorID(sensorKey))
	if err != nil {
		return nil
	}
	var state snapshotBaselineState
	if err := sm.Get(ctx, snapshotBaselineStateKey, &state); err != nil {
		return nil
	}
	return state.Events
}

func cloneEventEnvelopeMap(in map[string]protocol.EventEnvelope) map[string]protocol.EventEnvelope {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]protocol.EventEnvelope, len(in))
	for key, ev := range in {
		cloned := ev
		if ev.Payload != nil {
			cloned.Payload = append([]byte(nil), ev.Payload...)
		}
		if len(ev.RootEventIDs) > 0 {
			cloned.RootEventIDs = slices.Clone(ev.RootEventIDs)
		}
		if ev.OccurredAt != nil {
			at := *ev.OccurredAt
			cloned.OccurredAt = &at
		}
		out[key] = cloned
	}
	return out
}

func logicalSignalKey(collectorID string) string {
	if idx := strings.IndexByte(collectorID, '#'); idx >= 0 {
		return collectorID[:idx]
	}
	return collectorID
}
