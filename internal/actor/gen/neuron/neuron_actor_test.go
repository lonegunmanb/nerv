package neuron_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gen/neuron"
	"github.com/lonegunmanb/nerv/internal/actor/neuron/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
	"github.com/lonegunmanb/nerv/internal/runtime/local"
)

const (
	neuronID = "signals/新闻-7"
	reflexID = "dispatch/反射-42"
)

func TestNeuronActor_Adversarial(t *testing.T) {
	// Probe 1: AtomicOutboxAndRelay commits envelope, control and domain in one SaveAtomic and drains through InMemoryBus.
	// Probe 2: CooldownThrottlesEmitNotEvidence absorbs positive and negative evidence without adding outbox items.
	// Probe 3: RevokeStopsEmit blocks every later fire, rejects authz epoch regression and keeps absorbed evidence.
	// Probe 4: FailedSaveRollsBackBothKeys, FirePrecheckNoStagingPollution, BurstLimitNoPollution and SQLiteColdRestart probe durability.
	// Probe 5: neuron_formal_test.go covers the cached proof and the Revoked/Fire negative-control mutation.
	t.Run("AtomicOutboxAndRelay", testNeuronAtomicOutboxAndRelay)
	t.Run("CooldownThrottlesEmitNotEvidence", testNeuronCooldownThrottlesEmitNotEvidence)
	t.Run("RevokeStopsEmit", testNeuronRevokeStopsEmit)
	t.Run("FailedSaveRollsBackBothKeys", testNeuronFailedSaveRollsBackBothKeys)
	t.Run("FirePrecheckNoStagingPollution", testNeuronFirePrecheckNoStagingPollution)
	t.Run("BurstLimitNoPollution", testNeuronBurstLimitNoPollution)
	t.Run("SQLiteColdRestart", testNeuronSQLiteColdRestart)
}

func TestNeuronSpecContractReachable(t *testing.T) {
	t.Parallel()
	var spec actors.Neuron
	if !spec.Inv_RevokedNeverFiresEmit() || !spec.Live_OutboxDrains() {
		t.Fatal("zero-value Neuron spec properties must hold")
	}
	requireNeuronSpecPanic(t, func() { _, _ = spec.IngestEvidence(actors.NeuronIngestReq{}) })
	requireNeuronSpecPanic(t, func() { _, _ = spec.Revoke(actors.NeuronRevokeReq{}) })
}

func requireNeuronSpecPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("expected zero-value Neuron spec with nil domain to panic")
		}
	}()
	fn()
}

type neuronActorInvoker func(context.Context, string, string, string, []byte) ([]byte, error)

func (f neuronActorInvoker) InvokeActor(ctx context.Context, typ, id, method string, payload []byte) ([]byte, error) {
	return f(ctx, typ, id, method, payload)
}

type neuronDelivery struct {
	id, method string
	payload    []byte
}

type neuronRelayAck struct {
	request  relay.AckOutboxRequest
	response []byte
	err      error
}

type neuronPublicationSpy struct {
	mu        sync.Mutex
	published []protocol.OutboxEnvelope
}

func (p *neuronPublicationSpy) PublishOutbox(_ context.Context, env protocol.OutboxEnvelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.published = append(p.published, env)
	return nil
}

func (p *neuronPublicationSpy) PublishWake(context.Context, protocol.WakeEnvelope) error { return nil }

func (p *neuronPublicationSpy) snapshot() []protocol.OutboxEnvelope {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]protocol.OutboxEnvelope(nil), p.published...)
}

func testNeuronAtomicOutboxAndRelay(t *testing.T) {
	t.Parallel()
	delivered := make(chan neuronDelivery, 1)
	release := make(chan struct{})
	acked := make(chan neuronRelayAck, 1)
	var actor *neuron.NeuronActor
	invoker, enter := relay.NewTurnLockedInvoker(neuronActorInvoker(func(ctx context.Context, typ, id, method string, data []byte) ([]byte, error) {
		switch {
		case typ == "reflex":
			select {
			case delivered <- neuronDelivery{id, method, data}:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			select {
			case <-release:
				return nil, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case typ == "neuron" && id == neuronID && method == relay.AckOutboxMethod:
			var req relay.AckOutboxRequest
			if err := json.Unmarshal(data, &req); err != nil {
				return nil, err
			}
			got, err := actor.Invoke(ctx, method, data)
			select {
			case acked <- neuronRelayAck{req, got, err}:
			case <-ctx.Done():
			}
			return got, err
		default:
			return nil, fmt.Errorf("unexpected relay route %s/%s.%s", typ, id, method)
		}
	}))
	bus := relay.NewInMemoryBus(invoker, relay.BusOptions{})
	t.Cleanup(bus.Close)
	h := memNeuron(bus, nil, probeNeuronConfig(time.Hour))
	actor = h.GetOrCreate(neuronID)
	sm := h.State(neuronID)
	requireEmptyNeuron(t, sm)
	ctx, done := enter(t.Context(), "neuron", neuronID)
	defer done()

	t0 := neuronBaseTime()
	for i, sig := range []struct {
		key    string
		weight float64
	}{{"alpha", 0.4}, {"beta", 0.4}} {
		got, err := actor.IngestEvidence(ctx, neuronIngestRequest("weak-"+sig.key, sig.key, sig.weight, t0))
		requireNeuronSuccess(t, err)
		if got.Kind != domain.NeuronDecisionNone || math.Abs(got.Potential-(0.4*float64(i+1))) > 1e-9 {
			t.Fatalf("weak signal %s must stay below threshold: %+v", sig.key, got)
		}
		requireNeuronSuccess(t, sm.Flush(ctx))
	}
	startSaves := sm.SaveCount()
	fireReq := neuronIngestRequest(`op/"é"`, "gamma", 0.4, t0)
	got, err := actor.IngestEvidence(ctx, fireReq)
	requireNeuronSuccess(t, err)
	if got.Kind != domain.NeuronDecisionFire || math.Abs(got.Potential-1.2) > 1e-9 {
		t.Fatalf("crossing signal must fire: %+v", got)
	}
	requireNeuronSuccess(t, sm.Flush(ctx))
	env, state := readNeuron(t, sm)
	head := requireNeuronHead(t, env, fireReq)
	wantCtrl := actors.NeuronControl{InCooldown: true, LastActionFired: true, EvidenceRecorded: true, PendingBurst: 1}
	if sm.SaveCount() != startSaves+1 || env.Control != wantCtrl ||
		state.LastFiredAt == nil || !state.LastFiredAt.Equal(t0) || len(state.Evidence) != 3 || state.SuppressedCount != 0 {
		t.Fatalf("expected control, domain and outbox committed by one save: saves=%d control=%+v domain=%+v",
			sm.SaveCount()-startSaves, env.Control, state)
	}
	assertNeuronRelayDeliveryAndAck(t, delivered, release, acked, head)
	drained, after := readNeuron(t, sm)
	if len(drained.Outbox) != 0 || drained.NextOutboxSeq != head.Seq || drained.Control != env.Control || !reflect.DeepEqual(after, state) {
		t.Fatalf("AckOutbox did not drain just the head: envelope=%+v domain=%+v", drained, after)
	}
}

func assertNeuronRelayDeliveryAndAck(t *testing.T, delivered <-chan neuronDelivery, release chan<- struct{}, acked <-chan neuronRelayAck, head protocol.OutboxEnvelope) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case d := <-delivered:
		var payload map[string]string
		if err := json.Unmarshal(d.payload, &payload); err != nil || payload["operation_id"] != head.OperationID || d.id != reflexID || d.method != "EvaluateAndDispatch" {
			t.Fatalf("relay destination or JSON payload mismatch: delivery=%+v payload=%v err=%v", d, payload, err)
		}
	case <-ctx.Done():
		t.Fatal("relay did not deliver committed outbox head")
	}
	close(release)
	select {
	case ack := <-acked:
		var removed bool
		if err := json.Unmarshal(ack.response, &removed); err != nil || ack.err != nil || !removed || ack.request.Seq != head.Seq || ack.request.Verdict != protocol.AckOK {
			t.Fatalf("relay AckOutbox mismatch: request=%+v response=%q actor error=%v JSON error=%v", ack.request, ack.response, ack.err, err)
		}
	case <-ctx.Done():
		t.Fatal("relay did not acknowledge the outbox head")
	}
}

func testNeuronCooldownThrottlesEmitNotEvidence(t *testing.T) {
	t.Parallel()
	spy := &neuronPublicationSpy{}
	h := memNeuron(spy, nil, probeNeuronConfig(time.Hour))
	sm, actor := h.State(neuronID), h.GetOrCreate(neuronID)
	requireEmptyNeuron(t, sm)
	t0 := neuronBaseTime()
	got, err := actor.IngestEvidence(t.Context(), neuronIngestRequest("fire", "news", 1.5, t0))
	requireNeuronSuccess(t, err)
	if got.Kind != domain.NeuronDecisionFire {
		t.Fatalf("seed signal did not fire: %+v", got)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))
	envBefore, stateBefore := readNeuron(t, sm)
	if len(envBefore.Outbox) != 1 || stateBefore.LastFiredAt == nil || !stateBefore.LastFiredAt.Equal(t0) {
		t.Fatalf("invalid cooldown baseline: %+v %+v", envBefore, stateBefore)
	}
	saves := sm.SaveCount()

	retract, err := actor.IngestEvidence(t.Context(), neuronIngestRequest("retract", "news", -0.3, t0.Add(10*time.Minute)))
	requireNeuronSuccess(t, err)
	if retract.Kind != domain.NeuronDecisionSuppressedCooldown {
		t.Fatalf("retraction during cooldown must be suppressed, not dropped: %+v", retract)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))

	confirm, err := actor.IngestEvidence(t.Context(), neuronIngestRequest("confirm", "confirm", 0.5, t0.Add(20*time.Minute)))
	requireNeuronSuccess(t, err)
	if confirm.Kind != domain.NeuronDecisionSuppressedCooldown {
		t.Fatalf("positive evidence during cooldown must be suppressed, not dropped: %+v", confirm)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))

	envAfter, stateAfter := readNeuron(t, sm)
	wantCtrl := actors.NeuronControl{InCooldown: true, LastActionFired: false, EvidenceRecorded: true, PendingBurst: 1}
	if len(envAfter.Outbox) != 1 || envAfter.NextOutboxSeq != envBefore.NextOutboxSeq ||
		!reflect.DeepEqual(envAfter.Outbox, envBefore.Outbox) || envAfter.Control != wantCtrl {
		t.Fatalf("cooldown added outbox work or changed control: before=%+v after=%+v", envBefore, envAfter)
	}
	for _, published := range spy.snapshot() {
		if published.Seq != 1 || published.OperationID != "fire" {
			t.Fatalf("cooldown published a new message instead of retrying the pending head: %+v", published)
		}
	}
	if stateAfter.SuppressedCount != 2 {
		t.Fatalf("SuppressedCount = %d, want 2", stateAfter.SuppressedCount)
	}
	if stateAfter.LastFiredAt == nil || !stateAfter.LastFiredAt.Equal(t0) {
		t.Fatalf("cooldown moved LastFiredAt: %+v", stateAfter.LastFiredAt)
	}
	news, okNews := stateAfter.Evidence["news"]
	confirmEvidence, okConfirm := stateAfter.Evidence["confirm"]
	if !okNews || !okConfirm || news.MaxPos != 1.5 || news.MaxNeg != 0.3 || confirmEvidence.MaxPos != 0.5 {
		t.Fatalf("cooldown dropped absorbed evidence: %+v %+v", stateAfter.Evidence, stateAfter)
	}
	if sm.SaveCount() != saves+2 {
		t.Fatalf("each cooldown ingest must commit the absorbed evidence: saves=%d", sm.SaveCount()-saves)
	}
}

func testNeuronRevokeStopsEmit(t *testing.T) {
	t.Parallel()
	spy := &neuronPublicationSpy{}
	h := memNeuron(spy, nil, probeNeuronConfig(0))
	sm, actor := h.State(neuronID), h.GetOrCreate(neuronID)
	requireEmptyNeuron(t, sm)
	t0 := neuronBaseTime()
	seed, err := actor.IngestEvidence(t.Context(), neuronIngestRequest("seed", "alpha", 0.3, t0))
	requireNeuronSuccess(t, err)
	if seed.Kind != domain.NeuronDecisionNone {
		t.Fatalf("seed signal fired early: %+v", seed)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))

	resp, err := actor.Revoke(t.Context(), actors.NeuronRevokeReq{NewAuthzEpoch: 5, LogicalNow: t0.Add(time.Minute)})
	requireNeuronSuccess(t, err)
	if !resp.Revoked || resp.AuthzEpoch != 5 {
		t.Fatalf("revoke response = %+v, want revoked at epoch 5", resp)
	}
	envRevoked, stateRevoked := readNeuron(t, sm)
	wantRevoked := actors.NeuronControl{Revoked: true, LastActionFired: false, EvidenceRecorded: true}
	if envRevoked.Control != wantRevoked || len(envRevoked.Outbox) != 0 || len(spy.snapshot()) != 0 {
		t.Fatalf("revoke changed control or emitted: %+v publications=%d", envRevoked, len(spy.snapshot()))
	}
	if !stateRevoked.Revoked || stateRevoked.AuthzEpoch != 5 || stateRevoked.Evidence["alpha"].MaxPos != 0.3 {
		t.Fatalf("revoke did not persist evidence and epoch: %+v", stateRevoked)
	}

	bomb, err := actor.IngestEvidence(t.Context(), neuronIngestRequest("bomb", "bomb", 100, t0.Add(2*time.Minute)))
	requireNeuronSuccess(t, err)
	if bomb.Kind != domain.NeuronDecisionRevoked {
		t.Fatalf("revoked neuron returned %+v, want revoked decision", bomb)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))
	envBomb, stateBomb := readNeuron(t, sm)
	if len(envBomb.Outbox) != 0 || envBomb.NextOutboxSeq != 0 || len(spy.snapshot()) != 0 ||
		envBomb.Control.Revoked != true || envBomb.Control.LastActionFired != false {
		t.Fatalf("revoked neuron emitted or changed control: env=%+v publications=%d", envBomb, len(spy.snapshot()))
	}
	if !stateBomb.Revoked || stateBomb.Evidence["bomb"].MaxPos != 100 {
		t.Fatalf("revoked neuron dropped high-weight evidence: %+v", stateBomb)
	}

	beforeEnv, beforeState := readNeuron(t, sm)
	saves, flushes := sm.SaveCount(), sm.FlushCount()
	_, err = actor.Revoke(t.Context(), actors.NeuronRevokeReq{NewAuthzEpoch: 3, LogicalNow: t0.Add(3 * time.Minute)})
	if err == nil || !strings.Contains(err.Error(), "authz epoch must not regress") {
		t.Fatalf("epoch regression returned %v, want authz epoch regression error", err)
	}
	afterEnv, afterState := readNeuron(t, sm)
	if !reflect.DeepEqual(afterEnv, beforeEnv) || !reflect.DeepEqual(afterState, beforeState) ||
		sm.SaveCount() != saves || sm.FlushCount() != flushes {
		t.Fatalf("rejected epoch regression mutated state: before=%+v %+v after=%+v %+v", beforeEnv, beforeState, afterEnv, afterState)
	}

	resp, err = actor.Revoke(t.Context(), actors.NeuronRevokeReq{NewAuthzEpoch: 5, LogicalNow: t0.Add(4 * time.Minute)})
	requireNeuronSuccess(t, err)
	if !resp.Revoked || resp.AuthzEpoch != 5 {
		t.Fatalf("idempotent revoke response = %+v", resp)
	}
	idemEnv, idemState := readNeuron(t, sm)
	if idemEnv.Control.Revoked != true || idemEnv.Control.LastActionFired != false || len(idemEnv.Outbox) != 0 || !idemState.Revoked {
		t.Fatalf("idempotent revoke disturbed revoked state: %+v %+v", idemEnv, idemState)
	}
}

func testNeuronFailedSaveRollsBackBothKeys(t *testing.T) {
	t.Parallel()
	spy := &neuronPublicationSpy{}
	h := memNeuron(spy, nil, probeNeuronConfig(0))
	sm, actor := h.State(neuronID), h.GetOrCreate(neuronID)
	requireEmptyNeuron(t, sm)
	t0 := neuronBaseTime()
	seed, err := actor.IngestEvidence(t.Context(), neuronIngestRequest("seed", "alpha", 0.3, t0))
	requireNeuronSuccess(t, err)
	if seed.Kind != domain.NeuronDecisionNone {
		t.Fatalf("seed signal fired early: %+v", seed)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))
	beforeEnv, beforeState := readNeuron(t, sm)
	saves, flushes := sm.SaveCount(), sm.FlushCount()
	fault := errors.New("injected NeuronActor State.Save failure")
	sm.FailNextSave(fault)
	fireReq := neuronIngestRequest("fire", "alpha", 2.0, t0.Add(time.Minute))
	if _, err := actor.IngestEvidence(t.Context(), fireReq); !errors.Is(err, fault) ||
		sm.SaveCount() != saves+1 || sm.FlushCount() != flushes+1 || len(spy.snapshot()) != 0 {
		t.Fatalf("failed turn: err=%v saves=%d flushes=%d publications=%d",
			err, sm.SaveCount()-saves, sm.FlushCount()-flushes, len(spy.snapshot()))
	}
	afterEnv, afterState := readNeuron(t, sm)
	if !reflect.DeepEqual(afterEnv, beforeEnv) || !reflect.DeepEqual(afterState, beforeState) {
		t.Fatalf("dirty state after rollback: before=%+v %+v; after=%+v %+v", beforeEnv, beforeState, afterEnv, afterState)
	}
	got, err := actor.IngestEvidence(t.Context(), fireReq)
	requireNeuronSuccess(t, err)
	if got.Kind != domain.NeuronDecisionFire {
		t.Fatalf("retry did not fire: %+v", got)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))
	env, state := readNeuron(t, sm)
	head := requireNeuronHead(t, env, fireReq)
	if head.Seq != 1 || len(spy.snapshot()) != 1 || state.Evidence["alpha"].MaxPos != 2.0 ||
		state.LastFiredAt == nil || !state.LastFiredAt.Equal(fireReq.LogicalNow) {
		t.Fatalf("retry did not commit evidence, timestamp and outbox: head=%+v state=%+v", head, state)
	}
}

func testNeuronFirePrecheckNoStagingPollution(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		mutate      func(*actors.NeuronIngestReq)
		wantErrPart string
	}{
		{"blank_downstream", func(req *actors.NeuronIngestReq) { req.DownstreamID = " " }, "downstream_id"},
		{"blank_operation", func(req *actors.NeuronIngestReq) { req.OperationID = " " }, "operation_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spy := &neuronPublicationSpy{}
			h := memNeuron(spy, nil, probeNeuronConfig(0))
			sm, actor := h.State(neuronID), h.GetOrCreate(neuronID)
			requireEmptyNeuron(t, sm)
			t0 := neuronBaseTime()
			seed, err := actor.IngestEvidence(t.Context(), neuronIngestRequest("seed", "alpha", 0.3, t0))
			requireNeuronSuccess(t, err)
			if seed.Kind != domain.NeuronDecisionNone {
				t.Fatalf("seed signal fired early: %+v", seed)
			}
			requireNeuronSuccess(t, sm.Flush(t.Context()))
			beforeEnv, beforeState := readNeuron(t, sm)
			saves, flushes := sm.SaveCount(), sm.FlushCount()
			badReq := neuronIngestRequest("fire", "alpha", 2.0, t0.Add(time.Minute))
			tc.mutate(&badReq)
			_, err = actor.IngestEvidence(t.Context(), badReq)
			if err == nil || !strings.Contains(err.Error(), tc.wantErrPart) {
				t.Fatalf("bad fire route returned %v, want error containing %q", err, tc.wantErrPart)
			}
			afterEnv, afterState := readNeuron(t, sm)
			if !reflect.DeepEqual(afterEnv, beforeEnv) || !reflect.DeepEqual(afterState, beforeState) ||
				sm.SaveCount() != saves || sm.FlushCount() != flushes || len(spy.snapshot()) != 0 {
				t.Fatalf("rejected fire route polluted state: before=%+v %+v after=%+v %+v saves=%d flushes=%d",
					beforeEnv, beforeState, afterEnv, afterState, sm.SaveCount()-saves, sm.FlushCount()-flushes)
			}
			goodReq := neuronIngestRequest("fire", "alpha", 2.0, t0.Add(time.Minute))
			got, err := actor.IngestEvidence(t.Context(), goodReq)
			requireNeuronSuccess(t, err)
			if got.Kind != domain.NeuronDecisionFire {
				t.Fatalf("corrected fire request did not fire: %+v", got)
			}
			requireNeuronSuccess(t, sm.Flush(t.Context()))
			env, state := readNeuron(t, sm)
			head := requireNeuronHead(t, env, goodReq)
			if head.Seq != 1 || len(spy.snapshot()) != 1 || state.Evidence["alpha"].MaxPos != 2.0 {
				t.Fatalf("corrected retry lost the fire: head=%+v state=%+v publications=%d", head, state, len(spy.snapshot()))
			}
		})
	}
}

func testNeuronBurstLimitNoPollution(t *testing.T) {
	t.Parallel()
	spy := &neuronPublicationSpy{}
	h := memNeuron(spy, nil, probeNeuronConfig(0))
	sm, actor := h.State(neuronID), h.GetOrCreate(neuronID)
	requireEmptyNeuron(t, sm)
	t0 := neuronBaseTime()
	for i, key := range []string{"k1", "k2"} {
		got, err := actor.IngestEvidence(t.Context(), neuronIngestRequest(fmt.Sprintf("fire-%d", i+1), key, 2.0, t0.Add(time.Duration(i)*time.Minute)))
		requireNeuronSuccess(t, err)
		if got.Kind != domain.NeuronDecisionFire {
			t.Fatalf("burst fire %d did not fire: %+v", i+1, got)
		}
		requireNeuronSuccess(t, sm.Flush(t.Context()))
	}
	beforeEnv, beforeState := readNeuron(t, sm)
	if len(beforeEnv.Outbox) != 2 || beforeEnv.Control.PendingBurst != 2 {
		t.Fatalf("burst baseline = %+v, want two pending outbox messages and PendingBurst 2", beforeEnv)
	}
	saves, flushes := sm.SaveCount(), sm.FlushCount()
	third := neuronIngestRequest("fire-3", "k3", 2.0, t0.Add(2*time.Minute))
	if _, err := actor.IngestEvidence(t.Context(), third); !errors.Is(err, actorrt.ErrPreconditionFailed) {
		t.Fatalf("third fire during full burst returned %v, want ErrPreconditionFailed", err)
	}
	afterEnv, afterState := readNeuron(t, sm)
	if !reflect.DeepEqual(afterEnv, beforeEnv) || !reflect.DeepEqual(afterState, beforeState) ||
		sm.SaveCount() != saves || sm.FlushCount() != flushes {
		t.Fatalf("burst rejection polluted state: before=%+v %+v after=%+v %+v", beforeEnv, beforeState, afterEnv, afterState)
	}
	for _, head := range beforeEnv.Outbox {
		ackNeuronHead(t, actor, head)
	}
	drained, _ := readNeuron(t, sm)
	if len(drained.Outbox) != 0 {
		t.Fatalf("ACKs did not drain the two-item burst: %+v", drained)
	}
	got, err := actor.IngestEvidence(t.Context(), third)
	requireNeuronSuccess(t, err)
	if got.Kind != domain.NeuronDecisionFire {
		t.Fatalf("retry after drain did not fire: %+v", got)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))
	env, state := readNeuron(t, sm)
	head := requireNeuronHead(t, env, third)
	if head.Seq != 3 || env.Control.PendingBurst != 1 || state.Evidence["k3"].MaxPos != 2.0 {
		t.Fatalf("retry after drain did not commit the third fire: head=%+v env=%+v state=%+v", head, env, state)
	}
}

func testNeuronSQLiteColdRestart(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "neuron.sqlite")
	t0 := neuronBaseTime()
	fireReq := neuronIngestRequest(`sqlite/"新闻"`, "news", 1.5, t0)
	envBefore, stateBefore := writeAndCloseNeuron(t, path, fireReq)

	store := openNeuronStore(t, path)
	defer closeNeuronStore(t, store)
	sm, err := store.StateManager("neuron", neuronID)
	requireNeuronSuccess(t, err)
	envAfter, stateAfter := readNeuron(t, sm)
	if !reflect.DeepEqual(envAfter, envBefore) || !reflect.DeepEqual(stateAfter, stateBefore) {
		t.Fatalf("SQLite lost data across restart: before=%+v %+v; after=%+v %+v", envBefore, stateBefore, envAfter, stateAfter)
	}
	if stateAfter.LastFiredAt == nil || !stateAfter.LastFiredAt.Equal(t0) ||
		stateAfter.Evidence["news"].MaxPos != 1.5 || !stateAfter.Revoked || stateAfter.AuthzEpoch != 7 || len(envAfter.Outbox) != 1 {
		t.Fatalf("SQLite restart missing evidence, LastFiredAt, Revoked or pending outbox: env=%+v state=%+v", envAfter, stateAfter)
	}
	sibling, err := store.StateManager("reflex", neuronID)
	requireNeuronSuccess(t, err)
	var other string
	requireNeuronSuccess(t, sibling.Get(t.Context(), neuron.KeyNeuronDomainState, &other))
	if other != "other actor" {
		t.Fatalf("same ID and state key in the reflex namespace were overwritten: %q", other)
	}

	spy := &neuronPublicationSpy{}
	actor := newNeuron(neuronID, sm, spy, nil, probeNeuronConfig(0))
	post := neuronIngestRequest("post-restart", "post-restart", 10.0, t0.Add(2*time.Minute))
	got, err := actor.IngestEvidence(t.Context(), post)
	requireNeuronSuccess(t, err)
	if got.Kind != domain.NeuronDecisionRevoked {
		t.Fatalf("restarted revoked neuron returned %+v, want revoked decision", got)
	}
	requireNeuronSuccess(t, sm.Flush(t.Context()))
	envPost, statePost := readNeuron(t, sm)
	if len(envPost.Outbox) != 1 || !reflect.DeepEqual(envPost.Outbox, envBefore.Outbox) ||
		envPost.NextOutboxSeq != envBefore.NextOutboxSeq || envPost.Control.Revoked != true || envPost.Control.LastActionFired != false {
		t.Fatalf("revoked neuron emitted or disturbed the pending outbox after restart: %+v", envPost)
	}
	for _, published := range spy.snapshot() {
		if published.Seq != 1 || published.OperationID != envBefore.Outbox[0].OperationID {
			t.Fatalf("restart published a new message instead of retrying the pending head: %+v", published)
		}
	}
	if statePost.Evidence["post-restart"].MaxPos != 10.0 || statePost.LastFiredAt == nil || !statePost.LastFiredAt.Equal(t0) ||
		!statePost.Revoked || statePost.AuthzEpoch != 7 {
		t.Fatalf("post-restart ingest lost evidence, timestamp or revoke epoch: %+v", statePost)
	}

	ackNeuronHead(t, actor, envBefore.Outbox[0])
	drained, _ := readNeuron(t, sm)
	if len(drained.Outbox) != 0 {
		t.Fatalf("restart ACK did not drain pending outbox: %+v", drained)
	}
	_, err = actor.Revoke(t.Context(), actors.NeuronRevokeReq{NewAuthzEpoch: 6, LogicalNow: t0.Add(3 * time.Minute)})
	if err == nil || !strings.Contains(err.Error(), "authz epoch must not regress") {
		t.Fatalf("post-restart epoch regression returned %v", err)
	}
	afterRegress, afterRegressState := readNeuron(t, sm)
	if !reflect.DeepEqual(afterRegress, drained) || !reflect.DeepEqual(afterRegressState, statePost) {
		t.Fatalf("post-restart epoch regression mutated state: before=%+v %+v after=%+v %+v", drained, statePost, afterRegress, afterRegressState)
	}
}

func writeAndCloseNeuron(t *testing.T, path string, fireReq actors.NeuronIngestReq) (neuronEnvelope, domain.NeuronState) {
	t.Helper()
	store := openNeuronStore(t, path)
	defer closeNeuronStore(t, store)
	other, err := store.StateManager("reflex", neuronID)
	requireNeuronSuccess(t, err)
	requireNeuronSuccess(t, other.Set(t.Context(), neuron.KeyNeuronDomainState, "other actor"))
	requireNeuronSuccess(t, other.Save(t.Context()))
	sm, err := store.StateManager("neuron", neuronID)
	requireNeuronSuccess(t, err)
	requireEmptyNeuron(t, sm)
	actor := newNeuron(neuronID, sm, &neuronPublicationSpy{}, nil, probeNeuronConfig(0))

	payload, err := json.Marshal(fireReq)
	requireNeuronSuccess(t, err)
	raw, err := actor.Invoke(t.Context(), "IngestEvidence", payload)
	requireNeuronSuccess(t, err)
	var decision domain.NeuronDecision
	requireNeuronSuccess(t, json.Unmarshal(raw, &decision))
	if decision.Kind != domain.NeuronDecisionFire {
		t.Fatalf("SQLite fixture fire via JSON produced %+v", decision)
	}
	revokeResp, err := actor.Revoke(t.Context(), actors.NeuronRevokeReq{
		NewAuthzEpoch: 7,
		LogicalNow:    fireReq.LogicalNow.Add(time.Minute),
	})
	requireNeuronSuccess(t, err)
	if !revokeResp.Revoked || revokeResp.AuthzEpoch != 7 {
		t.Fatalf("SQLite fixture revoke produced %+v", revokeResp)
	}
	env, state := readNeuron(t, sm)
	head := requireNeuronHead(t, env, fireReq)
	wantCtrl := actors.NeuronControl{Revoked: true, InCooldown: true, LastActionFired: false, EvidenceRecorded: true, PendingBurst: 1}
	if env.Control != wantCtrl || len(env.Outbox) != 1 || head.Seq != 1 ||
		!state.Revoked || state.AuthzEpoch != 7 || state.LastFiredAt == nil || !state.LastFiredAt.Equal(fireReq.LogicalNow) ||
		state.Evidence["news"].MaxPos != 1.5 {
		t.Fatalf("SQLite baseline is missing control, evidence, timestamp, revoke or pending outbox: %+v %+v", env, state)
	}
	return env, state
}

func openNeuronStore(t *testing.T, path string) *local.SQLiteStore {
	t.Helper()
	store, err := local.OpenSQLiteStore(t.Context(), path)
	requireNeuronSuccess(t, err)
	return store
}

func closeNeuronStore(t *testing.T, store *local.SQLiteStore) {
	t.Helper()
	requireNeuronSuccess(t, store.Close())
}

type neuronEnvelope = actorrt.PersistedEnvelope[actors.NeuronControl, struct{}]

func memNeuron(pub protocol.Publisher, fallback actorrt.FallbackHandler, cfg domain.NeuronConfig) *actorrt.MemHarness[*neuron.NeuronActor] {
	return actorrt.NewMemHarness(func(id string, state *actorrt.MemStateManager) *neuron.NeuronActor {
		return newNeuron(id, state, pub, fallback, cfg)
	})
}

func newNeuron(id string, state actorrt.StateManager, pub protocol.Publisher, fallback actorrt.FallbackHandler, cfg domain.NeuronConfig) *neuron.NeuronActor {
	return neuron.NewNeuronActor(id, neuron.NeuronActorConfig{
		State:             state,
		Publisher:         pub,
		Fallback:          fallback,
		Reminders:         &actorrt.MemReminderScheduler{},
		Domain:            neuron.NeuronDomainAdapter{State: state, Config: cfg},
		SkipUnchangedSave: false,
	})
}

func probeNeuronConfig(mute time.Duration) domain.NeuronConfig {
	return domain.NeuronConfig{Threshold: 1.0, CooldownMuteFor: mute, MaxEvidenceEntries: 64, TopK: 4}
}

func neuronBaseTime() time.Time { return time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC) }

func neuronIngestRequest(op, key string, weight float64, at time.Time) actors.NeuronIngestReq {
	return actors.NeuronIngestReq{
		Input:        domain.EvidenceInput{EvidenceKey: key, Weight: weight, AnchorAt: at, Source: "probe"},
		LogicalNow:   at,
		DownstreamID: reflexID,
		OperationID:  op,
	}
}

func requireNeuronSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func requireEmptyNeuron(t *testing.T, state actorrt.StateManager) {
	t.Helper()
	for _, key := range []string{actorrt.KeyActorEnvelope, neuron.KeyNeuronDomainState} {
		var raw json.RawMessage
		if err := state.Get(t.Context(), key, &raw); !errors.Is(err, actorrt.ErrStateNotFound) {
			t.Fatalf("fixture key %q should be absent; value=%s err=%v", key, raw, err)
		}
	}
}

func readNeuron(t *testing.T, state actorrt.StateManager) (neuronEnvelope, domain.NeuronState) {
	t.Helper()
	var env neuronEnvelope
	var facts domain.NeuronState
	requireNeuronSuccess(t, state.Get(t.Context(), actorrt.KeyActorEnvelope, &env))
	requireNeuronSuccess(t, state.Get(t.Context(), neuron.KeyNeuronDomainState, &facts))
	return env, facts
}

func requireNeuronHead(t *testing.T, env neuronEnvelope, req actors.NeuronIngestReq) protocol.OutboxEnvelope {
	t.Helper()
	if len(env.Outbox) != 1 {
		t.Fatalf("outbox = %+v, want exactly one message", env.Outbox)
	}
	head := env.Outbox[0]
	if err := head.Validate(); err != nil || head.OperationID != req.OperationID || head.Seq != env.NextOutboxSeq ||
		head.SourceActorType != "neuron" || head.SourceActorID != neuronID || head.Boundary != protocol.BoundaryNeuronToReflex ||
		head.TargetActorType != "reflex" || head.TargetActorID != req.DownstreamID || head.TargetMethod != "EvaluateAndDispatch" {
		t.Fatalf("incorrect persisted outbox head: %+v (validation: %v)", head, err)
	}
	return head
}

func ackNeuronHead(t *testing.T, actor *neuron.NeuronActor, head protocol.OutboxEnvelope) {
	t.Helper()
	advanced, err := actor.AckOutbox(t.Context(), relay.AckOutboxRequest{Seq: head.Seq, Verdict: protocol.AckOK})
	requireNeuronSuccess(t, err)
	if !advanced {
		t.Fatalf("AckOutbox did not remove message %d", head.Seq)
	}
}
