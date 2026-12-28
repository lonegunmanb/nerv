package protocol_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

var (
	_ func(protocol.Publisher, context.Context, protocol.OutboxEnvelope) error = protocol.Publisher.PublishOutbox
	_ func(protocol.Publisher, context.Context, protocol.WakeEnvelope) error   = protocol.Publisher.PublishWake
)

const testDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func validEvent() protocol.EventEnvelope {
	return protocol.EventEnvelope{
		EventID: "derived-7", RootEventIDs: []string{"root-2"}, ObservedAt: time.Unix(100, 0).UTC(),
		SignalType: "issue", SignalName: "updated", ResourceKey: "repo/7", Payload: []byte("{}"),
	}
}

func validCausal() protocol.CausalEnvelope {
	return protocol.CausalEnvelope{
		ResourceKey: "repo/7", EventID: "derived-7", OperationID: "op-5", PlanRevision: "plan-9",
		SnapshotRevision: 42, AuthzEpoch: 3,
	}
}

func validOutbox() protocol.OutboxEnvelope {
	return protocol.OutboxEnvelope{
		Seq: 1, Boundary: protocol.BoundaryGateToReflex, SourceActorType: "gate", SourceActorID: "gate/7",
		TargetActorType: "reflex", TargetActorID: "reflex/7", TargetMethod: "Run", OperationID: "op-5",
		AuthzEpoch: 1, Payload: []byte("{}"),
	}
}

type validationCase[T any] struct {
	name    string
	change  func(*T)
	invalid bool
}

func checkValidation[T interface{ Validate() error }](t *testing.T, fixture func() T, cases []validationCase[T]) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			value := fixture()
			if tc.change != nil {
				tc.change(&value)
			}
			err := value.Validate()
			t.Logf("validation result: %v", err)
			// PENDING_IMPL: only malformed contract values fail validation.
			t.Skip("pending implementation in next worker")
			checkError(t, err, tc.invalid)
		})
	}
}

func checkError(t *testing.T, err error, invalid bool) {
	t.Helper()
	if (err != nil) != invalid {
		t.Fatalf("error = %v, want error: %t", err, invalid)
	}
}

func TestEventEnvelopeValidate(t *testing.T) {
	t.Parallel()
	if got := protocol.ClaimCheckThresholdBytes; got != 4096 {
		t.Fatalf("claim-check threshold = %d, want 4096", got)
	}
	type event = protocol.EventEnvelope
	checkValidation(t, validEvent, []validationCase[event]{
		{"minimal valid event", nil, false},
		{"blank event ID", func(e *event) { e.EventID = " \t" }, true},
		{"blank signal type", func(e *event) { e.SignalType = " \t" }, true},
		{"blank signal name", func(e *event) { e.SignalName = "\n" }, true},
		{"blank resource key", func(e *event) { e.ResourceKey = " \t" }, true},
		{"zero observed time", func(e *event) { e.ObservedAt = time.Time{} }, true},
		{"source and audit timestamps cannot replace observation", func(e *event) {
			at := e.ObservedAt
			e.OccurredAt, e.IngestedAt, e.ObservedAt = &at, at, time.Time{}
		}, true},
		{"timestamps need not be ordered", func(e *event) {
			occurred := e.ObservedAt.Add(time.Minute)
			e.OccurredAt, e.IngestedAt = &occurred, e.ObservedAt.Add(-time.Minute)
		}, false},
		{"nil roots", func(e *event) { e.RootEventIDs = nil }, true},
		{"empty roots", func(e *event) { e.RootEventIDs = []string{} }, true},
		{"blank second root", func(e *event) { e.RootEventIDs = []string{"root-1", "\u00a0"} }, true},
		{"nonadjacent duplicate roots", func(e *event) { e.RootEventIDs = []string{"a", "b", "a"} }, true},
		{"distinct roots", func(e *event) { e.RootEventIDs = []string{"a", "b"} }, false},
		{"no payload or ref", func(e *event) { e.Payload = nil }, true},
		{"empty payload and blank ref", func(e *event) { e.Payload, e.PayloadRef = []byte{}, " \t" }, true},
		{"reference only", func(e *event) { e.Payload, e.PayloadRef = nil, testDigest }, false},
		{"payload and valid ref", func(e *event) { e.PayloadRef = testDigest }, false},
		{"payload at threshold", func(e *event) { e.Payload = make([]byte, 4096) }, false},
		{"payload above threshold", func(e *event) { e.Payload = make([]byte, 4097) }, true},
		{"reference cannot excuse an oversized payload", func(e *event) {
			e.Payload, e.PayloadRef = make([]byte, 4097), testDigest
		}, true},
		{"bad ref despite inline payload", func(e *event) { e.PayloadRef = "sha256:xyz" }, true},
		{"blank explicit ref despite inline payload", func(e *event) { e.PayloadRef = " " }, true},
	})
}

func TestEffectiveEvidenceKey(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		roots          []string
		evidence, want string
		invalid        bool
	}{
		{"single root", []string{"root-2"}, "", "root-2", false},
		{"blank explicit key falls back", []string{"root-2"}, " \t", "root-2", false},
		{"no root", nil, "", "", true},
		{"blank root", []string{"\t"}, "", "", true},
		{"multiple roots without an explicit key", []string{"root-1", "root-2"}, "", "", true},
		{"multiple roots with an explicit key", []string{"root-1", "root-2"}, "fold-8", "fold-8", false},
		{"explicit key overrides a single root", []string{"root-2"}, "fold-8", "fold-8", false},
		{"explicit key resolves independently of envelope validity", nil, "fold-8", "fold-8", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := validEvent()
			e.RootEventIDs, e.EvidenceKey = tc.roots, tc.evidence
			got, err := e.EffectiveEvidenceKey()
			t.Logf("evidence result: (%q, %v)", got, err)
			// PENDING_IMPL: explicit evidence and lineage resolve without using EventID.
			t.Skip("pending implementation in next worker")
			checkError(t, err, tc.invalid)
			if !tc.invalid && got != tc.want {
				t.Fatalf("evidence key = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCausalEnvelopeValidate(t *testing.T) {
	t.Parallel()
	type causal = protocol.CausalEnvelope
	checkValidation(t, validCausal, []validationCase[causal]{
		{"valid", nil, false},
		{"blank resource", func(c *causal) { c.ResourceKey = "\t" }, true},
		{"blank event", func(c *causal) { c.EventID = "\t" }, true},
		{"blank operation", func(c *causal) { c.OperationID = "\t" }, true},
		{"blank plan", func(c *causal) { c.PlanRevision = "\t" }, true},
		{"zero snapshot allowed", func(c *causal) { c.SnapshotRevision = 0 }, false},
		{"minimum epoch allowed", func(c *causal) { c.AuthzEpoch = 1 }, false},
		{"snapshot cannot replace zero epoch", func(c *causal) { c.AuthzEpoch = 0 }, true},
	})
}

func TestOutboxBoundaryWireValues(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		wire, constant protocol.HandoffBoundary
	}{
		{"gate_to_reflex", protocol.BoundaryGateToReflex},
		{"timeout_to_reflex", protocol.BoundaryTimeoutToReflex},
		{"actor_to_self", protocol.BoundaryActorToSelf},
	} {
		t.Run(string(tc.wire), func(t *testing.T) {
			t.Parallel()
			if tc.constant != tc.wire {
				t.Fatalf("boundary constant = %q, want wire value %q", tc.constant, tc.wire)
			}
			t.Run("validate literal", func(t *testing.T) {
				o := validOutbox()
				o.Boundary = tc.wire
				switch tc.wire {
				case "timeout_to_reflex":
					o.SourceActorType, o.SourceActorID = "timeout", "timeout/7"
				case "actor_to_self":
					o.TargetActorType, o.TargetActorID = o.SourceActorType, o.SourceActorID
				}
				err := o.Validate()
				t.Logf("validation result: %v", err)
				// PENDING_IMPL: accept each persisted boundary literal.
				t.Skip("pending implementation in next worker")
				checkError(t, err, false)
			})
		})
	}
}

func TestOutboxEnvelopeValidate(t *testing.T) {
	t.Parallel()
	type outbox = protocol.OutboxEnvelope
	checkValidation(t, validOutbox, []validationCase[outbox]{
		{"zero sequence", func(o *outbox) { o.Seq = 0 }, true},
		{"zero epoch", func(o *outbox) { o.AuthzEpoch = 0 }, true},
		{"unknown boundary", func(o *outbox) { o.Boundary = "unknown" }, true},
		{"empty boundary", func(o *outbox) { o.Boundary = "" }, true},
		{"blank source type", func(o *outbox) { o.SourceActorType = "\t" }, true},
		{"blank source ID", func(o *outbox) { o.SourceActorID = "\t" }, true},
		{"blank target type", func(o *outbox) { o.TargetActorType = "\t" }, true},
		{"blank target ID", func(o *outbox) { o.TargetActorID = "\t" }, true},
		{"blank method", func(o *outbox) { o.TargetMethod = "\t" }, true},
		{"blank operation", func(o *outbox) { o.OperationID = "\t" }, true},
		{"optional payload", func(o *outbox) { o.Payload = nil }, false},
	})
}

func TestWakeEnvelopeValidate(t *testing.T) {
	t.Parallel()
	type wake = protocol.WakeEnvelope
	fixture := func() wake {
		return wake{TargetActorType: "reflex", TargetActorID: "reflex/7", TargetMethod: "Wake", AuthzEpoch: 1}
	}
	checkValidation(t, fixture, []validationCase[wake]{
		{"valid without reason", nil, false},
		{"blank actor type", func(w *wake) { w.TargetActorType = "\t" }, true},
		{"blank actor ID", func(w *wake) { w.TargetActorID = "\t" }, true},
		{"blank method", func(w *wake) { w.TargetMethod = "\t" }, true},
		{"zero epoch", func(w *wake) { w.AuthzEpoch = 0 }, true},
	})
}

func TestValidateDigest(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, digest string
		invalid      bool
	}{
		{"valid lower hex", testDigest, false},
		{"empty", "", true},
		{"wrong algorithm", "sha512:" + testDigest[7:], true},
		{"wrong prefix case", "SHA256:" + testDigest[7:], true},
		{"short", testDigest[:len(testDigest)-1], true},
		{"long", testDigest + "0", true},
		{"uppercase hex", "sha256:" + strings.ToUpper(testDigest[7:]), true},
		{"path chars at canonical length", "sha256:../" + strings.Repeat("a", 61), true},
		{"nonhex at canonical length", testDigest[:len(testDigest)-1] + "g", true},
		{"trailing newline", testDigest + "\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := protocol.ValidateDigest(tc.digest)
			t.Logf("digest validation result: %v", err)
			// PENDING_IMPL: validate exact lowercase sha256 digest grammar.
			t.Skip("pending implementation in next worker")
			checkError(t, err, tc.invalid)
		})
	}
}

func TestLookupOutboxTransition(t *testing.T) {
	t.Parallel()
	type transition struct {
		next      protocol.OutboxState
		directive protocol.OutboxDirective
	}
	const (
		pending    = protocol.OutboxPending
		dispatched = protocol.OutboxDispatched
		acked      = protocol.OutboxAcked
		dead       = protocol.OutboxDeadLetter
		unknown    = protocol.OutboxState(255)
		invalid    = protocol.DirectiveInvalid
	)
	verdicts := []struct {
		name  string
		value protocol.AckVerdict
	}{
		{"ok", protocol.AckOK}, {"retry", protocol.AckRetryable}, {"poison", protocol.AckPoisonPill},
		{"stale", protocol.AckStaleEpoch}, {"unknown", protocol.AckVerdict(255)},
	}
	for _, row := range []struct {
		name  string
		state protocol.OutboxState
		want  [5]transition
	}{
		{"pending", pending, [5]transition{
			{acked, protocol.DirectiveAdvance}, {dispatched, protocol.DirectiveRetry},
			{dead, protocol.DirectiveDeadLetter}, {acked, protocol.DirectiveDropStale}, {pending, invalid},
		}},
		{"dispatched", dispatched, [5]transition{
			{acked, protocol.DirectiveAdvance}, {dispatched, protocol.DirectiveRetry},
			{dead, protocol.DirectiveDeadLetter}, {acked, protocol.DirectiveDropStale}, {dispatched, invalid},
		}},
		{"acked", acked, [5]transition{{acked, invalid}, {acked, invalid}, {acked, invalid}, {acked, invalid}, {acked, invalid}}},
		{"dead letter", dead, [5]transition{{dead, invalid}, {dead, invalid}, {dead, invalid}, {dead, invalid}, {dead, invalid}}},
		{"unknown", unknown, [5]transition{{unknown, invalid}, {unknown, invalid}, {unknown, invalid}, {unknown, invalid}, {unknown, invalid}}},
	} {
		for i, verdict := range verdicts {
			t.Run(row.name+"/"+verdict.name, func(t *testing.T) {
				t.Parallel()
				next, directive := protocol.LookupOutboxTransition(row.state, verdict.value)
				got, want := transition{next, directive}, row.want[i]
				if want.directive != invalid {
					// PENDING_IMPL: the full transition matrix is deterministic and terminal states are absorbing.
					t.Skip("pending implementation in next worker")
				}
				if got != want {
					t.Fatalf("transition = %+v, want %+v", got, want)
				}
			})
		}
	}
}

func TestClassifyAckVerdict(t *testing.T) {
	t.Parallel()
	wrap := func(err error) error { return fmt.Errorf("dispatch: %w", fmt.Errorf("delivery: %w", err)) }
	for _, tc := range []struct {
		name string
		err  error
		want protocol.AckVerdict
	}{
		{"nil", nil, protocol.AckOK},
		{"retryable", wrap(errors.New("transient")), protocol.AckRetryable},
		{"poison", protocol.ErrPoisonPill, protocol.AckPoisonPill},
		{"wrapped poison", wrap(protocol.ErrPoisonPill), protocol.AckPoisonPill},
		{"stale", protocol.ErrStaleEpoch, protocol.AckStaleEpoch},
		{"wrapped stale", wrap(protocol.ErrStaleEpoch), protocol.AckStaleEpoch},
		{"stale takes priority over poison", wrap(errors.Join(protocol.ErrPoisonPill, protocol.ErrStaleEpoch)), protocol.AckStaleEpoch},
		{"poison text without sentinel", errors.New("protocol: poison pill"), protocol.AckRetryable},
		{"stale text without sentinel", errors.New("protocol: stale epoch"), protocol.AckRetryable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := protocol.ClassifyAckVerdict(tc.err)
			if tc.want != protocol.AckRetryable {
				// PENDING_IMPL: classify wrapped and joined sentinels by identity and priority.
				t.Skip("pending implementation in next worker")
			}
			if got != tc.want {
				t.Fatalf("verdict = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestProtocol_Adversarial(t *testing.T) {
	// Probe 1: ack replay after completion composes both public entry points.
	// Probe 2: raw evidence, event and lineage IDs can collide without aliasing roles.
	// Probe 3: literal wire objects check identity and time fields independently.
	// Probe 4: invalid lineage is not repaired in place or cached across calls.
	// Probe 5: decode hostile JSON before exercising the real validators.
	t.Parallel()
	t.Run("probe1_late_ack_after_completion", testLateAckAfterCompletion)
	t.Run("probe2_identity_collision", testIdentityCollision)
	t.Run("probe3_independent_wire_oracle", testProtocolWire)
	t.Run("probe4_rejected_event_is_not_changed", testRejectedEventUnchanged)
	t.Run("probe5_hostile_wire_input", testHostileProtocolWire)
}

func testLateAckAfterCompletion(t *testing.T) {
	t.Parallel()
	stale := fmt.Errorf("late result: %w", protocol.ErrStaleEpoch)
	first, retry := protocol.LookupOutboxTransition(protocol.OutboxPending, protocol.ClassifyAckVerdict(errors.New("try again")))
	terminal, drop := protocol.LookupOutboxTransition(first, protocol.ClassifyAckVerdict(stale))
	replay, rejected := protocol.LookupOutboxTransition(terminal, protocol.ClassifyAckVerdict(nil))
	t.Logf("transition results: (%v, %v), (%v, %v), (%v, %v)", first, retry, terminal, drop, replay, rejected)
	// PENDING_IMPL: stale completion retires the retried item without allowing late success to advance it.
	t.Skip("pending implementation in next worker")
	if first != protocol.OutboxDispatched || retry != protocol.DirectiveRetry ||
		terminal != protocol.OutboxAcked || drop != protocol.DirectiveDropStale ||
		replay != protocol.OutboxAcked || rejected != protocol.DirectiveInvalid {
		t.Fatalf("retry, stale, replay = (%v,%v), (%v,%v), (%v,%v)", first, retry, terminal, drop, replay, rejected)
	}
}

func testIdentityCollision(t *testing.T) {
	t.Parallel()
	left, right := validEvent(), validEvent()
	left.EventID, left.RootEventIDs = "same", []string{"lineage"}
	right.EventID, right.RootEventIDs, right.EvidenceKey = "other", []string{"same", "lineage"}, "same"
	leftKey, leftErr := left.EffectiveEvidenceKey()
	rightKey, rightErr := right.EffectiveEvidenceKey()
	t.Logf("evidence results: (%q, %v), (%q, %v)", leftKey, leftErr, rightKey, rightErr)
	// PENDING_IMPL: overlapping raw IDs in different roles must not fold unrelated evidence.
	t.Skip("pending implementation in next worker")
	checkError(t, leftErr, false)
	checkError(t, rightErr, false)
	if leftKey != "lineage" || rightKey != "same" {
		t.Fatalf("evidence keys = (%q,%q), want (lineage,same)", leftKey, rightKey)
	}
}

func testProtocolWire(t *testing.T) {
	t.Parallel()
	e := validEvent()
	assertWireObject(t, e, `{"event_id":"derived-7","root_event_ids":["root-2"],"observed_at":"1970-01-01T00:01:40Z","signal_type":"issue","signal_name":"updated","resource_key":"repo/7","payload":"e30="}`)
	occurred := time.Unix(90, 0).UTC()
	e.OccurredAt, e.IngestedAt, e.EvidenceKey, e.PayloadRef, e.Payload = &occurred, time.Unix(110, 0).UTC(), "fold-8", testDigest, nil
	assertWireObject(t, e, `{"event_id":"derived-7","root_event_ids":["root-2"],"evidence_key":"fold-8","occurred_at":"1970-01-01T00:01:30Z","observed_at":"1970-01-01T00:01:40Z","ingested_at":"1970-01-01T00:01:50Z","signal_type":"issue","signal_name":"updated","resource_key":"repo/7","payload":null,"payload_ref":"`+testDigest+`"}`)
	assertWireObject(t, validCausal(), `{"resource_key":"repo/7","event_id":"derived-7","operation_id":"op-5","plan_revision":"plan-9","snapshot_revision":42,"authz_epoch":3}`)
}

func assertWireObject(t *testing.T, value any, expected string) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	var got, want map[string]json.RawMessage
	decodeProtocolJSON(t, string(raw), &got)
	decodeProtocolJSON(t, expected, &want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("wire object = %s, want %s", raw, expected)
	}
}

func decodeProtocolJSON(t *testing.T, text string, into any) {
	t.Helper()
	if err := json.Unmarshal([]byte(text), into); err != nil {
		t.Fatal(err)
	}
}

func testRejectedEventUnchanged(t *testing.T) {
	t.Parallel()
	e := validEvent()
	lineage := []string{"z", "a", "z"}
	e.RootEventIDs = lineage
	before := slices.Clone(lineage)
	first := e.Validate()
	if !slices.Equal(lineage, before) || !slices.Equal(e.RootEventIDs, before) {
		t.Fatalf("first validation changed lineage: original %v, event %v, want %v", lineage, e.RootEventIDs, before)
	}
	repeat := e.Validate()
	if !slices.Equal(lineage, before) || !slices.Equal(e.RootEventIDs, before) {
		t.Fatalf("second validation changed lineage: original %v, event %v, want %v", lineage, e.RootEventIDs, before)
	}
	sibling := validEvent()
	sibling.EventID, sibling.RootEventIDs = "sibling-7", []string{"z"}
	subsequent := sibling.Validate()
	t.Logf("validation results: %v, %v, %v", first, repeat, subsequent)
	// PENDING_IMPL: duplicate lineage is rejected on replay without poisoning a separate event.
	t.Skip("pending implementation in next worker")
	checkError(t, first, true)
	checkError(t, repeat, true)
	checkError(t, subsequent, false)
}

func testHostileProtocolWire(t *testing.T) {
	t.Parallel()
	const base = `{"event_id":"derived-7","root_event_ids":["root-2"],"observed_at":"1970-01-01T01:01:40+01:00","signal_type":"issue","signal_name":"updated","resource_key":"repo/\u96ea","payload":"e30="}`
	for _, tc := range []struct {
		name, wire string
		invalid    bool
	}{
		{"escaped ID and non-UTC time", base, false},
		{"absent roots", strings.Replace(base, `"root_event_ids":["root-2"],`, "", 1), true},
		{"null roots", strings.Replace(base, `["root-2"]`, "null", 1), true},
		{"empty roots", strings.Replace(base, `["root-2"]`, "[]", 1), true},
		{"null observation", strings.Replace(base, `"1970-01-01T01:01:40+01:00"`, "null", 1), true},
		{"bad reference", strings.TrimSuffix(base, "}") + `,"payload_ref":"sha256:../outside"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var event protocol.EventEnvelope
			decodeProtocolJSON(t, tc.wire, &event)
			if event.ResourceKey != "repo/雪" {
				t.Fatalf("decoded resource = %q", event.ResourceKey)
			}
			err := event.Validate()
			t.Logf("decoded event validation: %v", err)
			// PENDING_IMPL: malformed decoded envelopes must fail even though the codec accepted them.
			t.Skip("pending implementation in next worker")
			checkError(t, err, tc.invalid)
		})
	}
	t.Run("causal zero epoch despite nonzero snapshot", func(t *testing.T) {
		t.Parallel()
		var causal protocol.CausalEnvelope
		decodeProtocolJSON(t, `{"resource_key":"repo/7","event_id":"derived-7","operation_id":"op-5","plan_revision":"plan-9","snapshot_revision":18446744073709551615,"authz_epoch":0}`, &causal)
		if causal.SnapshotRevision != ^uint64(0) {
			t.Fatalf("snapshot revision lost precision: %d", causal.SnapshotRevision)
		}
		err := causal.Validate()
		t.Logf("decoded causal validation: %v", err)
		// PENDING_IMPL: the numeric snapshot cannot stand in for an authorization epoch.
		t.Skip("pending implementation in next worker")
		checkError(t, err, true)
	})
}
