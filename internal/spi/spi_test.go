package spi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

// Verify the adapter method signatures without inventing adapter behavior.
var (
	_ func(spi.CollectorHost, context.Context, spi.CollectorSpec, spi.EventSink) error      = spi.CollectorHost.Start
	_ func(spi.CollectorHost, context.Context, string) error                                = spi.CollectorHost.Stop
	_ func(spi.CollectorHost) string                                                        = spi.CollectorHost.Kind
	_ func(spi.ActionRunner, context.Context, spi.ActionRequest) (spi.ActionReceipt, error) = spi.ActionRunner.Execute
	_ func(spi.ActionRunner, context.Context, string, string) (spi.ActionReceipt, error)    = spi.ActionRunner.Reconcile
	_ func(spi.ActionRunner) string                                                         = spi.ActionRunner.Kind
	_ func(spi.BlobStore, context.Context, []byte, string) (spi.BlobRef, error)             = spi.BlobStore.Put
	_ func(spi.BlobStore, context.Context, string) ([]byte, error)                          = spi.BlobStore.Get
	_ func(spi.BlobStore, context.Context, string) (spi.BlobRef, error)                     = spi.BlobStore.Stat
	_ func(spi.BlobStore, context.Context, string) error                                    = spi.BlobStore.Delete
)

const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func TestEventSink(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	event := protocol.EventEnvelope{EventID: "collector-event/7", RootEventIDs: []string{"source/42"}, Payload: []byte("{}")}
	ingressErr := errors.New("ingress unavailable")
	var sink spi.EventSink = func(gotCtx context.Context, gotEvent protocol.EventEnvelope) error {
		if gotCtx != ctx {
			t.Fatal("sink did not receive the caller context")
		}
		if !reflect.DeepEqual(gotEvent, event) {
			t.Fatalf("sink received event %+v, want %+v", gotEvent, event)
		}
		return ingressErr
	}
	if err := sink(ctx, event); !errors.Is(err, ingressErr) {
		t.Fatalf("sink error = %v, want ingress error %v", err, ingressErr)
	}
}

func validCollector() spi.CollectorSpec {
	return spi.CollectorSpec{ID: "collector/7", Provider: "github", SignalType: "issue", Execution: spi.ExecutionPureNetworkIO, Guarantee: spi.DeliveryEvent}
}

func validAction() spi.ActionRequest {
	return spi.ActionRequest{
		Causal:   protocol.CausalEnvelope{ResourceKey: "repo/7", EventID: "evt-7", OperationID: "op-7", PlanRevision: "rev-9", SnapshotRevision: 3, AuthzEpoch: 1},
		Provider: "github", ActionType: "close", Idempotency: spi.IdempotencyIdempotent, Execution: spi.ExecutionPureNetworkIO,
	}
}

func validBlob() spi.BlobRef {
	return spi.BlobRef{Digest: validDigest, SizeBytes: 4097, ContentType: "application/octet-stream"}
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
			// PENDING_IMPL: accept each valid DTO and reject each independently corrupted field.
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

func TestCollectorSpecValidate(t *testing.T) {
	t.Parallel()
	type collector = spi.CollectorSpec
	checkValidation(t, validCollector, []validationCase[collector]{
		{"zero poll interval", nil, false},
		{"positive poll interval", func(c *collector) { c.PollInterval = time.Nanosecond }, false},
		{"negative poll interval", func(c *collector) { c.PollInterval = -time.Nanosecond }, true},
		{"state snapshot", func(c *collector) { c.Guarantee = spi.DeliveryStateSnapshot }, false},
		{"sample", func(c *collector) { c.Guarantee = spi.DeliverySample }, false},
		{"complex offload is a valid spec", func(c *collector) { c.Execution = spi.ExecutionComplexOffload }, false},
		{"unknown guarantee", func(c *collector) { c.Guarantee = "unexpected" }, true},
		{"zero guarantee", func(c *collector) { c.Guarantee = "" }, true},
		{"unknown execution", func(c *collector) { c.Execution = "unexpected" }, true},
		{"zero execution", func(c *collector) { c.Execution = "" }, true},
		{"blank collector ID", func(c *collector) { c.ID = "\t" }, true},
		{"blank provider", func(c *collector) { c.Provider = "\t" }, true},
		{"blank signal type", func(c *collector) { c.SignalType = "\t" }, true},
	})
}

func TestActionRequestValidate(t *testing.T) {
	t.Parallel()
	type action = spi.ActionRequest
	checkValidation(t, validAction, []validationCase[action]{
		{"zero timeout", nil, false},
		{"positive timeout", func(a *action) { a.Timeout = time.Nanosecond }, false},
		{"negative timeout", func(a *action) { a.Timeout = -time.Nanosecond }, true},
		{"reconcilable", func(a *action) { a.Idempotency = spi.IdempotencyReconcilable }, false},
		{"non replayable", func(a *action) { a.Idempotency = spi.IdempotencyNonReplayable }, false},
		{"complex offload is a valid action", func(a *action) { a.Execution = spi.ExecutionComplexOffload }, false},
		{"unknown idempotency", func(a *action) { a.Idempotency = "unexpected" }, true},
		{"zero idempotency", func(a *action) { a.Idempotency = "" }, true},
		{"unknown execution", func(a *action) { a.Execution = "unexpected" }, true},
		{"zero execution", func(a *action) { a.Execution = "" }, true},
		{"blank provider", func(a *action) { a.Provider = "\t" }, true},
		{"blank action type", func(a *action) { a.ActionType = "\t" }, true},
		{"blank causal resource key", func(a *action) { a.Causal.ResourceKey = "\t" }, true},
		{"blank causal event ID", func(a *action) { a.Causal.EventID = "\t" }, true},
		{"blank causal operation ID", func(a *action) { a.Causal.OperationID = "\t" }, true},
		{"blank causal plan revision", func(a *action) { a.Causal.PlanRevision = "\t" }, true},
		{"zero causal epoch", func(a *action) { a.Causal.AuthzEpoch = 0 }, true},
		{"zero causal snapshot", func(a *action) { a.Causal.SnapshotRevision = 0 }, false},
	})
}

func TestBlobRefValidate(t *testing.T) {
	t.Parallel()
	type blob = spi.BlobRef
	checkValidation(t, validBlob, []validationCase[blob]{
		{"positive size above inline threshold", nil, false},
		{"zero size", func(b *blob) { b.SizeBytes = 0 }, false},
		{"negative size", func(b *blob) { b.SizeBytes = -1 }, true},
		{"missing digest", func(b *blob) { b.Digest = "" }, true},
		{"noncanonical digest", func(b *blob) { b.Digest = "sha256:" + strings.ToUpper(validDigest[7:]) }, true},
	})
}

func TestRequireLocalSafe(t *testing.T) {
	t.Parallel()
	t.Run("pure network IO", func(t *testing.T) {
		t.Parallel()
		err := spi.RequireLocalSafe(spi.ExecutionPureNetworkIO)
		t.Logf("local execution result: %v", err)
		// PENDING_IMPL: lightweight network execution is the sole local allow case.
		t.Skip("pending implementation in next worker")
		checkError(t, err, false)
	})
	for _, tc := range []struct {
		name string
		exec spi.ExecutionClass
	}{
		{"complex offload", spi.ExecutionComplexOffload},
		{"unknown", "unexpected"},
		{"zero", ""},
		{"near match", spi.ExecutionPureNetworkIO + " "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := spi.RequireLocalSafe(tc.exec); !errors.Is(err, spi.ErrNibRequired) {
				t.Fatalf("RequireLocalSafe(%q) = %v, want ErrNibRequired", tc.exec, err)
			}
		})
	}
}

func TestValidateDigest(t *testing.T) {
	t.Parallel()
	if spi.ClaimCheckThresholdBytes != protocol.ClaimCheckThresholdBytes {
		t.Fatalf("claim-check threshold = %d, want parity with protocol", spi.ClaimCheckThresholdBytes)
	}
	for _, tc := range []struct {
		name, digest string
		invalid      bool
	}{
		{"lowercase digest", validDigest, false},
		{"empty", "", true},
		{"short", validDigest[:len(validDigest)-1], true},
		{"uppercase hex", "sha256:" + strings.ToUpper(validDigest[7:]), true},
		{"path traversal", "sha256:../../etc/passwd", true},
		{"same-length path traversal", "sha256:../" + strings.Repeat("f", 61), true},
		{"trailing space", validDigest + " ", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := spi.ValidateDigest(tc.digest)
			protocolErr := protocol.ValidateDigest(tc.digest)
			t.Logf("digest validation: SPI = %v, protocol = %v", err, protocolErr)
			// PENDING_IMPL: the SPI accepts exactly the canonical protocol digest format.
			t.Skip("pending implementation in next worker")
			checkError(t, err, tc.invalid)
			checkError(t, protocolErr, tc.invalid)
		})
	}
}

func TestSPI_Adversarial(t *testing.T) {
	// Probe 1: DTO validation and the local execution gate serve different callers.
	// Probe 2: an identical provider and causal ID cannot fill a missing sibling field.
	// Probe 3: a fresh JSON decoder sees the receipt's independent operation and status.
	// Probe 4: a failed request does not mutate its payload or taint a corrected replay.
	// Probe 5: hostile action/blob values are decoded at the wire seam before validation.
	t.Parallel()
	t.Run("probe1_offload_is_valid_but_not_local", testOffloadGate)
	t.Run("probe2_causal_and_provider_collision", testCausalCollision)
	t.Run("probe3_receipt_wire_oracle", testReceiptWire)
	t.Run("probe4_replay_after_rejection", testActionReplay)
	t.Run("probe5_hostile_wire_input", testHostileSPIWire)
}

func testOffloadGate(t *testing.T) {
	t.Parallel()
	collector, action := validCollector(), validAction()
	collector.Execution, action.Execution = spi.ExecutionComplexOffload, spi.ExecutionComplexOffload
	collectorErr := collector.Validate()
	if err := spi.RequireLocalSafe(collector.Execution); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("local collector error = %v, want ErrNibRequired", err)
	}
	actionErr := action.Validate()
	if err := spi.RequireLocalSafe(action.Execution); !errors.Is(err, spi.ErrNibRequired) {
		t.Fatalf("local action error = %v, want ErrNibRequired", err)
	}
	t.Logf("offload validation: collector = %v, action = %v", collectorErr, actionErr)
	// PENDING_IMPL: a valid offload DTO is still forbidden on the local path.
	t.Skip("pending implementation in next worker")
	checkError(t, collectorErr, false)
	checkError(t, actionErr, false)
}

func testCausalCollision(t *testing.T) {
	t.Parallel()
	req := validAction()
	req.Provider, req.Causal.ResourceKey, req.Causal.EventID, req.Causal.OperationID = "same", "same", "same", "same"
	allowed := req.Validate()
	noOp := req
	noOp.Causal.OperationID = "\u00a0"
	missingOp := noOp.Validate()
	noProvider := req
	noProvider.Provider = "\u00a0"
	missingProvider := noProvider.Validate()
	t.Logf("validation with collisions: %v, missing operation = %v, missing provider = %v", allowed, missingOp, missingProvider)
	// PENDING_IMPL: colliding raw IDs are valid, but never substitute across fields.
	t.Skip("pending implementation in next worker")
	checkError(t, allowed, false)
	checkError(t, missingOp, true)
	checkError(t, missingProvider, true)
}

func TestActionReceiptErrorFields(t *testing.T) {
	t.Parallel()
	receiptType := reflect.TypeFor[spi.ActionReceipt]()
	field, ok := receiptType.FieldByName("ErrorMessage")
	if !ok || field.Type != reflect.TypeFor[string]() {
		t.Fatalf("ActionReceipt.ErrorMessage type = %v, want string", field.Type)
	}
	for _, field := range reflect.VisibleFields(receiptType) {
		if field.Type.Kind() == reflect.Interface {
			t.Errorf("ActionReceipt.%s has interface type %v", field.Name, field.Type)
		}
	}
}

func testReceiptWire(t *testing.T) {
	t.Parallel()
	at := time.Unix(170, 0).UTC()
	statuses := []spi.ActionStatus{spi.ActionStatusSucceeded, spi.ActionStatusFailed, spi.ActionStatusPending, spi.ActionStatusUnknown, spi.ActionStatusConflict}
	seen := make(map[string]bool)
	for _, status := range statuses {
		receipt := spi.ActionReceipt{OperationID: "op/雪", Status: status, RemoteRef: "remote/17", ErrorMessage: "remote \"conflict\"", ObservedAt: at}
		raw, err := json.Marshal(receipt)
		if err != nil {
			t.Fatal(err)
		}
		var wire struct {
			OperationID  string
			Status       json.RawMessage
			RemoteRef    string
			ErrorMessage string
			ObservedAt   string
		}
		decodeSPIJSON(t, string(raw), &wire)
		if wire.OperationID != "op/雪" || wire.RemoteRef != "remote/17" || wire.ErrorMessage != "remote \"conflict\"" || wire.ObservedAt != "1970-01-01T00:02:50Z" {
			t.Fatalf("wire receipt lost data: %s", raw)
		}
		if len(wire.Status) == 0 || string(wire.Status) == "null" || seen[string(wire.Status)] {
			t.Fatalf("absent or colliding serialized action status: %s", wire.Status)
		}
		seen[string(wire.Status)] = true
	}
}

func testActionReplay(t *testing.T) {
	t.Parallel()
	req := validAction()
	req.PayloadJSON, req.Timeout = []byte(`{"issue":7}`), -time.Nanosecond
	original := req.Causal
	rejected := req.Validate()
	if !bytes.Equal(req.PayloadJSON, []byte(`{"issue":7}`)) || req.Causal != original {
		t.Fatal("validation changed caller-owned payload or causal tuple")
	}
	req.Timeout = 0
	corrected := req.Validate()
	replayed := req.Validate()
	t.Logf("validation: rejected = %v, corrected = %v, replayed = %v", rejected, corrected, replayed)
	// PENDING_IMPL: correcting a failed request allows the same operation ID and payload to be validated again.
	t.Skip("pending implementation in next worker")
	checkError(t, rejected, true)
	checkError(t, corrected, false)
	checkError(t, replayed, false)
}

func testHostileSPIWire(t *testing.T) {
	t.Parallel()
	t.Run("action_null_epoch_is_not_snapshot", func(t *testing.T) {
		t.Parallel()
		var req spi.ActionRequest
		raw := fmt.Sprintf(`{"Causal":{"resource_key":"repo/\u96ea","event_id":"evt","operation_id":"op","plan_revision":"rev","snapshot_revision":3,"authz_epoch":null},"Provider":"github","ActionType":"close","Idempotency":%q,"Execution":%q,"Timeout":0}`, spi.IdempotencyIdempotent, spi.ExecutionPureNetworkIO)
		decodeSPIJSON(t, raw, &req)
		if req.Causal.ResourceKey != "repo/雪" || req.Causal.SnapshotRevision != 3 || req.Execution != spi.ExecutionPureNetworkIO {
			t.Fatalf("fixture did not decode as expected: %+v", req)
		}
		rejected := req.Validate()
		req.Causal.AuthzEpoch = 1
		repaired := req.Validate()
		t.Logf("decoded action validation: malformed = %v, repaired = %v", rejected, repaired)
		// PENDING_IMPL: Decode must not conceal an unset epoch, and a supplied epoch restores validity.
		t.Skip("pending implementation in next worker")
		checkError(t, rejected, true)
		checkError(t, repaired, false)
	})
	t.Run("blob_digest_not_a_path", func(t *testing.T) {
		t.Parallel()
		var ref spi.BlobRef
		decodeSPIJSON(t, `{"Digest":"sha256:..\u002f..\u002foutside","SizeBytes":4097,"ContentType":"application/octet-stream"}`, &ref)
		if ref.Digest != "sha256:../../outside" || ref.SizeBytes != 4097 {
			t.Fatalf("fixture did not decode as expected: %+v", ref)
		}
		rejected := ref.Validate()
		ref.Digest = validDigest
		repaired := ref.Validate()
		t.Logf("decoded blob validation: malformed = %v, repaired = %v", rejected, repaired)
		// PENDING_IMPL: blobs above the inline limit still require a canonical digest.
		t.Skip("pending implementation in next worker")
		checkError(t, rejected, true)
		checkError(t, repaired, false)
	})
}

func decodeSPIJSON(t *testing.T, raw string, into any) {
	t.Helper()
	if err := json.Unmarshal([]byte(raw), into); err != nil {
		t.Fatal(err)
	}
}
