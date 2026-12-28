// Package protocol defines the envelopes exchanged across runtime boundaries.
package protocol

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	ClaimCheckThresholdBytes = 4096
	digestPrefix             = "sha256:"
	digestHexLength          = 64
)

type namedField struct {
	name  string
	value string
}

func requireNonBlank(field, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("protocol: %s must not be blank", field)
	}
	return nil
}

func ValidateDigest(digest string) error {
	if !strings.HasPrefix(digest, digestPrefix) {
		return fmt.Errorf("protocol: digest %q must use sha256: prefix", digest)
	}
	hexPart := digest[len(digestPrefix):]
	if len(hexPart) != digestHexLength {
		return fmt.Errorf("protocol: digest %q must contain exactly %d hex characters", digest, digestHexLength)
	}
	for i := 0; i < len(hexPart); i++ {
		if !isLowerHex(hexPart[i]) {
			return fmt.Errorf("protocol: digest %q must contain only lowercase hex characters", digest)
		}
	}
	return nil
}

func isLowerHex(char byte) bool {
	return (char >= '0' && char <= '9') || (char >= 'a' && char <= 'f')
}

type EventEnvelope struct {
	EventID      string     `json:"event_id"`
	RootEventIDs []string   `json:"root_event_ids"`
	EvidenceKey  string     `json:"evidence_key,omitempty"`
	OccurredAt   *time.Time `json:"occurred_at,omitempty"`
	ObservedAt   time.Time  `json:"observed_at"`
	IngestedAt   time.Time  `json:"ingested_at,omitzero"`
	SignalType   string     `json:"signal_type"`
	SignalName   string     `json:"signal_name"`
	ResourceKey  string     `json:"resource_key"`
	Payload      []byte     `json:"payload"`
	PayloadRef   string     `json:"payload_ref,omitempty"`
}

func (e EventEnvelope) Validate() error {
	for _, field := range []namedField{
		{"event_id", e.EventID},
		{"signal_type", e.SignalType},
		{"signal_name", e.SignalName},
		{"resource_key", e.ResourceKey},
	} {
		if err := requireNonBlank(field.name, field.value); err != nil {
			return err
		}
	}
	if e.ObservedAt.IsZero() {
		return errors.New("protocol: observed_at must not be zero")
	}
	if err := validateRootEventIDs(e.RootEventIDs); err != nil {
		return err
	}
	return validateEventPayload(e.Payload, e.PayloadRef)
}

func validateRootEventIDs(ids []string) error {
	if len(ids) == 0 {
		return errors.New("protocol: root_event_ids must not be empty")
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if strings.TrimSpace(id) == "" {
			return errors.New("protocol: root_event_ids must not contain blank IDs")
		}
		if _, exists := seen[id]; exists {
			return fmt.Errorf("protocol: root_event_ids contains duplicate ID %q", id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

func validateEventPayload(payload []byte, payloadRef string) error {
	if len(payload) == 0 && strings.TrimSpace(payloadRef) == "" {
		return errors.New("protocol: payload and payload_ref cannot both be empty")
	}
	if len(payload) > ClaimCheckThresholdBytes {
		return fmt.Errorf("protocol: inline payload exceeds %d bytes", ClaimCheckThresholdBytes)
	}
	if payloadRef != "" {
		return ValidateDigest(payloadRef)
	}
	return nil
}

func (e EventEnvelope) EffectiveEvidenceKey() (string, error) {
	if strings.TrimSpace(e.EvidenceKey) != "" {
		return e.EvidenceKey, nil
	}
	switch len(e.RootEventIDs) {
	case 0:
		return "", errors.New("protocol: evidence key requires root_event_ids or explicit evidence_key")
	case 1:
		if strings.TrimSpace(e.RootEventIDs[0]) == "" {
			return "", errors.New("protocol: root_event_ids must not contain blank IDs")
		}
		return e.RootEventIDs[0], nil
	default:
		return "", errors.New("protocol: multiple root_event_ids require an explicit evidence_key")
	}
}

type CausalEnvelope struct {
	ResourceKey      string `json:"resource_key"`
	EventID          string `json:"event_id"`
	OperationID      string `json:"operation_id"`
	PlanRevision     string `json:"plan_revision"`
	SnapshotRevision uint64 `json:"snapshot_revision"`
	AuthzEpoch       uint64 `json:"authz_epoch"`
}

func (c CausalEnvelope) Validate() error {
	for _, field := range []namedField{
		{"resource_key", c.ResourceKey},
		{"event_id", c.EventID},
		{"operation_id", c.OperationID},
		{"plan_revision", c.PlanRevision},
	} {
		if err := requireNonBlank(field.name, field.value); err != nil {
			return err
		}
	}
	if c.AuthzEpoch == 0 {
		return errors.New("protocol: authz_epoch must be greater than zero")
	}
	return nil
}
