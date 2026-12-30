package replay

import (
	"errors"
	"io"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

var errReplayPending = errors.New("replay: pending implementation")

// StreamRecordKind identifies the operation on a JSONL line.
type StreamRecordKind string

const (
	RecordEvent  StreamRecordKind = "event"
	RecordTick   StreamRecordKind = "tick"
	RecordRevoke StreamRecordKind = "revoke"
)

// StreamRecord is an event or a logical control operation.
type StreamRecord struct {
	SeqNo      uint64                  `json:"-"`
	Kind       StreamRecordKind        `json:"kind"`
	LogicalNow *time.Time              `json:"logical_now,omitempty"`
	AdvanceMS  int64                   `json:"advance_ms,omitempty"`
	Event      *protocol.EventEnvelope `json:"event,omitempty"`
	AuthzEpoch uint64                  `json:"authz_epoch,omitempty"`
}

// LoadStream reads replay records from JSONL.
func LoadStream(_ io.Reader) ([]StreamRecord, error) { return nil, errReplayPending }
