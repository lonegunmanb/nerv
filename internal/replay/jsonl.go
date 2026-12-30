package replay

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const maxStreamLineBytes = 1 << 20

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
func LoadStream(r io.Reader) ([]StreamRecord, error) {
	if r == nil {
		return nil, errors.New("replay: stream reader must not be nil")
	}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 4096), maxStreamLineBytes)

	records := make([]StreamRecord, 0)
	var lastLogicalNow *time.Time
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		line := scanner.Bytes()
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		rec, err := decodeStreamRecord(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		if rec.LogicalNow != nil {
			logicalNow := rec.LogicalNow.UTC()
			if lastLogicalNow != nil && logicalNow.Before(*lastLogicalNow) {
				return nil, fmt.Errorf("line %d: logical_now %s regresses behind %s", lineNo, logicalNow.Format(time.RFC3339Nano), lastLogicalNow.Format(time.RFC3339Nano))
			}
			rec.LogicalNow = &logicalNow
			lastLogicalNow = &logicalNow
		}
		if err := validateStreamRecord(rec); err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		rec.SeqNo = uint64(len(records) + 1)
		records = append(records, rec)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("line %d: %w", lineNo+1, err)
	}
	return records, nil
}

func decodeStreamRecord(line []byte) (StreamRecord, error) {
	var rec StreamRecord
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&rec); err != nil {
		return StreamRecord{}, err
	}
	offset := decoder.InputOffset()
	if len(bytes.TrimSpace(line[offset:])) != 0 {
		return StreamRecord{}, errors.New("replay: trailing JSON value after stream record")
	}
	return rec, nil
}

func validateStreamRecord(rec StreamRecord) error {
	switch rec.Kind {
	case RecordEvent:
		if rec.Event == nil {
			return errors.New("replay: event record requires event")
		}
		if err := rec.Event.Validate(); err != nil {
			return fmt.Errorf("replay: invalid event: %w", err)
		}
	case RecordTick:
		if rec.AdvanceMS < 0 {
			return fmt.Errorf("replay: tick advance_ms %d must not be negative", rec.AdvanceMS)
		}
		if rec.AdvanceMS == 0 && rec.LogicalNow == nil {
			return errors.New("replay: tick record requires positive advance_ms or logical_now")
		}
	case RecordRevoke:
		if rec.AuthzEpoch == 0 {
			return errors.New("replay: revoke record requires authz_epoch greater than zero")
		}
	default:
		return fmt.Errorf("replay: unknown stream record kind %q", rec.Kind)
	}
	return nil
}
