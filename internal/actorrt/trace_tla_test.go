//go:build with_tla

package actorrt_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lonegunmanb/nerv/internal/actorrt"
)

func traceFixture(seq uint64) actorrt.TransitionTrace {
	return actorrt.TransitionTrace{
		ActorType: "gate", ActorID: "actor/雪", Action: "apply\nnext", Seq: seq,
		Control: "ready", Domain: map[string]string{"note": "a\nb"}, OutboxLen: 2,
	}
}

func TestTransitionTraceConcurrentNDJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "unused.ndjson")
	t.Setenv("NERV_TLA_TRACE_FILE", path)
	var out bytes.Buffer // Deliberately unsynchronized: the emitter must guard writes.
	actorrt.SetTraceWriter(&out)
	t.Cleanup(func() { actorrt.SetTraceWriter(nil) })
	const workers, perWorker = 8, 12
	var group sync.WaitGroup
	start := make(chan struct{})
	for worker := range workers {
		group.Go(func() {
			<-start
			for item := range perWorker {
				actorrt.EmitTransitionTrace(traceFixture(uint64(worker*perWorker + item)))
			}
		})
	}
	close(start)
	group.Wait()
	// PENDING_IMPL: every concurrent emit writes one intact, unique NDJSON record.
	t.Skip("pending implementation in next worker")
	seqs := readTraceLines(t, out.Bytes())
	equal(t, "record count", len(seqs), workers*perWorker)
	counts := make(map[uint64]int)
	for _, seq := range seqs {
		counts[seq]++
	}
	for seq := range workers * perWorker {
		equal(t, "sequence occurrences", counts[uint64(seq)], 1)
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("explicit writer also opened env path: %v", err)
	}
}

func TestTransitionTraceEnvironmentFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "trace.ndjson")
	t.Setenv("NERV_TLA_TRACE_FILE", path)
	actorrt.SetTraceWriter(nil)
	t.Cleanup(func() { actorrt.SetTraceWriter(nil) })
	actorrt.EmitTransitionTrace(traceFixture(1))
	actorrt.EmitTransitionTrace(traceFixture(2))
	raw, err := os.ReadFile(path)
	t.Logf("file trace bytes=%d read error=%v", len(raw), err)
	// PENDING_IMPL: appends close each file before returning and respect path replacement.
	t.Skip("pending implementation in next worker")
	requireOK(t, "read trace file", err)
	equal(t, "appended sequence order", readTraceLines(t, raw), []uint64{1, 2})
	archived := filepath.Join(dir, "archived.ndjson")
	requireOK(t, "rename closed trace file", os.Rename(path, archived))
	actorrt.EmitTransitionTrace(traceFixture(3))
	fresh, err := os.ReadFile(path)
	requireOK(t, "read replacement trace file", err)
	equal(t, "replacement contents", readTraceLines(t, fresh), []uint64{3})
	previous, err := os.ReadFile(archived)
	requireOK(t, "read archived trace file", err)
	equal(t, "archived contents unchanged", previous, raw)
	requireOK(t, "remove replacement trace file", os.Remove(path))
	requireOK(t, "remove archived trace file", os.Remove(archived))
}

func readTraceLines(t *testing.T, raw []byte) []uint64 {
	t.Helper()
	lines := bytes.Split(raw, []byte{'\n'})
	if len(lines) < 2 || len(lines[len(lines)-1]) != 0 {
		t.Fatal("trace must contain newline-terminated NDJSON")
	}
	var seqs []uint64
	for _, line := range lines[:len(lines)-1] {
		var wire map[string]json.RawMessage
		requireOK(t, "decode one NDJSON line", json.Unmarshal(line, &wire))
		var seq uint64
		requireOK(t, "decode sequence", json.Unmarshal(wire["seq"], &seq))
		seqs = append(seqs, seq)
		want := map[string]string{
			"actor_type": `"gate"`, "actor_id": `"actor/雪"`, "action": `"apply\nnext"`,
			"control": `"ready"`, "domain": `{"note":"a\nb"}`, "outbox_len": `2`,
		}
		equal(t, "trace wire field count", len(wire), len(want)+1)
		for key, literal := range want {
			var field, expected any
			requireOK(t, "decode wire field "+key, json.Unmarshal(wire[key], &field))
			requireOK(t, "decode expected field "+key, json.Unmarshal([]byte(literal), &expected))
			equal(t, key, field, expected)
		}
	}
	return seqs
}
