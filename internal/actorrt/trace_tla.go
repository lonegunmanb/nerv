//go:build with_tla

package actorrt

import (
	"encoding/json"
	"io"
	"os"
	"sync"
)

const traceFileEnv = "NERV_TLA_TRACE_FILE"

var (
	traceMu     sync.Mutex
	traceWriter io.Writer
)

func SetTraceWriter(w io.Writer) {
	traceMu.Lock()
	defer traceMu.Unlock()
	traceWriter = w
}

func EmitTransitionTrace(trace TransitionTrace) {
	line, err := json.Marshal(trace)
	if err != nil {
		return
	}
	line = append(line, '\n')
	traceMu.Lock()
	defer traceMu.Unlock()
	if traceWriter != nil {
		_, _ = traceWriter.Write(line)
		return
	}
	path := os.Getenv(traceFileEnv)
	if path == "" {
		return
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) //nolint:gosec // NERV_TLA_TRACE_FILE is an explicit test trace sink.
	if err != nil {
		return
	}
	_, _ = file.Write(line)
	_ = file.Close()
}
