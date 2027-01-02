package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

const maxNibIngressBodyBytes = 4 << 20

var (
	// ErrNibIngressUnauthorized rejects missing, malformed, or unknown scoped
	// collector ingress tokens.
	ErrNibIngressUnauthorized = errors.New("server: nib ingress unauthorized")
	// ErrNibIngressInvalid rejects malformed collector ingress batches.
	ErrNibIngressInvalid = errors.New("server: nib ingress invalid batch")
)

// NibIngressHandler authenticates and delivers one remote collector batch.
// It intentionally exposes no nib package types.
type NibIngressHandler interface {
	HandleIngressBatch(ctx context.Context, collectorID, bearerToken string, events []protocol.EventEnvelope) error
}

type nibIngressPayload struct {
	Events []protocol.EventEnvelope `json:"events"`
}

func (s *Server) handleNibIngress(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.cfg.NibIngress == nil {
		http.Error(w, "nib ingress unavailable", http.StatusServiceUnavailable)
		return
	}
	collectorID := strings.TrimSpace(r.PathValue("collector_id"))
	if collectorID == "" {
		http.Error(w, "collector_id is required", http.StatusBadRequest)
		return
	}
	token, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	payload, err := decodeNibIngressPayload(w, r)
	if err != nil {
		writeNibIngressDecodeError(w, err)
		return
	}
	if payload.Events == nil {
		http.Error(w, "invalid batch", http.StatusBadRequest)
		return
	}
	if err := s.cfg.NibIngress.HandleIngressBatch(r.Context(), collectorID, token, payload.Events); err != nil {
		switch {
		case errors.Is(err, ErrNibIngressUnauthorized):
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		case errors.Is(err, ErrNibIngressInvalid):
			http.Error(w, "invalid batch", http.StatusBadRequest)
		default:
			http.Error(w, "ingress delivery failed", http.StatusBadGateway)
		}
		return
	}
	w.WriteHeader(http.StatusOK)
}

func decodeNibIngressPayload(w http.ResponseWriter, r *http.Request) (nibIngressPayload, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxNibIngressBodyBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	var payload nibIngressPayload
	if err := decoder.Decode(&payload); err != nil {
		return nibIngressPayload{}, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return nibIngressPayload{}, errors.New("nib ingress batch must contain a single JSON value")
		}
		return nibIngressPayload{}, err
	}
	return payload, nil
}

func writeNibIngressDecodeError(w http.ResponseWriter, err error) {
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		http.Error(w, "batch too large", http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, "invalid batch", http.StatusBadRequest)
}

func bearerToken(header string) (string, bool) {
	fields := strings.Fields(header)
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") || fields[1] == "" {
		return "", false
	}
	return fields[1], true
}
