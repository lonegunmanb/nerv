package plugin

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
)

const defaultMaxTrackedOps = 8192

var (
	markerIDPattern   = regexp.MustCompile(`^[a-zA-Z0-9:._-]{1,128}$`)
	markerPairPattern = regexp.MustCompile(`<!-- nerv:origin=([a-zA-Z0-9:._-]+) nerv:op=([a-zA-Z0-9:._-]+) -->`)
)

type Marker struct {
	OriginID    string
	OperationID string
}

func validateMarkerID(id string) error {
	if !markerIDPattern.MatchString(id) || strings.Contains(id, "--") {
		return fmt.Errorf("plugin: invalid marker ID %q", id)
	}
	return nil
}

func FormatMarkers(originID, operationID string) (string, error) {
	if err := validateMarkerID(originID); err != nil {
		return "", err
	}
	if err := validateMarkerID(operationID); err != nil {
		return "", err
	}
	return fmt.Sprintf("<!-- nerv:origin=%s nerv:op=%s -->", originID, operationID), nil
}

func ExtractMarkers(body string) (originID, operationID string, ok bool) {
	markers := ExtractAllMarkers(body)
	if len(markers) == 0 {
		return "", "", false
	}
	return markers[0].OriginID, markers[0].OperationID, true
}

func ExtractAllMarkers(body string) []Marker {
	matches := markerPairPattern.FindAllStringSubmatch(body, -1)
	markers := make([]Marker, 0, len(matches))
	for _, match := range matches {
		originID, operationID := match[1], match[2]
		if validateMarkerID(originID) != nil || validateMarkerID(operationID) != nil {
			continue
		}
		markers = append(markers, Marker{OriginID: originID, OperationID: operationID})
	}
	return markers
}

type EchoGuardOptions struct {
	OriginID         string
	TrustedSenderIDs []string
	MaxTrackedOps    int
}

// EchoGuard tracks recently emitted operation IDs so a bot can recognize its
// own echoed output. Its zero value is ready for use: it trusts no senders and
// applies the default tracking capacity when an operation is recorded.
type EchoGuard struct {
	mu             sync.Mutex
	originID       string
	trustedSenders map[string]struct{}
	maxTrackedOps  int
	tracked        map[string]struct{}
	order          []string
}

func NewEchoGuard(opts EchoGuardOptions) (*EchoGuard, error) {
	maxTracked := opts.MaxTrackedOps
	if maxTracked < 0 {
		return nil, fmt.Errorf("plugin: max tracked operations must not be negative: %d", maxTracked)
	}
	if maxTracked == 0 {
		maxTracked = defaultMaxTrackedOps
	}
	if opts.OriginID != "" {
		if err := validateMarkerID(opts.OriginID); err != nil {
			return nil, err
		}
	}
	trusted := make(map[string]struct{}, len(opts.TrustedSenderIDs))
	for _, sender := range opts.TrustedSenderIDs {
		trimmed := strings.TrimSpace(sender)
		if trimmed == "" {
			continue
		}
		trusted[trimmed] = struct{}{}
	}
	return &EchoGuard{
		originID:       opts.OriginID,
		trustedSenders: trusted,
		maxTrackedOps:  maxTracked,
		tracked:        make(map[string]struct{}),
	}, nil
}

func (g *EchoGuard) RecordOperation(operationID string) error {
	if err := validateMarkerID(operationID); err != nil {
		return err
	}
	if g == nil {
		return errors.New("plugin: echo guard must not be nil")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.tracked == nil {
		g.tracked = make(map[string]struct{})
	}
	if g.maxTrackedOps == 0 {
		g.maxTrackedOps = defaultMaxTrackedOps
	}
	if _, exists := g.tracked[operationID]; exists {
		return nil
	}
	g.tracked[operationID] = struct{}{}
	g.order = append(g.order, operationID)
	for len(g.order) > g.maxTrackedOps {
		oldest := g.order[0]
		g.order = g.order[1:]
		delete(g.tracked, oldest)
	}
	return nil
}

func (g *EchoGuard) IsSelfEcho(senderID, body string) bool {
	if g == nil || senderID == "" {
		return false
	}
	if _, trusted := g.trustedSenders[senderID]; !trusted {
		return false
	}
	markers := ExtractAllMarkers(body)
	if len(markers) == 0 {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, marker := range markers {
		if _, recorded := g.tracked[marker.OperationID]; !recorded {
			continue
		}
		if g.originID == "" || marker.OriginID == g.originID {
			return true
		}
	}
	return false
}
