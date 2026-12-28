package domain

import (
	"errors"
	"log/slog"
	"net/netip"
	"net/url"
	"time"
)

var ErrInvalid = errors.New("invalid input")
var _ = State{}

type State struct {
	entries map[string]int
	values  []string
}

func (s State) Count(key string) int { return s.entries[key] + len(s.values) }

type Service struct {
	logger *slog.Logger
	limit  int
	nested struct{ label string }
}

func (s *Service) Limit() int                { return s.limit }
func Parse(raw string) (*url.URL, error)     { return url.Parse(raw) }
func Address(raw string) (netip.Addr, error) { return netip.ParseAddr(raw) }

func WithinWindow(observed time.Time) bool {
	cutoff := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	return observed.Add(time.Minute).Before(cutoff)
}
