// Package tlcrunner exposes developer-only TLC verification and proof caching.
package tlcrunner

import "errors"

var errNotImplemented = errors.New("tlcrunner: pending implementation in next worker")

type ProofLock struct {
	Version int                       `json:"version"`
	Models  map[string]ProofLockEntry `json:"models"`
}

type ProofLockEntry struct {
	Fingerprint    string `json:"fingerprint"`
	DistinctStates int64  `json:"distinct_states"`
	VerifiedAt     string `json:"verified_at"`
}

func ComputeFingerprint(_, _ []byte, _ string, _ bool) string { return "" }

func LoadProofLock(_ string) (*ProofLock, error) { return nil, errNotImplemented }

func SaveProofLock(_ string, _ *ProofLock) error { return errNotImplemented }

func CheckProofLock(_ *ProofLock, _, _ string) bool { return false }
