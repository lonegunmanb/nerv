// Package tlcrunner exposes developer-only TLC verification and proof caching.
package tlcrunner

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const proofLockVersion = 1

// ProofLock is the persisted v1 proofs.lock.json document.
type ProofLock struct {
	Version int                       `json:"version"`
	Models  map[string]ProofLockEntry `json:"models"`
}

// ProofLockEntry records one verified model's fingerprint and TLC state count.
type ProofLockEntry struct {
	Fingerprint    string `json:"fingerprint"`
	DistinctStates int64  `json:"distinct_states"`
	VerifiedAt     string `json:"verified_at"`
}

// ComputeFingerprint hashes LF-normalized TLA/CFG inputs plus the toolchain pin and deadlock mode.
func ComputeFingerprint(tlaBytes, cfgBytes []byte, toolchainID string, checkDeadlock bool) string {
	hasher := sha256.New()
	writeFingerprintField(hasher, []byte(toolchainID))
	if checkDeadlock {
		writeFingerprintField(hasher, []byte("deadlock:true"))
	} else {
		writeFingerprintField(hasher, []byte("deadlock:false"))
	}
	writeFingerprintField(hasher, normalizeLineEndings(tlaBytes))
	writeFingerprintField(hasher, normalizeLineEndings(cfgBytes))
	return "sha256:" + hex.EncodeToString(hasher.Sum(nil))
}

func writeFingerprintField(hasher interface{ Write([]byte) (int, error) }, data []byte) {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(data)))
	_, _ = hasher.Write(length[:])
	_, _ = hasher.Write(data)
}

func normalizeLineEndings(data []byte) []byte {
	return bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n"))
}

// LoadProofLock reads path, returning an empty v1 lock when the file does not exist.
func LoadProofLock(path string) (*ProofLock, error) {
	//nolint:gosec // G304: the proof lock path is supplied by the caller from the workspace.
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &ProofLock{Version: proofLockVersion, Models: map[string]ProofLockEntry{}}, nil
		}
		return nil, fmt.Errorf("read proof lock %s: %w", path, err)
	}
	var lock ProofLock
	if err := json.Unmarshal(data, &lock); err != nil {
		return nil, fmt.Errorf("decode proof lock %s: %w", path, err)
	}
	if lock.Version != proofLockVersion {
		return nil, fmt.Errorf("proof lock %s: unsupported version %d (want %d)", path, lock.Version, proofLockVersion)
	}
	if lock.Models == nil {
		lock.Models = map[string]ProofLockEntry{}
	}
	return &lock, nil
}

// ReplaceFileFunc atomically publishes a staged file over its destination.
type ReplaceFileFunc func(stagedPath, destinationPath string) error

// SaveProofLock atomically publishes lock as indented v1 JSON with a trailing newline.
func SaveProofLock(path string, lock *ProofLock) error {
	return SaveProofLockWithReplace(path, lock, nil)
}

// SaveProofLockWithReplace publishes lock using replace; nil uses os.Rename.
// The existing destination remains in place until the single replacement succeeds.
func SaveProofLockWithReplace(path string, lock *ProofLock, replace ReplaceFileFunc) error {
	if lock == nil {
		return errors.New("save proof lock: nil lock")
	}
	payload := *lock
	if payload.Version == 0 {
		payload.Version = proofLockVersion
	}
	if payload.Version != proofLockVersion {
		return fmt.Errorf("save proof lock %s: unsupported version %d (want %d)", path, payload.Version, proofLockVersion)
	}
	if payload.Models == nil {
		payload.Models = map[string]ProofLockEntry{}
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("encode proof lock %s: %w", path, err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: tool directories follow the standard 0755 workspace layout.
		return fmt.Errorf("create proof lock directory %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".proofs-lock-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary proof lock in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	published := false
	defer func() {
		if !published {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write temporary proof lock %s: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary proof lock %s: %w", tmpPath, err)
	}
	if replace == nil {
		replace = os.Rename
	}
	if err := replace(tmpPath, path); err != nil {
		return fmt.Errorf("publish proof lock %s: %w", path, err)
	}
	published = true
	return nil
}

// CheckProofLock reports whether lock holds a nonempty matching fingerprint for modelName.
func CheckProofLock(lock *ProofLock, modelName, fingerprint string) bool {
	if lock == nil || fingerprint == "" {
		return false
	}
	entry, ok := lock.Models[modelName]
	return ok && entry.Fingerprint == fingerprint
}
