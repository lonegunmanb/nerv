package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	nibadapter "github.com/lonegunmanb/nerv/adapters/nib"
)

// EnvIngressSecretDir configures a protected shared directory visible to both
// the nerv control plane and nib workers. The control plane writes freshly
// generated collector ingress tokens there as 0600 files; workers resolve the
// returned SecretRef source name against the same directory through their
// FileSecretResolver or nib host secret backend.
const EnvIngressSecretDir = "NERV_INGRESS_SECRET_DIR" //nolint:gosec // G101: environment variable name, not a credential.

var ingressSecretSourcePattern = regexp.MustCompile(`^[A-Z0-9_]{3,64}$`)

// FileIngressSecretStore provisions and revokes scoped collector ingress tokens
// in a shared directory so workers can resolve them without ever receiving
// plaintext in task payloads.
type FileIngressSecretStore struct {
	dir string
	mu  sync.Mutex
}

var _ nibadapter.IngressSecretStore = (*FileIngressSecretStore)(nil)

// NewFileIngressSecretStore opens or creates a protected shared secret
// directory. Blank paths fail closed rather than reading the working directory.
func NewFileIngressSecretStore(dir string) (*FileIngressSecretStore, error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		return nil, errors.New("cli: ingress secret directory must not be blank")
	}
	if err := os.MkdirAll(trimmed, 0o700); err != nil { //nolint:gosec // G703: operator-configured protected secret directory.
		return nil, fmt.Errorf("cli: create ingress secret directory: %w", err)
	}
	info, err := os.Stat(trimmed) //nolint:gosec // G703: operator-configured protected secret directory.
	if err != nil {
		return nil, fmt.Errorf("cli: stat ingress secret directory: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("cli: ingress secret path %q is not a directory", trimmed)
	}
	return &FileIngressSecretStore{dir: trimmed}, nil
}

// StoreIngressSecret writes a fresh token under a unique uppercase host key
// name and returns that name as the SecretRef source.
func (s *FileIngressSecretStore) StoreIngressSecret(ctx context.Context, name, value string) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if s == nil || strings.TrimSpace(s.dir) == "" {
		return "", errors.New("cli: ingress secret store is not configured")
	}
	if strings.TrimSpace(value) == "" {
		return "", errors.New("cli: ingress secret value must not be blank")
	}
	base := normalizeIngressSecretName(name)
	suffix, err := randomIngressSecretSuffix()
	if err != nil {
		return "", err
	}
	source := base + "_" + suffix
	if !ingressSecretSourcePattern.MatchString(source) {
		return "", fmt.Errorf("cli: generated ingress secret source %q is invalid", source)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tmp, err := os.CreateTemp(s.dir, ".ingress-*")
	if err != nil {
		return "", fmt.Errorf("cli: create ingress secret temp file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return "", fmt.Errorf("cli: protect ingress secret temp file: %w", err)
	}
	if _, err := tmp.WriteString(value); err != nil {
		cleanup()
		return "", fmt.Errorf("cli: write ingress secret: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return "", fmt.Errorf("cli: sync ingress secret: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("cli: close ingress secret: %w", err)
	}
	if err := os.Rename(tmpName, filepath.Join(s.dir, source)); err != nil {
		_ = os.Remove(tmpName)
		return "", fmt.Errorf("cli: publish ingress secret: %w", err)
	}
	return source, nil
}

// DeleteIngressSecret revokes a previously stored token source.
func (s *FileIngressSecretStore) DeleteIngressSecret(ctx context.Context, source string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if s == nil || strings.TrimSpace(s.dir) == "" {
		return errors.New("cli: ingress secret store is not configured")
	}
	source = strings.TrimSpace(source)
	if !ingressSecretSourcePattern.MatchString(source) {
		return fmt.Errorf("cli: invalid ingress secret source %q", source)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.Remove(filepath.Join(s.dir, source)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("cli: delete ingress secret %q: %w", source, err)
	}
	return nil
}

func normalizeIngressSecretName(name string) string {
	normalized := strings.ToUpper(strings.TrimSpace(name))
	var builder strings.Builder
	for _, r := range normalized {
		switch {
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			builder.WriteRune(r)
		default:
			builder.WriteByte('_')
		}
	}
	out := strings.Trim(builder.String(), "_")
	if out == "" {
		return "INGRESS_TOKEN"
	}
	if len(out) > 24 {
		out = out[:24]
	}
	if out[0] >= '0' && out[0] <= '9' {
		out = "S_" + out
	}
	return out
}

func randomIngressSecretSuffix() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("cli: generate ingress secret source: %w", err)
	}
	return strings.ToUpper(hex.EncodeToString(raw[:])), nil
}

func resolveIngressSecretStore(opts Options) (nibadapter.IngressSecretStore, error) {
	if opts.IngressSecrets != nil {
		return opts.IngressSecrets, nil
	}
	if opts.Secrets != nil {
		if store, ok := opts.Secrets.(nibadapter.IngressSecretStore); ok {
			return store, nil
		}
	}
	dir := strings.TrimSpace(os.Getenv(EnvIngressSecretDir))
	if dir == "" {
		return nil, nil
	}
	return NewFileIngressSecretStore(dir)
}
