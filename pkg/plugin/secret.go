package plugin

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

var (
	ErrInvalidSecretRef = errors.New("plugin: invalid secret reference")
	ErrSecretNotFound   = errors.New("plugin: secret not found")
)

const (
	redactedSecret      = "[REDACTED]"
	defaultSecretPrefix = "NERV_SECRET_" //nolint:gosec // G101: environment variable prefix, not a credential.
)

var secretNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// SecretValue wraps a credential and redacts it across fmt, JSON, text, and
// slog channels. The raw value is stored behind a pointer so fmt cannot
// dereference it when recursing into unexported struct fields.
type SecretValue struct{ raw *string }

func NewSecretValue(raw string) SecretValue { return SecretValue{raw: &raw} }
func (s SecretValue) Value() string {
	if s.raw == nil {
		return ""
	}
	return *s.raw
}

func (SecretValue) String() string   { return redactedSecret }
func (SecretValue) GoString() string { return redactedSecret }
func (SecretValue) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, redactedSecret)
}
func (SecretValue) MarshalJSON() ([]byte, error) { return []byte("\"[REDACTED]\""), nil }
func (SecretValue) MarshalText() ([]byte, error) { return []byte(redactedSecret), nil }
func (SecretValue) LogValue() slog.Value         { return slog.StringValue(redactedSecret) }

func ParseSecretRef(ref string) (string, error) {
	segments := strings.Split(strings.TrimSpace(ref), ".")
	var name string
	switch len(segments) {
	case 1:
		name = segments[0]
	case 2:
		if segments[0] != "secret" {
			return "", invalidSecretRef()
		}
		name = segments[1]
	case 3:
		if segments[0] != "secret" || segments[2] != "ref" {
			return "", invalidSecretRef()
		}
		name = segments[1]
	default:
		return "", invalidSecretRef()
	}
	if !secretNamePattern.MatchString(name) {
		return "", invalidSecretRef()
	}
	return name, nil
}

func invalidSecretRef() error {
	return fmt.Errorf("%w: expected <name>, secret.<name>, or secret.<name>.ref", ErrInvalidSecretRef)
}

type SecretResolver interface {
	Resolve(ctx context.Context, ref string) (SecretValue, error)
}

type EnvSecretResolver struct {
	prefix string
}

func NewEnvSecretResolver(prefix string) *EnvSecretResolver {
	if prefix == "" {
		prefix = defaultSecretPrefix
	}
	return &EnvSecretResolver{prefix: prefix}
}

func (r *EnvSecretResolver) Resolve(ctx context.Context, ref string) (SecretValue, error) {
	if err := ctx.Err(); err != nil {
		return SecretValue{}, err
	}
	name, err := ParseSecretRef(ref)
	if err != nil {
		return SecretValue{}, err
	}
	envName := r.prefix + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
	raw, ok := os.LookupEnv(envName)
	if !ok || strings.TrimSpace(raw) == "" {
		return SecretValue{}, ErrSecretNotFound
	}
	return NewSecretValue(raw), nil
}

// FileSecretResolver resolves secrets from files under a fixed directory.
// Construct it with NewFileSecretResolver; a zero value is rejected by Resolve.
type FileSecretResolver struct {
	dir string
}

func NewFileSecretResolver(dir string) (*FileSecretResolver, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("plugin: secret directory must not be blank")
	}
	return &FileSecretResolver{dir: dir}, nil
}

func (r *FileSecretResolver) Resolve(ctx context.Context, ref string) (SecretValue, error) {
	if err := ctx.Err(); err != nil {
		return SecretValue{}, err
	}
	if r == nil || strings.TrimSpace(r.dir) == "" {
		return SecretValue{}, errors.New("plugin: secret directory must not be blank")
	}
	name, err := ParseSecretRef(ref)
	if err != nil {
		return SecretValue{}, err
	}
	raw, err := os.ReadFile(filepath.Join(r.dir, name)) //nolint:gosec // G304: name validated by ParseSecretRef
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return SecretValue{}, ErrSecretNotFound
		}
		return SecretValue{}, fmt.Errorf("plugin: read secret %q: %w", name, err)
	}
	value := strings.TrimRight(string(raw), "\r\n")
	if value == "" {
		return SecretValue{}, ErrSecretNotFound
	}
	return NewSecretValue(value), nil
}

type StaticSecretResolver struct {
	values map[string]string
}

func NewStaticSecretResolver(m map[string]string) (*StaticSecretResolver, error) {
	keys := make([]string, 0, len(m))
	for ref := range m {
		keys = append(keys, ref)
	}
	slices.Sort(keys)
	values := make(map[string]string, len(keys))
	for _, ref := range keys {
		name, err := ParseSecretRef(ref)
		if err != nil {
			return nil, err
		}
		if _, exists := values[name]; exists {
			return nil, fmt.Errorf("plugin: duplicate secret reference %q", name)
		}
		values[name] = m[ref]
	}
	return &StaticSecretResolver{values: values}, nil
}

func (r *StaticSecretResolver) Resolve(ctx context.Context, ref string) (SecretValue, error) {
	if err := ctx.Err(); err != nil {
		return SecretValue{}, err
	}
	name, err := ParseSecretRef(ref)
	if err != nil {
		return SecretValue{}, err
	}
	raw, ok := r.values[name]
	if !ok {
		return SecretValue{}, ErrSecretNotFound
	}
	return NewSecretValue(raw), nil
}
