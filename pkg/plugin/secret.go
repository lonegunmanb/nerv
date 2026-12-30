package plugin

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
)

var (
	ErrInvalidSecretRef = errors.New("plugin: invalid secret reference")
	ErrSecretNotFound   = errors.New("plugin: secret not found")
	errSDKPending       = errors.New("plugin: pending implementation")
)

type SecretValue struct{ raw string }

func NewSecretValue(raw string) SecretValue { return SecretValue{raw: raw} }
func (s SecretValue) Value() string         { return s.raw }

func (SecretValue) String() string               { return "" }
func (SecretValue) GoString() string             { return "" }
func (SecretValue) Format(fmt.State, rune)       {}
func (SecretValue) MarshalJSON() ([]byte, error) { return nil, errSDKPending }
func (SecretValue) MarshalText() ([]byte, error) { return nil, errSDKPending }
func (SecretValue) LogValue() slog.Value         { return slog.Value{} }

func ParseSecretRef(string) (string, error) { return "", errSDKPending }

type SecretResolver interface {
	Resolve(ctx context.Context, ref string) (SecretValue, error)
}

type EnvSecretResolver struct{}

func NewEnvSecretResolver(string) *EnvSecretResolver { return &EnvSecretResolver{} }
func (*EnvSecretResolver) Resolve(context.Context, string) (SecretValue, error) {
	return SecretValue{}, errSDKPending
}

type FileSecretResolver struct{}

func NewFileSecretResolver(string) (*FileSecretResolver, error) { return &FileSecretResolver{}, nil }
func (*FileSecretResolver) Resolve(context.Context, string) (SecretValue, error) {
	return SecretValue{}, errSDKPending
}

type StaticSecretResolver struct{}

func NewStaticSecretResolver(map[string]string) (*StaticSecretResolver, error) {
	return &StaticSecretResolver{}, nil
}
func (*StaticSecretResolver) Resolve(context.Context, string) (SecretValue, error) {
	return SecretValue{}, errSDKPending
}
