package server

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/lonegunmanb/nerv/internal/authz"
)

type TokenEntry struct {
	Token     string          `json:"-"`
	Principal authz.Principal `json:"principal"`
}

type AuthConfig struct {
	DevMode              bool
	AllowViewpointSwitch bool
	Tokens               []TokenEntry
}

type ErrorEnvelope struct {
	Error ErrorDetail `json:"error"`
}
type ErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type principalContextKey struct{}

func WithPrincipal(ctx context.Context, p authz.Principal) context.Context {
	return context.WithValue(ctx, principalContextKey{}, p)
}

func RequestPrincipal(r *http.Request) (authz.Principal, bool) {
	p, ok := r.Context().Value(principalContextKey{}).(authz.Principal)
	return p, ok
}

// AuthMiddleware is a compileable Slice 040 stub; implementation is pending.
func AuthMiddleware(_ AuthConfig) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler { return next }
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func WriteError(w http.ResponseWriter, status int, code, msg string) {
	WriteJSON(w, status, ErrorEnvelope{Error: ErrorDetail{Code: code, Message: msg}})
}

func WriteNotFound(w http.ResponseWriter) {
	WriteError(w, http.StatusNotFound, "not_found", "resource not found")
}
