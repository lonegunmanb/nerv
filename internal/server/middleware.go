package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/lonegunmanb/nerv/internal/authz"
	"github.com/lonegunmanb/nerv/internal/store"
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

// AuthMiddleware authenticates requests and applies the local-dev viewpoint switch.
func AuthMiddleware(cfg AuthConfig) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("Vary", "Authorization, X-Nerv-Act-As-Type, X-Nerv-Act-As-ID")
			principal, ok := authenticateRequest(w, r, cfg)
			if !ok {
				return
			}
			principal, ok = applyViewpointSwitch(w, r, cfg, principal)
			if !ok {
				return
			}
			next.ServeHTTP(w, r.WithContext(WithPrincipal(r.Context(), principal)))
		})
	}
}

func authenticateRequest(w http.ResponseWriter, r *http.Request, cfg AuthConfig) (authz.Principal, bool) {
	authValues := r.Header.Values("Authorization")
	if len(authValues) > 0 {
		if len(authValues) != 1 {
			WriteError(w, http.StatusUnauthorized, "unauthorized", "invalid authorization header")
			return authz.Principal{}, false
		}
		authHeader := strings.TrimSpace(authValues[0])
		if authHeader == "" {
			WriteError(w, http.StatusUnauthorized, "unauthorized", "invalid authorization header")
			return authz.Principal{}, false
		}
		const bearerPrefix = "Bearer "
		if len(authHeader) < len(bearerPrefix) || !strings.EqualFold(authHeader[:len(bearerPrefix)], bearerPrefix) {
			WriteError(w, http.StatusUnauthorized, "unauthorized", "invalid authorization header")
			return authz.Principal{}, false
		}
		token := strings.TrimSpace(authHeader[len(bearerPrefix):])
		if token == "" {
			WriteError(w, http.StatusUnauthorized, "unauthorized", "invalid bearer token")
			return authz.Principal{}, false
		}
		principal, matched := matchToken(cfg.Tokens, token)
		if !matched {
			WriteError(w, http.StatusUnauthorized, "unauthorized", "invalid bearer token")
			return authz.Principal{}, false
		}
		principal.IsLocalDevOwner = false
		return principal, true
	}
	if !cfg.DevMode {
		WriteError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
		return authz.Principal{}, false
	}
	return authz.Principal{Type: store.PrincipalUser, ID: "local-dev-owner", IsLocalDevOwner: true}, true
}

func matchToken(entries []TokenEntry, token string) (authz.Principal, bool) {
	var matched authz.Principal
	found := false
	for _, entry := range entries {
		if strings.TrimSpace(entry.Token) == "" || strings.TrimSpace(entry.Principal.ID) == "" {
			continue
		}
		if entry.Principal.Type != store.PrincipalUser && entry.Principal.Type != store.PrincipalAgent {
			continue
		}
		if subtle.ConstantTimeCompare([]byte(entry.Token), []byte(token)) == 1 && !found {
			matched = entry.Principal
			found = true
		}
	}
	return matched, found
}

func applyViewpointSwitch(w http.ResponseWriter, r *http.Request, cfg AuthConfig, principal authz.Principal) (authz.Principal, bool) {
	if !cfg.DevMode || !cfg.AllowViewpointSwitch || !principal.IsLocalDevOwner {
		return principal, true
	}
	actType := strings.TrimSpace(r.Header.Get("X-Nerv-Act-As-Type"))
	actID := strings.TrimSpace(r.Header.Get("X-Nerv-Act-As-ID"))
	if actType == "" && actID == "" {
		return principal, true
	}
	typ := store.PrincipalType(actType)
	if (typ != store.PrincipalUser && typ != store.PrincipalAgent) || actID == "" {
		WriteError(w, http.StatusBadRequest, "invalid_argument", "invalid viewpoint switch headers")
		return authz.Principal{}, false
	}
	return authz.Principal{Type: typ, ID: actID}, true
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

func WriteError(w http.ResponseWriter, status int, code, msg string) {
	WriteJSON(w, status, ErrorEnvelope{Error: ErrorDetail{Code: code, Message: msg}})
}

func WriteNotFound(w http.ResponseWriter) {
	WriteError(w, http.StatusNotFound, "not_found", "resource not found")
}
