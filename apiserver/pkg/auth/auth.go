package auth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/client-go/rest"
)

// Mode controls which Kubernetes credential the APIServer uses when calling
// the Kubernetes API server.
type Mode string

const (
	// ModePassthrough forwards the caller's Kubernetes Bearer token to the
	// Kubernetes API server so Kubernetes RBAC governs each request.
	ModePassthrough Mode = "passthrough"
	// ModeServiceAccount uses the APIServer's own kubeconfig or in-cluster
	// ServiceAccount credentials.
	ModeServiceAccount Mode = "service-account"
)

// ErrMissingBearerAuth is returned when a request is processed in passthrough
// mode without a caller Bearer credential.
var ErrMissingBearerAuth = errors.New("missing caller bearer authorization")

type bearerAuthContextKey struct{}

// ParseMode validates and normalizes an auth mode value. An empty value
// defaults to ModePassthrough.
func ParseMode(raw string) (Mode, error) {
	switch Mode(raw) {
	case "", ModePassthrough:
		return ModePassthrough, nil
	case ModeServiceAccount:
		return ModeServiceAccount, nil
	default:
		return "", fmt.Errorf("invalid auth mode %q: expected %q or %q", raw, ModePassthrough, ModeServiceAccount)
	}
}

// WithBearerToken returns a derived context carrying the caller Bearer token.
func WithBearerToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, bearerAuthContextKey{}, token)
}

// BearerTokenFromContext retrieves the caller Bearer token stored in ctx.
func BearerTokenFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	token, ok := ctx.Value(bearerAuthContextKey{}).(string)
	if !ok || token == "" {
		return "", false
	}
	return token, true
}

// ExtractBearerToken parses a single Authorization header slice and returns the
// Bearer credential when well-formed.
func ExtractBearerToken(headers []string) (string, error) {
	if len(headers) == 0 {
		return "", ErrMissingBearerAuth
	}
	if len(headers) > 1 {
		return "", errors.New("multiple authorization headers are not allowed")
	}

	scheme, cred, ok := strings.Cut(headers[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", errors.New("authorization header must use bearer scheme")
	}

	cred = strings.TrimSpace(cred)
	if cred == "" {
		return "", ErrMissingBearerAuth
	}
	for i := range len(cred) {
		if cred[i] <= 0x20 || cred[i] >= 0x7f {
			return "", errors.New("authorization header contains invalid characters")
		}
	}
	return cred, nil
}

// NewAnonymousTransport strips all credentials and custom transports from
// baseCfg while preserving Host, CA TLS settings, and rate-limit options.
func NewAnonymousTransport(baseCfg *rest.Config) (*rest.Config, http.RoundTripper, error) {
	if baseCfg == nil {
		return nil, nil, errors.New("kubernetes rest config is required")
	}
	anonCfg := rest.AnonymousClientConfig(baseCfg)
	transport, err := rest.TransportFor(anonCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create anonymous kubernetes transport: %w", err)
	}
	return anonCfg, transport, nil
}

// ContextBearerAuthRoundTripper attaches the caller Bearer token from the
// request context to outgoing Kubernetes API requests and fails closed when no
// token is present.
type ContextBearerAuthRoundTripper struct {
	Base http.RoundTripper
}

func (rt *ContextBearerAuthRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	token, ok := BearerTokenFromContext(req.Context())
	if !ok {
		return nil, ErrMissingBearerAuth
	}

	cloned := utilnet.CloneRequest(req)
	cloned.Header.Set("Authorization", "Bearer "+token)

	base := rt.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(cloned)
}

// RequireBearerTokenMiddleware validates the incoming Authorization Bearer
// header, stores the credential in the request context, and canonicalizes the
// header when needed.
func RequireBearerTokenMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers := r.Header.Values("Authorization")
		token, err := ExtractBearerToken(headers)
		if err != nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}

		nextReq := r.WithContext(WithBearerToken(r.Context(), token))
		if canonical := "Bearer " + token; headers[0] != canonical {
			nextReq.Header = r.Header.Clone()
			nextReq.Header.Set("Authorization", canonical)
		}
		next.ServeHTTP(w, nextReq)
	})
}
