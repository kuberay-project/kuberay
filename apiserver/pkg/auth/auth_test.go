package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
)

func TestParseMode(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    Mode
		wantErr bool
	}{
		{name: "empty defaults to passthrough", raw: "", want: ModePassthrough},
		{name: "explicit passthrough", raw: "passthrough", want: ModePassthrough},
		{name: "service-account", raw: "service-account", want: ModeServiceAccount},
		{name: "invalid mode", raw: "unknown", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseMode(tc.raw)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestExtractBearerToken(t *testing.T) {
	tests := []struct {
		name    string
		headers []string
		want    string
		wantErr error
		anyErr  bool
	}{
		{name: "missing header", headers: nil, wantErr: ErrMissingBearerAuth},
		{name: "empty slice", headers: []string{}, wantErr: ErrMissingBearerAuth},
		{name: "duplicate headers", headers: []string{"Bearer a", "Bearer b"}, anyErr: true},
		{name: "wrong scheme", headers: []string{"Basic dXNlcjpwYXNz"}, anyErr: true},
		{name: "bare value", headers: []string{"12345"}, anyErr: true},
		{name: "empty bearer value", headers: []string{"Bearer   "}, wantErr: ErrMissingBearerAuth},
		{name: "tab separator", headers: []string{"Bearer\tvalid-value"}, anyErr: true},
		{name: "internal space", headers: []string{"Bearer part1 part2"}, anyErr: true},
		{name: "control character", headers: []string{"Bearer abc\r\ndef"}, anyErr: true},
		{name: "non-ascii character", headers: []string{"Bearer abc\x80def"}, anyErr: true},
		{name: "valid bearer jwt", headers: []string{"Bearer eyJhbGciOiJSUzI1NiJ9.payload.sig"}, want: "eyJhbGciOiJSUzI1NiJ9.payload.sig"},
		{name: "case insensitive scheme", headers: []string{"bearer  trimmed-value  "}, want: "trimmed-value"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ExtractBearerToken(tc.headers)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			if tc.anyErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestNewAnonymousTransportStripsCredentials(t *testing.T) {
	certPEM, keyPEM := generateSelfSignedCert(t)

	var gotAuth string
	var gotClientCerts int
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if r.TLS != nil {
			gotClientCerts = len(r.TLS.PeerCertificates)
		}
		w.WriteHeader(http.StatusOK)
	}))
	server.TLS = &tls.Config{
		ClientAuth: tls.RequestClientCert,
		MinVersion: tls.VersionTLS12,
	}
	server.StartTLS()
	defer server.Close()

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	baseCfg := &rest.Config{ //nolint:gosec // test fixture credentials used to verify stripping
		Host:        server.URL,
		BearerToken: "server-credential",
		Username:    "admin",
		Password:    "secret",
		TLSClientConfig: rest.TLSClientConfig{
			CAData:   caPEM,
			CertData: certPEM,
			KeyData:  keyPEM,
		},
		WrapTransport: func(_ http.RoundTripper) http.RoundTripper {
			t.Fatal("server WrapTransport should be stripped")
			return nil
		},
	}

	anonCfg, transport, err := NewAnonymousTransport(baseCfg)
	require.NoError(t, err)
	assert.Empty(t, anonCfg.BearerToken)
	assert.Empty(t, anonCfg.Username)
	assert.Empty(t, anonCfg.Password)
	assert.Empty(t, anonCfg.CertData)
	assert.Empty(t, anonCfg.KeyData)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/test", nil)
	require.NoError(t, err)

	client := &http.Client{Transport: transport}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Empty(t, gotAuth)
	assert.Equal(t, 0, gotClientCerts)
}

func TestContextBearerAuthRoundTripper(t *testing.T) {
	var seenAuth string
	upstream := roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		seenAuth = r.Header.Get("Authorization")
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       http.NoBody,
			Header:     make(http.Header),
		}, nil
	})
	rt := &ContextBearerAuthRoundTripper{Base: upstream}

	t.Run("fails closed without context value", func(t *testing.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://example.test", nil)
		require.NoError(t, err)
		resp, err := rt.RoundTrip(req)
		assert.Nil(t, resp)
		require.ErrorIs(t, err, ErrMissingBearerAuth)
	})

	t.Run("sets caller header without mutating original request", func(t *testing.T) {
		ctx := WithBearerToken(t.Context(), "caller-cred")
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://example.test", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer stale-cred")

		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		assert.Equal(t, "Bearer caller-cred", seenAuth)
		assert.Equal(t, "Bearer stale-cred", req.Header.Get("Authorization"))
	})
}

func TestRequireBearerTokenMiddleware(t *testing.T) {
	mux := http.NewServeMux()
	var gotNamespace, gotContextVal, gotHeaderVal string
	mux.Handle("GET /ns/{namespace}/items", RequireBearerTokenMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotNamespace = r.PathValue("namespace")
		gotContextVal, _ = BearerTokenFromContext(r.Context())
		gotHeaderVal = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	})))

	t.Run("rejects missing header with 401", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ns/team-a/items", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Equal(t, "Bearer", rec.Header().Get("WWW-Authenticate"))
	})

	t.Run("propagates bearer value and preserves path values", func(t *testing.T) {
		tests := []struct {
			name   string
			header string
		}{
			{name: "canonical header", header: "Bearer caller-cred"},
			{name: "lowercase scheme", header: "bearer caller-cred"},
			{name: "trimmed tab whitespace", header: "Bearer \tcaller-cred"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				gotNamespace, gotContextVal, gotHeaderVal = "", "", ""
				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ns/team-a/items", nil)
				req.Header.Set("Authorization", tc.header)
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)

				assert.Equal(t, http.StatusOK, rec.Code)
				assert.Equal(t, "team-a", gotNamespace)
				assert.Equal(t, "caller-cred", gotContextVal)
				assert.Equal(t, "Bearer caller-cred", gotHeaderVal)
				assert.Equal(t, tc.header, req.Header.Get("Authorization"))
			})
		}
	})
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func generateSelfSignedCert(t *testing.T) (certPEM []byte, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM
}
