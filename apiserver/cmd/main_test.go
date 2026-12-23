package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestResolveRPCEndpoint(t *testing.T) {
	tests := []struct {
		name string
		addr string
		want string
	}{
		{
			name: "port only",
			addr: ":8887",
			want: "localhost:8887",
		},
		{
			name: "ipv4 loopback",
			addr: "127.0.0.1:8887",
			want: "127.0.0.1:8887",
		},
		{
			name: "ipv6 loopback",
			addr: "[::1]:8887",
			want: "[::1]:8887",
		},
		{
			name: "localhost",
			addr: "localhost:8887",
			want: "localhost:8887",
		},
		{
			name: "ipv4 unspecified",
			addr: "0.0.0.0:8887",
			want: "127.0.0.1:8887",
		},
		{
			name: "ipv6 unspecified",
			addr: "[::]:8887",
			want: "[::1]:8887",
		},
		{
			name: "explicit ip",
			addr: "10.0.0.5:8887",
			want: "10.0.0.5:8887",
		},
		{
			name: "legacy malformed input",
			addr: "8887",
			want: "localhost8887",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := resolveRPCEndpoint(tt.addr); got != tt.want {
				t.Errorf("resolveRPCEndpoint(%q) = %q, want %q", tt.addr, got, tt.want)
			}
		})
	}
}

func TestNewHealthMux(t *testing.T) {
	prev := healthy.Load()
	defer healthy.Store(prev)

	mux := newHealthMux()

	t.Run("healthz returns 200 when healthy", func(t *testing.T) {
		healthy.Store(1)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("GET /healthz = %d, want %d", rec.Code, http.StatusOK)
		}
	})

	t.Run("healthz returns 503 when unhealthy", func(t *testing.T) {
		healthy.Store(0)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("GET /healthz = %d, want %d", rec.Code, http.StatusServiceUnavailable)
		}
	})

	healthy.Store(1)
	notFoundCases := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/"},
		{http.MethodGet, "/healthz/"},
		{http.MethodGet, "/metrics"},
		{http.MethodGet, "/swagger/cluster.swagger.json"},
		{http.MethodGet, "/apis/v1/namespaces/default/clusters"},
		{http.MethodPost, "/apis/ray.io/v1/namespaces/default/rayclusters"},
	}

	for _, tc := range notFoundCases {
		t.Run(tc.method+" "+tc.path+" returns 404", func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotFound {
				t.Errorf("%s %s = %d, want %d", tc.method, tc.path, rec.Code, http.StatusNotFound)
			}
		})
	}
}
