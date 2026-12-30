package util

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewComputeTemplateMiddlewareContentType(t *testing.T) {
	t.Run("allows JSON and YAML media types", func(t *testing.T) {
		tests := []struct {
			name        string
			contentType string
			body        string
		}{
			{
				name:        "application/json",
				contentType: "application/json",
				body:        `{"metadata":{"name":"test-cluster"}}`,
			},
			{
				name:        "application/json with charset",
				contentType: "application/json; charset=utf-8",
				body:        `{"metadata":{"name":"test-cluster"}}`,
			},
			{
				name:        "application/yaml",
				contentType: "application/yaml",
				body:        "metadata:\n  name: test-cluster\n",
			},
			{
				name:        "application/yaml with charset",
				contentType: "application/yaml; charset=utf-8",
				body:        "metadata:\n  name: test-cluster\n",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				called := false
				var forwardedBody []byte
				var readErr error
				handler := NewComputeTemplateMiddleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					called = true
					forwardedBody, readErr = io.ReadAll(r.Body)
					w.WriteHeader(http.StatusOK)
				}))

				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/apis/ray.io/v1/namespaces/default/rayclusters", strings.NewReader(tc.body))
				req.SetPathValue("namespace", "default")
				req.Header.Set("Content-Type", tc.contentType)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)

				require.NoError(t, readErr)
				assert.Equal(t, http.StatusOK, rec.Code)
				assert.True(t, called)
				assert.Equal(t, tc.body, string(forwardedBody))
			})
		}
	})

	t.Run("rejects unsupported, missing, malformed, or duplicate Content-Type headers", func(t *testing.T) {
		tests := []struct {
			name         string
			contentTypes []string
		}{
			{
				name:         "text/plain",
				contentTypes: []string{"text/plain"},
			},
			{
				name:         "text/plain with json parameter",
				contentTypes: []string{"text/plain; x=application/json"},
			},
			{
				name:         "text/plain with yaml charset",
				contentTypes: []string{"text/plain; charset=application/yaml"},
			},
			{
				name:         "form urlencoded",
				contentTypes: []string{"application/x-www-form-urlencoded"},
			},
			{
				name:         "missing content type",
				contentTypes: nil,
			},
			{
				name:         "multiple content type headers",
				contentTypes: []string{"application/json", "text/plain"},
			},
			{
				name:         "malformed content type",
				contentTypes: []string{"not/a/valid/type"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				called := false
				handler := NewComputeTemplateMiddleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					called = true
					w.WriteHeader(http.StatusOK)
				}))

				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/apis/ray.io/v1/namespaces/default/rayclusters", strings.NewReader(`{"metadata":{"name":"test-cluster"}}`))
				req.SetPathValue("namespace", "default")
				for _, ct := range tc.contentTypes {
					req.Header.Add("Content-Type", ct)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)

				assert.Equal(t, http.StatusUnsupportedMediaType, rec.Code)
				assert.False(t, called)
			})
		}
	})

	t.Run("returns 400 for invalid JSON or YAML body", func(t *testing.T) {
		tests := []struct {
			name        string
			contentType string
			body        string
		}{
			{
				name:        "invalid JSON",
				contentType: "application/json",
				body:        `{invalid`,
			},
			{
				name:        "invalid YAML",
				contentType: "application/yaml",
				body:        "metadata: [unclosed",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				called := false
				handler := NewComputeTemplateMiddleware(nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					called = true
					w.WriteHeader(http.StatusOK)
				}))

				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/apis/ray.io/v1/namespaces/default/rayclusters", strings.NewReader(tc.body))
				req.SetPathValue("namespace", "default")
				req.Header.Set("Content-Type", tc.contentType)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)

				assert.Equal(t, http.StatusBadRequest, rec.Code)
				assert.False(t, called)
			})
		}
	})
}
