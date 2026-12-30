package http

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	api "github.com/ray-project/kuberay/proto/go_client"
)

func TestOutboundOnlyMarshaler(t *testing.T) {
	base := &runtime.JSONPb{
		MarshalOptions: protojson.MarshalOptions{
			UseProtoNames:  false,
			UseEnumNumbers: true,
		},
		UnmarshalOptions: protojson.UnmarshalOptions{
			DiscardUnknown: true,
		},
	}
	m := OutboundOnlyMarshaler{Marshaler: base}
	cluster := &api.Cluster{
		Name:        "test-cluster",
		Namespace:   "default",
		Environment: api.Cluster_STAGING,
	}

	data, err := m.Marshal(cluster)
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"test-cluster","namespace":"default","environment":2}`, string(data))

	var buf bytes.Buffer
	require.NoError(t, m.NewEncoder(&buf).Encode(cluster))
	assert.JSONEq(t, `{"name":"test-cluster","namespace":"default","environment":2}`, buf.String())

	assert.Equal(t, base.ContentType(cluster), m.ContentType(cluster))

	var out api.Cluster
	require.ErrorIs(t, m.Unmarshal(data, &out), ErrUnsupportedMediaType)
	require.ErrorIs(t, m.NewDecoder(bytes.NewReader(data)).Decode(&out), ErrUnsupportedMediaType)
}

func TestNewRuntimeServeMuxMarshalers(t *testing.T) {
	mux := NewRuntimeServeMux()
	payload := `{"name":"tpl","namespace":"default","cpu":1,"memory":2}`

	t.Run("application/json selects JSONPb", func(t *testing.T) {
		for _, ct := range []string{"application/json", "application/json; charset=utf-8"} {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/apis/v1/namespaces/default/compute_templates", strings.NewReader(payload))
			req.Header.Set("Content-Type", ct)
			req.Header.Set("Accept", "*/*")

			inbound, outbound := runtime.MarshalerForRequest(mux, req)
			var tpl api.ComputeTemplate
			require.NoError(t, inbound.NewDecoder(req.Body).Decode(&tpl), "content-type=%s", ct)
			assert.Equal(t, "tpl", tpl.GetName())
			assert.Equal(t, uint32(1), tpl.GetCpu())

			encoded, err := outbound.Marshal(&api.Cluster{Name: "c1", Environment: api.Cluster_STAGING})
			require.NoError(t, err)
			assert.JSONEq(t, `{"name":"c1","environment":2}`, string(encoded))
		}
	})

	t.Run("text/plain and missing Content-Type select OutboundOnlyMarshaler", func(t *testing.T) {
		for _, ct := range []string{"text/plain", "text/plain;charset=UTF-8", ""} {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/apis/v1/namespaces/default/compute_templates", strings.NewReader(payload))
			if ct != "" {
				req.Header.Set("Content-Type", ct)
			}
			req.Header.Set("Accept", "*/*")

			inbound, outbound := runtime.MarshalerForRequest(mux, req)
			var tpl api.ComputeTemplate
			require.ErrorIs(t, inbound.NewDecoder(req.Body).Decode(&tpl), ErrUnsupportedMediaType, "content-type=%s", ct)

			encoded, err := outbound.Marshal(&api.Cluster{Name: "c1", Environment: api.Cluster_STAGING})
			require.NoError(t, err)
			assert.JSONEq(t, `{"name":"c1","environment":2}`, string(encoded))
		}
	})
}

type eofReader struct {
	closed bool
}

func (*eofReader) Read([]byte) (int, error) {
	return 0, io.EOF
}

func (r *eofReader) Close() error {
	r.closed = true
	return nil
}

func TestRequireJSONContentType(t *testing.T) {
	handler := RequireJSONContentType(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	jsonBody := `{"name":"tpl"}`

	t.Run("allows valid JSON Content-Type for mutating methods", func(t *testing.T) {
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch} {
			for _, ct := range []string{"application/json", "application/json; charset=utf-8", "APPLICATION/JSON"} {
				req := httptest.NewRequestWithContext(t.Context(), method, "/test", strings.NewReader(jsonBody))
				req.Header.Set("Content-Type", ct)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.Equal(t, http.StatusOK, rec.Code, "method=%s ct=%s", method, ct)
			}
		}
	})

	t.Run("rejects non-JSON Content-Type for mutating methods", func(t *testing.T) {
		badTypes := [][]string{
			{"text/plain"},
			{"text/plain; charset=UTF-8"},
			{"text/plain; x=application/json"},
			{"application/x-www-form-urlencoded"},
			{"multipart/form-data; boundary=abc"},
			{"not/a/valid/type"},
			{"application/json", "text/plain"},
		}
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch} {
			for _, cts := range badTypes {
				req := httptest.NewRequestWithContext(t.Context(), method, "/test", strings.NewReader(jsonBody))
				for _, ct := range cts {
					req.Header.Add("Content-Type", ct)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.Equal(t, http.StatusUnsupportedMediaType, rec.Code, "method=%s cts=%v", method, cts)
			}
		}
	})

	t.Run("rejects missing or empty Content-Type with non-empty body", func(t *testing.T) {
		for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch} {
			for _, ct := range []string{"", "   "} {
				req := httptest.NewRequestWithContext(t.Context(), method, "/test", strings.NewReader(jsonBody))
				if ct != "" {
					req.Header.Set("Content-Type", ct)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.Equal(t, http.StatusUnsupportedMediaType, rec.Code, "method=%s ct=%q", method, ct)
			}
		}

		// Unknown content length with non-empty body.
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/test", io.NopCloser(strings.NewReader(jsonBody)))
		req.ContentLength = -1
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusUnsupportedMediaType, rec.Code)
	})

	t.Run("allows missing or empty Content-Type with empty body", func(t *testing.T) {
		for _, makeReq := range []func() *http.Request{
			func() *http.Request {
				return httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/test", nil)
			},
			func() *http.Request {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/test", http.NoBody)
				req.Header.Set("Content-Type", "")
				return req
			},
			func() *http.Request {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/test", &eofReader{})
				req.ContentLength = -1
				return req
			},
		} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, makeReq())
			assert.Equal(t, http.StatusOK, rec.Code)
		}
	})

	t.Run("closes original empty body when replacing with http.NoBody", func(t *testing.T) {
		body := &eofReader{}
		var nextBody io.ReadCloser
		h := RequireJSONContentType(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			nextBody = r.Body
			w.WriteHeader(http.StatusOK)
		}))

		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/test", body)
		req.ContentLength = -1
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		assert.True(t, body.closed)
		assert.Equal(t, http.NoBody, nextBody)
	})

	t.Run("allows non-mutating methods regardless of Content-Type", func(t *testing.T) {
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodDelete, http.MethodOptions} {
			for _, ct := range []string{"", "text/plain"} {
				req := httptest.NewRequestWithContext(t.Context(), method, "/test", nil)
				if ct != "" {
					req.Header.Set("Content-Type", ct)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assert.Equal(t, http.StatusOK, rec.Code, "method=%s ct=%q", method, ct)
			}
		}
	})
}

func TestNewCrossOriginMiddleware(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	t.Run("default without corsAllowOrigin", func(t *testing.T) {
		h := NewCrossOriginMiddleware("")(okHandler)

		tests := []struct {
			name         string
			method       string
			host         string
			secFetchSite string
			origins      []string
			wantStatus   int
		}{
			{
				name:       "non-browser POST allowed",
				method:     http.MethodPost,
				host:       "localhost:31888",
				wantStatus: http.StatusOK,
			},
			{
				name:       "non-browser PUT allowed",
				method:     http.MethodPut,
				host:       "localhost:31888",
				wantStatus: http.StatusOK,
			},
			{
				name:       "non-browser PATCH allowed",
				method:     http.MethodPatch,
				host:       "localhost:31888",
				wantStatus: http.StatusOK,
			},
			{
				name:       "non-browser DELETE allowed",
				method:     http.MethodDelete,
				host:       "localhost:31888",
				wantStatus: http.StatusOK,
			},
			{
				name:         "same-origin POST allowed",
				method:       http.MethodPost,
				host:         "localhost:31888",
				secFetchSite: "same-origin",
				origins:      []string{"http://localhost:31888"},
				wantStatus:   http.StatusOK,
			},
			{
				name:       "missing Sec-Fetch-Site with matching Origin and Host allowed",
				method:     http.MethodPost,
				host:       "localhost:31888",
				origins:    []string{"http://localhost:31888"},
				wantStatus: http.StatusOK,
			},
			{
				name:         "cross-site POST rejected",
				method:       http.MethodPost,
				host:         "localhost:31888",
				secFetchSite: "cross-site",
				origins:      []string{"https://evil.example"},
				wantStatus:   http.StatusForbidden,
			},
			{
				name:         "same-site cross-origin POST rejected",
				method:       http.MethodPost,
				host:         "localhost:31888",
				secFetchSite: "same-site",
				origins:      []string{"http://localhost:9000"},
				wantStatus:   http.StatusForbidden,
			},
			{
				name:       "missing Sec-Fetch-Site with mismatched Origin rejected",
				method:     http.MethodPost,
				host:       "localhost:31888",
				origins:    []string{"http://127.0.0.1:9000"},
				wantStatus: http.StatusForbidden,
			},
			{
				name:       "null Origin rejected",
				method:     http.MethodPost,
				host:       "localhost:31888",
				origins:    []string{"null"},
				wantStatus: http.StatusForbidden,
			},
			{
				name:       "multiple Origin headers rejected",
				method:     http.MethodPost,
				host:       "localhost:31888",
				origins:    []string{"http://localhost:31888", "https://evil.example"},
				wantStatus: http.StatusForbidden,
			},
			{
				name:         "cross-site GET allowed",
				method:       http.MethodGet,
				host:         "localhost:31888",
				secFetchSite: "cross-site",
				origins:      []string{"https://evil.example"},
				wantStatus:   http.StatusOK,
			},
			{
				name:         "cross-site HEAD allowed",
				method:       http.MethodHead,
				host:         "localhost:31888",
				secFetchSite: "cross-site",
				origins:      []string{"https://evil.example"},
				wantStatus:   http.StatusOK,
			},
			{
				name:         "cross-site OPTIONS allowed",
				method:       http.MethodOptions,
				host:         "localhost:31888",
				secFetchSite: "cross-site",
				origins:      []string{"https://evil.example"},
				wantStatus:   http.StatusOK,
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequestWithContext(t.Context(), tc.method, "http://"+tc.host+"/apis/v1/namespaces/default/clusters", nil)
				req.Host = tc.host
				if tc.secFetchSite != "" {
					req.Header.Set("Sec-Fetch-Site", tc.secFetchSite)
				}
				for _, origin := range tc.origins {
					req.Header.Add("Origin", origin)
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				assert.Equal(t, tc.wantStatus, rec.Code)
			})
		}
	})

	t.Run("specific allowed origin", func(t *testing.T) {
		h := NewCrossOriginMiddleware("http://localhost:3000")(okHandler)

		// Preflight OPTIONS from allowed origin.
		preflight := httptest.NewRequestWithContext(t.Context(), http.MethodOptions, "http://localhost:31888/apis/v1/namespaces/default/clusters", nil)
		preflight.Header.Set("Origin", "http://localhost:3000")
		preflight.Header.Set("Access-Control-Request-Method", http.MethodPost)
		preflight.Header.Set("Access-Control-Request-Headers", "content-type")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, preflight)
		assert.Equal(t, http.StatusNoContent, rec.Code)
		assert.Equal(t, "http://localhost:3000", rec.Header().Get("Access-Control-Allow-Origin"))
		assert.Equal(t, "content-type", rec.Header().Get("Access-Control-Allow-Headers"))

		// POST from allowed origin.
		allowed := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost:31888/apis/v1/namespaces/default/clusters", nil)
		allowed.Header.Set("Origin", "http://localhost:3000")
		allowed.Header.Set("Sec-Fetch-Site", "same-site")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, allowed)
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "http://localhost:3000", rec.Header().Get("Access-Control-Allow-Origin"))

		// POST from disallowed origin.
		disallowed := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost:31888/apis/v1/namespaces/default/clusters", nil)
		disallowed.Header.Set("Origin", "https://evil.example")
		disallowed.Header.Set("Sec-Fetch-Site", "cross-site")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, disallowed)
		assert.Equal(t, http.StatusForbidden, rec.Code)

		// POST with cross-site Sec-Fetch-Site and empty Origin.
		noOrigin := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost:31888/apis/v1/namespaces/default/clusters", nil)
		noOrigin.Header.Set("Sec-Fetch-Site", "cross-site")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, noOrigin)
		assert.Equal(t, http.StatusForbidden, rec.Code)
	})

	t.Run("wildcard subdomain", func(t *testing.T) {
		h := NewCrossOriginMiddleware("https://*.example.com")(okHandler)

		allowed := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost:31888/apis/v1/namespaces/default/clusters", nil)
		allowed.Header.Set("Origin", "https://app.example.com")
		allowed.Header.Set("Sec-Fetch-Site", "cross-site")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, allowed)
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "https://app.example.com", rec.Header().Get("Access-Control-Allow-Origin"))

		disallowed := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost:31888/apis/v1/namespaces/default/clusters", nil)
		disallowed.Header.Set("Origin", "https://evil.org")
		disallowed.Header.Set("Sec-Fetch-Site", "cross-site")
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, disallowed)
		assert.Equal(t, http.StatusForbidden, rec.Code)
	})

	t.Run("explicit wildcard", func(t *testing.T) {
		h := NewCrossOriginMiddleware("*")(okHandler)

		allowed := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost:31888/apis/v1/namespaces/default/clusters", nil)
		allowed.Header.Set("Origin", "https://app.example.com")
		allowed.Header.Set("Sec-Fetch-Site", "cross-site")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, allowed)
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "*", rec.Header().Get("Access-Control-Allow-Origin"))
	})
}
