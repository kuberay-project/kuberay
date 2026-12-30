package historyserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testRoundTripFunc func(*http.Request) (*http.Response, error)

func (f testRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestRewriteHandler(targetURL *url.URL, useAuthTokenMode bool) *ServerHandler {
	return &ServerHandler{
		enableLiveClusters: true,
		useAuthTokenMode:   useAuthTokenMode,
		httpClient: &http.Client{
			Transport: testRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				cloned := req.Clone(req.Context())
				cloned.URL.Scheme = targetURL.Scheme
				cloned.URL.Host = targetURL.Host
				cloned.Host = targetURL.Host
				return http.DefaultTransport.RoundTrip(cloned)
			}),
		},
	}
}

func callRedirectRequest(t *testing.T, handler *ServerHandler, req *http.Request, attrs map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	rReq := restful.NewRequest(req)
	rReq.SetAttribute(ATTRIBUTE_SERVICE_NAME, ServiceInfo{
		ServiceName: "test-head-svc",
		Namespace:   "team-a",
		Port:        8265,
	})
	for k, v := range attrs {
		rReq.SetAttribute(k, v)
	}
	rec := httptest.NewRecorder()
	rResp := restful.NewResponse(rec)
	rResp.SetRequestAccepts(restful.MIME_JSON)
	handler.redirectRequest(rReq, rResp)
	return rec
}

func assertSecurityHeaders(t *testing.T, h http.Header) {
	t.Helper()
	assert.Equal(t, "nosniff", h.Get("X-Content-Type-Options"))
	assert.Equal(t, "DENY", h.Get("X-Frame-Options"))
	assert.Equal(t, proxyResponseCSP, h.Get("Content-Security-Policy"))
}

func TestRedirectRequestHeaderAllowlist(t *testing.T) {
	for _, useAuthTokenMode := range []bool{false, true} {
		name := "default-mode"
		if useAuthTokenMode {
			name = "auth-token-mode"
		}
		t.Run(name, func(t *testing.T) {
			var received http.Header
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received = r.Header.Clone()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			defer upstream.Close()

			targetURL, err := url.Parse(upstream.URL)
			require.NoError(t, err)
			handler := newTestRewriteHandler(targetURL, useAuthTokenMode)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/", nil)
			req.Header.Set("Accept", "application/json")
			req.Header.Set("Accept-Language", "en-US")
			req.Header.Set("Cache-Control", "no-cache")
			req.Header.Set("If-None-Match", `"abc"`)
			req.Header.Set("If-Modified-Since", "Mon, 01 Jan 2024 00:00:00 GMT")
			req.Header.Set("Range", "bytes=0-10")
			req.Header.Set("User-Agent", "Mozilla/5.0 TestBrowser")
			req.Header.Set("Sec-Fetch-Site", "same-origin")
			req.Header.Set("Sec-Fetch-Mode", "cors")
			req.Header.Set("Sec-Fetch-Dest", "empty")
			req.Header.Set("Sec-Fetch-User", "?1")
			req.Header.Set("Connection", "Keep-Alive, Accept-Language")

			// Disallowed caller headers.
			req.Header.Set("Cookie", "session=viewer; ray-authentication-token=secret-token")
			req.Header.Set("Authorization", "Bearer viewer-jwt")
			req.Header.Set("X-Ray-Authorization", "Bearer caller-ray-token")
			req.Header.Set("Proxy-Authorization", "Basic dXNlcjpwYXNz")
			req.Header.Set("X-Auth-Request-Access-Token", "proxy-token")
			req.Header.Set("X-Forwarded-For", "10.0.0.1")
			req.Header.Set("Metadata-Flavor", "Google")
			req.Header.Set("Origin", "http://127.0.0.1:8080")
			req.Header.Set("Referer", "http://127.0.0.1:8080/#/overview")
			req.Header.Set("Accept-Encoding", "br, gzip")
			req.Header.Set("Keep-Alive", "timeout=5")

			var attrs map[string]any
			if useAuthTokenMode {
				attrs = map[string]any{ATTRIBUTE_AUTH_TOKEN: "managed-cluster-token"}
			}
			rec := callRedirectRequest(t, handler, req, attrs)
			require.Equal(t, http.StatusOK, rec.Code)
			assertSecurityHeaders(t, rec.Header())

			assert.Equal(t, "application/json", received.Get("Accept"))
			assert.Equal(t, "no-cache", received.Get("Cache-Control"))
			assert.Equal(t, `"abc"`, received.Get("If-None-Match"))
			assert.Equal(t, "Mon, 01 Jan 2024 00:00:00 GMT", received.Get("If-Modified-Since"))
			assert.Equal(t, "bytes=0-10", received.Get("Range"))
			assert.Equal(t, "Mozilla/5.0 TestBrowser", received.Get("User-Agent"))
			assert.Equal(t, "same-origin", received.Get("Sec-Fetch-Site"))
			assert.Equal(t, "cors", received.Get("Sec-Fetch-Mode"))
			assert.Equal(t, "empty", received.Get("Sec-Fetch-Dest"))
			assert.Equal(t, "?1", received.Get("Sec-Fetch-User"))

			// Stripped because named in Connection.
			assert.Empty(t, received.Get("Accept-Language"))
			assert.Empty(t, received.Get("Connection"))
			assert.Empty(t, received.Get("Keep-Alive"))

			assert.Empty(t, received.Get("Cookie"))
			assert.Empty(t, received.Get("Authorization"))
			assert.Empty(t, received.Get("Proxy-Authorization"))
			assert.Empty(t, received.Get("X-Auth-Request-Access-Token"))
			assert.Empty(t, received.Get("X-Forwarded-For"))
			assert.Empty(t, received.Get("Metadata-Flavor"))
			assert.Empty(t, received.Get("Origin"))
			assert.Empty(t, received.Get("Referer"))
			if useAuthTokenMode {
				assert.Equal(t, "Bearer managed-cluster-token", received.Get("X-Ray-Authorization"))
			} else {
				assert.Empty(t, received.Get("X-Ray-Authorization"))
			}
			// Go's transport may add Accept-Encoding: gzip, never the caller's br value.
			assert.NotContains(t, received.Get("Accept-Encoding"), "br")
		})
	}

	t.Run("preserves Accept-Language when not in Connection", func(t *testing.T) {
		var received http.Header
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received = r.Header.Clone()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer upstream.Close()

		targetURL, err := url.Parse(upstream.URL)
		require.NoError(t, err)
		handler := newTestRewriteHandler(targetURL, false)

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/", nil)
		req.Header.Set("Accept-Language", "en-US")
		rec := callRedirectRequest(t, handler, req, nil)
		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "en-US", received.Get("Accept-Language"))
	})
}

func TestRedirectRequestResponseContentTypesAndHeaders(t *testing.T) {
	t.Run("allowed content types", func(t *testing.T) {
		cases := []struct {
			name   string
			status int
			ct     string
			wantCT string
			body   string
		}{
			{"json", http.StatusOK, "application/json", "application/json", `{"ok":true}`},
			{"json utf8", http.StatusOK, "application/json; charset=utf-8", "application/json; charset=utf-8", `{"ok":true}`},
			{"plain utf8", http.StatusOK, "text/plain; charset=UTF-8", "text/plain; charset=utf-8", "hello log"},
			{"event stream", http.StatusOK, "text/event-stream", "text/event-stream", "data: line\n\n"},
			{"octet stream", http.StatusOK, "application/octet-stream", "application/octet-stream", "binary"},
			{"no content empty ct", http.StatusNoContent, "", "", ""},
			{"not modified empty ct", http.StatusNotModified, "", "", ""},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if tc.ct != "" {
						w.Header().Set("Content-Type", tc.ct)
					}
					w.Header().Set("Cache-Control", "public, max-age=60")
					w.Header().Set("ETag", `"etag-1"`)
					w.Header().Set("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT")
					w.Header().Set("Vary", "Accept")
					w.Header().Set("Set-Cookie", "upstream=value")
					w.Header().Set("Location", "http://example.invalid/redirect")
					w.Header().Set("Refresh", "0;url=http://example.invalid")
					w.Header().Set("Access-Control-Allow-Origin", "*")
					w.Header().Set("Service-Worker-Allowed", "/")
					w.Header().Set("Server", "custom-upstream")
					w.Header().Set("Connection", "Vary")
					w.Header().Set("Content-Security-Policy", "default-src * 'unsafe-inline'")
					w.Header().Set("X-Frame-Options", "ALLOWALL")
					w.Header().Set("X-Content-Type-Options", "none")
					w.WriteHeader(tc.status)
					if tc.body != "" {
						_, _ = w.Write([]byte(tc.body))
					}
				}))
				defer upstream.Close()

				targetURL, err := url.Parse(upstream.URL)
				require.NoError(t, err)
				handler := newTestRewriteHandler(targetURL, false)

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/", nil)
				rec := callRedirectRequest(t, handler, req, nil)
				assert.Equal(t, tc.status, rec.Code)
				assert.Equal(t, tc.wantCT, rec.Header().Get("Content-Type"))
				assert.Equal(t, "public, max-age=60", rec.Header().Get("Cache-Control"))
				assert.Equal(t, `"etag-1"`, rec.Header().Get("ETag"))
				assert.Equal(t, "Mon, 01 Jan 2024 00:00:00 GMT", rec.Header().Get("Last-Modified"))
				assert.Empty(t, rec.Header().Get("Vary"))
				assert.Empty(t, rec.Header().Get("Set-Cookie"))
				assert.Empty(t, rec.Header().Get("Location"))
				assert.Empty(t, rec.Header().Get("Refresh"))
				assert.Empty(t, rec.Header().Get("Access-Control-Allow-Origin"))
				assert.Empty(t, rec.Header().Get("Service-Worker-Allowed"))
				assert.Empty(t, rec.Header().Get("Server"))
				assert.Empty(t, rec.Header().Get("Connection"))
				assertSecurityHeaders(t, rec.Header())
				assert.Equal(t, tc.body, rec.Body.String())
			})
		}
	})

	t.Run("rejected content types", func(t *testing.T) {
		cases := []struct {
			name string
			cts  []string
		}{
			{"text html", []string{"text/html"}},
			{"text html utf8", []string{"text/html; charset=utf-8"}},
			{"svg", []string{"image/svg+xml"}},
			{"xhtml", []string{"application/xhtml+xml"}},
			{"text xml", []string{"text/xml"}},
			{"application xml", []string{"application/xml"}},
			{"javascript", []string{"text/javascript"}},
			{"mixed replace", []string{"multipart/x-mixed-replace; boundary=abc"}},
			{"malformed", []string{"not/a/valid/type"}},
			{"missing on 200", nil},
			{"duplicate", []string{"application/json", "text/html"}},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if len(tc.cts) == 0 {
						// Explicitly suppress net/http content sniffing.
						w.Header()["Content-Type"] = nil
					} else {
						for _, ct := range tc.cts {
							w.Header().Add("Content-Type", ct)
						}
					}
					w.Header().Set("Set-Cookie", "upstream=value")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("<html><body>upstream-marker</body></html>"))
				}))
				defer upstream.Close()

				targetURL, err := url.Parse(upstream.URL)
				require.NoError(t, err)
				handler := newTestRewriteHandler(targetURL, false)

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v0/custom", nil)
				rec := callRedirectRequest(t, handler, req, nil)
				assert.Equal(t, http.StatusBadGateway, rec.Code)
				assert.Empty(t, rec.Header().Get("Set-Cookie"))
				assert.NotContains(t, rec.Body.String(), "upstream-marker")
				assertSecurityHeaders(t, rec.Header())
			})
		}
	})

	t.Run("content disposition sanitization", func(t *testing.T) {
		cases := []struct {
			name   string
			values []string
			want   string
		}{
			{"valid timeline json", []string{`attachment; filename="timeline-01000000.json"`}, "attachment; filename=timeline-01000000.json"},
			{"valid log file", []string{`attachment; filename="raylet.out"`}, "attachment; filename=raylet.out"},
			{"inline stripped", []string{`inline; filename="page.html"`}, ""},
			{"duplicate stripped", []string{`attachment; filename="a.log"`, `attachment; filename="b.log"`}, ""},
			{"malformed stripped", []string{`attachment; filename="unterminated`}, ""},
			{"slash in filename", []string{`attachment; filename="dir/file.log"`}, "attachment"},
			{"backslash in filename", []string{`attachment; filename="dir\\file.log"`}, "attachment"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "text/plain; charset=utf-8")
					for _, v := range tc.values {
						w.Header().Add("Content-Disposition", v)
					}
					_, _ = w.Write([]byte("ok"))
				}))
				defer upstream.Close()

				targetURL, err := url.Parse(upstream.URL)
				require.NoError(t, err)
				handler := newTestRewriteHandler(targetURL, false)

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v0/logs/file", nil)
				rec := callRedirectRequest(t, handler, req, nil)
				assert.Equal(t, http.StatusOK, rec.Code)
				assert.Equal(t, tc.want, rec.Header().Get("Content-Disposition"))
				assertSecurityHeaders(t, rec.Header())
			})
		}

		t.Run("control characters in filename direct", func(t *testing.T) {
			got, ok := sanitizeProxyContentDisposition([]string{"attachment; filename=\"bad\r\nname.log\""})
			assert.False(t, ok)
			assert.Empty(t, got)

			got, ok = sanitizeProxyContentDisposition([]string{"attachment; filename=\"bad\x00name.log\""})
			if ok {
				assert.Equal(t, "attachment", got)
			} else {
				assert.Empty(t, got)
			}
		})
	})
}

func TestRedirectRequestGrafanaHealthValidation(t *testing.T) {
	validPayload := `{
		"result": true,
		"msg": "Grafana running",
		"data": {
			"grafanaHost": "http://127.0.0.1:3000",
			"grafanaOrgId": "1",
			"sessionName": "session_2026_12_22",
			"dashboardUids": {
				"default": "rayDefaultDashboard"
			},
			"dashboardDatasource": "Prometheus",
			"grafanaClusterFilter": null
		}
	}`

	t.Run("allowed payloads", func(t *testing.T) {
		cases := []struct {
			name    string
			path    string
			status  int
			payload string
		}{
			{"localhost grafana", "/api/grafana_health", http.StatusOK, validPayload},
			{"trailing slash", "/api/grafana_health/", http.StatusOK, validPayload},
			{"https subpath", "/api/grafana_health", http.StatusOK, `{"result":true,"msg":"ok","data":{"grafanaHost":"https://grafana.example.com/grafana","grafanaOrgId":2,"sessionName":"s1","dashboardUids":{"default":"dash-1"}}}`},
			{"disabled", "/api/grafana_health", http.StatusOK, `{"result":true,"msg":"Grafana disabled","data":{"grafanaHost":"DISABLED"}}`},
			{"healthcheck error json", "/api/grafana_health", http.StatusOK, `{"result":false,"msg":"Grafana healthcheck failed","data":{"status":500}}`},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.payload))
				}))
				defer upstream.Close()

				targetURL, err := url.Parse(upstream.URL)
				require.NoError(t, err)
				handler := newTestRewriteHandler(targetURL, false)

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.path, nil)
				req.Host = "127.0.0.1:8080"
				rec := callRedirectRequest(t, handler, req, nil)
				assert.Equal(t, tc.status, rec.Code)
				assert.JSONEq(t, tc.payload, rec.Body.String())
				assertSecurityHeaders(t, rec.Header())
			})
		}
	})

	t.Run("rejected payloads", func(t *testing.T) {
		cases := []struct {
			name    string
			path    string
			ct      string
			headers map[string]string
			host    string
			payload string
		}{
			{"relative path", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"/api/v0/custom?g="}}`},
			{"trailing slash relative path", "/api/grafana_health/", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"/api/v0/custom?g="}}`},
			{"empty grafanaHost", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":""}}`},
			{"protocol relative", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"//127.0.0.1:8265/api/x"}}`},
			{"javascript scheme", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"javascript:alert(1)//"}}`},
			{"data scheme", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"data:text/html,hello"}}`},
			{"query component", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000?g="}}`},
			{"fragment component", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000#x"}}`},
			{"userinfo", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://u@127.0.0.1:3000"}}`},
			{"backslash", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000\\api"}}`},
			{"dot-dot path", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000/a/../b"}}`},
			{"api route prefix", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000/api/v0/x"}}`},
			{"enter_cluster route prefix", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000/enter_cluster/a/b/c"}}`},
			{"same host via Host", "/api/grafana_health", "application/json", nil, "127.0.0.1:28265", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:28265"}}`},
			{"same host via X-Forwarded-Host", "/api/grafana_health", "application/json", map[string]string{"X-Forwarded-Host": "hs.example.com:8443"}, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"https://hs.example.com:8443"}}`},
			{"same host via Origin", "/api/grafana_health", "application/json", map[string]string{"Origin": "http://127.0.0.1:28265"}, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:28265"}}`},
			{"same host via Referer", "/api/grafana_health", "application/json", map[string]string{"Referer": "http://127.0.0.1:28265/#/overview"}, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:28265"}}`},
			{"non-string grafanaHost", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":["/api/v0/x?g="]}}`},
			{"traversal dashboardUid", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000","dashboardUids":{"default":"../../api/v0/x"}}}`},
			{"bad grafanaOrgId", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000","grafanaOrgId":"1&x=2"}}`},
			{"bad sessionName", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"data":{"grafanaHost":"http://127.0.0.1:3000","sessionName":"s&foo=bar"}}`},
			{"invalid json", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{not json`},
			{"trailing json", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true}{"extra":1}`},
			{"oversized body", "/api/grafana_health", "application/json", nil, "127.0.0.1:8080", `{"result":true,"msg":"` + strings.Repeat("a", maxGrafanaHealthBodyBytes+10) + `"}`},
			{"non-json content type", "/api/grafana_health", "text/plain", nil, "127.0.0.1:8080", validPayload},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", tc.ct)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.payload))
				}))
				defer upstream.Close()

				targetURL, err := url.Parse(upstream.URL)
				require.NoError(t, err)
				handler := newTestRewriteHandler(targetURL, false)

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.path, nil)
				req.Host = tc.host
				for k, v := range tc.headers {
					req.Header.Set(k, v)
				}
				rec := callRedirectRequest(t, handler, req, nil)
				assert.Equal(t, http.StatusBadGateway, rec.Code)
				assertSecurityHeaders(t, rec.Header())
			})
		}
	})

	t.Run("nil httpClient returns 500 with security headers", func(t *testing.T) {
		handler := &ServerHandler{enableLiveClusters: true}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/", nil)
		rec := callRedirectRequest(t, handler, req, nil)
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
		assertSecurityHeaders(t, rec.Header())
	})
}

func TestClusterContextCookiesAttributes(t *testing.T) {
	expectedNames := []string{
		COOKIE_CLUSTER_NAME_KEY,
		COOKIE_CLUSTER_NAMESPACE_KEY,
		COOKIE_SESSION_NAME_KEY,
		COOKIE_OWNER_KIND_KEY,
		COOKIE_OWNER_NAME_KEY,
	}

	assertCookieAttrs := func(t *testing.T, cookies []*http.Cookie) {
		t.Helper()
		byName := make(map[string]*http.Cookie, len(cookies))
		for _, c := range cookies {
			byName[c.Name] = c
		}
		for _, name := range expectedNames {
			c, ok := byName[name]
			require.True(t, ok, "missing cookie %s", name)
			assert.True(t, c.HttpOnly, "cookie %s should be HttpOnly", name)
			assert.Equal(t, http.SameSiteLaxMode, c.SameSite, "cookie %s should be SameSite=Lax", name)
			assert.Equal(t, "/", c.Path)
			assert.Equal(t, 600, c.MaxAge)
		}
	}

	t.Run("enter_cluster", func(t *testing.T) {
		prevContainer := restful.DefaultContainer
		restful.DefaultContainer = restful.NewContainer()
		t.Cleanup(func() {
			restful.DefaultContainer = prevContainer
		})

		handler := newDisabledLiveHandler(t, SessionStatusProcessed)
		routerRayClusterSet(handler)

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/enter_cluster/default/raycluster/cluster-running/latest", nil)
		req.Header.Set("Accept", restful.MIME_JSON)
		rec := httptest.NewRecorder()
		restful.DefaultContainer.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)

		var body map[string]string
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
		assert.Equal(t, "success", body["result"])
		assertCookieAttrs(t, rec.Result().Cookies())
	})

	t.Run("CookieHandle", func(t *testing.T) {
		handler := &ServerHandler{
			clientManager:      newTestClientManager(liveRayCluster("team-a", "cluster-a")),
			enableLiveClusters: true,
		}
		cookies := liveCookies()
		cookies[COOKIE_CLUSTER_NAMESPACE_KEY] = "team-a"
		rec, reached := serveThroughCookieHandle(handler, cookies)
		require.True(t, reached)
		require.Equal(t, http.StatusOK, rec.Code)
		assertCookieAttrs(t, rec.Result().Cookies())
	})
}
