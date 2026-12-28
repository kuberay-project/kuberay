package historyserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

func newRewriteTransport(targetURL *url.URL, base http.RoundTripper) http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		cloned := req.Clone(req.Context())
		cloned.URL.Scheme = targetURL.Scheme
		cloned.URL.Host = targetURL.Host
		cloned.Host = targetURL.Host
		return base.RoundTrip(cloned)
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func invokeRedirectRequest(t *testing.T, handler *ServerHandler, req *http.Request, svcInfo ServiceInfo, attrs map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	rReq := restful.NewRequest(req)
	rReq.SetAttribute(ATTRIBUTE_SERVICE_NAME, svcInfo)
	for k, v := range attrs {
		rReq.SetAttribute(k, v)
	}
	rec := httptest.NewRecorder()
	rResp := restful.NewResponse(rec)
	rResp.SetRequestAccepts(restful.MIME_JSON)
	handler.redirectRequest(rReq, rResp)
	return rec
}

func TestNewServerHandlerProxyClientConfig(t *testing.T) {
	var apiHits atomic.Int32
	var receivedAuth atomic.Value
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiHits.Add(1)
		receivedAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer apiServer.Close()

	var otherHits atomic.Int32
	otherServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		otherHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer otherServer.Close()

	cfg := &types.RayHistoryServerConfig{}

	t.Run("kubernetes proxy mode sets CheckRedirect and restricts origin", func(t *testing.T) {
		cm := &ClientManager{
			configs: []*rest.Config{
				{
					Host:        apiServer.URL,
					BearerToken: "test-kube-token",
				},
			},
		}
		handler, err := NewServerHandler(cfg, "/dashboard", nil, cm, nil, true, false, true)
		require.NoError(t, err)
		require.NotNil(t, handler.httpClient)
		require.NotNil(t, handler.httpClient.CheckRedirect)
		require.ErrorIs(t, handler.httpClient.CheckRedirect(nil, nil), http.ErrUseLastResponse)

		okReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, apiServer.URL+"/api/v1/namespaces", nil)
		require.NoError(t, err)
		resp, err := handler.httpClient.Do(okReq)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, int32(1), apiHits.Load())
		assert.Equal(t, "Bearer test-kube-token", receivedAuth.Load())

		otherReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, otherServer.URL+"/other", nil)
		require.NoError(t, err)
		otherResp, err := handler.httpClient.Do(otherReq)
		if otherResp != nil {
			_ = otherResp.Body.Close()
		}
		require.Error(t, err)
		assert.Equal(t, int32(0), otherHits.Load())

		parsedAPI, err := url.Parse(apiServer.URL)
		require.NoError(t, err)
		downgradedReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+parsedAPI.Host+"/api", nil)
		require.NoError(t, err)
		downgradedResp, err := handler.httpClient.Do(downgradedReq)
		if downgradedResp != nil {
			_ = downgradedResp.Body.Close()
		}
		require.Error(t, err)

		mismatchedHostReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, apiServer.URL+"/api", nil)
		require.NoError(t, err)
		mismatchedHostReq.Host = "other.example.com:80"
		mismatchedResp, err := handler.httpClient.Do(mismatchedHostReq)
		if mismatchedResp != nil {
			_ = mismatchedResp.Body.Close()
		}
		require.Error(t, err)
		assert.Equal(t, int32(1), apiHits.Load())
	})

	t.Run("in-cluster mode sets CheckRedirect", func(t *testing.T) {
		cm := &ClientManager{
			configs: []*rest.Config{
				{Host: apiServer.URL},
			},
		}
		handler, err := NewServerHandler(cfg, "/dashboard", nil, cm, nil, false, false, true)
		require.NoError(t, err)
		require.NotNil(t, handler.httpClient)
		require.NotNil(t, handler.httpClient.CheckRedirect)
		require.ErrorIs(t, handler.httpClient.CheckRedirect(nil, nil), http.ErrUseLastResponse)
	})

	t.Run("invalid API server host returns error", func(t *testing.T) {
		for _, badHost := range []string{"", "example.com:6443", "https://", "https://user:pass@example.com:6443", "ftp://example.com"} {
			cm := &ClientManager{
				configs: []*rest.Config{{Host: badHost}},
			}
			_, err := NewServerHandler(cfg, "/dashboard", nil, cm, nil, true, false, true)
			require.Error(t, err, "expected error for host %q", badHost)
		}
	})
}

func TestRedirectRequestRejectsUpstreamRedirects(t *testing.T) {
	var redirectTargetHits atomic.Int32
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectTargetHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("unexpected-target-body"))
	}))
	defer redirectTarget.Close()

	var statusCode atomic.Int32
	var location atomic.Value
	var upstreamHits atomic.Int32
	var lastAuth atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		lastAuth.Store(r.Header.Get("Authorization"))
		code := int(statusCode.Load())
		if code == http.StatusNotModified {
			w.Header().Set("ETag", `"v1"`)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Location", location.Load().(string))
		w.Header().Add("Set-Cookie", "session_name=other; Path=/")
		w.WriteHeader(code)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	require.NoError(t, err)

	svcInfo := ServiceInfo{ServiceName: "head-svc", Namespace: "tenant-a", Port: 8265}

	t.Run("kubernetes proxy mode rejects 302 without following", func(t *testing.T) {
		redirectTargetHits.Store(0)
		upstreamHits.Store(0)
		statusCode.Store(http.StatusFound)
		location.Store(redirectTarget.URL + "/dest")

		cm := &ClientManager{
			configs: []*rest.Config{{Host: upstream.URL, BearerToken: "kube-token"}},
		}
		handler, err := NewServerHandler(&types.RayHistoryServerConfig{}, "/dashboard", nil, cm, nil, true, false, true)
		require.NoError(t, err)

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/x", nil)
		rec := invokeRedirectRequest(t, handler, req, svcInfo, nil)

		assert.Equal(t, http.StatusBadGateway, rec.Code)
		assert.Empty(t, rec.Header().Get("Location"))
		assert.Empty(t, rec.Result().Cookies())
		assert.Equal(t, int32(1), upstreamHits.Load())
		assert.Equal(t, "Bearer kube-token", lastAuth.Load())
		assert.Equal(t, int32(0), redirectTargetHits.Load())
	})

	t.Run("in-cluster mode rejects redirect statuses", func(t *testing.T) {
		codes := []int32{
			http.StatusMovedPermanently,
			http.StatusFound,
			http.StatusSeeOther,
			http.StatusTemporaryRedirect,
			http.StatusPermanentRedirect,
		}
		locations := []string{
			redirectTarget.URL + "/dest",
			"/enter_cluster/other/raycluster/demo/live",
		}
		for _, code := range codes {
			for _, loc := range locations {
				redirectTargetHits.Store(0)
				upstreamHits.Store(0)
				statusCode.Store(code)
				location.Store(loc)

				handler := &ServerHandler{
					enableLiveClusters: true,
					httpClient: &http.Client{
						Transport: newRewriteTransport(upstreamURL, http.DefaultTransport),
					},
				}

				req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/x", nil)
				rec := invokeRedirectRequest(t, handler, req, svcInfo, nil)

				assert.Equal(t, http.StatusBadGateway, rec.Code, "code=%d loc=%s", code, loc)
				assert.Empty(t, rec.Header().Get("Location"), "code=%d loc=%s", code, loc)
				assert.Empty(t, rec.Result().Cookies(), "code=%d loc=%s", code, loc)
				assert.Equal(t, int32(1), upstreamHits.Load(), "code=%d loc=%s", code, loc)
				assert.Equal(t, int32(0), redirectTargetHits.Load(), "code=%d loc=%s", code, loc)
			}
		}
	})

	t.Run("304 not modified passes through", func(t *testing.T) {
		upstreamHits.Store(0)
		statusCode.Store(http.StatusNotModified)
		handler := &ServerHandler{
			enableLiveClusters: true,
			httpClient: &http.Client{
				CheckRedirect: noFollowRedirect,
				Transport:     newRewriteTransport(upstreamURL, http.DefaultTransport),
			},
		}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/x", nil)
		rec := invokeRedirectRequest(t, handler, req, svcInfo, nil)

		assert.Equal(t, http.StatusNotModified, rec.Code)
		assert.Equal(t, `"v1"`, rec.Header().Get("ETag"))
		assert.Equal(t, int32(1), upstreamHits.Load())
	})
}

func TestRedirectRequestHeaderFiltering(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Upstream", "ok")
		w.Header().Add("Set-Cookie", "upstream=value; Path=/")
		w.Header().Set("Connection", "keep-alive, X-Hop-Resp")
		w.Header().Set("Keep-Alive", "timeout=5")
		w.Header().Set("X-Hop-Resp", "drop-me")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(r.Header)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	require.NoError(t, err)

	svcInfo := ServiceInfo{ServiceName: "head-svc", Namespace: "tenant-a", Port: 8265}

	makeRequest := func() *http.Request {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/", nil)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("X-Custom", "keep")
		req.Header.Set("Authorization", "Bearer caller-token")
		req.Header.Set("Cookie", "cluster_name=evil; other=secret")
		req.Header.Set("Metadata", "true")
		req.Header.Set("Metadata-Flavor", "Google")
		req.Header.Set("X-Aws-Ec2-Metadata-Token", "aws-token")
		req.Header.Set("X-Aws-Ec2-Metadata-Token-Ttl-Seconds", "21600")
		req.Header.Set("X-Google-Metadata-Request", "true")
		req.Header.Set("Proxy-Authorization", "Basic abc")
		req.Header.Set("Connection", "keep-alive, X-Hop-Req")
		req.Header.Set("Keep-Alive", "timeout=10")
		req.Header.Set("X-Hop-Req", "drop-me")
		req.Header.Set(utils.RayAuthHeader, "Bearer client-supplied")
		return req
	}

	assertFilteredHeaders := func(t *testing.T, rec *httptest.ResponseRecorder, wantRayAuth string) {
		t.Helper()
		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
		assert.Equal(t, "ok", rec.Header().Get("X-Upstream"))
		assert.Empty(t, rec.Header().Get("Set-Cookie"))
		assert.Empty(t, rec.Header().Get("Connection"))
		assert.Empty(t, rec.Header().Get("Keep-Alive"))
		assert.Empty(t, rec.Header().Get("X-Hop-Resp"))

		var echoed http.Header
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &echoed))
		assert.Equal(t, "application/json", echoed.Get("Accept"))
		assert.Equal(t, "keep", echoed.Get("X-Custom"))
		assert.Equal(t, wantRayAuth, echoed.Get(utils.RayAuthHeader))
		for _, stripped := range []string{
			"Authorization",
			"Cookie",
			"Metadata",
			"Metadata-Flavor",
			"X-Aws-Ec2-Metadata-Token",
			"X-Aws-Ec2-Metadata-Token-Ttl-Seconds",
			"X-Google-Metadata-Request",
			"Proxy-Authorization",
			"Connection",
			"Keep-Alive",
			"X-Hop-Req",
		} {
			assert.Empty(t, echoed.Get(stripped), "expected header %s to be stripped", stripped)
		}
	}

	t.Run("default mode strips sensitive and hop-by-hop headers", func(t *testing.T) {
		handler := &ServerHandler{
			enableLiveClusters: true,
			httpClient: &http.Client{
				CheckRedirect: noFollowRedirect,
				Transport:     newRewriteTransport(upstreamURL, http.DefaultTransport),
			},
		}
		rec := invokeRedirectRequest(t, handler, makeRequest(), svcInfo, nil)
		assertFilteredHeaders(t, rec, "Bearer client-supplied")
	})

	t.Run("auth token mode replaces client ray auth header", func(t *testing.T) {
		handler := &ServerHandler{
			enableLiveClusters: true,
			useAuthTokenMode:   true,
			httpClient: &http.Client{
				CheckRedirect: noFollowRedirect,
				Transport:     newRewriteTransport(upstreamURL, http.DefaultTransport),
			},
		}
		rec := invokeRedirectRequest(t, handler, makeRequest(), svcInfo, map[string]any{
			ATTRIBUTE_AUTH_TOKEN: "managed-token",
		})
		assertFilteredHeaders(t, rec, "Bearer managed-token")
	})
}

func TestRedirectRequestTargetValidation(t *testing.T) {
	var upstreamHits atomic.Int32
	var receivedPaths []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		receivedPaths = append(receivedPaths, r.URL.RequestURI())
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	require.NoError(t, err)

	handler := &ServerHandler{
		enableLiveClusters: true,
		httpClient: &http.Client{
			CheckRedirect: noFollowRedirect,
			Transport:     newRewriteTransport(upstreamURL, http.DefaultTransport),
		},
	}

	invalidCases := []struct {
		name    string
		svcInfo ServiceInfo
		target  string
	}{
		{
			name:    "invalid service name",
			svcInfo: ServiceInfo{ServiceName: "bad.svc/name", Namespace: "default", Port: 8265},
			target:  "/api/jobs/",
		},
		{
			name:    "invalid namespace",
			svcInfo: ServiceInfo{ServiceName: "head-svc", Namespace: "BAD_NS", Port: 8265},
			target:  "/api/jobs/",
		},
		{
			name:    "zero port",
			svcInfo: ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: 0},
			target:  "/api/jobs/",
		},
		{
			name:    "negative port",
			svcInfo: ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: -1},
			target:  "/api/jobs/",
		},
		{
			name:    "out of range port",
			svcInfo: ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: 70000},
			target:  "/api/jobs/",
		},
		{
			name:    "dot-dot path segment",
			svcInfo: ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: 8265},
			target:  "/api/../secrets",
		},
		{
			name:    "encoded dot-dot path segment",
			svcInfo: ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: 8265},
			target:  "/api/%2e%2e/%2e%2e/secrets",
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			upstreamHits.Store(0)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.target, nil)
			rec := invokeRedirectRequest(t, handler, req, tc.svcInfo, nil)
			assert.Equal(t, http.StatusBadRequest, rec.Code)
			assert.Equal(t, int32(0), upstreamHits.Load())
		})
	}

	validCases := []struct {
		name     string
		target   string
		wantPath string
	}{
		{"trailing slash", "/api/jobs/", "/api/jobs/"},
		{"query string", "/api/jobs/?limit=10&sort=asc", "/api/jobs/?limit=10&sort=asc"},
		{"non-traversal double dots", "/api/jobs/job..1", "/api/jobs/job..1"},
	}

	validSvc := ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: 8265}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			upstreamHits.Store(0)
			receivedPaths = nil
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tc.target, nil)
			rec := invokeRedirectRequest(t, handler, req, validSvc, nil)
			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, int32(1), upstreamHits.Load())
			assert.Equal(t, []string{tc.wantPath}, receivedPaths)
		})
	}

	t.Run("nil http client returns 500", func(t *testing.T) {
		nilClientHandler := &ServerHandler{enableLiveClusters: true}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/", nil)
		rec := invokeRedirectRequest(t, nilClientHandler, req, validSvc, nil)
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
	})

	t.Run("missing kubernetes config in proxy mode returns 500", func(t *testing.T) {
		proxyHandler := &ServerHandler{
			enableLiveClusters: true,
			useKubernetesProxy: true,
			httpClient:         &http.Client{CheckRedirect: noFollowRedirect},
		}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/", nil)
		rec := invokeRedirectRequest(t, proxyHandler, req, validSvc, nil)
		assert.Equal(t, http.StatusInternalServerError, rec.Code)
	})

	t.Run("non-empty path without leading slash stays valid", func(t *testing.T) {
		built, err := handler.buildProxyTargetURL(validSvc, &url.URL{Path: "api/jobs/"})
		require.NoError(t, err)
		assert.True(t, strings.HasSuffix(built, "/api/jobs/"))
	})
}
