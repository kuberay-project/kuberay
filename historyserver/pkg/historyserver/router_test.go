package historyserver

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/emicklei/go-restful/v3"
	"k8s.io/client-go/rest/fake"
)

func TestRouterAPI(t *testing.T) {
	previousContainer := restful.DefaultContainer
	restful.DefaultContainer = restful.NewContainer()
	t.Cleanup(func() {
		restful.DefaultContainer = previousContainer
	})
	routerAPI(&ServerHandler{})

	cases := []struct {
		name       string
		method     string
		path       string
		cookies    map[string]string
		wantStatus int
	}{
		{"authentication_mode", http.MethodGet, "/api/authentication_mode", nil, http.StatusNotFound},
		{"authenticate", http.MethodPost, "/api/authenticate", nil, http.StatusNotFound},
		{"authentication_mode_with_cluster_cookies", http.MethodGet, "/api/authentication_mode", liveCookies(), http.StatusNotFound},
		{"authenticate_with_cluster_cookies", http.MethodPost, "/api/authenticate", liveCookies(), http.StatusNotFound},
		{"cluster_status_requires_cookies", http.MethodGet, "/api/cluster_status", nil, http.StatusBadRequest},
		{"fallback_requires_cookies", http.MethodGet, "/api/custom_endpoint", nil, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			req.Header.Set("Content-Type", restful.MIME_JSON)
			for name, value := range tc.cookies {
				req.AddCookie(&http.Cookie{Name: name, Value: value})
			}
			resp := httptest.NewRecorder()
			restful.DefaultContainer.ServeHTTP(resp, req)

			if resp.Code != tc.wantStatus {
				t.Fatalf("expected %d, got %d: %s", tc.wantStatus, resp.Code, resp.Body.String())
			}
		})
	}
}

func TestProfilingRoutes(t *testing.T) {
	previousContainer, previousMux := restful.DefaultContainer, http.DefaultServeMux
	restful.DefaultContainer = restful.NewContainer()
	http.DefaultServeMux = restful.DefaultContainer.ServeMux
	t.Cleanup(func() {
		restful.DefaultContainer, http.DefaultServeMux = previousContainer, previousMux
	})

	handler := &ServerHandler{
		clientManager:      newTestClientManager(liveRayCluster("team-a", "cluster-a")),
		sessionLoader:      newTestLoader(t, &fakeProcessor{}, loaderTestConfig{}),
		enableLiveClusters: true,
	}
	handler.RegisterRouter()

	live := liveCookies()
	live[COOKIE_CLUSTER_NAMESPACE_KEY] = "team-a"
	serve := func(path, accept string, cookies map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		req.Header.Set("Accept", accept)
		for name, value := range cookies {
			req.AddCookie(&http.Cookie{Name: name, Value: value})
		}
		resp := httptest.NewRecorder()
		restful.DefaultContainer.ServeHTTP(resp, req)
		return resp
	}

	for _, tc := range []struct {
		path, contentType, body string
		status                  int
	}{
		{"/worker/cpu_profile?pid=42&node_id=abc&duration=5&native=0", "image/svg+xml", "<svg/>", http.StatusOK},
		{"/worker/traceback?pid=42&node_id=abc", "text/plain", "worker stack", http.StatusOK},
		{"/task/cpu_profile?task_id=a&attempt_number=0&node_id=abc", "text/html", "<style></style><svg/>", http.StatusOK},
		{"/task/traceback?task_id=a&attempt_number=1&node_id=abc", "text/plain", "task stack", http.StatusOK},
		{"/memory_profile?pid=42&node_id=abc&format=flamegraph", "text/html", "<html>memory</html>", http.StatusOK},
		{"/worker/cpu_profile?pid=42&node_id=abc", "text/plain", "Profiling is disabled", http.StatusForbidden},
	} {
		t.Run(tc.path, func(t *testing.T) {
			handler.httpClient = fake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodGet || req.URL.String() != "http://cluster-a-head-svc.team-a.svc:8265"+tc.path {
					t.Fatalf("unexpected upstream request: %s %s", req.Method, req.URL)
				}
				return &http.Response{
					StatusCode: tc.status,
					Header:     http.Header{"Content-Type": {tc.contentType}},
					Body:       io.NopCloser(strings.NewReader(tc.body)),
				}, nil
			})
			resp := serve(tc.path, tc.contentType, live)
			if resp.Code != tc.status || resp.Header().Get("Content-Type") != tc.contentType || resp.Body.String() != tc.body {
				t.Fatalf("unexpected response: %d %s %q", resp.Code, resp.Header().Get("Content-Type"), resp.Body.String())
			}
			csp := resp.Header().Get("Content-Security-Policy")
			if resp.Header().Get("X-Content-Type-Options") != "nosniff" {
				t.Error("missing nosniff header")
			}
			if !strings.Contains(csp, "sandbox allow-scripts") || strings.Contains(csp, "allow-same-origin") {
				t.Errorf("profile must be isolated from the dashboard origin, got CSP %q", csp)
			}
		})
	}

	stored := liveCookies()
	stored[COOKIE_SESSION_NAME_KEY] = "session_2026-04-22_10-00-00_000000_1"
	for _, tc := range []struct {
		name        string
		cookies     map[string]string
		liveEnabled bool
		status      int
		message     string
	}{
		{"missing cookies", nil, true, http.StatusBadRequest, "Cluster Cookie not found"},
		{"live disabled", live, false, http.StatusForbidden, "live cluster access is disabled"},
		{"stored session", stored, true, http.StatusBadRequest, "profiling requires a live RayCluster"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler.httpClient = fake.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
				t.Fatal("unexpected request to a live head")
				return nil, nil
			})
			handler.enableLiveClusters = tc.liveEnabled
			resp := serve("/worker/cpu_profile", "text/html,application/xhtml+xml,*/*", tc.cookies)
			if resp.Code != tc.status || !strings.Contains(resp.Body.String(), tc.message) {
				t.Fatalf("expected %d with %q, got %d: %s", tc.status, tc.message, resp.Code, resp.Body.String())
			}
		})
	}
}
