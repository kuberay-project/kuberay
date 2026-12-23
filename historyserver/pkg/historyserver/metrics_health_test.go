package historyserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"

	"github.com/emicklei/go-restful/v3"
)

func TestArchivedGrafanaHealth(t *testing.T) {
	for _, tc := range []struct {
		name, body, expectedMessage string
		status                      int
		result                      bool
	}{
		{"healthy", `{"database":"ok"}`, "Grafana running", 200, true},
		{"unhealthy database", `{"database":"failed"}`, "Grafana healthcheck failed. Database not ok.", 200, false},
		{"bad status", `{}`, "Grafana healthcheck failed", 503, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			grafana := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/health" {
					t.Errorf("unexpected path: %s", r.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer grafana.Close()
			cfg := DefaultMetricsConfig()
			cfg.GrafanaHost = grafana.URL
			cfg.GrafanaIframeHost = "https://grafana.example.com"
			handler := &ServerHandler{metricsConfig: cfg, metricsHTTPClient: grafana.Client()}
			req := restful.NewRequest(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/grafana_health", nil))
			req.SetAttribute(COOKIE_SESSION_NAME_KEY, "archived-session")
			req.SetAttribute(COOKIE_CLUSTER_NAME_KEY, "archived-cluster")
			recorder := httptest.NewRecorder()
			handler.getGrafanaHealth(req, restful.NewResponse(recorder))
			var got metricsHealthResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Result != tc.result || got.Msg != tc.expectedMessage {
				t.Fatalf("unexpected response: %+v", got)
			}
			if tc.result && (got.Data["sessionName"] != "archived-session" || got.Data["grafanaClusterFilter"] != "archived-cluster" || got.Data["grafanaHost"] != cfg.GrafanaIframeHost) {
				t.Fatalf("wrong archived session context: %+v", got.Data)
			}
		})
	}
}

func TestArchivedGrafanaDisabled(t *testing.T) {
	handler := &ServerHandler{metricsConfig: MetricsConfig{GrafanaHost: "DISABLED"}}
	req := restful.NewRequest(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/grafana_health", nil))
	req.SetAttribute(COOKIE_SESSION_NAME_KEY, "archived-session")
	recorder := httptest.NewRecorder()
	handler.getGrafanaHealth(req, restful.NewResponse(recorder))
	var got metricsHealthResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !got.Result || got.Data["grafanaHost"] != "DISABLED" {
		t.Fatalf("unexpected disabled response: %+v", got)
	}
}

func TestArchivedPrometheusHealth(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		result     bool
	}{
		{"healthy", `{"status":"success"}`, 200, true},
		{"API failure", `{"status":"error"}`, 200, false},
		{"bad JSON", `{`, 200, false},
		{"bad status", `{}`, 503, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prometheus := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/query" || r.URL.Query().Get("query") != "vector(1)" || r.Header.Get("X-Test-Token") != "secret" {
					t.Errorf("unexpected probe: %s", r.URL)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer prometheus.Close()
			cfg := DefaultMetricsConfig()
			cfg.PrometheusHost = prometheus.URL
			cfg.PrometheusHeaders = map[string]string{"X-Test-Token": "secret"}
			handler := &ServerHandler{metricsConfig: cfg, metricsHTTPClient: prometheus.Client()}
			req := restful.NewRequest(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/prometheus_health", nil))
			req.SetAttribute(COOKIE_SESSION_NAME_KEY, "archived-session")
			recorder := httptest.NewRecorder()
			handler.getPrometheusHealth(req, restful.NewResponse(recorder))
			var got metricsHealthResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Result != tc.result {
				t.Fatalf("unexpected response: %+v", got)
			}
		})
	}
}

func TestArchivedMetricsReuseConnectionAfterError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
	}))
	defer upstream.Close()
	handler := &ServerHandler{
		metricsConfig:     MetricsConfig{GrafanaHost: upstream.URL, PrometheusHost: upstream.URL},
		metricsHTTPClient: upstream.Client(),
	}

	// Each probe after the first should reuse the previous probe's connection.
	for i, probe := range []restful.RouteFunction{handler.archivedGrafanaHealth, handler.archivedPrometheusHealth, handler.archivedGrafanaHealth} {
		reused := false
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
		})
		req := restful.NewRequest(httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))
		probe(req, restful.NewResponse(httptest.NewRecorder()))
		if i > 0 && !reused {
			t.Errorf("probe %d did not reuse the connection after a 503 response", i+1)
		}
	}
}
