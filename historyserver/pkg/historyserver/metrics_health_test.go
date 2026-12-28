package historyserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"testing"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/require"
)

func TestArchivedGrafanaHealth(t *testing.T) {
	for _, tc := range []struct {
		name, body, expectedMessage string
		status, expectedStatus      int
		expectedErrorData           map[string]any
	}{
		{"healthy", `{"database":"ok"}`, "Grafana running", 200, 200, nil},
		{
			"unhealthy database", `{"database":"failed","version":"11"}`, "Grafana healthcheck failed. Database not ok.", 200, 500,
			map[string]any{"status": float64(200), "json": map[string]any{"database": "failed", "version": "11"}},
		},
		{"bad status", `{}`, "Grafana healthcheck failed", 503, 500, map[string]any{"status": float64(503)}},
		{"bad JSON", `{`, "Grafana healthcheck failed", 200, 500, nil},
		{"missing database", `{}`, "Grafana healthcheck failed", 200, 500, nil},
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
			require.Equal(t, tc.expectedStatus, recorder.Code)
			require.Equal(t, tc.expectedStatus == http.StatusOK, got.Result)
			require.Equal(t, tc.expectedMessage, got.Msg)
			switch {
			case got.Result:
				require.Equal(t, "archived-session", got.Data["sessionName"])
				require.Equal(t, "archived-cluster", got.Data["grafanaClusterFilter"])
				require.Equal(t, cfg.GrafanaIframeHost, got.Data["grafanaHost"])
			case tc.expectedErrorData != nil:
				require.Equal(t, tc.expectedErrorData, got.Data)
			default:
				require.NotEmpty(t, got.Data["exception"])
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
	require.Equal(t, http.StatusOK, recorder.Code)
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
		name, body             string
		status, expectedStatus int
	}{
		{"healthy", `{"status":"success"}`, 200, 200},
		{"API failure", `{"status":"error"}`, 200, 500},
		{"bad JSON", `{`, 200, 500},
		{"bad status", `{}`, 503, 500},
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
			require.Equal(t, tc.expectedStatus, recorder.Code)
			require.Equal(t, tc.expectedStatus == http.StatusOK, got.Result)
			if got.Result {
				require.Equal(t, "prometheus running", got.Msg)
				require.Equal(t, map[string]any{}, got.Data)
			} else {
				require.Equal(t, "prometheus healthcheck failed.", got.Msg)
				require.Equal(t, map[string]any{"status": float64(tc.status)}, got.Data)
			}
		})
	}
}

func TestArchivedMetricsRequestError(t *testing.T) {
	const endpoint = "https://metrics.example.com?token=private"
	handler := &ServerHandler{
		metricsConfig:     MetricsConfig{GrafanaHost: endpoint, PrometheusHost: endpoint},
		metricsHTTPClient: http.DefaultClient,
	}
	for _, tc := range []struct {
		name, field string
		probe       restful.RouteFunction
	}{
		{"grafana", "exception", handler.archivedGrafanaHealth},
		{"prometheus", "reason", handler.archivedPrometheusHealth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			req := restful.NewRequest(httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))
			recorder := httptest.NewRecorder()
			tc.probe(req, restful.NewResponse(recorder))
			require.Equal(t, http.StatusInternalServerError, recorder.Code)
			var got metricsHealthResponse
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &got))
			require.False(t, got.Result)
			require.Equal(t, context.Canceled.Error(), got.Data[tc.field])
			require.NotContains(t, recorder.Body.String(), "private")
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
