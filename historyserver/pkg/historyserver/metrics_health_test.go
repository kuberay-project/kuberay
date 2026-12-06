package historyserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
			handler := &ServerHandler{metricsConfig: cfg}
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
