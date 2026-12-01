package historyserver

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/emicklei/go-restful/v3"
)

type metricsHealthResponse struct {
	Result bool           `json:"result"`
	Msg    string         `json:"msg"`
	Data   map[string]any `json:"data"`
}

var metricsHTTPClient = &http.Client{Timeout: 5 * time.Second}

func writeMetricsHealth(resp *restful.Response, result bool, message string, data map[string]any) {
	_ = resp.WriteAsJson(metricsHealthResponse{Result: result, Msg: message, Data: data})
}

func metricsURL(host, suffix string) (string, error) {
	u, err := url.Parse(host)
	if err != nil {
		return "", err
	}
	u.Path = strings.TrimRight(u.Path, "/") + suffix
	return u.String(), nil
}

func (s *ServerHandler) archivedGrafanaHealth(req *restful.Request, resp *restful.Response) {
	cfg := s.metricsConfig
	if cfg.GrafanaHost == "DISABLED" {
		writeMetricsHealth(resp, true, "Grafana disabled", map[string]any{"grafanaHost": "DISABLED"})
		return
	}
	endpoint, err := metricsURL(cfg.GrafanaHost, "/api/health")
	if err != nil {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", nil)
		return
	}
	probe, err := http.NewRequestWithContext(req.Request.Context(), http.MethodGet, endpoint, nil)
	if err != nil {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", nil)
		return
	}
	upstream, err := metricsHTTPClient.Do(probe)
	if err != nil {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", nil)
		return
	}
	defer upstream.Body.Close()
	if upstream.StatusCode != http.StatusOK {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", map[string]any{"status": upstream.StatusCode})
		return
	}
	var health struct {
		Database string `json:"database"`
	}
	if err := json.NewDecoder(upstream.Body).Decode(&health); err != nil || health.Database != "ok" {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed. Database not ok.", nil)
		return
	}
	iframeHost := cfg.GrafanaIframeHost
	if iframeHost == "" {
		iframeHost = cfg.GrafanaHost
	}
	writeMetricsHealth(resp, true, "Grafana running", map[string]any{
		"grafanaHost":          iframeHost,
		"grafanaOrgId":         cfg.GrafanaOrgID,
		"sessionName":          req.Attribute(COOKIE_SESSION_NAME_KEY).(string),
		"dashboardUids":        cfg.DashboardUIDs,
		"dashboardDatasource":  cfg.GrafanaDatasource,
		"grafanaClusterFilter": req.Attribute(COOKIE_CLUSTER_NAME_KEY).(string),
	})
}

func (s *ServerHandler) archivedPrometheusHealth(req *restful.Request, resp *restful.Response) {
	endpoint, err := metricsURL(s.metricsConfig.PrometheusHost, "/api/v1/query")
	if err != nil {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", nil)
		return
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", nil)
		return
	}
	q := u.Query()
	q.Set("query", "vector(1)")
	u.RawQuery = q.Encode()
	probe, err := http.NewRequestWithContext(req.Request.Context(), http.MethodGet, u.String(), nil)
	if err != nil {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", nil)
		return
	}
	for name, value := range s.metricsConfig.PrometheusHeaders {
		probe.Header.Set(name, value)
	}
	upstream, err := metricsHTTPClient.Do(probe)
	if err != nil {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", nil)
		return
	}
	defer upstream.Body.Close()
	if upstream.StatusCode != http.StatusOK {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", map[string]any{"status": upstream.StatusCode})
		return
	}
	var health struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(upstream.Body).Decode(&health); err != nil || health.Status != "success" {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", nil)
		return
	}
	writeMetricsHealth(resp, true, "prometheus running", nil)
}
