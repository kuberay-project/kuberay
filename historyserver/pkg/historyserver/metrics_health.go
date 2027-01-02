package historyserver

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/emicklei/go-restful/v3"
)

type metricsHealthResponse struct {
	Result bool           `json:"result"`
	Msg    string         `json:"msg"`
	Data   map[string]any `json:"data"`
}

func writeMetricsHealth(resp *restful.Response, result bool, message string, data map[string]any) {
	status := http.StatusOK
	if !result {
		status = http.StatusInternalServerError
	}
	if data == nil {
		data = map[string]any{}
	}
	_ = resp.WriteHeaderAndJson(status, metricsHealthResponse{Result: result, Msg: message, Data: data}, restful.MIME_JSON)
}

// Report the transport error without echoing the configured URL or its query credentials.
func metricsRequestError(err error) string {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err.Error()
	}
	return err.Error()
}

func metricsURL(host, suffix string) (*url.URL, error) {
	u, err := url.Parse(host)
	if err != nil {
		return nil, err
	}
	u.Path = strings.TrimRight(u.Path, "/") + suffix
	return u, nil
}

func (s *ServerHandler) archivedGrafanaHealth(req *restful.Request, resp *restful.Response) {
	cfg := s.metricsConfig
	if cfg.GrafanaHost == "DISABLED" {
		writeMetricsHealth(resp, true, "Grafana disabled", map[string]any{"grafanaHost": "DISABLED"})
		return
	}
	endpoint, err := metricsURL(cfg.GrafanaHost, "/api/health")
	if err != nil {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", map[string]any{"exception": "invalid Grafana URL"})
		return
	}
	probe, err := http.NewRequestWithContext(req.Request.Context(), http.MethodGet, endpoint.String(), nil)
	if err != nil {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", map[string]any{"exception": "invalid Grafana request"})
		return
	}
	upstream, err := s.metricsHTTPClient.Do(probe)
	if err != nil {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", map[string]any{"exception": metricsRequestError(err)})
		return
	}
	defer upstream.Body.Close()
	if upstream.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, upstream.Body)
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", map[string]any{"status": upstream.StatusCode})
		return
	}
	var health map[string]any
	if err := json.NewDecoder(upstream.Body).Decode(&health); err != nil {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", map[string]any{"exception": err.Error()})
		return
	}
	database, ok := health["database"]
	if !ok {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed", map[string]any{"exception": "missing database field"})
		return
	}
	if database != "ok" {
		writeMetricsHealth(resp, false, "Grafana healthcheck failed. Database not ok.", map[string]any{
			"status": upstream.StatusCode,
			"json":   health,
		})
		return
	}
	writeMetricsHealth(resp, true, "Grafana running", map[string]any{
		"grafanaHost":          cfg.GrafanaIframeHost,
		"grafanaOrgId":         cfg.GrafanaOrgID,
		"sessionName":          req.Attribute(COOKIE_SESSION_NAME_KEY).(string),
		"dashboardUids":        cfg.DashboardUIDs,
		"dashboardDatasource":  cfg.GrafanaDatasource,
		"grafanaClusterFilter": req.Attribute(COOKIE_CLUSTER_NAME_KEY).(string),
	})
}

func (s *ServerHandler) archivedPrometheusHealth(req *restful.Request, resp *restful.Response) {
	u, err := metricsURL(s.metricsConfig.PrometheusHost, "/api/v1/query")
	if err != nil {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", map[string]any{"reason": "invalid Prometheus URL"})
		return
	}
	q := u.Query()
	q.Set("query", "vector(1)")
	u.RawQuery = q.Encode()
	probe, err := http.NewRequestWithContext(req.Request.Context(), http.MethodGet, u.String(), nil)
	if err != nil {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", map[string]any{"reason": "invalid Prometheus request"})
		return
	}
	for name, value := range s.metricsConfig.PrometheusHeaders {
		probe.Header.Set(name, value)
	}
	upstream, err := s.metricsHTTPClient.Do(probe)
	if err != nil {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", map[string]any{"reason": metricsRequestError(err)})
		return
	}
	defer upstream.Body.Close()
	if upstream.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, upstream.Body)
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", map[string]any{"status": upstream.StatusCode})
		return
	}
	var health struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(upstream.Body).Decode(&health); err != nil || health.Status != "success" {
		writeMetricsHealth(resp, false, "prometheus healthcheck failed.", map[string]any{"status": upstream.StatusCode})
		return
	}
	writeMetricsHealth(resp, true, "prometheus running", nil)
}
