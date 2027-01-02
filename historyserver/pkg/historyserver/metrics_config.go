package historyserver

import (
	"encoding/json"
	"fmt"
	"net/url"
)

// MetricsConfig contains the endpoints and dashboard settings used for archived sessions.
type MetricsConfig struct {
	GrafanaHost       string
	GrafanaIframeHost string
	GrafanaOrgID      string
	GrafanaDatasource string
	DashboardUIDs     map[string]string
	PrometheusHost    string
	PrometheusHeaders map[string]string
}

func DefaultMetricsConfig() MetricsConfig {
	return MetricsConfig{
		GrafanaHost:       "http://localhost:3000",
		GrafanaOrgID:      "1",
		GrafanaDatasource: "Prometheus",
		DashboardUIDs: map[string]string{
			"default":         "rayDefaultDashboard",
			"serve":           "rayServeDashboard",
			"serveDeployment": "rayServeDeploymentDashboard",
			"serveLlm":        "rayServeLlmDashboard",
			"serveLlmSglang":  "rayServeLlmSglangDashboard",
			"data":            "rayDataDashboard",
			"dataLlm":         "rayDataLlmDashboard",
			"train":           "rayTrainDashboard",
		},
		PrometheusHost:    "http://localhost:9090",
		PrometheusHeaders: map[string]string{},
	}
}

func (c *MetricsConfig) ParseJSON(dashboardUIDs, prometheusHeaders string) error {
	if err := json.Unmarshal([]byte(dashboardUIDs), &c.DashboardUIDs); err != nil {
		return fmt.Errorf("dashboard UIDs: %w", err)
	}
	if err := json.Unmarshal([]byte(prometheusHeaders), &c.PrometheusHeaders); err != nil {
		return fmt.Errorf("Prometheus headers: %w", err)
	}
	if c.DashboardUIDs == nil || c.PrometheusHeaders == nil {
		return fmt.Errorf("dashboard UIDs and Prometheus headers must be JSON objects")
	}
	for _, endpoint := range []string{c.GrafanaHost, c.PrometheusHost} {
		if endpoint == "DISABLED" && endpoint == c.GrafanaHost {
			continue
		}
		u, err := url.Parse(endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("invalid metrics endpoint %q", endpoint)
		}
	}
	return nil
}
