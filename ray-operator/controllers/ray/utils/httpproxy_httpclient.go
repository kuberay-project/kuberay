package utils

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

const maxProxyHealthResponseBytes = 4096

type RayHttpProxyClientInterface interface {
	CheckProxyActorHealth(ctx context.Context) error
}

type RayHttpProxyClient struct {
	client       *http.Client
	httpProxyURL string
}

func (r *RayHttpProxyClient) InitClient() {
	r.client = &http.Client{
		Timeout: 2 * time.Second,
	}
}

// CheckProxyActorHealth checks the health status of the Ray Serve proxy actor.
func (r *RayHttpProxyClient) CheckProxyActorHealth(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.httpProxyURL+RayServeProxyHealthPath, nil)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxProxyHealthResponseBytes+1))
		if err != nil {
			return fmt.Errorf("CheckProxyActorHealth fails. status code: %d, status: %s, error reading body: %w", resp.StatusCode, resp.Status, err)
		}
		bodyStr := string(body)
		if len(body) > maxProxyHealthResponseBytes {
			bodyStr = string(body[:maxProxyHealthResponseBytes]) + "...(truncated)"
		}
		return fmt.Errorf("CheckProxyActorHealth fails. status code: %d, status: %s, body: %s", resp.StatusCode, resp.Status, bodyStr)
	}
	// Drain up to maxProxyHealthResponseBytes so small responses reuse connections without
	// reading unexpectedly large response bodies.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxProxyHealthResponseBytes))

	return nil
}
