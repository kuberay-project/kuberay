package utils

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingReadCloser struct {
	rc    io.ReadCloser
	count *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	c.count.Add(int64(n))
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}

type countingRoundTripper struct {
	base  http.RoundTripper
	count *atomic.Int64
}

func (c *countingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := c.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = &countingReadCloser{rc: resp.Body, count: c.count}
	return resp, nil
}

func gzipTestPayload(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, err := gw.Write(data)
	require.NoError(t, err)
	require.NoError(t, gw.Close())
	return buf.Bytes()
}

func TestCheckProxyActorHealth(t *testing.T) {
	t.Run("200 OK with small body succeeds", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("success"))
		}))
		defer srv.Close()

		client := &RayHttpProxyClient{httpProxyURL: srv.URL + "/"}
		client.InitClient()

		require.NoError(t, client.CheckProxyActorHealth(context.Background()))
	})

	t.Run("200 OK with large gzipped body stops reading at limit", func(t *testing.T) {
		gz := gzipTestPayload(t, make([]byte, 64<<20))
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(gz)
		}))
		defer srv.Close()

		var bytesRead atomic.Int64
		client := &RayHttpProxyClient{
			httpProxyURL: srv.URL + "/",
			client: &http.Client{
				Timeout:   2 * time.Second,
				Transport: &countingRoundTripper{base: http.DefaultTransport, count: &bytesRead},
			},
		}

		start := time.Now()
		require.NoError(t, client.CheckProxyActorHealth(context.Background()))
		assert.Less(t, time.Since(start), time.Second)
		assert.LessOrEqual(t, bytesRead.Load(), int64(maxProxyHealthResponseBytes))
	})

	t.Run("500 with large gzipped body returns truncated error", func(t *testing.T) {
		gz := gzipTestPayload(t, bytes.Repeat([]byte("e"), 64<<20))
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write(gz)
		}))
		defer srv.Close()

		var bytesRead atomic.Int64
		client := &RayHttpProxyClient{
			httpProxyURL: srv.URL + "/",
			client: &http.Client{
				Timeout:   2 * time.Second,
				Transport: &countingRoundTripper{base: http.DefaultTransport, count: &bytesRead},
			},
		}

		err := client.CheckProxyActorHealth(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "status code: 500")
		assert.Contains(t, err.Error(), "...(truncated)")
		assert.Less(t, len(err.Error()), maxProxyHealthResponseBytes+256)
		assert.LessOrEqual(t, bytesRead.Load(), int64(maxProxyHealthResponseBytes+1))
	})
}
