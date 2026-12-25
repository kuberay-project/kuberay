package session

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSessionHostname(t *testing.T) {
	hostname := sessionHostname("my-cluster", "my-ns", "uid-1")

	assert.Regexp(t, `^my-cluster\.my-ns\.[0-9a-f]{10}\.localhost$`, hostname)
	assert.Equal(t, hostname, sessionHostname("my-cluster", "my-ns", "uid-1"), "logins should survive a new session")
	assert.NotEqual(t, hostname, sessionHostname("my-cluster", "my-ns", "uid-2"))
}

func TestSessionProxy(t *testing.T) {
	const hostname = "a.ns-a.0123456789.localhost"
	browser := http.Header{"User-Agent": {"Mozilla/5.0"}, "Sec-Fetch-Mode": {"navigate"}, "Cookie": {"ray-authentication-token=t"}}

	tests := []struct {
		name          string
		host          string
		header        http.Header
		reachesRayPod bool
	}{
		{name: "browser on the session hostname", host: hostname + ":8265", header: browser, reachesRayPod: true},
		{name: "command-line client on localhost", host: "localhost:8265", reachesRayPod: true},
		{name: "browser on the hostname of another cluster", host: "b.ns-b.9876543210.localhost:8265", header: browser},
		{name: "cookie on localhost", host: "localhost:8265", header: http.Header{"Cookie": {"ray-authentication-token=t"}}},
		{name: "browser fetch on localhost", host: "localhost:8265", header: http.Header{"Sec-Fetch-Site": {"same-origin"}}},
		{name: "cross-origin request on localhost", host: "localhost:8265", header: http.Header{"Origin": {"http://localhost:3000"}}},
		{name: "browser user agent on localhost", host: "localhost:8265", header: http.Header{"User-Agent": {"Mozilla/5.0"}}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var backendHost string
			backend := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { backendHost = r.Host }))
			defer backend.Close()
			proxy := newSessionProxy(hostname, 8265)
			proxy.backendPort.Store(serverPort(t, backend))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			req.Host = tc.host
			req.Header = tc.header.Clone()
			resp := httptest.NewRecorder()
			proxy.ServeHTTP(resp, req)

			if tc.reachesRayPod {
				assert.Equal(t, http.StatusOK, resp.Code)
				assert.Equal(t, tc.host, backendHost)
			} else {
				assert.Equal(t, http.StatusMisdirectedRequest, resp.Code)
				assert.Contains(t, resp.Body.String(), "http://"+hostname+":8265")
				assert.Empty(t, backendHost, "the request must not reach the Ray head")
			}
		})
	}
}

func serverPort(t *testing.T, server *httptest.Server) int32 {
	u, err := url.Parse(server.URL)
	require.NoError(t, err)
	port, err := strconv.ParseInt(u.Port(), 10, 32)
	require.NoError(t, err)
	return int32(port)
}
