package session

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/kubectl-plugin/pkg/util"
)

func TestSessionHostname(t *testing.T) {
	base := sessionHostname("https://k8s-a.example.com:6443", "ns-a", util.RayCluster, "my-cluster", "my-cluster-head-svc", "uid-1", "dashboard")
	same := sessionHostname("HTTPS://K8S-A.EXAMPLE.COM:6443", "ns-a", util.RayCluster, "my-cluster", "my-cluster-head-svc", "uid-1", "dashboard")
	assert.Equal(t, base, same, "hostname should be deterministic and case-insensitive on API server host")

	assertValidSingleLabelLocalhost(t, base)

	// Distinct dimensions must produce distinct hostnames.
	variants := []struct {
		name string
		host string
	}{
		{"different api server", sessionHostname("https://k8s-b.example.com:6443", "ns-a", util.RayCluster, "my-cluster", "my-cluster-head-svc", "uid-1", "dashboard")},
		{"different namespace", sessionHostname("https://k8s-a.example.com:6443", "ns-b", util.RayCluster, "my-cluster", "my-cluster-head-svc", "uid-1", "dashboard")},
		{"different resource type", sessionHostname("https://k8s-a.example.com:6443", "ns-a", util.RayJob, "my-cluster", "my-cluster-head-svc", "uid-1", "dashboard")},
		{"different resource name", sessionHostname("https://k8s-a.example.com:6443", "ns-a", util.RayCluster, "other-cluster", "my-cluster-head-svc", "uid-1", "dashboard")},
		{"different service name", sessionHostname("https://k8s-a.example.com:6443", "ns-a", util.RayCluster, "my-cluster", "other-head-svc", "uid-1", "dashboard")},
		{"different service uid", sessionHostname("https://k8s-a.example.com:6443", "ns-a", util.RayCluster, "my-cluster", "my-cluster-head-svc", "uid-2", "dashboard")},
		{"different endpoint role", sessionHostname("https://k8s-a.example.com:6443", "ns-a", util.RayCluster, "my-cluster", "my-cluster-head-svc", "uid-1", "serve")},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			assertValidSingleLabelLocalhost(t, v.host)
			assert.NotEqual(t, base, v.host)
		})
	}

	// Edge cases for sanitization and truncation.
	edgeCases := []struct {
		name         string
		resourceName string
		namespace    string
		role         string
	}{
		{"very long names", strings.Repeat("a", 80), strings.Repeat("b", 80), "serve"},
		{"dotted and uppercase names", "My.Cluster.Name", "Team.Alpha", "dashboard"},
		{"punctuation only", "___...", "---", "dashboard"},
		{"empty inputs", "", "", ""},
	}
	for _, tc := range edgeCases {
		t.Run(tc.name, func(t *testing.T) {
			host := sessionHostname("k8s:6443", tc.namespace, util.RayService, tc.resourceName, "svc", "uid", tc.role)
			assertValidSingleLabelLocalhost(t, host)
		})
	}

	// Ensure length-prefixed hashing prevents boundary collisions.
	h1 := sessionHostname("k8s:6443", "ab", util.RayCluster, "c", "svc", "uid", "dashboard")
	h2 := sessionHostname("k8s:6443", "a", util.RayCluster, "bc", "svc", "uid", "dashboard")
	assert.NotEqual(t, h1, h2)
}

func assertValidSingleLabelLocalhost(t *testing.T, host string) {
	t.Helper()
	require.True(t, strings.HasSuffix(host, ".localhost"), "host %q must end with .localhost", host)
	label := strings.TrimSuffix(host, ".localhost")
	assert.NotEmpty(t, label)
	assert.LessOrEqual(t, len(label), maxDNSLabelLength, "label %q exceeds 63 chars", label)
	assert.NotContains(t, label, ".", "label %q must be a single DNS label", label)
	assert.Regexp(t, `^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`, label)
}

func TestNewSessionHTTPHandler(t *testing.T) {
	expectedHost := "demo-ns-0123456789abcdef.localhost"
	const expectedPort = 8265

	tests := []struct {
		name           string
		method         string
		host           string
		urlHost        string
		origins        []string
		wantStatus     int
		wantUpstream   bool
		wantNoStoreHdr bool
	}{
		{
			name:         "exact host without origin",
			method:       http.MethodGet,
			host:         expectedHost + ":8265",
			wantStatus:   http.StatusOK,
			wantUpstream: true,
		},
		{
			name:         "mixed case host with matching origin",
			method:       http.MethodPost,
			host:         "DEMO-NS-0123456789ABCDEF.LOCALHOST:8265",
			origins:      []string{"http://" + expectedHost + ":8265"},
			wantStatus:   http.StatusOK,
			wantUpstream: true,
		},
		{
			name:           "bare localhost host rejected",
			method:         http.MethodGet,
			host:           "localhost:8265",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "ipv4 loopback host rejected",
			method:         http.MethodGet,
			host:           "127.0.0.1:8265",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "ipv6 loopback host rejected",
			method:         http.MethodGet,
			host:           "[::1]:8265",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "other localhost subdomain rejected",
			method:         http.MethodGet,
			host:           "other.localhost:8265",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "trailing dot host rejected",
			method:         http.MethodGet,
			host:           expectedHost + ".:8265",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "wrong port rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8000",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "missing port rejected",
			method:         http.MethodGet,
			host:           expectedHost,
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "empty host rejected",
			method:         http.MethodGet,
			host:           "",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "mismatched absolute request URL host rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8265",
			urlHost:        "localhost:8265",
			wantStatus:     http.StatusMisdirectedRequest,
			wantNoStoreHdr: true,
		},
		{
			name:           "localhost origin rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8265",
			origins:        []string{"http://localhost:8265"},
			wantStatus:     http.StatusForbidden,
			wantNoStoreHdr: true,
		},
		{
			name:           "https external origin rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8265",
			origins:        []string{"https://example.com"},
			wantStatus:     http.StatusForbidden,
			wantNoStoreHdr: true,
		},
		{
			name:           "null origin rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8265",
			origins:        []string{"null"},
			wantStatus:     http.StatusForbidden,
			wantNoStoreHdr: true,
		},
		{
			name:           "duplicate origin headers rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8265",
			origins:        []string{"http://" + expectedHost + ":8265", "http://" + expectedHost + ":8265"},
			wantStatus:     http.StatusForbidden,
			wantNoStoreHdr: true,
		},
		{
			name:           "origin with path rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8265",
			origins:        []string{"http://" + expectedHost + ":8265/extra"},
			wantStatus:     http.StatusForbidden,
			wantNoStoreHdr: true,
		},
		{
			name:           "origin with query rejected",
			method:         http.MethodGet,
			host:           expectedHost + ":8265",
			origins:        []string{"http://" + expectedHost + ":8265?a=1"},
			wantStatus:     http.StatusForbidden,
			wantNoStoreHdr: true,
		},
		{
			name:           "connect method rejected",
			method:         http.MethodConnect,
			host:           expectedHost + ":8265",
			wantStatus:     http.StatusMethodNotAllowed,
			wantNoStoreHdr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var called atomic.Bool
			next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				called.Store(true)
				w.WriteHeader(http.StatusOK)
			})
			handler := newSessionHTTPHandler("Ray Dashboard", expectedHost, expectedPort, next)

			req := httptest.NewRequestWithContext(context.Background(), tc.method, "/", nil)
			req.Host = tc.host
			req.URL.Host = tc.urlHost
			req.Header.Set("Cookie", "ray-authentication-token=\"test-token\"")
			for _, origin := range tc.origins {
				req.Header.Add("Origin", origin)
			}

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, tc.wantStatus, rec.Code)
			assert.Equal(t, tc.wantUpstream, called.Load())
			if tc.wantNoStoreHdr {
				assert.Equal(t, "text/plain; charset=utf-8", rec.Header().Get("Content-Type"))
				assert.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))
				assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
			}
		})
	}
}

func TestStripSetCookieDomain(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "strips Domain=localhost while preserving quoted value and flags",
			raw:  `ray-authentication-token="abc+def=="; Domain=localhost; Path=/; Max-Age=2592000; HttpOnly; SameSite=Strict`,
			want: `ray-authentication-token="abc+def=="; Path=/; Max-Age=2592000; HttpOnly; SameSite=Strict`,
		},
		{
			name: "strips leading dot Domain",
			raw:  `session=123; Domain=.localhost; Path=/`,
			want: `session=123; Path=/`,
		},
		{
			name: "strips lowercase domain case-insensitively",
			raw:  `session=123; domain=other.localhost; HttpOnly`,
			want: `session=123; HttpOnly`,
		},
		{
			name: "leaves cookie without Domain unchanged",
			raw:  `ray-authentication-token="xyz"; Path=/; HttpOnly; SameSite=Strict`,
			want: `ray-authentication-token="xyz"; Path=/; HttpOnly; SameSite=Strict`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, stripSetCookieDomain(tc.raw))
		})
	}
}

func TestReverseProxySetCookieAndWebSocket(t *testing.T) {
	const expectedHost = "demo-ns-fedcba9876543210.localhost"
	const expectedPort = 8265

	upstreamMux := http.NewServeMux()
	upstreamMux.HandleFunc("/cookie", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, expectedHost+":8265", r.Host)
		w.Header().Add("Set-Cookie", `ray-authentication-token="quoted=="; Domain=localhost; Path=/; Max-Age=2592000; HttpOnly; SameSite=Strict`)
		w.Header().Add("Set-Cookie", `other=val; domain=.localhost; Path=/`)
		w.WriteHeader(http.StatusOK)
	})
	upstreamMux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "websocket", strings.ToLower(r.Header.Get("Upgrade")))
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "hijack unsupported", http.StatusInternalServerError)
			return
		}
		conn, buf, err := hijacker.Hijack()
		if err != nil {
			return
		}
		defer func() {
			_ = conn.Close()
		}()
		if _, err = buf.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"); err != nil {
			return
		}
		if err = buf.Flush(); err != nil {
			return
		}
		line, err := buf.ReadString('\n')
		if err != nil {
			return
		}
		_, _ = buf.WriteString("echo:" + line)
		_ = buf.Flush()
	})

	upstreamSrv := &http.Server{Handler: upstreamMux, ReadHeaderTimeout: 5 * time.Second}
	pipeListener := newChannelListener()
	defer func() {
		_ = pipeListener.Close()
		_ = upstreamSrv.Close()
	}()
	go func() {
		_ = upstreamSrv.Serve(pipeListener)
	}()

	tr := &http.Transport{
		DialContext: func(_ context.Context, _, _ string) (net.Conn, error) {
			clientConn, serverConn := net.Pipe()
			if err := pipeListener.enqueue(serverConn); err != nil {
				_ = clientConn.Close()
				_ = serverConn.Close()
				return nil, err
			}
			return clientConn, nil
		},
		ForceAttemptHTTP2:  false,
		DisableCompression: true,
	}

	proxy := newSessionReverseProxy(expectedHost, expectedPort, tr)
	handler := newSessionHTTPHandler("Ray Dashboard", expectedHost, expectedPort, proxy)
	frontend := httptest.NewServer(handler)
	defer frontend.Close()

	// Verify Set-Cookie Domain stripping through the full ReverseProxy path.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, frontend.URL+"/cookie", nil)
	require.NoError(t, err)
	req.Host = expectedHost + ":8265"
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() {
		_ = resp.Body.Close()
	}()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	cookies := resp.Header.Values("Set-Cookie")
	require.Len(t, cookies, 2)
	assert.Equal(t, `ray-authentication-token="quoted=="; Path=/; Max-Age=2592000; HttpOnly; SameSite=Strict`, cookies[0])
	assert.Equal(t, `other=val; Path=/`, cookies[1])

	// Verify WebSocket upgrade fails with 403 on mismatched Origin.
	frontendAddr := strings.TrimPrefix(frontend.URL, "http://")
	dialer := net.Dialer{Timeout: 5 * time.Second}
	badConn, err := dialer.DialContext(context.Background(), "tcp", frontendAddr)
	require.NoError(t, err)
	defer func() {
		_ = badConn.Close()
	}()
	_, err = io.WriteString(badConn, "GET /ws HTTP/1.1\r\nHost: "+expectedHost+":8265\r\nOrigin: http://localhost:8265\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	require.NoError(t, err)
	badResp, err := http.ReadResponse(bufio.NewReader(badConn), nil)
	require.NoError(t, err)
	_ = badResp.Body.Close()
	assert.Equal(t, http.StatusForbidden, badResp.StatusCode)

	// Verify WebSocket upgrade and bidirectional streaming succeed with matching Host and Origin.
	wsConn, err := dialer.DialContext(context.Background(), "tcp", frontendAddr)
	require.NoError(t, err)
	defer func() {
		_ = wsConn.Close()
	}()
	require.NoError(t, wsConn.SetDeadline(time.Now().Add(5*time.Second)))
	_, err = io.WriteString(wsConn, "GET /ws HTTP/1.1\r\nHost: "+expectedHost+":8265\r\nOrigin: http://"+expectedHost+":8265\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
	require.NoError(t, err)
	br := bufio.NewReader(wsConn)
	wsResp, err := http.ReadResponse(br, nil)
	require.NoError(t, err)
	_ = wsResp.Body.Close()
	assert.Equal(t, http.StatusSwitchingProtocols, wsResp.StatusCode)

	_, err = io.WriteString(wsConn, "hello\n")
	require.NoError(t, err)
	echo, err := br.ReadString('\n')
	require.NoError(t, err)
	assert.Equal(t, "echo:hello\n", echo)
}

type channelListener struct {
	conns chan net.Conn
	done  chan struct{}
}

func newChannelListener() *channelListener {
	return &channelListener{
		conns: make(chan net.Conn, 16),
		done:  make(chan struct{}),
	}
}

func (l *channelListener) enqueue(c net.Conn) error {
	select {
	case <-l.done:
		return net.ErrClosed
	case l.conns <- c:
		return nil
	}
}

func (l *channelListener) Accept() (net.Conn, error) {
	select {
	case <-l.done:
		return nil, net.ErrClosed
	case c := <-l.conns:
		return c, nil
	}
}

func (l *channelListener) Close() error {
	select {
	case <-l.done:
		return errors.New("already closed")
	default:
		close(l.done)
		return nil
	}
}

func (l *channelListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8265}
}

type stubAcceptListener struct {
	accept func() (net.Conn, error)
}

func (l *stubAcceptListener) Accept() (net.Conn, error) {
	return l.accept()
}

func (l *stubAcceptListener) Close() error {
	return nil
}

func (l *stubAcceptListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 10001}
}

func TestServeTCPListener(t *testing.T) {
	t.Run("retries temporary accept errors and serves subsequent connection", func(t *testing.T) {
		clientConn, serverConn := net.Pipe()
		defer func() {
			_ = clientConn.Close()
			_ = serverConn.Close()
		}()

		var attempts atomic.Int32
		tempErr := &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept", syscall.EMFILE)}
		ln := &stubAcceptListener{
			accept: func() (net.Conn, error) {
				switch attempts.Add(1) {
				case 1, 2:
					return nil, tempErr
				case 3:
					return serverConn, nil
				default:
					return nil, net.ErrClosed
				}
			},
		}

		handled := make(chan net.Conn, 1)
		serveTCPListener(t.Context(), ln, func(conn net.Conn) {
			handled <- conn
		})

		assert.Equal(t, int32(4), attempts.Load())
		select {
		case got := <-handled:
			assert.Same(t, serverConn, got)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for accepted connection to be handled")
		}
	})

	t.Run("returns immediately on non-temporary accept error", func(t *testing.T) {
		var attempts atomic.Int32
		var handled atomic.Bool
		permErr := errors.New("permanent accept failure")
		ln := &stubAcceptListener{
			accept: func() (net.Conn, error) {
				attempts.Add(1)
				return nil, permErr
			},
		}

		serveTCPListener(t.Context(), ln, func(net.Conn) {
			handled.Store(true)
		})
		assert.Equal(t, int32(1), attempts.Load())
		assert.False(t, handled.Load())
	})

	t.Run("stops retrying when context is canceled during backoff", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		var attempts atomic.Int32
		tempErr := &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept", syscall.EMFILE)}
		reachedBackoff := make(chan struct{})
		ln := &stubAcceptListener{
			accept: func() (net.Conn, error) {
				if attempts.Add(1) == 4 {
					close(reachedBackoff)
				}
				return nil, tempErr
			},
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			serveTCPListener(ctx, ln, func(net.Conn) {})
		}()

		<-reachedBackoff
		time.Sleep(5 * time.Millisecond)
		cancel()

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for serveTCPListener to exit after cancellation")
		}
	})
}
