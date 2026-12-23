package historyserver

import (
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsInCluster(t *testing.T) {
	tests := []struct {
		name string
		host string
		port string
		want bool
	}{
		{
			name: "host and port set",
			host: "10.96.0.1",
			port: "443",
			want: true,
		},
		{
			name: "only host set",
			host: "10.96.0.1",
			port: "",
			want: false,
		},
		{
			name: "only port set",
			host: "",
			port: "443",
			want: false,
		},
		{
			name: "neither set",
			host: "",
			port: "",
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("KUBERNETES_SERVICE_HOST", tt.host)
			t.Setenv("KUBERNETES_SERVICE_PORT", tt.port)
			assert.Equal(t, tt.want, IsInCluster())
		})
	}
}

func TestResolveListenAddr(t *testing.T) {
	tests := []struct {
		name      string
		addr      string
		inCluster bool
		want      string
	}{
		{
			name:      "in-cluster default",
			addr:      "",
			inCluster: true,
			want:      ":8080",
		},
		{
			name:      "out-of-cluster default",
			addr:      "",
			inCluster: false,
			want:      "127.0.0.1:8080",
		},
		{
			name:      "whitespace treated as empty",
			addr:      "  \t ",
			inCluster: false,
			want:      "127.0.0.1:8080",
		},
		{
			name:      "explicit wildcard port",
			addr:      ":8080",
			inCluster: false,
			want:      ":8080",
		},
		{
			name:      "explicit 0.0.0.0",
			addr:      "0.0.0.0:8080",
			inCluster: false,
			want:      "0.0.0.0:8080",
		},
		{
			name:      "explicit loopback port",
			addr:      "127.0.0.1:18080",
			inCluster: true,
			want:      "127.0.0.1:18080",
		},
		{
			name:      "explicit ipv6 loopback",
			addr:      "[::1]:8080",
			inCluster: false,
			want:      "[::1]:8080",
		},
		{
			name:      "explicit address trimmed",
			addr:      " 127.0.0.1:18080 ",
			inCluster: false,
			want:      "127.0.0.1:18080",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ResolveListenAddr(tt.addr, tt.inCluster))
		})
	}
}

func TestValidateListenAddr(t *testing.T) {
	valid := []string{
		":8080",
		"127.0.0.1:8080",
		"[::1]:8080",
		"127.0.0.1:0",
	}
	for _, addr := range valid {
		t.Run("valid_"+addr, func(t *testing.T) {
			assert.NoError(t, ValidateListenAddr(addr))
		})
	}

	invalid := []string{
		"",
		"8080",
		"127.0.0.1:",
		":99999",
		":-1",
		":+8080",
		":abc",
	}
	for _, addr := range invalid {
		t.Run("invalid_"+addr, func(t *testing.T) {
			assert.Error(t, ValidateListenAddr(addr))
		})
	}
}

func TestServerHandlerRun(t *testing.T) {
	t.Run("invalid listen address returns error", func(t *testing.T) {
		handler := &ServerHandler{}
		handler.SetListenAddr("8080")
		err := handler.Run(make(chan struct{}))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid listen address")
	})

	t.Run("already bound address returns error", func(t *testing.T) {
		var lc net.ListenConfig
		ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer func() {
			assert.NoError(t, ln.Close())
		}()

		handler := &ServerHandler{}
		handler.SetListenAddr(ln.Addr().String())
		err = handler.Run(make(chan struct{}))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to listen")
	})

	t.Run("starts and shuts down cleanly", func(t *testing.T) {
		prevContainer := restful.DefaultContainer
		prevMux := http.DefaultServeMux
		restful.DefaultContainer = restful.NewContainer()
		http.DefaultServeMux = http.NewServeMux()
		t.Cleanup(func() {
			restful.DefaultContainer = prevContainer
			http.DefaultServeMux = prevMux
		})

		handler := &ServerHandler{}
		handler.SetListenAddr("127.0.0.1:0")

		stop := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- handler.Run(stop)
		}()

		// Give the listener a brief moment to start before triggering shutdown.
		time.Sleep(50 * time.Millisecond)
		close(stop)

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("ServerHandler.Run did not shut down in time")
		}
	})
}
