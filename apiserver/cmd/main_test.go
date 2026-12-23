package main

import "testing"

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
			if got := isInCluster(); got != tt.want {
				t.Errorf("isInCluster() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestResolveBindAddress(t *testing.T) {
	tests := []struct {
		name        string
		addr        string
		defaultPort string
		inCluster   bool
		want        string
	}{
		{
			name:        "empty http in-cluster",
			addr:        "",
			defaultPort: defaultHTTPPort,
			inCluster:   true,
			want:        ":8888",
		},
		{
			name:        "empty rpc in-cluster",
			addr:        "",
			defaultPort: defaultRPCPort,
			inCluster:   true,
			want:        ":8887",
		},
		{
			name:        "empty http out-of-cluster",
			addr:        "",
			defaultPort: defaultHTTPPort,
			inCluster:   false,
			want:        "127.0.0.1:8888",
		},
		{
			name:        "empty rpc out-of-cluster",
			addr:        "",
			defaultPort: defaultRPCPort,
			inCluster:   false,
			want:        "127.0.0.1:8887",
		},
		{
			name:        "whitespace only treated as empty",
			addr:        "   \t  ",
			defaultPort: defaultHTTPPort,
			inCluster:   false,
			want:        "127.0.0.1:8888",
		},
		{
			name:        "explicit wildcard port out-of-cluster",
			addr:        ":8888",
			defaultPort: defaultHTTPPort,
			inCluster:   false,
			want:        ":8888",
		},
		{
			name:        "explicit 0.0.0.0 out-of-cluster",
			addr:        "0.0.0.0:8888",
			defaultPort: defaultHTTPPort,
			inCluster:   false,
			want:        "0.0.0.0:8888",
		},
		{
			name:        "explicit loopback in-cluster",
			addr:        "127.0.0.1:8888",
			defaultPort: defaultHTTPPort,
			inCluster:   true,
			want:        "127.0.0.1:8888",
		},
		{
			name:        "explicit ipv6 loopback",
			addr:        "[::1]:8888",
			defaultPort: defaultHTTPPort,
			inCluster:   false,
			want:        "[::1]:8888",
		},
		{
			name:        "explicit address with surrounding whitespace trimmed",
			addr:        " 127.0.0.1:18888 ",
			defaultPort: defaultHTTPPort,
			inCluster:   false,
			want:        "127.0.0.1:18888",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := resolveBindAddress(tt.addr, tt.defaultPort, tt.inCluster); got != tt.want {
				t.Errorf("resolveBindAddress(%q, %q, %v) = %q, want %q", tt.addr, tt.defaultPort, tt.inCluster, got, tt.want)
			}
		})
	}
}

func TestResolveRPCEndpoint(t *testing.T) {
	tests := []struct {
		name string
		addr string
		want string
	}{
		{
			name: "port only",
			addr: ":8887",
			want: "localhost:8887",
		},
		{
			name: "ipv4 loopback",
			addr: "127.0.0.1:8887",
			want: "127.0.0.1:8887",
		},
		{
			name: "ipv6 loopback",
			addr: "[::1]:8887",
			want: "[::1]:8887",
		},
		{
			name: "localhost",
			addr: "localhost:8887",
			want: "localhost:8887",
		},
		{
			name: "ipv4 unspecified",
			addr: "0.0.0.0:8887",
			want: "127.0.0.1:8887",
		},
		{
			name: "ipv6 unspecified",
			addr: "[::]:8887",
			want: "[::1]:8887",
		},
		{
			name: "explicit ip",
			addr: "10.0.0.5:8887",
			want: "10.0.0.5:8887",
		},
		{
			name: "legacy malformed input",
			addr: "8887",
			want: "localhost8887",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := resolveRPCEndpoint(tt.addr); got != tt.want {
				t.Errorf("resolveRPCEndpoint(%q) = %q, want %q", tt.addr, got, tt.want)
			}
		})
	}
}
