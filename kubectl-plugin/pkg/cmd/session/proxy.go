package session

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/types"
)

// sessionHostname returns a *.localhost name unique to one Ray resource, so browsers keep its cookies separate.
func sessionHostname(name, namespace string, uid types.UID) string {
	hash := sha256.Sum256([]byte(uid))
	return fmt.Sprintf("%s.%s.%s.localhost", name, namespace, hex.EncodeToString(hash[:5]))
}

// sessionProxy forwards requests to the Ray head, and rejects those meant for another Ray cluster.
type sessionProxy struct {
	proxy    *httputil.ReverseProxy
	hostname string
	port     int
	// backendPort is the local port of the port-forward, or 0 while it is down.
	backendPort atomic.Int32
}

func newSessionProxy(hostname string, port int) *sessionProxy {
	p := &sessionProxy{hostname: hostname, port: port}
	p.proxy = &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(&url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", strconv.Itoa(int(p.backendPort.Load())))})
			r.Out.Host = r.In.Host
		},
	}
	return p
}

func (p *sessionProxy) url() string {
	return fmt.Sprintf("http://%s:%d", p.hostname, p.port)
}

func (p *sessionProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !p.isAllowed(r) {
		http.Error(w, "This address does not belong to the current kubectl ray session. Open "+p.url()+" instead.", http.StatusMisdirectedRequest)
		return
	}
	if p.backendPort.Load() == 0 {
		http.Error(w, "The connection to the Ray head is not ready. Try again shortly.", http.StatusServiceUnavailable)
		return
	}
	p.proxy.ServeHTTP(w, r)
}

func (p *sessionProxy) isAllowed(r *http.Request) bool {
	switch (&url.URL{Host: r.Host}).Hostname() {
	case p.hostname:
		return true
	case "localhost", "127.0.0.1":
		// Command-line tools can't always resolve *.localhost.
		return !isBrowserRequest(r)
	default:
		return false
	}
}

// isBrowserRequest includes any request with a cookie, which could belong to another Ray cluster.
func isBrowserRequest(r *http.Request) bool {
	for name := range r.Header {
		if name == "Cookie" || name == "Origin" || strings.HasPrefix(name, "Sec-Fetch-") {
			return true
		}
	}
	return strings.HasPrefix(r.UserAgent(), "Mozilla")
}
