package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ray-project/kuberay/kubectl-plugin/pkg/util"
)

type (
	loopbackListener = net.Listener
	loopbackConn     = net.Conn
)

const (
	maxDNSLabelLength = 63
	hostHashHexLength = 16
	maxHostPrefixLen  = maxDNSLabelLength - 1 - hostHashHexLength
)

// sessionHostname returns a deterministic single-label .localhost hostname for a
// specific Kubernetes resource endpoint so each endpoint has its own browser origin.
func sessionHostname(
	apiServerHost string,
	namespace string,
	resourceType util.ResourceType,
	resourceName string,
	svcName string,
	svcUID string,
	endpointRole string,
) string {
	h := sha256.New()
	parts := []string{
		strings.ToLower(apiServerHost),
		namespace,
		string(resourceType),
		resourceName,
		svcName,
		svcUID,
		endpointRole,
	}
	for _, part := range parts {
		_, _ = fmt.Fprintf(h, "%d:%s\n", len(part), part)
	}
	hashHex := hex.EncodeToString(h.Sum(nil))[:hostHashHexLength]

	prefixParts := []string{
		sanitizeDNSLabelPart(resourceName),
		sanitizeDNSLabelPart(namespace),
	}
	if endpointRole != "" && endpointRole != "dashboard" {
		prefixParts = append(prefixParts, sanitizeDNSLabelPart(endpointRole))
	}
	nonEmpty := make([]string, 0, len(prefixParts))
	for _, part := range prefixParts {
		if part != "" {
			nonEmpty = append(nonEmpty, part)
		}
	}
	prefix := strings.Join(nonEmpty, "-")
	if prefix == "" {
		prefix = "ray"
	}
	if len(prefix) > maxHostPrefixLen {
		prefix = strings.TrimRight(prefix[:maxHostPrefixLen], "-")
	}
	if prefix == "" {
		return hashHex + ".localhost"
	}
	return prefix + "-" + hashHex + ".localhost"
}

func sanitizeDNSLabelPart(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastHyphen := false
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastHyphen = false
		} else if b.Len() > 0 && !lastHyphen {
			b.WriteByte('-')
			lastHyphen = true
		}
	}
	return strings.TrimRight(b.String(), "-")
}

func listenLoopback(ctx context.Context, port int) ([]net.Listener, error) {
	targets := []struct {
		network string
		address string
	}{
		{network: "tcp4", address: net.JoinHostPort("127.0.0.1", strconv.Itoa(port))},
		{network: "tcp6", address: net.JoinHostPort("::1", strconv.Itoa(port))},
	}

	var (
		lc        net.ListenConfig
		listeners []net.Listener
		errs      []error
	)

	closeListeners := func() {
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}

	for _, target := range targets {
		ln, err := lc.Listen(ctx, target.network, target.address)
		if err != nil {
			if errors.Is(err, syscall.EADDRINUSE) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
				closeListeners()
				return nil, err
			}
			errs = append(errs, err)
			continue
		}
		listeners = append(listeners, ln)
	}

	if len(listeners) == 0 {
		return nil, errors.Join(errs...)
	}
	return listeners, nil
}

type temporaryError interface {
	error
	Temporary() bool
}

func serveTCPListener(ctx context.Context, ln net.Listener, handle func(net.Conn)) {
	const (
		initialAcceptDelay = 5 * time.Millisecond
		maxAcceptDelay     = time.Second
	)
	var tempDelay time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			if tempErr, ok := errors.AsType[temporaryError](err); !ok || !tempErr.Temporary() {
				return
			}
			if tempDelay == 0 {
				tempDelay = initialAcceptDelay
			} else {
				tempDelay = min(tempDelay*2, maxAcceptDelay)
			}
			timer := time.NewTimer(tempDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			continue
		}
		tempDelay = 0
		go handle(conn)
	}
}

func newSessionReverseProxy(expectedHost string, localPort int, transport *http.Transport) *httputil.ReverseProxy {
	targetURL := &url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(expectedHost, strconv.Itoa(localPort)),
	}
	return &httputil.ReverseProxy{
		Transport:     transport,
		FlushInterval: -1,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(targetURL)
			pr.Out.Host = pr.In.Host
		},
		ModifyResponse: func(resp *http.Response) error {
			cookies := resp.Header.Values("Set-Cookie")
			if len(cookies) == 0 {
				return nil
			}
			resp.Header.Del("Set-Cookie")
			for _, cookie := range cookies {
				resp.Header.Add("Set-Cookie", stripSetCookieDomain(cookie))
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
			writePlainTextError(w, http.StatusBadGateway, fmt.Sprintf("Bad Gateway: %v\n", err))
		},
	}
}

func newSessionHTTPHandler(appName, expectedHost string, expectedPort int, next http.Handler) http.Handler {
	expectedURL := fmt.Sprintf("http://%s:%d", expectedHost, expectedPort)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodConnect {
			writePlainTextError(w, http.StatusMethodNotAllowed, "Method Not Allowed\n")
			return
		}
		if !matchesExpectedHost(r.Host, expectedHost, expectedPort) ||
			(r.URL.Host != "" && !matchesExpectedHost(r.URL.Host, expectedHost, expectedPort)) {
			writePlainTextError(w, http.StatusMisdirectedRequest, fmt.Sprintf("Misdirected Request: open %s at %s\n", appName, expectedURL))
			return
		}
		if !validateOriginHeader(r.Header.Values("Origin"), expectedHost, expectedPort) {
			writePlainTextError(w, http.StatusForbidden, fmt.Sprintf("Forbidden: unexpected Origin for %s\n", appName))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writePlainTextError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(msg))
}

func matchesExpectedHost(rawHost, expectedHost string, expectedPort int) bool {
	if rawHost == "" || strings.ContainsAny(rawHost, " \t\r\n/@\\") {
		return false
	}

	var host string
	if strings.Contains(rawHost, ":") {
		h, portStr, err := net.SplitHostPort(rawHost)
		if err != nil {
			return false
		}
		if portStr != strconv.Itoa(expectedPort) {
			return false
		}
		host = h
	} else {
		if expectedPort != 80 {
			return false
		}
		host = rawHost
	}

	if host == "" || strings.HasSuffix(host, ".") {
		return false
	}
	return strings.EqualFold(host, expectedHost)
}

func validateOriginHeader(origins []string, expectedHost string, expectedPort int) bool {
	if len(origins) == 0 {
		return true
	}
	if len(origins) > 1 {
		return false
	}
	origin := origins[0]
	if origin == "" || strings.EqualFold(origin, "null") {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if !strings.EqualFold(u.Scheme, "http") {
		return false
	}
	if u.User != nil || u.Path != "" || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return false
	}
	return matchesExpectedHost(u.Host, expectedHost, expectedPort)
}

// stripSetCookieDomain removes any Domain attribute from a Set-Cookie header value
// while leaving the name=value pair and all other attributes untouched.
func stripSetCookieDomain(raw string) string {
	parts := strings.Split(raw, ";")
	kept := make([]string, 0, len(parts))
	kept = append(kept, parts[0])
	for _, attr := range parts[1:] {
		name, _, _ := strings.Cut(attr, "=")
		if strings.EqualFold(strings.TrimSpace(name), "domain") {
			continue
		}
		kept = append(kept, attr)
	}
	return strings.Join(kept, ";")
}
