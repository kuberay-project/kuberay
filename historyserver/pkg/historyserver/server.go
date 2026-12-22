package historyserver

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"k8s.io/client-go/transport"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
)

func noFollowRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

type apiServerRoundTripper struct {
	base   http.RoundTripper
	scheme string
	host   string
}

func canonicalSchemeHost(u *url.URL) (string, string, error) {
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", "", fmt.Errorf("unsupported URL scheme %q", u.Scheme)
	}
	if u.User != nil {
		return "", "", errors.New("URL userinfo is not allowed")
	}
	hostname := strings.ToLower(u.Hostname())
	if hostname == "" {
		return "", "", errors.New("URL host is empty")
	}
	port := u.Port()
	if port == "" {
		if scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return scheme, net.JoinHostPort(hostname, port), nil
}

func newAPIServerRoundTripper(apiServerHost string, base http.RoundTripper) (http.RoundTripper, error) {
	parsed, err := url.Parse(apiServerHost)
	if err != nil {
		return nil, fmt.Errorf("failed to parse API server URL: %w", err)
	}
	scheme, host, err := canonicalSchemeHost(parsed)
	if err != nil {
		return nil, fmt.Errorf("invalid API server URL: %w", err)
	}
	return &apiServerRoundTripper{
		base:   base,
		scheme: scheme,
		host:   host,
	}, nil
}

func (rt *apiServerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL == nil {
		return nil, errors.New("request URL is nil")
	}
	scheme, host, err := canonicalSchemeHost(req.URL)
	if err != nil {
		return nil, err
	}
	if scheme != rt.scheme || host != rt.host {
		return nil, fmt.Errorf("unexpected proxy target origin %s://%s", scheme, host)
	}
	if req.Host != "" {
		_, reqHost, err := canonicalSchemeHost(&url.URL{Scheme: scheme, Host: req.Host})
		if err != nil {
			return nil, fmt.Errorf("invalid request Host header: %w", err)
		}
		if reqHost != rt.host {
			return nil, fmt.Errorf("unexpected request Host header %s", reqHost)
		}
	}
	return rt.base.RoundTrip(req)
}

type ServerHandler struct {
	maxClusters  int
	rootDir      string
	dashboardDir string

	reader        storage.StorageReader
	clientManager *ClientManager
	sessionLoader *SessionLoader
	httpClient    *http.Client

	useKubernetesProxy bool
	useAuthTokenMode   bool
	enableLiveClusters bool
}

func NewServerHandler(
	c *types.RayHistoryServerConfig,
	dashboardDir string,
	reader storage.StorageReader,
	clientManager *ClientManager,
	sessionLoader *SessionLoader,
	useKubernetesProxy bool,
	useAuthTokenMode bool,
	enableLiveClusters bool,
) (*ServerHandler, error) {
	handler := &ServerHandler{
		reader:        reader,
		clientManager: clientManager,
		sessionLoader: sessionLoader,

		rootDir:      c.RootDir,
		dashboardDir: dashboardDir,
		// TODO: make this configurable
		maxClusters: 100,

		useAuthTokenMode:   useAuthTokenMode,
		enableLiveClusters: enableLiveClusters,
	}

	if len(clientManager.configs) > 0 {
		k8sRestConfig := clientManager.configs[0]
		if useKubernetesProxy {
			transportConfig, err := k8sRestConfig.TransportConfig()
			if err != nil {
				return nil, fmt.Errorf("failed to get transport config: %w", err)
			}

			// Create a Kubernetes-aware round tripper that can handle authentication and transport security.
			rt, err := transport.New(transportConfig)
			if err != nil {
				return nil, fmt.Errorf("failed to create Kubernetes-aware round tripper: %w", err)
			}

			scopedRT, err := newAPIServerRoundTripper(k8sRestConfig.Host, rt)
			if err != nil {
				return nil, err
			}

			handler.httpClient = &http.Client{
				Timeout:       30 * time.Second,
				Transport:     scopedRT,
				CheckRedirect: noFollowRedirect,
			}
			handler.useKubernetesProxy = true
		} else {
			// Create a simple HTTP client that doesn't use Kubernetes API server proxy.
			handler.httpClient = &http.Client{
				Timeout:       30 * time.Second,
				CheckRedirect: noFollowRedirect,
			}
			handler.useKubernetesProxy = false
		}
	}
	return handler, nil
}

func (s *ServerHandler) Run(stop <-chan struct{}) error {
	s.RegisterRouter()
	port := ":8080"
	server := &http.Server{
		Addr:         port,             // Listen address
		ReadTimeout:  5 * time.Second,  // Read timeout
		WriteTimeout: 35 * time.Second, // Write response timeout (must be >= httpClient.Timeout for proxy requests)
		IdleTimeout:  60 * time.Second, // Idle timeout
	}
	go func() {
		logrus.Infof("Starting server on %s", port)
		err := server.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			logrus.Fatalf("Error starting server: %v", err)
		}
		logrus.Infof("Server stopped gracefully")
	}()

	<-stop
	logrus.Warnf("Receive stop single, so stop ray history server")
	// Create a context with 1 second timeout
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	// Shutdown the server
	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("Ray HistoryServer forced to shutdown: %v", err)
	}
	return nil
}
