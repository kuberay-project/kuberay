package historyserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"k8s.io/client-go/transport"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
)

const DefaultListenPort = "8080"

type ServerHandler struct {
	maxClusters  int
	rootDir      string
	dashboardDir string
	listenAddr   string

	reader        storage.StorageReader
	clientManager *ClientManager
	sessionLoader *SessionLoader
	httpClient    *http.Client

	useKubernetesProxy bool
	useAuthTokenMode   bool
	enableLiveClusters bool
}

func IsInCluster() bool {
	return os.Getenv("KUBERNETES_SERVICE_HOST") != "" && os.Getenv("KUBERNETES_SERVICE_PORT") != ""
}

func ResolveListenAddr(addr string, inCluster bool) string {
	if trimmed := strings.TrimSpace(addr); trimmed != "" {
		return trimmed
	}
	if inCluster {
		return ":" + DefaultListenPort
	}
	return net.JoinHostPort("127.0.0.1", DefaultListenPort)
}

func ValidateListenAddr(addr string) error {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("must be in host:port format: %w", err)
	}
	if portStr == "" {
		return errors.New("port must not be empty")
	}
	for i := range len(portStr) {
		if portStr[i] < '0' || portStr[i] > '9' {
			return fmt.Errorf("port %q must be a number between 0 and 65535", portStr)
		}
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("port %q must be between 0 and 65535", portStr)
	}
	return nil
}

func (s *ServerHandler) SetListenAddr(addr string) {
	s.listenAddr = addr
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

			handler.httpClient = &http.Client{
				Timeout:   30 * time.Second,
				Transport: rt,
			}
			handler.useKubernetesProxy = true
		} else {
			// Create a simple HTTP client that doesn't use Kubernetes API server proxy.
			handler.httpClient = &http.Client{
				Timeout: 30 * time.Second,
			}
			handler.useKubernetesProxy = false
		}
	}
	return handler, nil
}

func (s *ServerHandler) Run(stop <-chan struct{}) error {
	addr := ResolveListenAddr(s.listenAddr, IsInCluster())
	if err := ValidateListenAddr(addr); err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}

	s.RegisterRouter()
	server := &http.Server{
		Addr:         addr,             // Listen address
		ReadTimeout:  5 * time.Second,  // Read timeout
		WriteTimeout: 35 * time.Second, // Write response timeout (must be >= httpClient.Timeout for proxy requests)
		IdleTimeout:  60 * time.Second, // Idle timeout
	}
	serveErr := make(chan error, 1)
	go func() {
		logrus.Infof("Starting server on %s", ln.Addr().String())
		if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		logrus.Infof("Server stopped gracefully")
	}()

	select {
	case err := <-serveErr:
		return fmt.Errorf("error serving on %s: %w", ln.Addr().String(), err)
	case <-stop:
		logrus.Warnf("Receive stop single, so stop ray history server")
		// Create a context with 1 second timeout
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()

		// Shutdown the server
		if err := server.Shutdown(ctx); err != nil {
			return fmt.Errorf("ray history server forced to shutdown: %w", err)
		}
		return nil
	}
}
