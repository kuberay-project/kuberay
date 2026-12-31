package historyserver

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sirupsen/logrus"
	"k8s.io/client-go/transport"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
)

type ServerHandler struct {
	EnablePprof  bool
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

			handler.httpClient = &http.Client{
				Timeout:       30 * time.Second,
				Transport:     rt,
				CheckRedirect: doNotFollowRedirects,
			}
			handler.useKubernetesProxy = true
		} else {
			// Create a simple HTTP client that doesn't use Kubernetes API server proxy.
			handler.httpClient = &http.Client{
				Timeout:       30 * time.Second,
				CheckRedirect: doNotFollowRedirects,
			}
			handler.useKubernetesProxy = false
		}
	}
	return handler, nil
}

// doNotFollowRedirects prevents user-controlled Ray heads from redirecting
// operator requests and potentially leaking operator credentials in proxy mode.
func doNotFollowRedirects(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

func (s *ServerHandler) Run(stop <-chan struct{}) error {
	s.RegisterRouter()
	mux := s.observabilityHandler()
	port := ":8080"
	server := &http.Server{
		Handler:      mux,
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

func (s *ServerHandler) observabilityHandler() http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "historyserver_cache_entries", Help: "Cached sessions."}, func() float64 { return float64(s.sessionLoader.cache.Len()) }))
	registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "historyserver_cache_bytes", Help: "Encoded snapshot bytes in memory."}, func() float64 { return float64(s.sessionLoader.totalBytes()) }))
	mux := http.NewServeMux()
	mux.Handle("/", http.DefaultServeMux)
	mux.Handle("/metrics", promhttp.HandlerFor(prometheus.Gatherers{prometheus.DefaultGatherer, registry}, promhttp.HandlerOpts{}))
	if s.EnablePprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	} else {
		mux.Handle("/debug/pprof/", http.NotFoundHandler())
	}

	return mux
}
