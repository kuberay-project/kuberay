package manager

import (
	"fmt"
	"net/http"

	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/ray-project/kuberay/apiserver/pkg/auth"
	"github.com/ray-project/kuberay/apiserver/pkg/client"
	"github.com/ray-project/kuberay/apiserver/pkg/util"
)

//go:generate mockgen -source=client_manager.go -destination=client_manager_mock.go -package=manager

type ClientManagerInterface interface {
	ClusterClient() client.ClusterClientInterface
	JobClient() client.JobClientInterface
	ServiceClient() client.ServiceClientInterface
	KubernetesClient() client.KubernetesClientInterface
	Time() util.TimeInterface
}

// Container for all service clients
type ClientManager struct {
	// Kubernetes clients
	clusterClient    client.ClusterClientInterface
	jobClient        client.JobClientInterface
	serviceClient    client.ServiceClientInterface
	kubernetesClient client.KubernetesClientInterface
	// auxiliary tools
	time     util.TimeInterface
	authMode auth.Mode
}

func (c *ClientManager) AuthMode() auth.Mode {
	return c.authMode
}

func (c *ClientManager) ClusterClient() client.ClusterClientInterface {
	return c.clusterClient
}

func (c *ClientManager) JobClient() client.JobClientInterface {
	return c.jobClient
}

func (c *ClientManager) ServiceClient() client.ServiceClientInterface {
	return c.serviceClient
}

func (c *ClientManager) KubernetesClient() client.KubernetesClientInterface {
	return c.kubernetesClient
}

func (c *ClientManager) Time() util.TimeInterface {
	return c.time
}

func (c *ClientManager) init() {
	// db, kubernetes initialization
	klog.Info("Initializing client manager")

	// configure configs
	defaultKubernetesClientConfig := util.ClientOptions{
		QPS:   5,
		Burst: 10,
	}

	// 1. utils initialization
	c.time = util.NewRealTime()

	// TODO: Potentially, we may need storage layer clients to help persist the data.
	// 2. kubernetes client initialization
	c.clusterClient = client.NewRayClusterClientOrFatal(defaultKubernetesClientConfig)
	c.jobClient = client.NewRayJobClientOrFatal(defaultKubernetesClientConfig)
	c.serviceClient = client.NewRayServiceClientOrFatal(defaultKubernetesClientConfig)
	c.kubernetesClient = client.CreateKubernetesCoreOrFatal(defaultKubernetesClientConfig)
	c.authMode = auth.ModeServiceAccount

	klog.Infof("Client manager initialized successfully")
}

func NewClientManager() ClientManager {
	clientManager := ClientManager{}
	clientManager.init()

	return clientManager
}

// NewClientManagerWithAuthMode constructs a ClientManager configured for the
// specified authentication mode. If baseCfg is nil, it loads the default
// Kubernetes config.
func NewClientManagerWithAuthMode(baseCfg *rest.Config, mode auth.Mode) (*ClientManager, error) {
	parsedMode, err := auth.ParseMode(string(mode))
	if err != nil {
		return nil, err
	}

	var cfg *rest.Config
	if baseCfg == nil {
		cfg, err = config.GetConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load kubeconfig: %w", err)
		}
	} else {
		cfg = rest.CopyConfig(baseCfg)
	}
	cfg.QPS = 5
	cfg.Burst = 10

	var clientCfg *rest.Config
	var httpClient *http.Client
	switch parsedMode {
	case auth.ModePassthrough:
		anonCfg, anonTransport, err := auth.NewAnonymousTransport(cfg)
		if err != nil {
			return nil, err
		}
		clientCfg = anonCfg
		httpClient = &http.Client{
			Transport: &auth.ContextBearerAuthRoundTripper{Base: anonTransport},
		}
	case auth.ModeServiceAccount:
		transport, err := rest.TransportFor(cfg)
		if err != nil {
			return nil, fmt.Errorf("failed to create kubernetes transport: %w", err)
		}
		clientCfg = cfg
		httpClient = &http.Client{Transport: transport}
	}

	clusterClient, err := client.NewRayClusterClientForConfig(clientCfg, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create RayCluster client: %w", err)
	}
	jobClient, err := client.NewRayJobClientForConfig(clientCfg, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create RayJob client: %w", err)
	}
	serviceClient, err := client.NewRayServiceClientForConfig(clientCfg, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create RayService client: %w", err)
	}
	kubernetesClient, err := client.NewKubernetesClientForConfig(clientCfg, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create Kubernetes client: %w", err)
	}

	return &ClientManager{
		clusterClient:    clusterClient,
		jobClient:        jobClient,
		serviceClient:    serviceClient,
		kubernetesClient: kubernetesClient,
		time:             util.NewRealTime(),
		authMode:         parsedMode,
	}, nil
}
