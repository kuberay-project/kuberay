package client

import (
	"net/http"

	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/ray-project/kuberay/apiserver/pkg/util"
	rayclient "github.com/ray-project/kuberay/ray-operator/pkg/client/clientset/versioned"
	rayv1 "github.com/ray-project/kuberay/ray-operator/pkg/client/clientset/versioned/typed/ray/v1"
)

type ServiceClientInterface interface {
	RayServiceClient(namespace string) rayv1.RayServiceInterface
}

type RayServiceClient struct {
	client rayv1.RayV1Interface
}

func (cc RayServiceClient) RayServiceClient(namespace string) rayv1.RayServiceInterface {
	return cc.client.RayServices(namespace)
}

func NewRayServiceClientForConfig(cfg *rest.Config, httpClient *http.Client) (ServiceClientInterface, error) {
	rayServiceClient, err := rayclient.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	return &RayServiceClient{client: rayServiceClient.RayV1()}, nil
}

func NewRayServiceClientOrFatal(options util.ClientOptions) ServiceClientInterface {
	cfg, err := config.GetConfig()
	if err != nil {
		klog.Fatalf("Failed to create RayService client. Error: %v", err)
	}
	cfg.QPS = options.QPS
	cfg.Burst = options.Burst

	rayServiceClient := rayclient.NewForConfigOrDie(cfg).RayV1()
	return &RayServiceClient{client: rayServiceClient}
}
