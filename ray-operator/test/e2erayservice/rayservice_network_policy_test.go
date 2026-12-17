package e2erayservice

import (
	"fmt"
	"testing"

	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	rayv1ac "github.com/ray-project/kuberay/ray-operator/pkg/client/applyconfiguration/ray/v1"
	. "github.com/ray-project/kuberay/ray-operator/test/support"
)

// RayService under NetworkPolicy DenyAll with Serve and operator ingress.
func TestRayServiceWithNetworkPolicy(t *testing.T) {
	test := With(t)
	g := NewWithT(t)

	namespace := test.NewTestNamespace()
	rayServiceName := "rayservice-network-policy"

	networkPolicy := rayv1ac.NetworkPolicyConfig().
		WithMode(rayv1.NetworkPolicyDenyAll).
		WithHead(rayv1ac.NetworkPolicyRules().
			WithIngressRules(
				ServeIngressRule(utils.DefaultServingPort),
				// Allow the reconciler to reach the dashboard and serving ports.
				OperatorIngressRule(utils.DefaultDashboardPort, utils.DefaultServingPort),
			).
			WithEgressRules(DNSEgressRule(), AllHostsHTTPSEgressRule())).
		WithWorker(rayv1ac.NetworkPolicyRules().
			WithIngressRules(ServeIngressRule(utils.DefaultServingPort)).
			WithEgressRules(DNSEgressRule(), AllHostsHTTPSEgressRule()))

	rayServiceSpec := RayServiceSampleYamlApplyConfiguration()
	rayServiceSpec.RayClusterSpec.WithNetworkPolicy(networkPolicy)

	rayServiceAC := rayv1ac.RayService(rayServiceName, namespace.Name).WithSpec(rayServiceSpec)

	rayService, err := test.Client().Ray().RayV1().RayServices(namespace.Name).Apply(test.Ctx(), rayServiceAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(rayService).NotTo(BeNil())
	LogWithTimestamp(test.T(), "Created RayService %s/%s successfully with NetworkPolicy DenyAll", rayService.Namespace, rayService.Name)

	defer func() {
		err := test.Client().Ray().RayV1().RayServices(namespace.Name).Delete(test.Ctx(), rayService.Name, metav1.DeleteOptions{})
		if err != nil {
			LogWithTimestamp(test.T(), "WARNING: Failed to delete RayService %s: %v", rayService.Name, err)
		}
	}()

	LogWithTimestamp(test.T(), "Waiting for RayService %s/%s to be ready", rayService.Namespace, rayService.Name)
	g.Eventually(RayService(test, rayService.Namespace, rayService.Name), TestTimeoutLong).
		Should(WithTransform(IsRayServiceReady, BeTrue()))

	rayService, err = GetRayService(test, namespace.Name, rayServiceName)
	g.Expect(err).NotTo(HaveOccurred())
	LogWithTimestamp(test.T(), "RayService %s/%s is ready", rayService.Namespace, rayService.Name)

	rayClusterName := rayService.Status.ActiveServiceStatus.RayClusterName
	g.Expect(rayClusterName).NotTo(BeEmpty(), "RayCluster name should be populated in status")

	// Verify the head policy and one policy for each configured worker group.
	// RayServiceSampleYamlApplyConfiguration currently defines no worker groups,
	// so this must not assume that a generic `<cluster>-workers` policy exists.
	g.Eventually(func(gg Gomega) {
		_, err := test.Client().Core().NetworkingV1().NetworkPolicies(namespace.Name).
			Get(test.Ctx(), rayClusterName+"-head", metav1.GetOptions{})
		gg.Expect(err).NotTo(HaveOccurred())
		for _, workerGroup := range rayService.Spec.RayClusterSpec.WorkerGroupSpecs {
			_, err = test.Client().Core().NetworkingV1().NetworkPolicies(namespace.Name).
				Get(test.Ctx(), fmt.Sprintf("%s-workers-%s", rayClusterName, workerGroup.GroupName), metav1.GetOptions{})
			gg.Expect(err).NotTo(HaveOccurred())
		}
	}, TestTimeoutShort).Should(Succeed())
	LogWithTimestamp(test.T(), "NetworkPolicies created for RayCluster %s/%s", namespace.Name, rayClusterName)

	// Verify Serve access from another pod.
	curlPodName := "curl-pod"
	curlContainerName := "curl-container"
	LogWithTimestamp(test.T(), "Creating curl pod %s/%s", namespace.Name, curlPodName)
	curlPod, err := CreateCurlPod(g, test, curlPodName, curlContainerName, namespace.Name)
	g.Expect(err).NotTo(HaveOccurred())

	LogWithTimestamp(test.T(), "Sending requests to the RayService Serve application")
	g.Eventually(func(gg Gomega) {
		stdout, _ := CurlRayServicePod(test, rayService, curlPod, curlContainerName, "/fruit", `["MANGO", 2]`)
		gg.Expect(stdout.String()).To(Equal("6"))
	}, TestTimeoutMedium).Should(Succeed())

	stdout, _ := CurlRayServicePod(test, rayService, curlPod, curlContainerName, "/calc", `["MUL", 3]`)
	g.Expect(stdout.String()).To(Equal("15 pizzas please!"))

	LogWithTimestamp(test.T(), "RayService %s/%s served requests successfully under NetworkPolicy DenyAll", rayService.Namespace, rayService.Name)
}
