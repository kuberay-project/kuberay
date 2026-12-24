package e2ekuberneteswas

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	rayv1ac "github.com/ray-project/kuberay/ray-operator/pkg/client/applyconfiguration/ray/v1"
	. "github.com/ray-project/kuberay/ray-operator/test/support"
)

// These tests need a cluster with at least two nodes in different racks and zones, as created by the
// kind configs (node labels below). Capacity is controlled exactly with a fake extended resource that
// the tests add to the nodes, so results do not depend on the host's CPU or memory.

const (
	rackKey = "e2e.kuberay.io/rack"
	zoneKey = "e2e.kuberay.io/zone"

	slotResource corev1.ResourceName = "example.com/slot"
)

// requireTwoDomains returns two nodes in different racks and zones.
func requireTwoDomains(test Test) (first, second string) {
	test.T().Helper()
	nodes, err := test.Client().Core().CoreV1().Nodes().List(test.Ctx(), metav1.ListOptions{})
	NewWithT(test.T()).Expect(err).NotTo(HaveOccurred())
	for i, node := range nodes.Items {
		if node.Labels[rackKey] == "" || node.Labels[zoneKey] == "" {
			continue
		}
		for _, other := range nodes.Items[i+1:] {
			if other.Labels[rackKey] != "" && other.Labels[zoneKey] != "" &&
				other.Labels[rackKey] != node.Labels[rackKey] && other.Labels[zoneKey] != node.Labels[zoneKey] {
				return node.Name, other.Name
			}
		}
	}
	test.T().Fatalf("need nodes in different racks (%s) and zones (%s); use the WAS kind config", rackKey, zoneKey)
	return "", ""
}

// setNodeSlots sets the fake slot resource and restores its previous values when the test ends.
func setNodeSlots(test Test, node string, slots int) {
	test.T().Helper()
	g := NewWithT(test.T())
	before, err := test.Client().Core().CoreV1().Nodes().Get(test.Ctx(), node, metav1.GetOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	var capacity, allocatable any
	if previous, ok := before.Status.Capacity[slotResource]; ok {
		capacity = previous.String()
	}
	if previous, ok := before.Status.Allocatable[slotResource]; ok {
		allocatable = previous.String()
	}
	patch := func(capacity, allocatable any) []byte {
		data, err := json.Marshal(map[string]any{"status": map[string]any{
			"capacity":    map[string]any{string(slotResource): capacity},
			"allocatable": map[string]any{string(slotResource): allocatable},
		}})
		g.Expect(err).NotTo(HaveOccurred())
		return data
	}
	value := resource.NewQuantity(int64(slots), resource.DecimalSI).String()
	_, err = test.Client().Core().CoreV1().Nodes().Patch(test.Ctx(), node, types.MergePatchType, patch(value, value), metav1.PatchOptions{}, "status")
	g.Expect(err).NotTo(HaveOccurred())
	test.T().Cleanup(func() {
		_, err := test.Client().Core().CoreV1().Nodes().Patch(test.Ctx(), node, types.MergePatchType, patch(capacity, allocatable), metav1.PatchOptions{}, "status")
		if err != nil {
			test.T().Errorf("restore node %s slot resources: %v", node, err)
		}
	})
}

// slotWorkerGroupAC is a worker group whose pods each need one slot.
func slotWorkerGroupAC(name string, replicas int32) *rayv1ac.WorkerGroupSpecApplyConfiguration {
	template := WorkerPodTemplateApplyConfiguration()
	template.Spec.Containers[0].Resources.
		WithRequests(corev1.ResourceList{slotResource: resource.MustParse("1")}).
		WithLimits(corev1.ResourceList{slotResource: resource.MustParse("1")})
	return rayv1ac.WorkerGroupSpec().
		WithGroupName(name).
		WithReplicas(replicas).
		WithMinReplicas(replicas).
		WithMaxReplicas(replicas).
		WithRayStartParams(map[string]string{"num-cpus": "1"}).
		WithTemplate(template)
}

func newPlacementRayClusterAC(name, namespace string, topology map[string]string, groups ...*rayv1ac.WorkerGroupSpecApplyConfiguration) *rayv1ac.RayClusterApplyConfiguration {
	return rayv1ac.RayCluster(name, namespace).
		WithLabels(map[string]string{utils.RayGangSchedulingEnabled: "true"}).
		WithSpec(rayv1ac.RayClusterSpec().
			WithRayVersion(GetRayVersion()).
			WithHeadGroupSpec(rayv1ac.HeadGroupSpec().
				WithRayStartParams(map[string]string{"dashboard-host": "0.0.0.0"}).
				WithTemplate(HeadPodTemplateApplyConfiguration())).
			WithWorkerGroupSpecs(withTopologyKeys(topology, groups...)...))
}

// groupDomains returns the set of values of the node label key over the group's scheduled pods, and
// the set of nodes they run on.
func groupDomains(test Test, g Gomega, rayCluster *rayv1.RayCluster, group, key string) (domains, nodes map[string]bool) {
	test.T().Helper()
	pods, err := GetGroupPods(test, rayCluster, group)
	g.Expect(err).NotTo(HaveOccurred())
	domains, nodes = map[string]bool{}, map[string]bool{}
	for _, pod := range pods {
		if pod.Spec.NodeName == "" {
			continue
		}
		node, err := test.Client().Core().CoreV1().Nodes().Get(test.Ctx(), pod.Spec.NodeName, metav1.GetOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(node.Labels[key]).NotTo(BeEmpty(), "scheduled node must carry the topology key")
		domains[node.Labels[key]] = true
		nodes[pod.Spec.NodeName] = true
	}
	return domains, nodes
}

func scheduledPodCount(test Test, g Gomega, rayCluster *rayv1.RayCluster) (scheduled, total int) {
	pods, err := GetAllPods(test, rayCluster)
	g.Expect(err).NotTo(HaveOccurred())
	for _, pod := range pods {
		if pod.Spec.NodeName != "" {
			scheduled++
		}
	}
	return scheduled, len(pods)
}

// TestKubernetesWASTopology_PlacesEachGroupInItsOwnDomain verifies that each topology-constrained group
// is placed entirely within one domain, and that different groups can use different domains. Each of
// the two nodes has two slots, so each two-pod group needs a whole node and the groups must land in
// different racks and zones.
func TestKubernetesWASTopology_PlacesEachGroupInItsOwnDomain(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	first, second := requireTwoDomains(test)
	setNodeSlots(test, first, 2)
	setNodeSlots(test, second, 2)

	rayClusterAC := newPlacementRayClusterAC("topo-place", namespace.Name,
		map[string]string{"training": rackKey, "data": zoneKey},
		slotWorkerGroupAC("training", 2), slotWorkerGroupAC("data", 2))
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))

	trainingRacks, trainingNodes := groupDomains(test, g, rayCluster, "training", rackKey)
	dataZones, dataNodes := groupDomains(test, g, rayCluster, "data", zoneKey)
	LogWithTimestamp(test.T(), "training racks %v nodes %v; data zones %v nodes %v", trainingRacks, trainingNodes, dataZones, dataNodes)
	g.Expect(trainingRacks).To(HaveLen(1), "all training pods must share one rack")
	g.Expect(dataZones).To(HaveLen(1), "all data pods must share one zone")
	g.Expect(trainingNodes).To(HaveLen(1))
	g.Expect(dataNodes).To(HaveLen(1))
	for node := range trainingNodes {
		g.Expect(dataNodes).NotTo(HaveKey(node), "capacity forces the groups into different domains")
	}
}

// TestKubernetesWASTopology_GroupThatFitsNoDomainBlocksTheGang verifies that a group needing more
// capacity than any single domain holds blocks the whole RayCluster, even though the free capacity of
// the cluster as a whole would be enough, and that the gang is admitted once one domain has room.
func TestKubernetesWASTopology_GroupThatFitsNoDomainBlocksTheGang(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	first, second := requireTwoDomains(test)
	setNodeSlots(test, first, 2)
	setNodeSlots(test, second, 2)

	// Three pods must share a rack, but each rack has two slots (four in total). The unconstrained
	// "plain" group needs no slots: the scheduler places sibling groups one after another without
	// backtracking, so a sibling that took slots in the only rack that fits the training group would
	// strand the gang and make this test order dependent.
	rayClusterAC := newPlacementRayClusterAC("topo-block", namespace.Name,
		map[string]string{"training": rackKey},
		slotWorkerGroupAC("training", 3), workerGroupAC("plain", 1))
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())

	// 1 head + 3 training + 1 plain.
	const expectedPods = 5
	g.Eventually(func() int { _, total := scheduledPodCount(test, g, rayCluster); return total }, TestTimeoutMedium).
		Should(Equal(expectedPods))
	LogWithTimestamp(test.T(), "Verifying nothing binds while no rack can hold the training group")
	g.Consistently(func(inner Gomega) {
		scheduled, total := scheduledPodCount(test, inner, rayCluster)
		inner.Expect(total).To(Equal(expectedPods))
		inner.Expect(scheduled).To(BeZero(), "no pod, including the head and the unconstrained group, may be scheduled")
	}, 20*time.Second, 2*time.Second).Should(Succeed())

	LogWithTimestamp(test.T(), "Giving one rack room for the whole training group")
	setNodeSlots(test, first, 3)
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutLong).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))
	racks, nodes := groupDomains(test, g, rayCluster, "training", rackKey)
	g.Expect(racks).To(HaveLen(1))
	g.Expect(nodes).To(HaveLen(1))
	g.Expect(nodes).To(HaveKey(first))
}

// TestKubernetesWASTopology_GrowthStaysInTheDomain verifies that a pod added to an already admitted
// group joins that group's domain: when the domain has no room the pod stays Pending although the other
// rack has capacity, and it is scheduled into the same rack once room appears.
func TestKubernetesWASTopology_GrowthStaysInTheDomain(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	first, second := requireTwoDomains(test)
	setNodeSlots(test, first, 2)
	setNodeSlots(test, second, 2)

	rayClusterAC := newPlacementRayClusterAC("topo-grow", namespace.Name,
		map[string]string{"training": rackKey}, slotWorkerGroupAC("training", 2))
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))
	_, nodes := groupDomains(test, g, rayCluster, "training", rackKey)
	g.Expect(nodes).To(HaveLen(1))
	var home string
	for node := range nodes {
		home = node
	}

	LogWithTimestamp(test.T(), "Growing the training group while its node is full and the other rack is free")
	rayClusterAC.Spec.WorkerGroupSpecs[0].WithReplicas(3).WithMinReplicas(3).WithMaxReplicas(3)
	_, err = test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(func() int { _, total := scheduledPodCount(test, g, rayCluster); return total }, TestTimeoutMedium).
		Should(Equal(4))
	g.Consistently(func(inner Gomega) {
		scheduled, total := scheduledPodCount(test, inner, rayCluster)
		inner.Expect(total).To(Equal(4))
		inner.Expect(scheduled).To(Equal(3), "the new pod must stay Pending instead of moving to the other rack")
	}, 20*time.Second, 2*time.Second).Should(Succeed())

	LogWithTimestamp(test.T(), "Giving the home rack room for the new pod")
	setNodeSlots(test, home, 3)
	g.Eventually(func(inner Gomega) {
		pods, err := GetGroupPods(test, rayCluster, "training")
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(pods).To(HaveLen(3))
		for _, pod := range pods {
			inner.Expect(pod.Spec.NodeName).To(Equal(home), "every worker, including the added pod, must bind in its original domain")
			inner.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning))
		}
	}, TestTimeoutMedium).Should(Succeed())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutLong).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))
	racks, nodesAfter := groupDomains(test, g, rayCluster, "training", rackKey)
	g.Expect(racks).To(HaveLen(1))
	g.Expect(nodesAfter).To(HaveLen(1))
	g.Expect(nodesAfter).To(HaveKey(home))
}

// replicaPodGroups returns the replica PodGroups of a worker group.
func replicaPodGroups(test Test, g Gomega, rayCluster *rayv1.RayCluster, group string) []schedulingv1alpha3.PodGroup {
	var replicas []schedulingv1alpha3.PodGroup
	for _, pg := range PodGroups(test, rayCluster.Namespace)(g) {
		if pg.Labels[utils.RayNodeGroupLabelKey] == group && pg.Labels[utils.RayWorkerReplicaNameKey] != "" {
			replicas = append(replicas, pg)
		}
	}
	return replicas
}

// TestKubernetesWASTopology_PlacesEachReplicaInItsOwnDomain verifies replica scope: each multi-host
// replica gets its own PodGroup and is placed within one rack, while different replicas may use
// different racks. Each node has two slots, so the group fits only when its two replicas are split
// across the racks. It also verifies that replica PodGroups follow scale down and scale up.
func TestKubernetesWASTopology_PlacesEachReplicaInItsOwnDomain(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	first, second := requireTwoDomains(test)
	setNodeSlots(test, first, 2)
	setNodeSlots(test, second, 2)

	data := slotWorkerGroupAC("data", 2).WithNumOfHosts(2)
	rayClusterAC := newPlacementRayClusterAC("topo-replica", namespace.Name, map[string]string{"data": rackKey}, data)
	data.Template.WithAnnotations(map[string]string{utils.RayTopologyScopeAnnotation: utils.TopologyScopeReplica})
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))

	pods, err := GetGroupPods(test, rayCluster, "data")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(pods).To(HaveLen(4))
	replicaNodes := map[string]map[string]bool{}
	for _, pod := range pods {
		replica := pod.Labels[utils.RayWorkerReplicaNameKey]
		g.Expect(replica).NotTo(BeEmpty())
		g.Expect(pod.Spec.SchedulingGroup).NotTo(BeNil())
		g.Expect(*pod.Spec.SchedulingGroup.PodGroupName).To(Equal(rayCluster.Name + ".wg-data." + strings.TrimPrefix(replica, "data-")))
		if replicaNodes[replica] == nil {
			replicaNodes[replica] = map[string]bool{}
		}
		replicaNodes[replica][pod.Spec.NodeName] = true
	}
	LogWithTimestamp(test.T(), "replica nodes %v", replicaNodes)
	g.Expect(replicaNodes).To(HaveLen(2))
	for replica, nodes := range replicaNodes {
		g.Expect(nodes).To(HaveLen(1), "replica %s must stay in one rack", replica)
	}
	g.Expect(replicaPodGroups(test, g, rayCluster, "data")).To(HaveLen(2))
	composite, err := GetCompositePodGroup(test, namespace.Name, rayCluster.Name+".wg-data")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(composite.Spec.SchedulingPolicy.Gang.MinGroupCount).To(Equal(int32(2)))

	LogWithTimestamp(test.T(), "Scaling the data group down to one replica")
	rayClusterAC.Spec.WorkerGroupSpecs[0].WithReplicas(1).WithMinReplicas(1).WithMaxReplicas(1)
	_, err = test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(func(inner Gomega) {
		inner.Expect(replicaPodGroups(test, inner, rayCluster, "data")).To(HaveLen(1))
		composite, err := GetCompositePodGroup(test, namespace.Name, rayCluster.Name+".wg-data")
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(composite.Spec.SchedulingPolicy.Gang.MinGroupCount).To(Equal(int32(1)))
	}, TestTimeoutMedium).Should(Succeed())

	LogWithTimestamp(test.T(), "Scaling the data group back up to two replicas")
	rayClusterAC.Spec.WorkerGroupSpecs[0].WithReplicas(2).WithMinReplicas(2).WithMaxReplicas(2)
	_, err = test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(func(inner Gomega) {
		inner.Expect(replicaPodGroups(test, inner, rayCluster, "data")).To(HaveLen(2))
		pods, err := GetGroupPods(test, rayCluster, "data")
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(pods).To(HaveLen(4))
		for _, pod := range pods {
			inner.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning))
		}
	}, TestTimeoutLong).Should(Succeed())
}
