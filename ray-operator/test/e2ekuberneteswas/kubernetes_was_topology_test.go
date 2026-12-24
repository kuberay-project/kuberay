package e2ekuberneteswas

import (
	"encoding/json"
	"slices"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	rayv1ac "github.com/ray-project/kuberay/ray-operator/pkg/client/applyconfiguration/ray/v1"
	. "github.com/ray-project/kuberay/ray-operator/test/support"
)

// The topology tests need the TopologyAwareWorkloadScheduling and CompositePodGroup feature gates
// on kube-apiserver and kube-scheduler; the Kubernetes 1.38 kind configs enable them.
// The tests in this file work on any cluster: they label every node with one domain, so they check the
// layout, routing, lifecycle, and enforcement (a topology key that no node carries makes the whole gang
// unschedulable). Placement across several domains is in kubernetes_was_topology_placement_test.go.

const (
	// topologyKey is a node label key the tests add to every node, putting all nodes in one domain.
	topologyKey = "e2e.kuberay.io/all-nodes"
	// unlabeledTopologyKey is a key that no node carries until a test adds it.
	unlabeledTopologyKey = "e2e.kuberay.io/missing-rack"
)

// podGroupInitiallyScheduled reports the PodGroupInitiallyScheduled condition of a leaf PodGroup.
func podGroupInitiallyScheduled(pg *schedulingv1alpha3.PodGroup) bool {
	return meta.IsStatusConditionTrue(pg.Status.Conditions, schedulingv1alpha3.PodGroupInitiallyScheduled)
}

// labelNodes puts every node in one domain and restores the previous labels when the test ends.
func labelNodes(test Test, key string) {
	test.T().Helper()
	g := NewWithT(test.T())
	nodes, err := test.Client().Core().CoreV1().Nodes().List(test.Ctx(), metav1.ListOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	patch := func(v any) []byte {
		b, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": map[string]any{key: v}}})
		g.Expect(err).NotTo(HaveOccurred())
		return b
	}
	for _, node := range nodes.Items {
		var previous any
		if value, ok := node.Labels[key]; ok {
			previous = value
		}
		_, err := test.Client().Core().CoreV1().Nodes().Patch(test.Ctx(), node.Name, types.MergePatchType, patch("rack-1"), metav1.PatchOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		name := node.Name
		test.T().Cleanup(func() {
			_, err := test.Client().Core().CoreV1().Nodes().Patch(test.Ctx(), name, types.MergePatchType, patch(previous), metav1.PatchOptions{})
			if err != nil {
				test.T().Errorf("restore node %s label %s: %v", name, key, err)
			}
		})
	}
}

func workerGroupAC(name string, replicas int32) *rayv1ac.WorkerGroupSpecApplyConfiguration {
	return rayv1ac.WorkerGroupSpec().
		WithGroupName(name).
		WithReplicas(replicas).
		WithMinReplicas(replicas).
		WithMaxReplicas(replicas).
		WithRayStartParams(map[string]string{"num-cpus": "1"}).
		WithTemplate(WorkerPodTemplateApplyConfiguration())
}

// newTopologyRayClusterAC builds a RayCluster with worker groups "training" and "plain".
// gang=false omits the gang label; topology maps group names to their topology key annotation.
func newTopologyRayClusterAC(name, namespace string, gang bool, topology map[string]string, training int32) *rayv1ac.RayClusterApplyConfiguration {
	ac := rayv1ac.RayCluster(name, namespace).
		WithSpec(rayv1ac.RayClusterSpec().
			WithRayVersion(GetRayVersion()).
			WithHeadGroupSpec(rayv1ac.HeadGroupSpec().
				WithRayStartParams(map[string]string{"dashboard-host": "0.0.0.0"}).
				WithTemplate(HeadPodTemplateApplyConfiguration())).
			WithWorkerGroupSpecs(withTopologyKeys(topology, workerGroupAC("training", training), workerGroupAC("plain", 1))...))
	if gang {
		ac = ac.WithLabels(map[string]string{utils.RayGangSchedulingEnabled: "true"})
	}
	return ac
}

// withTopologyKeys sets the topology key annotation with worker-group scope on the Pod template of
// each group named in topology.
func withTopologyKeys(topology map[string]string, groups ...*rayv1ac.WorkerGroupSpecApplyConfiguration) []*rayv1ac.WorkerGroupSpecApplyConfiguration {
	for _, group := range groups {
		if key, ok := topology[*group.GroupName]; ok {
			group.Template.WithAnnotations(map[string]string{
				utils.RayTopologyKeyAnnotation:   key,
				utils.RayTopologyScopeAnnotation: utils.TopologyScopeWorkerGroup,
			})
		}
	}
	return groups
}

func leafTemplates(w *schedulingv1alpha3.Workload) map[string]schedulingv1alpha3.PodGroupTemplate {
	templates := map[string]schedulingv1alpha3.PodGroupTemplate{}
	for _, t := range w.Spec.CompositePodGroupTemplates[0].PodGroupTemplates {
		templates[t.Name] = t
	}
	return templates
}

func topologyKeyOf(c *schedulingv1alpha3.PodGroupSchedulingConstraints) string {
	if c == nil || len(c.Topology) == 0 {
		return ""
	}
	return c.Topology[0].Key
}

// expectNoSchedulingObjects asserts the operator creates no scheduling objects and no pods.
func expectNoSchedulingObjects(test Test, g *WithT, rayCluster *rayv1.RayCluster) {
	g.Eventually(RayCluster(test, rayCluster.Namespace, rayCluster.Name), TestTimeoutShort).
		Should(WithTransform(func(rc *rayv1.RayCluster) int64 { return rc.Status.ObservedGeneration }, Equal(rayCluster.Generation)))
	g.Consistently(func(inner Gomega) {
		inner.Expect(Workloads(test, rayCluster.Namespace)(inner)).To(BeEmpty())
		inner.Expect(CompositePodGroups(test, rayCluster.Namespace)(inner)).To(BeEmpty())
		inner.Expect(PodGroups(test, rayCluster.Namespace)(inner)).To(BeEmpty())
		pods, err := GetAllPods(test, rayCluster)
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(pods).To(BeEmpty())
	}, 15*time.Second, 2*time.Second).Should(Succeed())
}

// TestKubernetesWASTopology_CreatesHierarchyAndCleansUp verifies that a topology request produces a
// Workload with a root CompositePodGroup and one PodGroup per member, that every pod joins its own
// PodGroup, and that deleting the RayCluster removes everything.
func TestKubernetesWASTopology_CreatesHierarchyAndCleansUp(t *testing.T) {
	for _, tc := range []struct {
		name           string
		explicitPolicy bool
	}{
		{name: "explicit policy", explicitPolicy: true},
		{name: "policy from PriorityClass"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTopologyHierarchy(t, tc.explicitPolicy)
		})
	}
}

func testTopologyHierarchy(t *testing.T, explicitPolicy bool) {
	t.Helper()
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	labelNodes(test, topologyKey)

	priorityClassName := "topology-never-" + namespace.Name
	_, err := test.Client().Core().SchedulingV1().PriorityClasses().Create(test.Ctx(), &schedulingv1.PriorityClass{
		ObjectMeta:       metav1.ObjectMeta{Name: priorityClassName},
		Value:            1000,
		PreemptionPolicy: ptr.To(corev1.PreemptNever),
	}, metav1.CreateOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	t.Cleanup(func() {
		if err := test.Client().Core().SchedulingV1().PriorityClasses().Delete(test.Ctx(), priorityClassName, metav1.DeleteOptions{}); err != nil {
			t.Errorf("delete PriorityClass %s: %v", priorityClassName, err)
		}
	})
	var wantTemplatePolicy *schedulingv1alpha3.PreemptionPolicy
	if explicitPolicy {
		wantTemplatePolicy = ptr.To(schedulingv1alpha3.PreemptNever)
	}
	rayClusterAC := newTopologyRayClusterAC("topo", namespace.Name, true, map[string]string{"training": topologyKey}, 2)
	rayClusterAC.Spec.HeadGroupSpec.Template.Spec.WithPriorityClassName(priorityClassName)
	if explicitPolicy {
		rayClusterAC.Spec.HeadGroupSpec.Template.Spec.WithPreemptionPolicy(corev1.PreemptNever)
	}
	for i := range rayClusterAC.Spec.WorkerGroupSpecs {
		template := rayClusterAC.Spec.WorkerGroupSpecs[i].Template.Spec
		template.WithPriorityClassName(priorityClassName)
		if explicitPolicy {
			template.WithPreemptionPolicy(corev1.PreemptNever)
		}
	}
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	LogWithTimestamp(test.T(), "Created RayCluster %s/%s", rayCluster.Namespace, rayCluster.Name)

	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))

	LogWithTimestamp(test.T(), "Verifying the Workload layout")
	workload, err := GetWorkload(test, namespace.Name, rayCluster.Name)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(workload.Spec.PodGroupTemplates).To(BeEmpty(), "a topology Workload has no flat PodGroup template")
	g.Expect(workload.Spec.CompositePodGroupTemplates).To(HaveLen(1))
	root := workload.Spec.CompositePodGroupTemplates[0]
	g.Expect(root.Name).To(Equal("cluster"))
	g.Expect(root.SchedulingPolicy.Gang).NotTo(BeNil())
	g.Expect(root.SchedulingPolicy.Gang.MinGroupCount).To(Equal(int32(3)), "head + 2 worker groups")
	g.Expect(root.SchedulingConstraints).To(BeNil(), "the root must not carry topology")
	g.Expect(root.PriorityClassName).To(Equal(priorityClassName))
	g.Expect(root.PreemptionPolicy).To(Equal(wantTemplatePolicy))
	templates := leafTemplates(workload)
	g.Expect(templates).To(HaveLen(3))
	for _, template := range templates {
		g.Expect(template.PriorityClassName).To(Equal(priorityClassName))
		g.Expect(template.PreemptionPolicy).To(Equal(wantTemplatePolicy))
	}
	g.Expect(templates["head"].SchedulingPolicy.Gang.MinCount).To(Equal(int32(1)))
	g.Expect(topologyKeyOf(templates["head"].SchedulingConstraints)).To(BeEmpty(), "the head must not carry topology")
	g.Expect(templates["wg-training"].SchedulingPolicy.Gang.MinCount).To(Equal(int32(2)))
	g.Expect(topologyKeyOf(templates["wg-training"].SchedulingConstraints)).To(Equal(topologyKey))
	g.Expect(templates["wg-plain"].SchedulingPolicy.Gang.MinCount).To(Equal(int32(1)))
	g.Expect(topologyKeyOf(templates["wg-plain"].SchedulingConstraints)).To(BeEmpty())

	LogWithTimestamp(test.T(), "Verifying the root CompositePodGroup and leaf PodGroups")
	rootGroup, err := GetCompositePodGroup(test, namespace.Name, rayCluster.Name+"-cluster")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(rootGroup.Spec.SchedulingPolicy.Gang.MinGroupCount).To(Equal(int32(3)))
	g.Expect(rootGroup.Spec.WorkloadRef.WorkloadName).To(Equal(rayCluster.Name))
	g.Expect(rootGroup.Spec.WorkloadRef.TemplateName).To(Equal("cluster"))
	g.Expect(rootGroup.OwnerReferences).To(HaveLen(1))
	g.Expect(rootGroup.OwnerReferences[0].Kind).To(Equal("RayCluster"))
	g.Expect(rootGroup.Spec.PriorityClassName).To(Equal(priorityClassName))
	g.Expect(rootGroup.Spec.Priority).To(Equal(new(int32(1000))))
	g.Expect(rootGroup.Spec.PreemptionPolicy).To(Equal(ptr.To(schedulingv1alpha3.PreemptNever)))

	for leaf, wantKey := range map[string]string{"head": "", "wg-training": topologyKey, "wg-plain": ""} {
		podGroup, err := GetPodGroup(test, namespace.Name, rayCluster.Name+"."+leaf)
		g.Expect(err).NotTo(HaveOccurred(), leaf)
		g.Expect(podGroup.Spec.ParentCompositePodGroupName).NotTo(BeNil(), leaf)
		g.Expect(*podGroup.Spec.ParentCompositePodGroupName).To(Equal(rootGroup.Name), leaf)
		g.Expect(podGroup.Spec.WorkloadRef.TemplateName).To(Equal(leaf), leaf)
		g.Expect(topologyKeyOf(podGroup.Spec.SchedulingConstraints)).To(Equal(wantKey), leaf)
		g.Expect(podGroup.OwnerReferences).To(HaveLen(1), leaf)
		g.Expect(podGroup.Spec.PriorityClassName).To(Equal(priorityClassName), leaf)
		g.Expect(podGroup.Spec.Priority).To(Equal(new(int32(1000))), leaf)
		g.Expect(podGroup.Spec.PreemptionPolicy).To(Equal(ptr.To(schedulingv1alpha3.PreemptNever)), leaf)
		g.Eventually(PodGroup(test, namespace.Name, podGroup.Name), TestTimeoutShort).
			Should(WithTransform(podGroupInitiallyScheduled, BeTrue()), leaf)
	}

	LogWithTimestamp(test.T(), "Verifying every pod joins the PodGroup of its own group")
	for group, want := range map[string]string{
		utils.RayNodeHeadGroupLabelValue: rayCluster.Name + ".head",
		"training":                       rayCluster.Name + ".wg-training",
		"plain":                          rayCluster.Name + ".wg-plain",
	} {
		pods, err := GetGroupPods(test, rayCluster, group)
		g.Expect(err).NotTo(HaveOccurred(), group)
		g.Expect(pods).NotTo(BeEmpty(), group)
		for _, pod := range pods {
			g.Expect(pod.Spec.SchedulingGroup).NotTo(BeNil(), pod.Name)
			g.Expect(*pod.Spec.SchedulingGroup.PodGroupName).To(Equal(want), pod.Name)
		}
	}

	LogWithTimestamp(test.T(), "Deleting the RayCluster")
	g.Expect(test.Client().Ray().RayV1().RayClusters(namespace.Name).Delete(test.Ctx(), rayCluster.Name, metav1.DeleteOptions{})).To(Succeed())
	g.Eventually(func() bool {
		_, err := GetWorkload(test, namespace.Name, rayCluster.Name)
		return errors.IsNotFound(err)
	}, TestTimeoutShort).Should(BeTrue())
	g.Eventually(CompositePodGroups(test, namespace.Name), TestTimeoutShort).Should(BeEmpty())
	g.Eventually(PodGroups(test, namespace.Name), TestTimeoutShort).Should(BeEmpty())
}

// TestKubernetesWASTopology_UnsatisfiableTopologyHoldsWholeGang verifies that the scheduler enforces
// the topology constraint: while no node carries the requested key, no pod in the cluster binds, not
// even the head or the group without topology. Once a node carries the key the gang is admitted.
func TestKubernetesWASTopology_UnsatisfiableTopologyHoldsWholeGang(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()

	rayClusterAC := newTopologyRayClusterAC("topo-hold", namespace.Name, true, map[string]string{"training": unlabeledTopologyKey}, 1)
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())

	// 1 head + 1 training + 1 plain.
	const expectedPods = 3
	g.Eventually(func() ([]corev1.Pod, error) { return GetAllPods(test, rayCluster) }, TestTimeoutMedium).
		Should(HaveLen(expectedPods))

	LogWithTimestamp(test.T(), "Verifying no pod binds while no node carries the topology key")
	g.Consistently(func(inner Gomega) {
		pods, err := GetAllPods(test, rayCluster)
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(pods).To(HaveLen(expectedPods))
		for _, pod := range pods {
			inner.Expect(pod.Spec.NodeName).To(BeEmpty(), "pod %s must not be scheduled", pod.Name)
		}
	}, 20*time.Second, 2*time.Second).Should(Succeed())
	for _, leaf := range []string{"head", "wg-training", "wg-plain"} {
		g.Consistently(PodGroup(test, namespace.Name, rayCluster.Name+"."+leaf), 6*time.Second, 2*time.Second).
			Should(WithTransform(podGroupInitiallyScheduled, BeFalse()), leaf)
	}

	LogWithTimestamp(test.T(), "Labeling the nodes so the constraint can be satisfied")
	labelNodes(test, unlabeledTopologyKey)

	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutLong).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))
}

// TestKubernetesWASTopology_ResizePatchesLeafInPlace verifies that scaling a worker group patches its
// leaf minCount in the Workload template and the PodGroup in place, leaving the root and siblings alone.
func TestKubernetesWASTopology_ResizePatchesLeafInPlace(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	labelNodes(test, topologyKey)

	rayClusterAC := newTopologyRayClusterAC("topo-resize", namespace.Name, true, map[string]string{"training": topologyKey}, 1)
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))

	workload, err := GetWorkload(test, namespace.Name, rayCluster.Name)
	g.Expect(err).NotTo(HaveOccurred())
	trainingGroup, err := GetPodGroup(test, namespace.Name, rayCluster.Name+".wg-training")
	g.Expect(err).NotTo(HaveOccurred())
	rootGroup, err := GetCompositePodGroup(test, namespace.Name, rayCluster.Name+"-cluster")
	g.Expect(err).NotTo(HaveOccurred())

	LogWithTimestamp(test.T(), "Scaling the training group from 1 to 2")
	rayClusterAC.Spec.WorkerGroupSpecs[0].WithReplicas(2).WithMinReplicas(2).WithMaxReplicas(2)
	_, err = test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())

	g.Eventually(func(inner Gomega) {
		w, err := GetWorkload(test, namespace.Name, rayCluster.Name)
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(w.UID).To(Equal(workload.UID), "Workload must be patched in place")
		templates := leafTemplates(w)
		inner.Expect(templates["wg-training"].SchedulingPolicy.Gang.MinCount).To(Equal(int32(2)))
		inner.Expect(templates["wg-plain"].SchedulingPolicy.Gang.MinCount).To(Equal(int32(1)))
		inner.Expect(topologyKeyOf(templates["wg-training"].SchedulingConstraints)).To(Equal(topologyKey))
	}, TestTimeoutShort).Should(Succeed())
	g.Eventually(func(inner Gomega) {
		pg, err := GetPodGroup(test, namespace.Name, rayCluster.Name+".wg-training")
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(pg.UID).To(Equal(trainingGroup.UID), "PodGroup must be patched in place")
		inner.Expect(pg.Spec.SchedulingPolicy.Gang.MinCount).To(Equal(int32(2)))
	}, TestTimeoutShort).Should(Succeed())

	root, err := GetCompositePodGroup(test, namespace.Name, rayCluster.Name+"-cluster")
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(root.UID).To(Equal(rootGroup.UID))
	g.Expect(root.Spec.SchedulingPolicy.Gang.MinGroupCount).To(Equal(int32(3)))

	g.Eventually(func(inner Gomega) {
		rc, err := GetRayCluster(test, namespace.Name, rayCluster.Name)
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(RayClusterState(rc)).To(Equal(rayv1.Ready))
		inner.Expect(RayClusterDesiredWorkerReplicas(rc)).To(Equal(int32(3)))
	}, TestTimeoutMedium).Should(Succeed())
}

// TestKubernetesWASTopology_SuspendingWorkerGroupsDeletesTheirPods verifies that suspending worker
// groups deletes their pods and only lowers the root's minGroupCount, that a new head pod is still
// scheduled while they are suspended, and that resuming them recreates the pods in their own PodGroups.
func TestKubernetesWASTopology_SuspendingWorkerGroupsDeletesTheirPods(t *testing.T) {
	for _, tc := range []struct {
		name   string
		groups []string
	}{
		{name: "group with topology", groups: []string{"training"}},
		{name: "group without topology", groups: []string{"plain"}},
		{name: "every worker group", groups: []string{"training", "plain"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testSuspendingTopologyWorkerGroups(t, tc.groups)
		})
	}
}

func testSuspendingTopologyWorkerGroups(t *testing.T, suspended []string) {
	t.Helper()
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	labelNodes(test, topologyKey)

	rayClusterAC := newTopologyRayClusterAC("topo-suspend", namespace.Name, true, map[string]string{"training": topologyKey}, 2)
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))

	workload, err := GetWorkload(test, namespace.Name, rayCluster.Name)
	g.Expect(err).NotTo(HaveOccurred())
	podGroupUIDs := map[string]types.UID{}
	for _, leaf := range []string{"head", "wg-training", "wg-plain"} {
		podGroup, err := GetPodGroup(test, namespace.Name, rayCluster.Name+"."+leaf)
		g.Expect(err).NotTo(HaveOccurred(), leaf)
		podGroupUIDs[leaf] = podGroup.UID
	}
	expectHierarchy := func(inner Gomega, rootMinGroupCount int32) {
		w, err := GetWorkload(test, namespace.Name, rayCluster.Name)
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(w.UID).To(Equal(workload.UID), "Workload must not be recreated")
		inner.Expect(w.Spec.CompositePodGroupTemplates[0].SchedulingPolicy.Gang.MinGroupCount).To(Equal(rootMinGroupCount))
		templates := leafTemplates(w)
		inner.Expect(templates).To(HaveLen(3))
		inner.Expect(topologyKeyOf(templates["wg-training"].SchedulingConstraints)).To(Equal(topologyKey))
		inner.Expect(templates["wg-training"].SchedulingPolicy.Gang.MinCount).To(Equal(int32(2)))
		inner.Expect(templates["wg-plain"].SchedulingPolicy.Gang.MinCount).To(Equal(int32(1)))
		for leaf, uid := range podGroupUIDs {
			podGroup, err := GetPodGroup(test, namespace.Name, rayCluster.Name+"."+leaf)
			inner.Expect(err).NotTo(HaveOccurred(), leaf)
			inner.Expect(podGroup.UID).To(Equal(uid), "PodGroup %s must not be recreated", leaf)
			inner.Expect(podGroup.DeletionTimestamp).To(BeNil(), leaf)
		}
	}
	setSuspend := func(suspend bool) {
		for i := range rayClusterAC.Spec.WorkerGroupSpecs {
			if slices.Contains(suspended, *rayClusterAC.Spec.WorkerGroupSpecs[i].GroupName) {
				rayClusterAC.Spec.WorkerGroupSpecs[i].WithSuspend(suspend)
			}
		}
		_, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
	}

	LogWithTimestamp(test.T(), "Suspending worker groups %v", suspended)
	setSuspend(true)
	g.Eventually(func(inner Gomega) {
		for _, group := range suspended {
			pods, err := GetGroupPods(test, rayCluster, group)
			inner.Expect(err).NotTo(HaveOccurred())
			inner.Expect(pods).To(BeEmpty(), "pods of suspended group %s must be deleted", group)
		}
	}, TestTimeoutShort).Should(Succeed())
	suspendedMinGroupCount := int32(3)
	for range suspended {
		suspendedMinGroupCount--
	}
	g.Eventually(func(inner Gomega) { expectHierarchy(inner, suspendedMinGroupCount) }, TestTimeoutShort).Should(Succeed())

	LogWithTimestamp(test.T(), "Deleting the head pod while worker groups %v are suspended", suspended)
	headPod, err := GetHeadPod(test, rayCluster)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(test.Client().Core().CoreV1().Pods(namespace.Name).Delete(test.Ctx(), headPod.Name, metav1.DeleteOptions{})).To(Succeed())
	g.Eventually(func(inner Gomega) {
		newHead, err := GetHeadPod(test, rayCluster)
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(newHead.UID).NotTo(Equal(headPod.UID))
		inner.Expect(newHead.Status.Phase).To(Equal(corev1.PodRunning))
	}, TestTimeoutMedium).Should(Succeed())

	LogWithTimestamp(test.T(), "Resuming worker groups %v", suspended)
	setSuspend(false)
	g.Eventually(func(inner Gomega) {
		for _, group := range suspended {
			pods, err := GetGroupPods(test, rayCluster, group)
			inner.Expect(err).NotTo(HaveOccurred())
			inner.Expect(pods).NotTo(BeEmpty(), group)
			for _, pod := range pods {
				inner.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning), pod.Name)
				inner.Expect(pod.Spec.SchedulingGroup).NotTo(BeNil(), pod.Name)
				inner.Expect(*pod.Spec.SchedulingGroup.PodGroupName).To(Equal(rayCluster.Name+".wg-"+group), pod.Name)
			}
		}
	}, TestTimeoutMedium).Should(Succeed())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))
	expectHierarchy(g, 3)
}

// TestKubernetesWASTopology_StructuralChangeIsRejected verifies that changing the topology request
// after creation does not delete, recreate, or modify the scheduling objects.
func TestKubernetesWASTopology_StructuralChangeIsRejected(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()
	labelNodes(test, topologyKey)

	rayClusterAC := newTopologyRayClusterAC("topo-change", namespace.Name, true, map[string]string{"training": topologyKey}, 1)
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayCluster(test, namespace.Name, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))
	workload, err := GetWorkload(test, namespace.Name, rayCluster.Name)
	g.Expect(err).NotTo(HaveOccurred())

	LogWithTimestamp(test.T(), "Changing the topology request of the training group")
	changed := newTopologyRayClusterAC("topo-change", namespace.Name, true, map[string]string{"training": unlabeledTopologyKey}, 1)
	_, err = test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), changed, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())

	g.Consistently(func(inner Gomega) {
		w, err := GetWorkload(test, namespace.Name, rayCluster.Name)
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(w.UID).To(Equal(workload.UID), "scheduling objects must not be recreated")
		inner.Expect(topologyKeyOf(leafTemplates(w)["wg-training"].SchedulingConstraints)).To(Equal(topologyKey))
		pg, err := GetPodGroup(test, namespace.Name, rayCluster.Name+".wg-training")
		inner.Expect(err).NotTo(HaveOccurred())
		inner.Expect(topologyKeyOf(pg.Spec.SchedulingConstraints)).To(Equal(topologyKey))
	}, 20*time.Second, 2*time.Second).Should(Succeed())
}

// TestKubernetesWASTopology_RequestWithoutGangLabelCreatesNothing verifies the fail-fast check: a
// topology request on a RayCluster that is not opted in to gang scheduling must not fall back to
// ordinary scheduling, so the operator creates neither scheduling objects nor pods.
func TestKubernetesWASTopology_RequestWithoutGangLabelCreatesNothing(t *testing.T) {
	test := With(t)
	g := NewWithT(t)
	namespace := test.NewTestNamespace()

	rayClusterAC := newTopologyRayClusterAC("topo-nogang", namespace.Name, false, map[string]string{"training": topologyKey}, 1)
	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())

	expectNoSchedulingObjects(test, g, rayCluster)
}

// TestKubernetesWASTopology_InvalidRequestCreatesNothing verifies that an invalid request is rejected
// before any scheduling object or pod is created.
func TestKubernetesWASTopology_InvalidRequestCreatesNothing(t *testing.T) {
	for _, tc := range []struct {
		mutate func(*rayv1ac.RayClusterApplyConfiguration)
		name   string
	}{
		{name: "invalid topology key", mutate: func(ac *rayv1ac.RayClusterApplyConfiguration) {
			ac.Spec.WorkerGroupSpecs[0].Template.Annotations[utils.RayTopologyKeyAnnotation] = "Not A Key!"
		}},
		{name: "replica scope with one host", mutate: func(ac *rayv1ac.RayClusterApplyConfiguration) {
			delete(ac.Spec.WorkerGroupSpecs[0].Template.Annotations, utils.RayTopologyScopeAnnotation)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := With(t)
			g := NewWithT(t)
			namespace := test.NewTestNamespace()

			rayClusterAC := newTopologyRayClusterAC("topo-invalid", namespace.Name, true, map[string]string{"training": topologyKey}, 1)
			tc.mutate(rayClusterAC)
			rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
			g.Expect(err).NotTo(HaveOccurred())

			expectNoSchedulingObjects(test, g, rayCluster)
		})
	}
}
