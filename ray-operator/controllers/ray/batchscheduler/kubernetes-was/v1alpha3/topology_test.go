package v1alpha3

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

const (
	rackKey = "topology.example.com/rack"
	zoneKey = "topology.example.com/zone"
)

func newTopologyScheduler(t *testing.T, objects ...client.Object) (*KubernetesWASV1Alpha3Scheduler, client.Client) {
	t.Helper()
	scheduler, cli := newTestScheduler(t, objects...)
	scheduler.compositeServed = true
	return scheduler, cli
}

// newTopologyRayCluster has a head, "training" (rack, 4 pods), "data" (zone, 2 pods x 2 hosts),
// and "plain" (no topology, 1 pod).
func newTopologyRayCluster() *rayv1.RayCluster {
	rayCluster := newTestRayCluster(
		newWorkerGroupWithReplicas("training", 4),
		workerGroupWithNumOfHosts("data", 2, 2),
		newWorkerGroupWithReplicas("plain", 1),
	)
	setTopologyKey(rayCluster, "training", rackKey)
	setTopologyKey(rayCluster, "data", zoneKey)
	return rayCluster
}

// setTopologyKey sets the topology key annotation with worker-group scope on a worker group's Pod template.
func setTopologyKey(rayCluster *rayv1.RayCluster, groupName, key string) {
	setTopologyAnnotation(rayCluster, groupName, utils.RayTopologyKeyAnnotation, key)
	setTopologyAnnotation(rayCluster, groupName, utils.RayTopologyScopeAnnotation, utils.TopologyScopeWorkerGroup)
}

func setTopologyAnnotation(rayCluster *rayv1.RayCluster, groupName, annotation, value string) {
	for i := range rayCluster.Spec.WorkerGroupSpecs {
		template := &rayCluster.Spec.WorkerGroupSpecs[i].Template
		if rayCluster.Spec.WorkerGroupSpecs[i].GroupName == groupName {
			if template.Annotations == nil {
				template.Annotations = map[string]string{}
			}
			template.Annotations[annotation] = value
		}
	}
}

// removeTopologyKeys removes the topology annotations from every Pod template.
func removeTopologyKeys(rayCluster *rayv1.RayCluster) {
	for _, annotation := range []string{utils.RayTopologyKeyAnnotation, utils.RayTopologyScopeAnnotation} {
		delete(rayCluster.Spec.HeadGroupSpec.Template.Annotations, annotation)
		for i := range rayCluster.Spec.WorkerGroupSpecs {
			delete(rayCluster.Spec.WorkerGroupSpecs[i].Template.Annotations, annotation)
		}
	}
}

func getWorkload(t *testing.T, cli client.Client) *schedulingv1alpha3.Workload {
	t.Helper()
	workload := &schedulingv1alpha3.Workload{}
	require.NoError(t, cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster"}, workload))
	return workload
}

func getPodGroup(t *testing.T, cli client.Client, name string) *schedulingv1alpha3.PodGroup {
	t.Helper()
	podGroup := &schedulingv1alpha3.PodGroup{}
	require.NoError(t, cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: name}, podGroup))
	return podGroup
}

func TestTopologyBuildLeaves(t *testing.T) {
	rayCluster := newTopologyRayCluster()
	leaves, requested, err := topologyLeaves(rayCluster)
	require.NoError(t, err)
	require.True(t, requested)
	assert.Equal(t, []leaf{
		{templateName: "head", groupName: utils.RayNodeHeadGroupLabelValue, minCount: 1, active: true},
		{templateName: "wg-training", groupName: "training", topologyKey: rackKey, minCount: 4, active: true},
		{templateName: "wg-data", groupName: "data", topologyKey: zoneKey, minCount: 4, active: true},
		{templateName: "wg-plain", groupName: "plain", minCount: 1, active: true},
	}, leaves)
}

func TestTopologyBuildLeavesUsesAutoscalingFloor(t *testing.T) {
	rayCluster := withAutoscaling(newTopologyRayCluster())
	rayCluster.Spec.WorkerGroupSpecs[0] = newAutoscalingWorkerGroup("training", 2, 4)
	rayCluster.Spec.WorkerGroupSpecs[1] = newAutoscalingWorkerGroup("data", 1, 3)
	rayCluster.Spec.WorkerGroupSpecs[1].NumOfHosts = 2
	rayCluster.Spec.WorkerGroupSpecs[2] = newAutoscalingWorkerGroup("plain", 1, 5)
	setTopologyKey(rayCluster, "training", rackKey)
	setTopologyKey(rayCluster, "data", zoneKey)

	leaves, _, err := topologyLeaves(rayCluster)
	require.NoError(t, err)
	assert.Equal(t, int32(2), leaves[1].minCount)
	assert.Equal(t, int32(2), leaves[2].minCount)
	assert.Equal(t, int32(1), leaves[3].minCount)
}

// TestTopologyInactiveGroupsKeepLeavesButAreNotCounted covers groups that are suspended or have a
// gang floor of zero, with and without topology.
func TestTopologyInactiveGroupsKeepLeavesButAreNotCounted(t *testing.T) {
	tests := map[string]func(*rayv1.RayCluster){
		"suspended": func(rc *rayv1.RayCluster) { rc.Spec.WorkerGroupSpecs[0].Suspend = new(true) },
		"zero replicas": func(rc *rayv1.RayCluster) {
			rc.Spec.WorkerGroupSpecs[0] = newWorkerGroupWithReplicas("training", 0)
			setTopologyKey(rc, "training", rackKey)
		},
		"autoscaling with minReplicas 0": func(rc *rayv1.RayCluster) {
			withAutoscaling(rc)
			rc.Spec.WorkerGroupSpecs[0].MinReplicas = new(int32(0))
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			rayCluster := newTopologyRayCluster()
			mutate(rayCluster)

			leaves, _, err := topologyLeaves(rayCluster)
			require.NoError(t, err)
			require.Len(t, leaves, 4)
			assert.Equal(t, rackKey, leaves[1].topologyKey)
			assert.False(t, leaves[1].active)
			assert.Positive(t, leaves[1].minCount)
			assert.Equal(t, int32(3), rootMinGroupCount(leaves))
			assert.Equal(t, "test-cluster.wg-training", leafPodGroupName(rayCluster, leaves, "training", nil))
		})
	}
}

func TestTopologyBuildLeavesRejectsInvalidRequests(t *testing.T) {
	tests := []struct {
		mutate  func(*rayv1.RayCluster)
		name    string
		wantErr string
	}{
		{name: "on the head", mutate: func(rc *rayv1.RayCluster) {
			rc.Spec.HeadGroupSpec.Template.Annotations = map[string]string{utils.RayTopologyKeyAnnotation: rackKey}
		}, wantErr: "not the head"},
		{name: "empty key", mutate: func(rc *rayv1.RayCluster) { setTopologyKey(rc, "plain", "") }, wantErr: "invalid topology key"},
		{name: "invalid key", mutate: func(rc *rayv1.RayCluster) { setTopologyKey(rc, "training", "Not A Key!") }, wantErr: "invalid topology key"},
		{name: "group name with a dot", mutate: func(rc *rayv1.RayCluster) {
			rc.Spec.WorkerGroupSpecs[2].GroupName = "plain.cpu"
		}, wantErr: `template name "wg-plain.cpu" is invalid`},
		{name: "group name too long for a template name", mutate: func(rc *rayv1.RayCluster) {
			rc.Spec.WorkerGroupSpecs[2].GroupName = strings.Repeat("a", 61)
		}, wantErr: "template name"},
		{name: "too many groups", mutate: func(rc *rayv1.RayCluster) {
			rc.Spec.WorkerGroupSpecs = append(rc.Spec.WorkerGroupSpecs, newWorkerGroups(5)...)
		}, wantErr: "at most 7 worker groups"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rayCluster := newTopologyRayCluster()
			tt.mutate(rayCluster)
			_, requested, err := topologyLeaves(rayCluster)
			require.True(t, requested)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestTopologyLeafNamesDoNotCollideAcrossClusters covers names that collided with a "-" separator.
func TestTopologyLeafNamesDoNotCollideAcrossClusters(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	for _, tc := range []struct{ cluster, group string }{{"train", "gpu-wg-small"}, {"train-wg-gpu", "small"}} {
		rayCluster := newTestRayCluster(newWorkerGroupWithReplicas(tc.group, 1))
		rayCluster.Name = tc.cluster
		rayCluster.UID = types.UID(tc.cluster)
		setTopologyKey(rayCluster, tc.group, rackKey)
		require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster), tc.cluster)
	}
	names := []string{}
	for _, podGroup := range listPodGroups(t, cli) {
		names = append(names, podGroup.Name)
	}
	assert.ElementsMatch(t, []string{"train.head", "train.wg-gpu-wg-small", "train-wg-gpu.head", "train-wg-gpu.wg-small"}, names)
}

func TestTopologyNotRequestedKeepsFlatLayout(t *testing.T) {
	rayCluster := newTestRayCluster(newWorkerGroup())
	_, requested, err := topologyLeaves(rayCluster)
	require.NoError(t, err)
	assert.False(t, requested)
}

func TestTopologyCreatesHierarchy(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()

	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	workload := getWorkload(t, cli)
	assert.Empty(t, workload.Spec.PodGroupTemplates)
	require.Len(t, workload.Spec.CompositePodGroupTemplates, 1)
	rootTemplate := workload.Spec.CompositePodGroupTemplates[0]
	assert.Equal(t, "cluster", rootTemplate.Name)
	assert.Equal(t, int32(4), rootTemplate.SchedulingPolicy.Gang.MinGroupCount)
	assert.Nil(t, rootTemplate.SchedulingConstraints)

	templates := map[string]schedulingv1alpha3.PodGroupTemplate{}
	for _, template := range rootTemplate.PodGroupTemplates {
		templates[template.Name] = template
	}
	require.Len(t, templates, 4)
	assert.Equal(t, int32(1), templates["head"].SchedulingPolicy.Gang.MinCount)
	assert.Nil(t, templates["head"].SchedulingConstraints, "head must not be topology constrained")
	assert.Equal(t, int32(4), templates["wg-training"].SchedulingPolicy.Gang.MinCount)
	assert.Equal(t, rackKey, templates["wg-training"].SchedulingConstraints.Topology[0].Key)
	assert.Equal(t, int32(4), templates["wg-data"].SchedulingPolicy.Gang.MinCount, "2 replicas x 2 hosts")
	assert.Equal(t, zoneKey, templates["wg-data"].SchedulingConstraints.Topology[0].Key)
	assert.Nil(t, templates["wg-plain"].SchedulingConstraints)

	root := &schedulingv1alpha3.CompositePodGroup{}
	require.NoError(t, cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster-cluster"}, root))
	assert.Equal(t, int32(4), root.Spec.SchedulingPolicy.Gang.MinGroupCount)
	assert.Equal(t, "test-cluster", root.Spec.WorkloadRef.WorkloadName)
	assert.Equal(t, "cluster", root.Spec.WorkloadRef.TemplateName)
	assert.Nil(t, root.Spec.SchedulingConstraints)
	assert.True(t, metav1.IsControlledBy(root, rayCluster))

	for name, wantKey := range map[string]string{
		"test-cluster.head": "", "test-cluster.wg-training": rackKey, "test-cluster.wg-data": zoneKey, "test-cluster.wg-plain": "",
	} {
		podGroup := getPodGroup(t, cli, name)
		assert.Equal(t, "test-cluster-cluster", *podGroup.Spec.ParentCompositePodGroupName, name)
		assert.Equal(t, "test-cluster", podGroup.Spec.WorkloadRef.WorkloadName, name)
		assert.Equal(t, wantKey, templateTopologyKey(podGroup.Spec.SchedulingConstraints), name)
		assert.True(t, metav1.IsControlledBy(podGroup, rayCluster), name)
	}
	// No flat PodGroup is created for a topology layout.
	assert.Len(t, listPodGroups(t, cli), 4)
}

func getRoot(t *testing.T, cli client.Client) *schedulingv1alpha3.CompositePodGroup {
	t.Helper()
	root := &schedulingv1alpha3.CompositePodGroup{}
	require.NoError(t, cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster-cluster"}, root))
	return root
}

func listPodGroups(t *testing.T, cli client.Client) []schedulingv1alpha3.PodGroup {
	t.Helper()
	list := &schedulingv1alpha3.PodGroupList{}
	require.NoError(t, cli.List(context.Background(), list))
	return list.Items
}

func TestTopologyCopiesPriorityToEveryGroup(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		name := "omitted policy"
		if explicit {
			name = "explicit policy"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			scheduler, cli := newTopologyScheduler(t)
			rayCluster := newTopologyRayCluster()
			rayCluster.Spec.HeadGroupSpec.Template.Spec.PriorityClassName = "high"
			var wantPolicy *schedulingv1alpha3.PreemptionPolicy
			if explicit {
				rayCluster.Spec.HeadGroupSpec.Template.Spec.PreemptionPolicy = ptr.To(corev1.PreemptNever)
				wantPolicy = ptr.To(schedulingv1alpha3.PreemptNever)
			}
			require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(ctx, rayCluster))

			workload := getWorkload(t, cli)
			rootTemplate := workload.Spec.CompositePodGroupTemplates[0]
			assert.Equal(t, "high", rootTemplate.PriorityClassName)
			assert.Equal(t, wantPolicy, rootTemplate.PreemptionPolicy)
			for _, template := range rootTemplate.PodGroupTemplates {
				assert.Equal(t, "high", template.PriorityClassName, template.Name)
				assert.Equal(t, wantPolicy, template.PreemptionPolicy, template.Name)
			}
			root := &schedulingv1alpha3.CompositePodGroup{}
			key := client.ObjectKey{Namespace: rayCluster.Namespace, Name: clusterPodGroupName(rayCluster.Name)}
			require.NoError(t, cli.Get(ctx, key, root))
			assert.Equal(t, "high", root.Spec.PriorityClassName)
			assert.Equal(t, wantPolicy, root.Spec.PreemptionPolicy)
			// The fake client does not run Priority admission.
			root.Spec.Priority = new(int32(1000))
			root.Spec.PreemptionPolicy = ptr.To(schedulingv1alpha3.PreemptNever)
			require.NoError(t, cli.Update(ctx, root))
			groups := listPodGroups(t, cli)
			for i := range groups {
				pg := &groups[i]
				assert.Equal(t, "high", pg.Spec.PriorityClassName, pg.Name)
				assert.Equal(t, wantPolicy, pg.Spec.PreemptionPolicy, pg.Name)
				pg.Spec.Priority = new(int32(1000))
				pg.Spec.PreemptionPolicy = ptr.To(schedulingv1alpha3.PreemptNever)
				require.NoError(t, cli.Update(ctx, pg))
			}

			*rayCluster.Spec.WorkerGroupSpecs[0].Replicas++
			require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(ctx, rayCluster))
			workload.Spec.CompositePodGroupTemplates[0].PodGroupTemplates[1].SchedulingPolicy.Gang.MinCount++
			assert.Equal(t, workload.Spec, getWorkload(t, cli).Spec)
			gotRoot := &schedulingv1alpha3.CompositePodGroup{}
			require.NoError(t, cli.Get(ctx, key, gotRoot))
			assert.Equal(t, root.Spec, gotRoot.Spec)
			for _, pg := range groups {
				if pg.Name == rayCluster.Name+".wg-training" {
					pg.Spec.SchedulingPolicy.Gang.MinCount++
				}
				assert.Equal(t, pg.Spec, getPodGroup(t, cli, pg.Name).Spec)
			}
		})
	}
}

func TestTopologyRequiresCompositePodGroupsServed(t *testing.T) {
	scheduler, cli := newTestScheduler(t)

	err := scheduler.DoBatchSchedulingOnSubmission(context.Background(), newTopologyRayCluster())

	require.ErrorContains(t, err, "compositepodgroups")
	assert.Empty(t, listPodGroups(t, cli))
}

func TestTopologyRejectsInvalidRequestBeforeCreatingAnything(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()
	setTopologyKey(rayCluster, "training", "Not A Key!")

	err := scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster)

	require.ErrorContains(t, err, "invalid topology key")
	assert.Empty(t, listPodGroups(t, cli))
}

func TestTopologyDetectsConstraintDroppedByAPIServer(t *testing.T) {
	dropConstraints := interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			// Simulate kube-apiserver without TopologyAwareWorkloadScheduling clearing the field.
			if workload, ok := obj.(*schedulingv1alpha3.Workload); ok {
				for i := range workload.Spec.CompositePodGroupTemplates[0].PodGroupTemplates {
					workload.Spec.CompositePodGroupTemplates[0].PodGroupTemplates[i].SchedulingConstraints = nil
				}
			}
			return c.Create(ctx, obj, opts...)
		},
	}
	cli := clientFake.NewClientBuilder().WithScheme(newTestScheme(t)).WithInterceptorFuncs(dropConstraints).Build()
	scheduler := &KubernetesWASV1Alpha3Scheduler{cli: cli, compositeServed: true}

	err := scheduler.DoBatchSchedulingOnSubmission(context.Background(), newTopologyRayCluster())

	require.ErrorContains(t, err, "dropped the topology constraint")
}

func TestTopologyResizePatchesLeafMinCountInPlace(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	uid := getPodGroup(t, cli, "test-cluster.wg-training").UID
	before := getWorkload(t, cli).UID

	rayCluster.Spec.WorkerGroupSpecs[0] = newWorkerGroupWithReplicas("training", 6)
	setTopologyKey(rayCluster, "training", rackKey)
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	assert.Equal(t, before, getWorkload(t, cli).UID, "Workload must not be recreated")
	assert.Equal(t, uid, getPodGroup(t, cli, "test-cluster.wg-training").UID, "PodGroup must not be recreated")
	assert.Equal(t, int32(6), getPodGroup(t, cli, "test-cluster.wg-training").Spec.SchedulingPolicy.Gang.MinCount)
	for _, template := range getWorkload(t, cli).Spec.CompositePodGroupTemplates[0].PodGroupTemplates {
		want := map[string]int32{"head": 1, "wg-training": 6, "wg-data": 4, "wg-plain": 1}[template.Name]
		assert.Equal(t, want, template.SchedulingPolicy.Gang.MinCount, template.Name)
	}
	// Siblings and the root are untouched.
	assert.Equal(t, int32(4), getPodGroup(t, cli, "test-cluster.wg-data").Spec.SchedulingPolicy.Gang.MinCount)
	assert.Equal(t, int32(4), getWorkload(t, cli).Spec.CompositePodGroupTemplates[0].SchedulingPolicy.Gang.MinGroupCount)
}

func TestTopologyIsIdempotentWhenUnchanged(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	version := getWorkload(t, cli).ResourceVersion

	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	assert.Equal(t, version, getWorkload(t, cli).ResourceVersion)
}

func TestTopologyStructuralChangesAreRejected(t *testing.T) {
	tests := []struct {
		mutate func(*rayv1.RayCluster)
		name   string
	}{
		{name: "topology key changed", mutate: func(rc *rayv1.RayCluster) {
			setTopologyKey(rc, "training", zoneKey)
		}},
		{name: "topology removed from a group", mutate: func(rc *rayv1.RayCluster) {
			delete(rc.Spec.WorkerGroupSpecs[1].Template.Annotations, utils.RayTopologyKeyAnnotation)
			delete(rc.Spec.WorkerGroupSpecs[1].Template.Annotations, utils.RayTopologyScopeAnnotation)
		}},
		{name: "topology scope changed", mutate: func(rc *rayv1.RayCluster) {
			setTopologyAnnotation(rc, "data", utils.RayTopologyScopeAnnotation, utils.TopologyScopeReplica)
		}},
		{name: "worker group added", mutate: func(rc *rayv1.RayCluster) {
			rc.Spec.WorkerGroupSpecs = append(rc.Spec.WorkerGroupSpecs, newWorkerGroupWithReplicas("extra", 1))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scheduler, cli := newTopologyScheduler(t)
			rayCluster := newTopologyRayCluster()
			require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
			uid := getWorkload(t, cli).UID

			tt.mutate(rayCluster)
			err := scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster)

			require.ErrorContains(t, err, "recreate the RayCluster")
			assert.Equal(t, uid, getWorkload(t, cli).UID, "scheduling objects must not be deleted or recreated")
		})
	}
}

// TestTopologySuspendingWorkerGroupsUpdatesTheRootInPlace verifies that suspending and resuming
// worker groups keeps every PodGroup and only changes the root's minGroupCount. RayJob's
// DeleteWorkers policy suspends every group.
func TestTopologySuspendingWorkerGroupsUpdatesTheRootInPlace(t *testing.T) {
	for name, suspended := range map[string][]int{
		"group with topology":    {0},
		"group without topology": {2},
		"every worker group":     {0, 1, 2},
	} {
		t.Run(name, func(t *testing.T) {
			scheduler, cli := newTopologyScheduler(t)
			rayCluster := newTopologyRayCluster()
			require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
			workloadUID := getWorkload(t, cli).UID
			podGroups := listPodGroups(t, cli)

			for _, suspend := range []bool{true, false} {
				for _, i := range suspended {
					rayCluster.Spec.WorkerGroupSpecs[i].Suspend = new(suspend)
				}
				want := int32(4)
				if suspend {
					for range suspended {
						want--
					}
				}
				require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster), "suspend=%t", suspend)
				workload := getWorkload(t, cli)
				assert.Equal(t, workloadUID, workload.UID, "suspend=%t", suspend)
				assert.Equal(t, want, workload.Spec.CompositePodGroupTemplates[0].SchedulingPolicy.Gang.MinGroupCount, "suspend=%t", suspend)
				assert.Equal(t, want, getRoot(t, cli).Spec.SchedulingPolicy.Gang.MinGroupCount, "suspend=%t", suspend)
				assert.Equal(t, podGroups, listPodGroups(t, cli), "suspend=%t", suspend)
			}
		})
	}
}

func TestTopologyAddedToExistingFlatClusterIsRejected(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()
	removeTopologyKeys(rayCluster)
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	require.Len(t, listPodGroups(t, cli), 1)

	setTopologyKey(rayCluster, "training", rackKey)
	err := scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster)

	require.ErrorContains(t, err, "recreate the RayCluster")
}

func TestTopologyRemovedFromExistingTopologyClusterIsRejected(t *testing.T) {
	scheduler, _ := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	removeTopologyKeys(rayCluster)
	err := scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster)

	require.ErrorContains(t, err, "no longer requests topology")
}

func TestTopologyRoutesPodsToTheirOwnPodGroup(t *testing.T) {
	scheduler, _ := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()

	for groupName, want := range map[string]string{
		utils.RayNodeHeadGroupLabelValue: "test-cluster.head",
		"training":                       "test-cluster.wg-training",
		"data":                           "test-cluster.wg-data",
		"plain":                          "test-cluster.wg-plain",
	} {
		pod := &corev1.Pod{}
		scheduler.AddMetadataToChildResource(context.Background(), rayCluster, pod, groupName)
		require.NotNil(t, pod.Spec.SchedulingGroup, groupName)
		assert.Equal(t, want, *pod.Spec.SchedulingGroup.PodGroupName, groupName)
		assert.Equal(t, corev1.DefaultSchedulerName, pod.Spec.SchedulerName, groupName)
	}
}

func TestTopologyRoutesPodsOfZeroFloorGroupsToTheirPodGroup(t *testing.T) {
	scheduler, _ := newTopologyScheduler(t)
	rayCluster := withAutoscaling(newTopologyRayCluster())
	rayCluster.Spec.WorkerGroupSpecs[2] = newAutoscalingWorkerGroup("plain", 0, 2)

	pod := &corev1.Pod{}
	scheduler.AddMetadataToChildResource(context.Background(), rayCluster, pod, "plain")

	require.NotNil(t, pod.Spec.SchedulingGroup)
	assert.Equal(t, "test-cluster.wg-plain", *pod.Spec.SchedulingGroup.PodGroupName)
}

func TestTopologyDoesNotChangeFlatRouting(t *testing.T) {
	scheduler, _ := newTopologyScheduler(t)
	rayCluster := newTestRayCluster(newWorkerGroup())

	pod := &corev1.Pod{}
	scheduler.AddMetadataToChildResource(context.Background(), rayCluster, pod, "workers")

	assertPodGroupMembership(t, pod)
}

func TestTopologyCleanupDeletesLeavesThenRootThenWorkload(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	// Leaves carry the Kubernetes protection finalizer, as observed on a real cluster.
	for _, podGroup := range listPodGroups(t, cli) {
		podGroup.Finalizers = []string{podGroupProtectionFinalizer}
		require.NoError(t, cli.Update(context.Background(), &podGroup))
	}

	delete(rayCluster.Labels, utils.RayGangSchedulingEnabled)
	removeTopologyKeys(rayCluster)
	require.ErrorContains(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster), "waiting for")
	assert.Empty(t, listPodGroups(t, cli))
	roots := &schedulingv1alpha3.CompositePodGroupList{}
	require.NoError(t, cli.List(context.Background(), roots))
	require.Len(t, roots.Items, 1)
	getWorkload(t, cli)

	require.ErrorContains(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster), "waiting for")
	require.NoError(t, cli.List(context.Background(), roots))
	assert.Empty(t, roots.Items)
	getWorkload(t, cli)

	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	workload := &schedulingv1alpha3.Workload{}
	err := cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster"}, workload)
	assert.True(t, apierrors.IsNotFound(err))
}

func TestTopologyCleanupIgnoresForeignObjects(t *testing.T) {
	rayCluster := newTopologyRayCluster()
	foreign := &schedulingv1alpha3.PodGroup{ObjectMeta: metav1.ObjectMeta{
		Name: "someone-elses", Namespace: "default", Labels: map[string]string{utils.RayClusterLabelKey: rayCluster.Name},
	}}
	scheduler, cli := newTopologyScheduler(t, foreign)

	delete(rayCluster.Labels, utils.RayGangSchedulingEnabled)
	removeTopologyKeys(rayCluster)
	err := scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster)

	require.NoError(t, err)
	assert.Len(t, listPodGroups(t, cli), 1)
}

func TestTopologySuspendPreservesSchedulingResources(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newTopologyRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	workload := getWorkload(t, cli)
	groups := listPodGroups(t, cli)
	root := &schedulingv1alpha3.CompositePodGroup{}
	key := client.ObjectKey{Namespace: rayCluster.Namespace, Name: clusterPodGroupName(rayCluster.Name)}
	require.NoError(t, cli.Get(context.Background(), key, root))

	rayCluster.Spec.Suspend = new(true)
	deleted, err := scheduler.CleanupOnCompletion(context.Background(), rayCluster)
	require.NoError(t, err)
	assert.False(t, deleted)
	assert.Equal(t, workload, getWorkload(t, cli))
	assert.Equal(t, groups, listPodGroups(t, cli))
	gotRoot := &schedulingv1alpha3.CompositePodGroup{}
	require.NoError(t, cli.Get(context.Background(), key, gotRoot))
	assert.Equal(t, root, gotRoot)
}

// newReplicaScopeRayCluster is newTopologyRayCluster with "data" (2 replicas x 2 hosts) using replica scope.
func newReplicaScopeRayCluster() *rayv1.RayCluster {
	rayCluster := newTopologyRayCluster()
	setTopologyAnnotation(rayCluster, "data", utils.RayTopologyScopeAnnotation, utils.TopologyScopeReplica)
	return rayCluster
}

// newReplicaPod is a pod of a "data" replica.
func newReplicaPod(name, replicaName string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      name,
		Namespace: "default",
		Labels: map[string]string{
			utils.RayClusterLabelKey:      "test-cluster",
			utils.RayNodeGroupLabelKey:    "data",
			utils.RayWorkerReplicaNameKey: replicaName,
		},
	}}
}

func TestTopologyScopeValidation(t *testing.T) {
	tests := []struct {
		mutate  func(*rayv1.RayCluster)
		name    string
		wantErr string
	}{
		{name: "scope without key", mutate: func(rc *rayv1.RayCluster) {
			setTopologyAnnotation(rc, "plain", utils.RayTopologyScopeAnnotation, utils.TopologyScopeWorkerGroup)
		}, wantErr: "without ray.io/topology-key"},
		{name: "invalid scope", mutate: func(rc *rayv1.RayCluster) {
			setTopologyAnnotation(rc, "data", utils.RayTopologyScopeAnnotation, "rack")
		}, wantErr: `invalid ray.io/topology-scope "rack"`},
		{name: "default replica scope with one host", mutate: func(rc *rayv1.RayCluster) {
			delete(rc.Spec.WorkerGroupSpecs[0].Template.Annotations, utils.RayTopologyScopeAnnotation)
		}, wantErr: `set ray.io/topology-scope to "worker-group"`},
		{name: "replica template name used by another group", mutate: func(rc *rayv1.RayCluster) {
			setTopologyAnnotation(rc, "data", utils.RayTopologyScopeAnnotation, utils.TopologyScopeReplica)
			rc.Spec.WorkerGroupSpecs[2].GroupName = "data-replica"
		}, wantErr: `"wg-data-replica" is used twice`},
		{name: "scope on the head", mutate: func(rc *rayv1.RayCluster) {
			rc.Spec.HeadGroupSpec.Template.Annotations = map[string]string{utils.RayTopologyScopeAnnotation: utils.TopologyScopeReplica}
		}, wantErr: "not the head"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rayCluster := newTopologyRayCluster()
			tt.mutate(rayCluster)
			_, _, err := topologyLeaves(rayCluster)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestTopologyReplicaScopeRequiresMultiHostIndexing(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, false)
	_, _, err := topologyLeaves(newReplicaScopeRayCluster())
	require.ErrorContains(t, err, string(features.RayMultiHostIndexing))
}

func TestTopologyReplicaScopeBuildsAGroupCompositePodGroup(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newReplicaScopeRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	root := getWorkload(t, cli).Spec.CompositePodGroupTemplates[0]
	require.Len(t, root.CompositePodGroupTemplates, 1)
	group := root.CompositePodGroupTemplates[0]
	assert.Equal(t, "wg-data", group.Name)
	assert.Equal(t, int32(2), group.SchedulingPolicy.Gang.MinGroupCount)
	require.Len(t, group.PodGroupTemplates, 1)
	assert.Equal(t, "wg-data-replica", group.PodGroupTemplates[0].Name)
	assert.Equal(t, int32(2), group.PodGroupTemplates[0].SchedulingPolicy.Gang.MinCount)
	assert.Equal(t, zoneKey, templateTopologyKey(group.PodGroupTemplates[0].SchedulingConstraints))

	composite := &schedulingv1alpha3.CompositePodGroup{}
	require.NoError(t, cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster.wg-data"}, composite))
	assert.Equal(t, "test-cluster-cluster", ptr.Deref(composite.Spec.ParentCompositePodGroupName, ""))
	assert.Equal(t, int32(2), composite.Spec.SchedulingPolicy.Gang.MinGroupCount)
	assert.Equal(t, int32(4), getRoot(t, cli).Spec.SchedulingPolicy.Gang.MinGroupCount, "head + training + data + plain")
	for _, pg := range listPodGroups(t, cli) {
		assert.NotEqual(t, "test-cluster.wg-data", pg.Name, "a group with replica scope has no group PodGroup")
	}
}

func TestTopologyReplicaPodGroupsFollowThePods(t *testing.T) {
	podA1 := newReplicaPod("a1", "data-aaaaa")
	podA2 := newReplicaPod("a2", "data-aaaaa")
	podB1 := newReplicaPod("b1", "data-bbbbb")
	scheduler, cli := newTopologyScheduler(t, podA1, podA2, podB1)
	rayCluster := newReplicaScopeRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	for _, name := range []string{"test-cluster.wg-data.aaaaa", "test-cluster.wg-data.bbbbb"} {
		pg := getPodGroup(t, cli, name)
		assert.Equal(t, "test-cluster.wg-data", ptr.Deref(pg.Spec.ParentCompositePodGroupName, ""), name)
		assert.Equal(t, "wg-data-replica", pg.Spec.WorkloadRef.TemplateName, name)
		assert.Equal(t, int32(2), pg.Spec.SchedulingPolicy.Gang.MinCount, name)
		assert.Equal(t, zoneKey, templateTopologyKey(pg.Spec.SchedulingConstraints), name)
	}

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{utils.RayWorkerReplicaNameKey: "data-aaaaa"}}}
	scheduler.AddMetadataToChildResource(context.Background(), rayCluster, pod, "data")
	require.NotNil(t, pod.Spec.SchedulingGroup)
	assert.Equal(t, "test-cluster.wg-data.aaaaa", *pod.Spec.SchedulingGroup.PodGroupName)

	require.NoError(t, cli.Delete(context.Background(), podB1))
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	getPodGroup(t, cli, "test-cluster.wg-data.aaaaa")
	err := cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster.wg-data.bbbbb"}, &schedulingv1alpha3.PodGroup{})
	assert.True(t, apierrors.IsNotFound(err), "PodGroup of a removed replica must be deleted, got %v", err)
}

func TestTopologyReplicaScopeUpdatesGroupMinGroupCount(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t)
	rayCluster := newReplicaScopeRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	rayCluster.Spec.WorkerGroupSpecs[1].Replicas = ptr.To[int32](3)
	rayCluster.Spec.WorkerGroupSpecs[1].MaxReplicas = ptr.To[int32](3)
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

	composite := &schedulingv1alpha3.CompositePodGroup{}
	require.NoError(t, cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster.wg-data"}, composite))
	assert.Equal(t, int32(3), composite.Spec.SchedulingPolicy.Gang.MinGroupCount)
	assert.Equal(t, int32(3), getWorkload(t, cli).Spec.CompositePodGroupTemplates[0].CompositePodGroupTemplates[0].SchedulingPolicy.Gang.MinGroupCount)
}

func TestTopologyInactiveReplicaScopeGroupKeepsItsCompositeButIsNotCounted(t *testing.T) {
	tests := map[string]struct {
		mutate        func(*rayv1.RayCluster)
		minGroupCount int32
	}{
		// A suspended group keeps its size for when it is resumed.
		"suspended": {mutate: func(rc *rayv1.RayCluster) { rc.Spec.WorkerGroupSpecs[1].Suspend = new(true) }, minGroupCount: 2},
		"autoscaling with minReplicas 0": {mutate: func(rc *rayv1.RayCluster) {
			withAutoscaling(rc)
			rc.Spec.WorkerGroupSpecs[1].MinReplicas = new(int32(0))
		}, minGroupCount: 1},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			scheduler, cli := newTopologyScheduler(t)
			rayCluster := newReplicaScopeRayCluster()
			tt.mutate(rayCluster)
			require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))

			composite := &schedulingv1alpha3.CompositePodGroup{}
			require.NoError(t, cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster.wg-data"}, composite))
			assert.Equal(t, tt.minGroupCount, composite.Spec.SchedulingPolicy.Gang.MinGroupCount)
			assert.Equal(t, int32(3), getRoot(t, cli).Spec.SchedulingPolicy.Gang.MinGroupCount, "head + training + plain")
		})
	}
}

func TestTopologyCleanupDeletesReplicaScopeResources(t *testing.T) {
	scheduler, cli := newTopologyScheduler(t, newReplicaPod("a1", "data-aaaaa"), newReplicaPod("a2", "data-aaaaa"))
	rayCluster := newReplicaScopeRayCluster()
	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	getPodGroup(t, cli, "test-cluster.wg-data.aaaaa")
	composites := &schedulingv1alpha3.CompositePodGroupList{}
	require.NoError(t, cli.List(context.Background(), composites))
	require.Len(t, composites.Items, 2)

	delete(rayCluster.Labels, utils.RayGangSchedulingEnabled)
	removeTopologyKeys(rayCluster)
	require.ErrorContains(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster), "waiting for")
	assert.Empty(t, listPodGroups(t, cli), "replica PodGroups are deleted with the other PodGroups")

	require.ErrorContains(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster), "waiting for")
	require.NoError(t, cli.List(context.Background(), composites))
	assert.Empty(t, composites.Items, "the group CompositePodGroup is deleted with the root")

	require.NoError(t, scheduler.DoBatchSchedulingOnSubmission(context.Background(), rayCluster))
	err := cli.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "test-cluster"}, &schedulingv1alpha3.Workload{})
	assert.True(t, apierrors.IsNotFound(err))
}
