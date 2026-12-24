package v1alpha3

import (
	"context"
	"fmt"
	"slices"
	"strings"

	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
)

// Alpha topology-aware scheduling.
//
// A RayCluster that requests topology (utils.RayTopologyKeyAnnotation on worker group Pod templates)
// is mapped to a Workload with one root CompositePodGroup and a PodGroup leaf per participating member:
//
//	<raycluster>-cluster          CompositePodGroup, gang over every leaf, no topology
//	  <raycluster>.head           PodGroup, minCount 1, no topology
//	  <raycluster>.wg-<group>     PodGroup per worker group, minCount = gang floor, optional topology key
//
// Leaf names use "." because RayCluster names cannot contain one, so names never collide.
//
// Every worker group has a leaf. The root counts the head and each active worker group, one that
// is not suspended and has a gang floor of at least one, so inactive groups do not block the gang.
// The set of leaves and their topology keys are fixed at creation. The root's minGroupCount and
// each leaf's minCount are updated in place; any other change requires recreating the RayCluster.
const (
	// maxLeafPodGroups is the upstream limit on child templates of one composite template.
	maxLeafPodGroups         = 8
	headTemplateName         = "head"
	workerTemplateNamePrefix = "wg-"
)

// leaf is one member PodGroup of the composite hierarchy.
type leaf struct {
	templateName string
	// groupName is the worker group name, or utils.RayNodeHeadGroupLabelValue for the head.
	groupName   string
	topologyKey string
	minCount    int32
	// active reports whether the root counts this leaf toward its minGroupCount.
	active bool
}

func (l leaf) podGroupName(clusterName string) string {
	return clusterName + "." + l.templateName
}

// topologyRequest maps worker group names to the topology key on their Pod template.
// requested is false when no Pod template sets the annotation.
func topologyRequest(rayCluster *rayv1.RayCluster) (request map[string]string, requested bool, err error) {
	if !utils.RequestsTopology(rayCluster) {
		return nil, false, nil
	}
	if _, ok := rayCluster.Spec.HeadGroupSpec.Template.Annotations[utils.RayTopologyKeyAnnotation]; ok {
		return nil, true, fmt.Errorf("annotation %s is only supported on worker group Pod templates, not the head", utils.RayTopologyKeyAnnotation)
	}
	request = map[string]string{}
	for _, group := range rayCluster.Spec.WorkerGroupSpecs {
		if key, ok := group.Template.Annotations[utils.RayTopologyKeyAnnotation]; ok {
			request[group.GroupName] = key
		}
	}
	return request, true, nil
}

// workerGroupGangFloor is the number of pods of a worker group that must be admitted together.
// With the Ray autoscaler it is the group's minReplicas, matching the whole-cluster floor.
// It ignores suspension, so a suspended group keeps its minCount for when it is resumed.
func workerGroupGangFloor(rayCluster *rayv1.RayCluster, group rayv1.WorkerGroupSpec) int32 {
	if utils.IsAutoscalingEnabled(&rayCluster.Spec) {
		return ptr.Deref(group.MinReplicas, 0) * group.NumOfHosts
	}
	group.Suspend = nil
	return utils.GetWorkerGroupDesiredReplicas(group)
}

// buildLeaves validates the topology request and returns the head leaf followed by one leaf per
// worker group. A leaf's minCount must be at least one, so a group with a gang floor of zero uses one.
func buildLeaves(rayCluster *rayv1.RayCluster, request map[string]string) ([]leaf, error) {
	leaves := []leaf{{templateName: headTemplateName, groupName: utils.RayNodeHeadGroupLabelValue, minCount: 1, active: true}}
	for _, group := range rayCluster.Spec.WorkerGroupSpecs {
		templateName := workerTemplateNamePrefix + group.GroupName
		floor := workerGroupGangFloor(rayCluster, group)
		key, hasKey := request[group.GroupName]
		if hasKey {
			if errs := validation.IsQualifiedName(key); len(errs) > 0 {
				return nil, fmt.Errorf("worker group %q has invalid topology key %q: %s", group.GroupName, key, strings.Join(errs, "; "))
			}
		}
		leaves = append(leaves, leaf{
			templateName: templateName,
			groupName:    group.GroupName,
			topologyKey:  key,
			minCount:     max(floor, 1),
			active:       floor > 0 && !ptr.Deref(group.Suspend, false),
		})
	}
	if len(leaves) > maxLeafPodGroups {
		return nil, fmt.Errorf("topology scheduling supports the head plus at most %d worker groups, found %d", maxLeafPodGroups-1, len(leaves)-1)
	}
	for _, l := range leaves {
		if errs := validation.IsDNS1123Label(l.templateName); len(errs) > 0 {
			return nil, fmt.Errorf("derived PodGroup template name %q is invalid: %s", l.templateName, strings.Join(errs, "; "))
		}
		if errs := validation.IsDNS1123Subdomain(l.podGroupName(rayCluster.Name)); len(errs) > 0 {
			return nil, fmt.Errorf("derived PodGroup name %q is invalid: %s", l.podGroupName(rayCluster.Name), strings.Join(errs, "; "))
		}
	}
	return leaves, nil
}

// topologyLeaves returns the leaves for a RayCluster that requests topology.
func topologyLeaves(rayCluster *rayv1.RayCluster) ([]leaf, bool, error) {
	request, requested, err := topologyRequest(rayCluster)
	if !requested || err != nil {
		return nil, requested, err
	}
	leaves, err := buildLeaves(rayCluster, request)
	return leaves, true, err
}

// rootMinGroupCount is the number of active leaves. The head is always active.
func rootMinGroupCount(leaves []leaf) int32 {
	var count int32
	for _, l := range leaves {
		if l.active {
			count++
		}
	}
	return count
}

// leafPodGroupName returns the PodGroup that pods of groupName join, or "" when the group has no leaf.
func leafPodGroupName(rayCluster *rayv1.RayCluster, leaves []leaf, groupName string) string {
	for _, l := range leaves {
		if l.groupName == groupName {
			return l.podGroupName(rayCluster.Name)
		}
	}
	return ""
}

func leafTemplate(l leaf, priorityClassName string, preemptionPolicy *schedulingv1alpha3.PreemptionPolicy) schedulingv1alpha3.PodGroupTemplate {
	t := schedulingv1alpha3.PodGroupTemplate{
		Name:              l.templateName,
		PriorityClassName: priorityClassName,
		PreemptionPolicy:  preemptionPolicy,
		SchedulingPolicy:  schedulingv1alpha3.PodGroupSchedulingPolicy{Gang: &schedulingv1alpha3.GangSchedulingPolicy{MinCount: l.minCount}},
	}
	if l.topologyKey != "" {
		t.SchedulingConstraints = &schedulingv1alpha3.PodGroupSchedulingConstraints{
			Topology: []schedulingv1alpha3.TopologyConstraint{{Key: l.topologyKey}},
		}
	}
	return t
}

// buildTopologyResources builds the Workload, root CompositePodGroup, and one PodGroup per leaf.
func (k *KubernetesWASV1Alpha3Scheduler) buildTopologyResources(rayCluster *rayv1.RayCluster, leaves []leaf) (*schedulingv1alpha3.Workload, *schedulingv1alpha3.CompositePodGroup, []*schedulingv1alpha3.PodGroup, error) {
	priorityClassName, preemptionPolicy := gangPriority(rayCluster)
	labels := func() map[string]string { return map[string]string{utils.RayClusterLabelKey: rayCluster.Name} }
	rootName := clusterPodGroupName(rayCluster.Name)
	rootPolicy := schedulingv1alpha3.CompositePodGroupSchedulingPolicy{
		Gang: &schedulingv1alpha3.CompositeGangSchedulingPolicy{MinGroupCount: rootMinGroupCount(leaves)},
	}

	templates := make([]schedulingv1alpha3.PodGroupTemplate, 0, len(leaves))
	podGroups := make([]*schedulingv1alpha3.PodGroup, 0, len(leaves))
	for _, l := range leaves {
		template := leafTemplate(l, priorityClassName, preemptionPolicy)
		templates = append(templates, template)
		podGroups = append(podGroups, &schedulingv1alpha3.PodGroup{
			ObjectMeta: metav1.ObjectMeta{Name: l.podGroupName(rayCluster.Name), Namespace: rayCluster.Namespace, Labels: labels()},
			Spec: schedulingv1alpha3.PodGroupSpec{
				ParentCompositePodGroupName: new(rootName),
				WorkloadRef:                 &schedulingv1alpha3.WorkloadReference{WorkloadName: rayCluster.Name, TemplateName: l.templateName},
				SchedulingPolicy:            template.SchedulingPolicy,
				SchedulingConstraints:       template.SchedulingConstraints,
				PriorityClassName:           priorityClassName,
				PreemptionPolicy:            preemptionPolicy,
			},
		})
	}

	workload := &schedulingv1alpha3.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: rayCluster.Name, Namespace: rayCluster.Namespace, Labels: labels()},
		Spec: schedulingv1alpha3.WorkloadSpec{
			ControllerRef: &schedulingv1alpha3.TypedLocalObjectReference{
				APIGroup: rayv1.GroupVersion.Group,
				Kind:     "RayCluster",
				Name:     rayCluster.Name,
			},
			CompositePodGroupTemplates: []schedulingv1alpha3.CompositePodGroupTemplate{{
				Name:              clusterPodGroupTemplateName,
				SchedulingPolicy:  rootPolicy,
				PriorityClassName: priorityClassName,
				PreemptionPolicy:  preemptionPolicy,
				PodGroupTemplates: templates,
			}},
		},
	}
	root := &schedulingv1alpha3.CompositePodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: rootName, Namespace: rayCluster.Namespace, Labels: labels()},
		Spec: schedulingv1alpha3.CompositePodGroupSpec{
			WorkloadRef:       &schedulingv1alpha3.WorkloadReference{WorkloadName: rayCluster.Name, TemplateName: clusterPodGroupTemplateName},
			SchedulingPolicy:  rootPolicy,
			PriorityClassName: priorityClassName,
			PreemptionPolicy:  preemptionPolicy,
		},
	}

	objects := []client.Object{workload, root}
	for _, pg := range podGroups {
		objects = append(objects, pg)
	}
	for _, object := range objects {
		if err := ctrl.SetControllerReference(rayCluster, object, k.cli.Scheme()); err != nil {
			return nil, nil, nil, err
		}
	}
	return workload, root, podGroups, nil
}

// syncTopologyResources creates the hierarchy parent first (Workload, root, leaves) and afterwards
// only patches the root's minGroupCount and leaf minCount values in place.
func (k *KubernetesWASV1Alpha3Scheduler) syncTopologyResources(ctx context.Context, rayCluster *rayv1.RayCluster, leaves []leaf) error {
	if !k.compositeServed {
		return fmt.Errorf("RayCluster %s/%s requests topology scheduling but the API server does not serve compositepodgroups.scheduling.k8s.io/v1alpha3; enable the CompositePodGroup and TopologyAwareWorkloadScheduling feature gates on kube-apiserver and kube-scheduler (Kubernetes 1.38+)", rayCluster.Namespace, rayCluster.Name)
	}
	workload, root, podGroups, err := k.buildTopologyResources(rayCluster, leaves)
	if err != nil {
		return fmt.Errorf("failed to build topology scheduling resources for RayCluster %s/%s: %w", rayCluster.Namespace, rayCluster.Name, err)
	}
	if err := k.syncTopologyWorkload(ctx, rayCluster, workload); err != nil {
		return err
	}
	if err := k.syncRoot(ctx, rayCluster, root); err != nil {
		return err
	}
	for _, pg := range podGroups {
		if err := k.syncLeafPodGroup(ctx, rayCluster, pg); err != nil {
			return err
		}
	}
	return nil
}

// workloadLayout summarizes the immutable parts of a topology Workload so a live object can be
// compared with the desired one. It also detects a flat (single PodGroup) Workload and a
// constraint the API server dropped.
func workloadLayout(workload *schedulingv1alpha3.Workload) []string {
	if len(workload.Spec.PodGroupTemplates) != 0 || len(workload.Spec.CompositePodGroupTemplates) != 1 {
		return []string{"not a topology layout"}
	}
	root := workload.Spec.CompositePodGroupTemplates[0]
	layout := []string{root.Name}
	for _, t := range root.PodGroupTemplates {
		layout = append(layout, fmt.Sprintf("%s topology=%q", t.Name, templateTopologyKey(t.SchedulingConstraints)))
	}
	return layout
}

func minGroupCount(policy schedulingv1alpha3.CompositePodGroupSchedulingPolicy) int32 {
	if policy.Gang == nil {
		return 0
	}
	return policy.Gang.MinGroupCount
}

func templateTopologyKey(constraints *schedulingv1alpha3.PodGroupSchedulingConstraints) string {
	if constraints == nil || len(constraints.Topology) == 0 {
		return ""
	}
	return constraints.Topology[0].Key
}

func errLayoutMismatch(kind string, key client.ObjectKey, want, got []string) error {
	return fmt.Errorf("%s %s does not match the requested topology layout (want %v, found %v). Either the worker groups or their %s annotations changed after creation, which is not supported (recreate the RayCluster), or the API server dropped the topology constraint (enable TopologyAwareWorkloadScheduling and CompositePodGroup on kube-apiserver)",
		kind, key, want, got, utils.RayTopologyKeyAnnotation)
}

func (k *KubernetesWASV1Alpha3Scheduler) syncTopologyWorkload(ctx context.Context, rayCluster *rayv1.RayCluster, desired *schedulingv1alpha3.Workload) error {
	key := client.ObjectKeyFromObject(desired)
	existing := &schedulingv1alpha3.Workload{}
	found, err := k.getSchedulingResource(ctx, "Workload", key, existing)
	if err != nil {
		return err
	}
	if !found {
		want := workloadLayout(desired)
		if err := k.cli.Create(ctx, desired); err != nil {
			return fmt.Errorf("failed to create Workload %s: %w", key, err)
		}
		// Create returns the persisted object, so a dropped constraint is visible here.
		if got := workloadLayout(desired); !slices.Equal(want, got) {
			return errLayoutMismatch("Workload", key, want, got)
		}
		return nil
	}
	if !metav1.IsControlledBy(existing, rayCluster) {
		return fmt.Errorf("Workload %s already exists and is not owned by this RayCluster; rename it or use a different RayCluster name to avoid the collision", key)
	}
	if existing.DeletionTimestamp != nil {
		return fmt.Errorf("Workload %s is being deleted, will retry", key)
	}
	if want, got := workloadLayout(desired), workloadLayout(existing); !slices.Equal(want, got) {
		return errLayoutMismatch("Workload", key, want, got)
	}

	// Patch the root's minGroupCount and leaf minCount values in place; they are the only mutable fields.
	patch := client.MergeFromWithOptions(existing.DeepCopy(), client.MergeFromWithOptimisticLock{})
	changed := false
	existingRoot, desiredRoot := &existing.Spec.CompositePodGroupTemplates[0], desired.Spec.CompositePodGroupTemplates[0]
	if gang := existingRoot.SchedulingPolicy.Gang; gang != nil && gang.MinGroupCount != minGroupCount(desiredRoot.SchedulingPolicy) {
		gang.MinGroupCount = minGroupCount(desiredRoot.SchedulingPolicy)
		changed = true
	}
	desiredTemplates := desiredRoot.PodGroupTemplates
	for i, t := range existingRoot.PodGroupTemplates {
		gang := t.SchedulingPolicy.Gang
		want := desiredTemplates[i].SchedulingPolicy.Gang.MinCount
		if gang != nil && gang.MinCount != want {
			gang.MinCount = want
			changed = true
		}
	}
	if !changed {
		return nil
	}
	if err := k.cli.Patch(ctx, existing, patch); err != nil {
		return fmt.Errorf("failed to patch Workload %s gang sizes: %w", key, err)
	}
	return nil
}

func (k *KubernetesWASV1Alpha3Scheduler) syncRoot(ctx context.Context, rayCluster *rayv1.RayCluster, desired *schedulingv1alpha3.CompositePodGroup) error {
	key := client.ObjectKeyFromObject(desired)
	existing := &schedulingv1alpha3.CompositePodGroup{}
	found, err := k.getSchedulingResource(ctx, "CompositePodGroup", key, existing)
	if err != nil {
		return err
	}
	if !found {
		if err := k.cli.Create(ctx, desired); err != nil {
			return fmt.Errorf("failed to create CompositePodGroup %s: %w", key, err)
		}
		return nil
	}
	if !metav1.IsControlledBy(existing, rayCluster) {
		return fmt.Errorf("CompositePodGroup %s already exists and is not owned by this RayCluster; rename it or use a different RayCluster name to avoid the collision", key)
	}
	gang := existing.Spec.SchedulingPolicy.Gang
	want := minGroupCount(desired.Spec.SchedulingPolicy)
	if gang == nil || gang.MinGroupCount == want {
		return nil
	}
	patch := client.MergeFromWithOptions(existing.DeepCopy(), client.MergeFromWithOptimisticLock{})
	gang.MinGroupCount = want
	if err := k.cli.Patch(ctx, existing, patch); err != nil {
		return fmt.Errorf("failed to patch CompositePodGroup %s minGroupCount: %w", key, err)
	}
	return nil
}

func (k *KubernetesWASV1Alpha3Scheduler) syncLeafPodGroup(ctx context.Context, rayCluster *rayv1.RayCluster, desired *schedulingv1alpha3.PodGroup) error {
	key := client.ObjectKeyFromObject(desired)
	existing := &schedulingv1alpha3.PodGroup{}
	found, err := k.getSchedulingResource(ctx, "PodGroup", key, existing)
	if err != nil {
		return err
	}
	if !found {
		want := templateTopologyKey(desired.Spec.SchedulingConstraints)
		if err := k.cli.Create(ctx, desired); err != nil {
			return fmt.Errorf("failed to create PodGroup %s: %w", key, err)
		}
		if got := templateTopologyKey(desired.Spec.SchedulingConstraints); want != got {
			return errLayoutMismatch("PodGroup", key, []string{want}, []string{got})
		}
		return nil
	}
	if !metav1.IsControlledBy(existing, rayCluster) {
		return fmt.Errorf("PodGroup %s already exists and is not owned by this RayCluster; rename it or use a different RayCluster name to avoid the collision", key)
	}
	return k.syncLeafMinCount(ctx, existing, desired)
}

func (k *KubernetesWASV1Alpha3Scheduler) syncLeafMinCount(ctx context.Context, existing, desired *schedulingv1alpha3.PodGroup) error {
	key := client.ObjectKeyFromObject(existing)
	if want, got := templateTopologyKey(desired.Spec.SchedulingConstraints), templateTopologyKey(existing.Spec.SchedulingConstraints); want != got {
		return errLayoutMismatch("PodGroup", key, []string{want}, []string{got})
	}
	existingGang := existing.Spec.SchedulingPolicy.Gang
	desiredMinCount := desired.Spec.SchedulingPolicy.Gang.MinCount
	if !gangNeedsMinCountPatch(existingGang, desiredMinCount) {
		return nil
	}
	patch := client.MergeFromWithOptions(existing.DeepCopy(), client.MergeFromWithOptimisticLock{})
	existingGang.MinCount = desiredMinCount
	if err := k.cli.Patch(ctx, existing, patch); err != nil {
		return fmt.Errorf("failed to patch PodGroup %s minCount: %w", key, err)
	}
	return nil
}

// deleteTopologyResources removes the leaf PodGroups, then the root CompositePodGroup. It reports
// whether anything is still being torn down so the caller can requeue before deleting the Workload.
func (k *KubernetesWASV1Alpha3Scheduler) deleteTopologyResources(ctx context.Context, rayCluster *rayv1.RayCluster) (didDelete, pending bool, err error) {
	selector := client.MatchingLabels{utils.RayClusterLabelKey: rayCluster.Name}

	podGroups := &schedulingv1alpha3.PodGroupList{}
	if err := k.cli.List(ctx, podGroups, client.InNamespace(rayCluster.Namespace), selector); err != nil {
		return false, false, fmt.Errorf("failed to list PodGroups: %w", err)
	}
	for i := range podGroups.Items {
		pg := &podGroups.Items[i]
		// The flat cluster PodGroup is handled by the single-group cleanup.
		if pg.Name == clusterPodGroupName(rayCluster.Name) || !metav1.IsControlledBy(pg, rayCluster) {
			continue
		}
		deleted, err := k.deletePodGroup(ctx, pg)
		didDelete = didDelete || deleted
		if err != nil {
			return didDelete, true, err
		}
		pending = true
	}
	if pending {
		return didDelete, true, nil
	}

	roots := &schedulingv1alpha3.CompositePodGroupList{}
	if err := k.cli.List(ctx, roots, client.InNamespace(rayCluster.Namespace), selector); err != nil {
		return didDelete, false, fmt.Errorf("failed to list CompositePodGroups: %w", err)
	}
	for i := range roots.Items {
		root := &roots.Items[i]
		if !metav1.IsControlledBy(root, rayCluster) {
			continue
		}
		pending = true
		if root.DeletionTimestamp != nil {
			continue
		}
		if err := k.deleteWithUIDPrecondition(ctx, root); err != nil && !errors.IsNotFound(err) {
			return didDelete, true, fmt.Errorf("failed to delete CompositePodGroup %s/%s: %w", root.Namespace, root.Name, err)
		}
		didDelete = true
	}
	return didDelete, pending, nil
}
