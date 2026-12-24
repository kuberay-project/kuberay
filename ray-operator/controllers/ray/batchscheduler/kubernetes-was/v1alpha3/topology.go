package v1alpha3

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	schedulingv1alpha3 "k8s.io/api/scheduling/v1alpha3"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

// Alpha topology-aware scheduling.
//
// A RayCluster that requests topology (utils.RayTopologyKeyAnnotation on worker group Pod templates)
// is mapped to a Workload with one root CompositePodGroup and a leaf per participating member:
//
//	<raycluster>-cluster                 CompositePodGroup, gang over every leaf, no topology
//	  <raycluster>.head                  PodGroup, minCount 1, no topology
//	  <raycluster>.wg-<group>            PodGroup per worker group, minCount = gang floor, optional topology key
//	  <raycluster>.wg-<group>            CompositePodGroup per worker group with replica scope, minGroupCount = replica floor
//	    <raycluster>.wg-<group>.<id>     PodGroup per replica, minCount = numOfHosts, topology key
//
// Leaf names use "." because RayCluster names cannot contain one, so names never collide. Replica
// PodGroups follow the replica name label on the group's pods and are deleted once its pods are gone.
//
// Every worker group has a leaf. The root counts the head and each active worker group, one that
// is not suspended and has a gang floor of at least one, so inactive groups do not block the gang.
// The set of leaves and their topology keys are fixed at creation. The root's minGroupCount and
// each leaf's minCount are updated in place; any other change requires recreating the RayCluster.
const (
	// maxLeafPodGroups is the upstream limit on child templates of one composite template.
	maxLeafPodGroups           = 8
	headTemplateName           = "head"
	workerTemplateNamePrefix   = "wg-"
	replicaTemplateNameSuffix  = "-replica"
	replicaNameRandomSuffixLen = 5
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
	// hosts is set for a worker group with replica scope. The leaf is then a CompositePodGroup whose
	// minGroupCount is minCount, with one PodGroup of hosts pods per replica.
	hosts int32
}

func (l leaf) podGroupName(clusterName string) string {
	return clusterName + "." + l.templateName
}

func (l leaf) perReplica() bool { return l.hosts > 0 }

func (l leaf) replicaTemplateName() string { return l.templateName + replicaTemplateNameSuffix }

// replicaPodGroupName drops the group name prefix that KubeRay adds to every replica name.
func (l leaf) replicaPodGroupName(clusterName, replicaName string) string {
	return l.podGroupName(clusterName) + "." + strings.TrimPrefix(replicaName, l.groupName+"-")
}

// groupRequest is the topology requested by one worker group.
type groupRequest struct {
	key        string
	perReplica bool
}

// topologyRequest maps worker group names to the topology requested on their Pod template.
// requested is false when no Pod template sets a topology annotation.
func topologyRequest(rayCluster *rayv1.RayCluster) (request map[string]groupRequest, requested bool, err error) {
	if !utils.RequestsTopology(rayCluster) {
		return nil, false, nil
	}
	headAnnotations := rayCluster.Spec.HeadGroupSpec.Template.Annotations
	for _, annotation := range []string{utils.RayTopologyKeyAnnotation, utils.RayTopologyScopeAnnotation} {
		if _, ok := headAnnotations[annotation]; ok {
			return nil, true, fmt.Errorf("annotation %s is only supported on worker group Pod templates, not the head", annotation)
		}
	}
	request = map[string]groupRequest{}
	for _, group := range rayCluster.Spec.WorkerGroupSpecs {
		key, hasKey := group.Template.Annotations[utils.RayTopologyKeyAnnotation]
		scope, hasScope := group.Template.Annotations[utils.RayTopologyScopeAnnotation]
		if !hasKey {
			if hasScope {
				return nil, true, fmt.Errorf("worker group %q sets annotation %s without %s", group.GroupName, utils.RayTopologyScopeAnnotation, utils.RayTopologyKeyAnnotation)
			}
			continue
		}
		if !hasScope {
			scope = utils.TopologyScopeReplica
		}
		switch scope {
		case utils.TopologyScopeWorkerGroup:
			request[group.GroupName] = groupRequest{key: key}
		case utils.TopologyScopeReplica:
			if group.NumOfHosts <= 1 {
				return nil, true, fmt.Errorf("worker group %q has numOfHosts %d, so %s %q has no effect; set %s to %q to co-locate the whole group",
					group.GroupName, group.NumOfHosts, utils.RayTopologyScopeAnnotation, utils.TopologyScopeReplica, utils.RayTopologyScopeAnnotation, utils.TopologyScopeWorkerGroup)
			}
			if !features.Enabled(features.RayMultiHostIndexing) {
				return nil, true, fmt.Errorf("worker group %q uses %s %q, which requires the %s feature gate", group.GroupName, utils.RayTopologyScopeAnnotation, utils.TopologyScopeReplica, features.RayMultiHostIndexing)
			}
			request[group.GroupName] = groupRequest{key: key, perReplica: true}
		default:
			return nil, true, fmt.Errorf("worker group %q has invalid %s %q; use %q or %q", group.GroupName, utils.RayTopologyScopeAnnotation, scope, utils.TopologyScopeReplica, utils.TopologyScopeWorkerGroup)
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
func buildLeaves(rayCluster *rayv1.RayCluster, request map[string]groupRequest) ([]leaf, error) {
	leaves := []leaf{{templateName: headTemplateName, groupName: utils.RayNodeHeadGroupLabelValue, minCount: 1, active: true}}
	for _, group := range rayCluster.Spec.WorkerGroupSpecs {
		templateName := workerTemplateNamePrefix + group.GroupName
		floor := workerGroupGangFloor(rayCluster, group)
		req, hasKey := request[group.GroupName]
		if hasKey {
			if errs := validation.IsQualifiedName(req.key); len(errs) > 0 {
				return nil, fmt.Errorf("worker group %q has invalid topology key %q: %s", group.GroupName, req.key, strings.Join(errs, "; "))
			}
		}
		l := leaf{
			templateName: templateName,
			groupName:    group.GroupName,
			topologyKey:  req.key,
			minCount:     max(floor, 1),
			active:       floor > 0 && !ptr.Deref(group.Suspend, false),
		}
		if req.perReplica {
			l.hosts = group.NumOfHosts
			l.minCount = max(floor/group.NumOfHosts, 1)
		}
		leaves = append(leaves, l)
	}
	if len(leaves) > maxLeafPodGroups {
		return nil, fmt.Errorf("topology scheduling supports the head plus at most %d worker groups, found %d", maxLeafPodGroups-1, len(leaves)-1)
	}
	templateNames := map[string]bool{}
	for _, l := range leaves {
		names := []string{l.templateName}
		if l.perReplica() {
			names = append(names, l.replicaTemplateName())
		}
		for _, name := range names {
			if templateNames[name] {
				return nil, fmt.Errorf("derived PodGroup template name %q is used twice; rename worker group %q", name, l.groupName)
			}
			templateNames[name] = true
		}
	}
	for _, l := range leaves {
		if errs := validation.IsDNS1123Label(l.templateName); len(errs) > 0 {
			return nil, fmt.Errorf("derived PodGroup template name %q is invalid: %s", l.templateName, strings.Join(errs, "; "))
		}
		if errs := validation.IsDNS1123Subdomain(l.podGroupName(rayCluster.Name)); len(errs) > 0 {
			return nil, fmt.Errorf("derived PodGroup name %q is invalid: %s", l.podGroupName(rayCluster.Name), strings.Join(errs, "; "))
		}
		if !l.perReplica() {
			continue
		}
		if errs := validation.IsDNS1123Label(l.replicaTemplateName()); len(errs) > 0 {
			return nil, fmt.Errorf("derived PodGroup template name %q is invalid: %s", l.replicaTemplateName(), strings.Join(errs, "; "))
		}
		sample := l.podGroupName(rayCluster.Name) + "." + strings.Repeat("x", replicaNameRandomSuffixLen)
		if errs := validation.IsDNS1123Subdomain(sample); len(errs) > 0 {
			return nil, fmt.Errorf("derived replica PodGroup name %q is invalid: %s", sample, strings.Join(errs, "; "))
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

// leafPodGroupName returns the PodGroup that a pod of groupName with the given labels joins, or ""
// when there is none. Pods of a group with replica scope join the PodGroup of their replica.
func leafPodGroupName(rayCluster *rayv1.RayCluster, leaves []leaf, groupName string, podLabels map[string]string) string {
	for _, l := range leaves {
		if l.groupName != groupName {
			continue
		}
		if !l.perReplica() {
			return l.podGroupName(rayCluster.Name)
		}
		if replicaName := podLabels[utils.RayWorkerReplicaNameKey]; replicaName != "" {
			return l.replicaPodGroupName(rayCluster.Name, replicaName)
		}
	}
	return ""
}

func gangPodGroupTemplate(name string, minCount int32, topologyKey, priorityClassName string, preemptionPolicy *schedulingv1alpha3.PreemptionPolicy) schedulingv1alpha3.PodGroupTemplate {
	t := schedulingv1alpha3.PodGroupTemplate{
		Name:              name,
		PriorityClassName: priorityClassName,
		PreemptionPolicy:  preemptionPolicy,
		SchedulingPolicy:  schedulingv1alpha3.PodGroupSchedulingPolicy{Gang: &schedulingv1alpha3.GangSchedulingPolicy{MinCount: minCount}},
	}
	if topologyKey != "" {
		t.SchedulingConstraints = &schedulingv1alpha3.PodGroupSchedulingConstraints{
			Topology: []schedulingv1alpha3.TopologyConstraint{{Key: topologyKey}},
		}
	}
	return t
}

func gangCompositePolicy(minGroupCount int32) schedulingv1alpha3.CompositePodGroupSchedulingPolicy {
	return schedulingv1alpha3.CompositePodGroupSchedulingPolicy{
		Gang: &schedulingv1alpha3.CompositeGangSchedulingPolicy{MinGroupCount: minGroupCount},
	}
}

// topologyResources are the objects that make up the hierarchy, except the replica PodGroups,
// which follow the pods.
type topologyResources struct {
	workload   *schedulingv1alpha3.Workload
	root       *schedulingv1alpha3.CompositePodGroup
	composites []*schedulingv1alpha3.CompositePodGroup
	podGroups  []*schedulingv1alpha3.PodGroup
}

// buildTopologyResources builds the Workload, the root CompositePodGroup, a CompositePodGroup per
// group with replica scope, and a PodGroup per other leaf.
func (k *KubernetesWASV1Alpha3Scheduler) buildTopologyResources(rayCluster *rayv1.RayCluster, leaves []leaf) (*topologyResources, error) {
	priorityClassName, preemptionPolicy := gangPriority(rayCluster)
	labels := func() map[string]string { return map[string]string{utils.RayClusterLabelKey: rayCluster.Name} }
	rootName := clusterPodGroupName(rayCluster.Name)
	rootTemplate := schedulingv1alpha3.CompositePodGroupTemplate{
		Name:              clusterPodGroupTemplateName,
		SchedulingPolicy:  gangCompositePolicy(rootMinGroupCount(leaves)),
		PriorityClassName: priorityClassName,
		PreemptionPolicy:  preemptionPolicy,
	}
	resources := &topologyResources{}
	for _, l := range leaves {
		ref := &schedulingv1alpha3.WorkloadReference{WorkloadName: rayCluster.Name, TemplateName: l.templateName}
		meta := metav1.ObjectMeta{Name: l.podGroupName(rayCluster.Name), Namespace: rayCluster.Namespace, Labels: labels()}
		if l.perReplica() {
			template := schedulingv1alpha3.CompositePodGroupTemplate{
				Name:              l.templateName,
				SchedulingPolicy:  gangCompositePolicy(l.minCount),
				PriorityClassName: priorityClassName,
				PreemptionPolicy:  preemptionPolicy,
				PodGroupTemplates: []schedulingv1alpha3.PodGroupTemplate{
					gangPodGroupTemplate(l.replicaTemplateName(), l.hosts, l.topologyKey, priorityClassName, preemptionPolicy),
				},
			}
			rootTemplate.CompositePodGroupTemplates = append(rootTemplate.CompositePodGroupTemplates, template)
			resources.composites = append(resources.composites, &schedulingv1alpha3.CompositePodGroup{
				ObjectMeta: meta,
				Spec: schedulingv1alpha3.CompositePodGroupSpec{
					ParentCompositePodGroupName: new(rootName),
					WorkloadRef:                 ref,
					SchedulingPolicy:            template.SchedulingPolicy,
					PriorityClassName:           priorityClassName,
					PreemptionPolicy:            preemptionPolicy,
				},
			})
			continue
		}
		template := gangPodGroupTemplate(l.templateName, l.minCount, l.topologyKey, priorityClassName, preemptionPolicy)
		rootTemplate.PodGroupTemplates = append(rootTemplate.PodGroupTemplates, template)
		resources.podGroups = append(resources.podGroups, &schedulingv1alpha3.PodGroup{
			ObjectMeta: meta,
			Spec: schedulingv1alpha3.PodGroupSpec{
				ParentCompositePodGroupName: new(rootName),
				WorkloadRef:                 ref,
				SchedulingPolicy:            template.SchedulingPolicy,
				SchedulingConstraints:       template.SchedulingConstraints,
				PriorityClassName:           priorityClassName,
				PreemptionPolicy:            preemptionPolicy,
			},
		})
	}

	resources.workload = &schedulingv1alpha3.Workload{
		ObjectMeta: metav1.ObjectMeta{Name: rayCluster.Name, Namespace: rayCluster.Namespace, Labels: labels()},
		Spec: schedulingv1alpha3.WorkloadSpec{
			ControllerRef: &schedulingv1alpha3.TypedLocalObjectReference{
				APIGroup: rayv1.GroupVersion.Group,
				Kind:     "RayCluster",
				Name:     rayCluster.Name,
			},
			CompositePodGroupTemplates: []schedulingv1alpha3.CompositePodGroupTemplate{rootTemplate},
		},
	}
	resources.root = &schedulingv1alpha3.CompositePodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: rootName, Namespace: rayCluster.Namespace, Labels: labels()},
		Spec: schedulingv1alpha3.CompositePodGroupSpec{
			WorkloadRef:       &schedulingv1alpha3.WorkloadReference{WorkloadName: rayCluster.Name, TemplateName: clusterPodGroupTemplateName},
			SchedulingPolicy:  rootTemplate.SchedulingPolicy,
			PriorityClassName: priorityClassName,
			PreemptionPolicy:  preemptionPolicy,
		},
	}

	objects := []client.Object{resources.workload, resources.root}
	for _, composite := range resources.composites {
		objects = append(objects, composite)
	}
	for _, pg := range resources.podGroups {
		objects = append(objects, pg)
	}
	for _, object := range objects {
		if err := ctrl.SetControllerReference(rayCluster, object, k.cli.Scheme()); err != nil {
			return nil, err
		}
	}
	return resources, nil
}

// buildReplicaPodGroup builds the PodGroup of one replica of a group with replica scope.
func (k *KubernetesWASV1Alpha3Scheduler) buildReplicaPodGroup(rayCluster *rayv1.RayCluster, l leaf, replicaName string) (*schedulingv1alpha3.PodGroup, error) {
	priorityClassName, preemptionPolicy := gangPriority(rayCluster)
	template := gangPodGroupTemplate(l.replicaTemplateName(), l.hosts, l.topologyKey, priorityClassName, preemptionPolicy)
	podGroup := &schedulingv1alpha3.PodGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      l.replicaPodGroupName(rayCluster.Name, replicaName),
			Namespace: rayCluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey:      rayCluster.Name,
				utils.RayNodeGroupLabelKey:    l.groupName,
				utils.RayWorkerReplicaNameKey: replicaName,
			},
		},
		Spec: schedulingv1alpha3.PodGroupSpec{
			ParentCompositePodGroupName: new(l.podGroupName(rayCluster.Name)),
			WorkloadRef:                 &schedulingv1alpha3.WorkloadReference{WorkloadName: rayCluster.Name, TemplateName: template.Name},
			SchedulingPolicy:            template.SchedulingPolicy,
			SchedulingConstraints:       template.SchedulingConstraints,
			PriorityClassName:           priorityClassName,
			PreemptionPolicy:            preemptionPolicy,
		},
	}
	if err := ctrl.SetControllerReference(rayCluster, podGroup, k.cli.Scheme()); err != nil {
		return nil, err
	}
	return podGroup, nil
}

// syncTopologyResources creates the hierarchy parent first (Workload, root, then each child) and
// afterwards only patches gang sizes in place. It then matches the replica PodGroups to the pods.
func (k *KubernetesWASV1Alpha3Scheduler) syncTopologyResources(ctx context.Context, rayCluster *rayv1.RayCluster, leaves []leaf) error {
	if !k.compositeServed {
		return fmt.Errorf("RayCluster %s/%s requests topology scheduling but the API server does not serve compositepodgroups.scheduling.k8s.io/v1alpha3; enable the CompositePodGroup and TopologyAwareWorkloadScheduling feature gates on kube-apiserver and kube-scheduler (Kubernetes 1.38+)", rayCluster.Namespace, rayCluster.Name)
	}
	resources, err := k.buildTopologyResources(rayCluster, leaves)
	if err != nil {
		return fmt.Errorf("failed to build topology scheduling resources for RayCluster %s/%s: %w", rayCluster.Namespace, rayCluster.Name, err)
	}
	if err := k.syncTopologyWorkload(ctx, rayCluster, resources.workload); err != nil {
		return err
	}
	for _, composite := range append([]*schedulingv1alpha3.CompositePodGroup{resources.root}, resources.composites...) {
		if err := k.syncCompositePodGroup(ctx, rayCluster, composite); err != nil {
			return err
		}
	}
	for _, pg := range resources.podGroups {
		if err := k.syncLeafPodGroup(ctx, rayCluster, pg); err != nil {
			return err
		}
	}
	for _, l := range leaves {
		if l.perReplica() {
			if err := k.syncReplicaPodGroups(ctx, rayCluster, l); err != nil {
				return err
			}
		}
	}
	return nil
}

// syncReplicaPodGroups creates a PodGroup for each replica that has pods and deletes the PodGroups
// of replicas whose pods are gone. A PodGroup that pods still reference is kept until they are
// deleted by its protection finalizer, so a stale pod list cannot remove one in use.
func (k *KubernetesWASV1Alpha3Scheduler) syncReplicaPodGroups(ctx context.Context, rayCluster *rayv1.RayCluster, l leaf) error {
	groupSelector := client.MatchingLabels{utils.RayClusterLabelKey: rayCluster.Name, utils.RayNodeGroupLabelKey: l.groupName}
	pods := &corev1.PodList{}
	if err := k.cli.List(ctx, pods, client.InNamespace(rayCluster.Namespace), groupSelector); err != nil {
		return fmt.Errorf("failed to list pods of worker group %q: %w", l.groupName, err)
	}
	replicas := map[string]bool{}
	for _, pod := range pods.Items {
		if name := pod.Labels[utils.RayWorkerReplicaNameKey]; name != "" {
			replicas[name] = true
		}
	}
	for _, replicaName := range slices.Sorted(maps.Keys(replicas)) {
		podGroup, err := k.buildReplicaPodGroup(rayCluster, l, replicaName)
		if err != nil {
			return fmt.Errorf("failed to build replica PodGroup for RayCluster %s/%s: %w", rayCluster.Namespace, rayCluster.Name, err)
		}
		if err := k.syncLeafPodGroup(ctx, rayCluster, podGroup); err != nil {
			return err
		}
	}

	podGroups := &schedulingv1alpha3.PodGroupList{}
	if err := k.cli.List(ctx, podGroups, client.InNamespace(rayCluster.Namespace), groupSelector, client.HasLabels{utils.RayWorkerReplicaNameKey}); err != nil {
		return fmt.Errorf("failed to list replica PodGroups of worker group %q: %w", l.groupName, err)
	}
	for i := range podGroups.Items {
		pg := &podGroups.Items[i]
		if replicas[pg.Labels[utils.RayWorkerReplicaNameKey]] || pg.DeletionTimestamp != nil || !metav1.IsControlledBy(pg, rayCluster) {
			continue
		}
		if err := k.deleteWithUIDPrecondition(ctx, pg); err != nil && !errors.IsNotFound(err) {
			return fmt.Errorf("failed to delete PodGroup %s/%s of a removed replica: %w", pg.Namespace, pg.Name, err)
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
	for _, composite := range root.CompositePodGroupTemplates {
		for _, t := range composite.PodGroupTemplates {
			layout = append(layout, fmt.Sprintf("%s/%s topology=%q", composite.Name, t.Name, templateTopologyKey(t.SchedulingConstraints)))
		}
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
	return fmt.Errorf("%s %s does not match the requested topology layout (want %v, found %v). Either the worker groups or their %s or %s annotations changed after creation, which is not supported (recreate the RayCluster), or the API server dropped the topology constraint (enable TopologyAwareWorkloadScheduling and CompositePodGroup on kube-apiserver)",
		kind, key, want, got, utils.RayTopologyKeyAnnotation, utils.RayTopologyScopeAnnotation)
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

	// Patch minGroupCount and minCount values in place; they are the only mutable fields.
	patch := client.MergeFromWithOptions(existing.DeepCopy(), client.MergeFromWithOptimisticLock{})
	changed := false
	existingRoot, desiredRoot := &existing.Spec.CompositePodGroupTemplates[0], desired.Spec.CompositePodGroupTemplates[0]
	if gang := existingRoot.SchedulingPolicy.Gang; gang != nil && gang.MinGroupCount != minGroupCount(desiredRoot.SchedulingPolicy) {
		gang.MinGroupCount = minGroupCount(desiredRoot.SchedulingPolicy)
		changed = true
	}
	patchMinCounts := func(existingTemplates, desiredTemplates []schedulingv1alpha3.PodGroupTemplate) {
		for i, t := range existingTemplates {
			gang := t.SchedulingPolicy.Gang
			want := desiredTemplates[i].SchedulingPolicy.Gang.MinCount
			if gang != nil && gang.MinCount != want {
				gang.MinCount = want
				changed = true
			}
		}
	}
	patchMinCounts(existingRoot.PodGroupTemplates, desiredRoot.PodGroupTemplates)
	for i := range existingRoot.CompositePodGroupTemplates {
		existingComposite, desiredComposite := &existingRoot.CompositePodGroupTemplates[i], desiredRoot.CompositePodGroupTemplates[i]
		if gang := existingComposite.SchedulingPolicy.Gang; gang != nil && gang.MinGroupCount != minGroupCount(desiredComposite.SchedulingPolicy) {
			gang.MinGroupCount = minGroupCount(desiredComposite.SchedulingPolicy)
			changed = true
		}
		patchMinCounts(existingComposite.PodGroupTemplates, desiredComposite.PodGroupTemplates)
	}
	if !changed {
		return nil
	}
	if err := k.cli.Patch(ctx, existing, patch); err != nil {
		return fmt.Errorf("failed to patch Workload %s gang sizes: %w", key, err)
	}
	return nil
}

func (k *KubernetesWASV1Alpha3Scheduler) syncCompositePodGroup(ctx context.Context, rayCluster *rayv1.RayCluster, desired *schedulingv1alpha3.CompositePodGroup) error {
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

// deleteTopologyResources removes the PodGroups, then the CompositePodGroups. It reports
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
