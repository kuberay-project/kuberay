package ray

import (
	"context"
	errstd "errors"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

// reconcileClusterSuspendMultiHost handles RayCluster-level suspension with two-pass Deleting
// transitions, 3s cluster-wide DeleteAllOf cooldown, DeletePropagationBackground, and 15s
// post-create window / APIReader confirmation before pruning MultiHostReplicaStatuses.
func (r *RayClusterReconciler) reconcileClusterSuspendMultiHost(ctx context.Context, instance *rayv1.RayCluster) (reconcilePodsResult, error) {
	logger := ctrl.LoggerFrom(ctx)
	now := r.now()

	// Pass 1: if any tracked multi-host entry is not yet Deleting, stage Deleting first without DeleteAllOf.
	if len(instance.Status.MultiHostReplicaStatuses) > 0 {
		hasNonDeleting := false
		for _, entry := range instance.Status.MultiHostReplicaStatuses {
			if entry.Phase != rayv1.MultiHostReplicaDeleting {
				hasNonDeleting = true
				break
			}
		}
		if hasNonDeleting {
			r.resetAllGroupBackoffs(instance)
			nextStatuses := slices.Clone(instance.Status.MultiHostReplicaStatuses)
			for i := range nextStatuses {
				nextStatuses[i].Phase = rayv1.MultiHostReplicaDeleting
			}
			return reconcilePodsResult{
				nextStatuses:    normalizeMultiHostReplicaStatuses(nextStatuses),
				statusesUpdated: true,
				requeueAfter:    chunkFastRequeueDelay,
			}, nil
		}
	}

	filters := common.RayClusterAllPodsAssociationOptions(instance)
	allPods := corev1.PodList{}
	if err := r.List(ctx, &allPods, filters.ToListOptions()...); err != nil {
		r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.FailedToDeletePodCollection), string(utils.DeleteAction),
			"Failed deleting Pods due to suspension for RayCluster %s/%s, %v",
			instance.Namespace, instance.Name, err)
		return reconcilePodsResult{}, errstd.Join(utils.ErrFailedDeleteAllPods, err)
	}

	activePods := 0
	workerPodCount := 0
	for i := range allPods.Items {
		pod := &allPods.Items[i]
		if pod.DeletionTimestamp.IsZero() {
			activePods++
		}
		if pod.Labels[utils.RayNodeTypeLabelKey] != string(rayv1.HeadNode) &&
			pod.Labels[utils.RayNodeTypeLabelKey] != string(rayv1.RedisCleanupNode) {
			workerPodCount++
		}
	}

	var requeueAfter time.Duration
	deletedViaAPI := false
	if activePods > 0 {
		logger.Info("Deleting all Pods with labels", "filters", filters, "Number of active Pods", activePods)
		deleted, waitDur, err := r.deleteAllOfWithCooldown(ctx, instance, filters, deleteScopeCluster, "", "", "", now)
		if err != nil {
			r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.FailedToDeletePodCollection), string(utils.DeleteAction),
				"Failed deleting Pods due to suspension for RayCluster %s/%s, %v",
				instance.Namespace, instance.Name, err)
			return reconcilePodsResult{}, errstd.Join(utils.ErrFailedDeleteAllPods, err)
		}
		deletedViaAPI = deleted
		requeueAfter = mergeMinRequeue(requeueAfter, waitDur)
	}

	nextStatuses := slices.Clone(instance.Status.MultiHostReplicaStatuses)
	if len(nextStatuses) > 0 && workerPodCount == 0 {
		kept := make([]rayv1.MultiHostReplicaStatus, 0, len(nextStatuses))
		for i, entry := range nextStatuses {
			pruned, waitDur, err := r.tryPruneDeletingReplica(ctx, instance, entry, now)
			if err != nil {
				// Preserve any entries already pruned before this error so Status and r.multiHostStates do not diverge.
				kept = append(kept, nextStatuses[i:]...)
				return reconcilePodsResult{
					nextStatuses:    normalizeMultiHostReplicaStatuses(kept),
					statusesUpdated: true,
				}, err
			}
			if !pruned {
				kept = append(kept, entry)
				requeueAfter = mergeMinRequeue(requeueAfter, waitDur)
			}
		}
		nextStatuses = kept
	}

	if deletedViaAPI || (activePods == 0 && len(allPods.Items) == 0 && len(nextStatuses) == 0) {
		r.Recorder.Eventf(instance, nil, corev1.EventTypeNormal, string(utils.DeletedPod), string(utils.DeleteAction),
			"Deleted Pods for RayCluster %s/%s due to suspension",
			instance.Namespace, instance.Name)
	}

	result := reconcilePodsResult{
		nextStatuses:    normalizeMultiHostReplicaStatuses(nextStatuses),
		statusesUpdated: len(instance.Status.MultiHostReplicaStatuses) > 0,
		requeueAfter:    requeueAfter,
	}

	// Terminating Pods still hold node capacity, so keep the reservation until they are gone.
	// The last Pod deletion triggers the reconcile that releases it.
	if len(allPods.Items) > 0 || len(nextStatuses) > 0 {
		return result, nil
	}
	r.resetAllGroupBackoffs(instance)
	return result, r.cleanupBatchSchedulerResources(ctx, instance)
}

// reconcileRecreateUpgradeMultiHost handles UpgradeStrategy: Recreate in two passes when tracked
// multi-host entries exist: Pass 1 stages all tracked entries as Deleting and requeues after 50ms
// without deleting Pods; Pass 2 invokes DeleteAllOf with DeletePropagationBackground gated by
// state.lastClusterDeleteAllOf (3s cooldown).
func (r *RayClusterReconciler) reconcileRecreateUpgradeMultiHost(ctx context.Context, instance *rayv1.RayCluster, allPods *corev1.PodList, headPods []corev1.Pod) (reconcilePodsResult, error) {
	logger := ctrl.LoggerFrom(ctx)
	now := r.now()

	if len(instance.Status.MultiHostReplicaStatuses) > 0 {
		hasNonDeleting := false
		for _, entry := range instance.Status.MultiHostReplicaStatuses {
			if entry.Phase != rayv1.MultiHostReplicaDeleting {
				hasNonDeleting = true
				break
			}
		}
		if hasNonDeleting {
			logger.Info("RayCluster spec changed with Recreate upgradeStrategy; Pass 1 staging multi-host replicas as Deleting")
			nextStatuses := slices.Clone(instance.Status.MultiHostReplicaStatuses)
			for i := range nextStatuses {
				nextStatuses[i].Phase = rayv1.MultiHostReplicaDeleting
			}
			return reconcilePodsResult{
				nextStatuses:    normalizeMultiHostReplicaStatuses(nextStatuses),
				statusesUpdated: true,
				requeueAfter:    chunkFastRequeueDelay,
				allPods:         allPods,
				headPods:        headPods,
			}, nil
		}
	}

	activePods := 0
	if allPods != nil {
		for i := range allPods.Items {
			if allPods.Items[i].DeletionTimestamp.IsZero() {
				activePods++
			}
		}
	}

	if activePods > 0 {
		filters := common.RayClusterAllPodsAssociationOptions(instance)
		deleted, waitDur, err := r.deleteAllOfWithCooldown(ctx, instance, filters, deleteScopeCluster, "", "", "", now)
		if err != nil {
			r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.FailedToDeletePodCollection), string(utils.DeleteAction),
				"Failed deleting Pods due to spec change with Recreate upgradeStrategy for RayCluster %s/%s, %v",
				instance.Namespace, instance.Name, err)
			return reconcilePodsResult{}, errstd.Join(utils.ErrFailedDeleteAllPods, err)
		}
		if !deleted {
			return reconcilePodsResult{
				nextStatuses:    normalizeMultiHostReplicaStatuses(instance.Status.MultiHostReplicaStatuses),
				statusesUpdated: len(instance.Status.MultiHostReplicaStatuses) > 0,
				requeueAfter:    waitDur,
				allPods:         allPods,
				headPods:        headPods,
			}, nil
		}
		logger.Info("RayCluster spec changed with Recreate upgradeStrategy, deleting all pods")
	}

	r.rayClusterScaleExpectation.Delete(instance.Name, instance.Namespace)
	r.Recorder.Eventf(instance, nil, corev1.EventTypeNormal, string(utils.DeletedPod), string(utils.DeleteAction),
		"Deleted all Pods for RayCluster %s/%s due to spec change with Recreate upgradeStrategy",
		instance.Namespace, instance.Name)
	return reconcilePodsResult{
		nextStatuses:    normalizeMultiHostReplicaStatuses(instance.Status.MultiHostReplicaStatuses),
		statusesUpdated: len(instance.Status.MultiHostReplicaStatuses) > 0,
	}, nil
}

// tryPruneDeletingReplica checks whether a persisted Deleting replica with 0 cached Pods can be
// safely pruned, enforcing the 15s post-create defensive DeleteAllOf + uncached APIReader.List(Limit: 1) check.
// Returns (pruned, waitRequeueAfter, err).
func (r *RayClusterReconciler) tryPruneDeletingReplica(
	ctx context.Context,
	instance *rayv1.RayCluster,
	entry rayv1.MultiHostReplicaStatus,
	now time.Time,
) (bool, time.Duration, error) {
	key := client.ObjectKeyFromObject(instance)

	r.multiHostMu.Lock()
	var lastCreateAttempt, effectiveLastDelete time.Time
	if state := r.multiHostStates[key]; state != nil && state.uid == instance.UID {
		effectiveLastDelete = effectiveLastDeleteAllOfLocked(state, entry.GroupName, entry.ReplicaName)
		if rep := state.replicas[entry.ReplicaName]; rep != nil {
			lastCreateAttempt = rep.lastCreateAttemptAt
		}
	}
	r.multiHostMu.Unlock()

	if !lastCreateAttempt.IsZero() && now.Sub(lastCreateAttempt) < inFlightCreateTTL {
		remaining := inFlightCreateTTL - now.Sub(lastCreateAttempt)
		waitDur := max(chunkFastRequeueDelay, min(time.Second, remaining))
		opts := common.RayClusterMultiHostReplicaPodsAssociationOptions(instance, entry.GroupName, entry.ReplicaName)

		if effectiveLastDelete.IsZero() || effectiveLastDelete.Before(lastCreateAttempt) {
			deleteOpts := append(opts.ToDeleteOptions(), client.PropagationPolicy(metav1.DeletePropagationBackground))
			if err := r.DeleteAllOf(ctx, &corev1.Pod{}, deleteOpts...); err != nil {
				r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.FailedToDeleteWorkerPodCollection), string(utils.DeleteAction),
					"Failed defensive DeleteAllOf for multi-host replica %s in group %s of RayCluster %s/%s, %v",
					entry.ReplicaName, entry.GroupName, instance.Namespace, instance.Name, err)
				return false, 0, errstd.Join(utils.ErrFailedDeleteWorkerPod, err)
			}
			r.multiHostMu.Lock()
			state := r.getOrInitClusterStateLocked(key, instance.UID)
			rep := getOrInitReplicaStateLocked(state, entry.ReplicaName)
			rep.lastDeleteAllOf = now
			r.multiHostMu.Unlock()
			effectiveLastDelete = now
		}

		if r.APIReader == nil {
			return false, waitDur, nil
		}

		checkList := &corev1.PodList{}
		listOpts := append(opts.ToListOptions(), client.Limit(1))
		if err := r.APIReader.List(ctx, checkList, listOpts...); err != nil {
			return false, 0, err
		}
		if len(checkList.Items) > 0 {
			if checkList.Items[0].DeletionTimestamp.IsZero() && (effectiveLastDelete.IsZero() || now.Sub(effectiveLastDelete) >= deleteAllOfCooldown) {
				deleteOpts := append(opts.ToDeleteOptions(), client.PropagationPolicy(metav1.DeletePropagationBackground))
				if err := r.DeleteAllOf(ctx, &corev1.Pod{}, deleteOpts...); err != nil {
					return false, 0, errstd.Join(utils.ErrFailedDeleteWorkerPod, err)
				}
				r.multiHostMu.Lock()
				state := r.getOrInitClusterStateLocked(key, instance.UID)
				rep := getOrInitReplicaStateLocked(state, entry.ReplicaName)
				rep.lastDeleteAllOf = now
				r.multiHostMu.Unlock()
			}
			return false, waitDur, nil
		}
	}

	r.multiHostMu.Lock()
	if state := r.multiHostStates[key]; state != nil && state.uid == instance.UID {
		delete(state.replicas, entry.ReplicaName)
	}
	r.multiHostMu.Unlock()
	return true, 0, nil
}

// drainDeletingReplica executes Pass-2 DeleteAllOf (with DeletePropagationBackground and 3s cooldown)
// for a persisted Deleting replica and prunes it once 0 Pods remain and the 15s post-create check clears.
// Returns (pruned, requeueAfter, err).
func (r *RayClusterReconciler) drainDeletingReplica(
	ctx context.Context,
	instance *rayv1.RayCluster,
	entry rayv1.MultiHostReplicaStatus,
	replicaPods []corev1.Pod,
	now time.Time,
) (bool, time.Duration, error) {
	logger := ctrl.LoggerFrom(ctx)

	nonTerminatingCount := 0
	for i := range replicaPods {
		if replicaPods[i].DeletionTimestamp.IsZero() {
			nonTerminatingCount++
		}
	}

	if nonTerminatingCount > 0 {
		opts := common.RayClusterMultiHostReplicaPodsAssociationOptions(instance, entry.GroupName, entry.ReplicaName)
		deleted, waitDur, err := r.deleteAllOfWithCooldown(ctx, instance, opts, deleteScopeReplica, entry.GroupName, entry.ReplicaName, "", now)
		if err != nil {
			r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.FailedToDeleteWorkerPodCollection), string(utils.DeleteAction),
				"Failed deleting worker Pods for multi-host replica %s in group %s of RayCluster %s/%s, %v",
				entry.ReplicaName, entry.GroupName, instance.Namespace, instance.Name, err)
			return false, 0, errstd.Join(utils.ErrFailedDeleteWorkerPod, err)
		}
		if deleted {
			logger.Info("Deleting multi-host replica Pods via DeleteAllOf", "group", entry.GroupName, "replica", entry.ReplicaName, "nonTerminatingPods", nonTerminatingCount)
		}
		return false, waitDur, nil
	}

	if len(replicaPods) > 0 {
		// Only terminating Pods remain; Pod watch will trigger reconcile when they disappear.
		return false, 0, nil
	}

	return r.tryPruneDeletingReplica(ctx, instance, entry, now)
}

func (r *RayClusterReconciler) reconcileSuspendedWorkerGroup(
	ctx context.Context,
	instance *rayv1.RayCluster,
	worker *rayv1.WorkerGroupSpec,
	workerPods []corev1.Pod,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	persistedDeleting sets.Set[string],
	result *reconcilePodsResult,
	now time.Time,
) (time.Duration, error) {
	key := client.ObjectKeyFromObject(instance)

	// Reset group backoff when suspended.
	r.multiHostMu.Lock()
	if state := r.multiHostStates[key]; state != nil && state.uid == instance.UID {
		if g := state.groups[worker.GroupName]; g != nil {
			resetGroupHardBackoffLocked(g)
			resetGroupThrashBackoffLocked(g, true)
		}
	}
	r.multiHostMu.Unlock()

	groupEntries := sortedGroupEntries(statusByReplica, worker.GroupName)

	// Pass 1: if any tracked entry is not yet Deleting, stage Deleting and requeue after 50ms.
	if stageEntriesDeleting(groupEntries, statusByReplica, persistedDeleting) {
		return chunkFastRequeueDelay, nil
	}

	isMultiHostTracked := len(groupEntries) > 0 || (worker.NumOfHosts > 1 && features.Enabled(features.RayMultiHostIndexing))
	var requeueAfter time.Duration

	if isMultiHostTracked {
		activeGroupPods := 0
		for i := range workerPods {
			if workerPods[i].DeletionTimestamp.IsZero() {
				activeGroupPods++
			}
		}
		if activeGroupPods > 0 {
			opts := common.RayClusterGroupPodsAssociationOptions(instance, worker.GroupName)
			deleted, waitDur, err := r.deleteAllOfWithCooldown(
				ctx, instance, opts, deleteScopeGroup, worker.GroupName, "", workerGroupSpecDigest(worker), now,
			)
			if err != nil {
				r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.FailedToDeleteWorkerPodCollection), string(utils.DeleteAction),
					"Failed deleting worker Pods for suspended group %s in RayCluster %s/%s, %v", worker.GroupName, instance.Namespace, instance.Name, err)
				return 0, errstd.Join(utils.ErrFailedDeleteWorkerPod, err)
			}
			if deleted {
				result.allPods = nil
				result.headPods = nil
				r.Recorder.Eventf(instance, nil, corev1.EventTypeNormal, string(utils.DeletedWorkerPod), string(utils.DeleteAction),
					"Deleted all pods for suspended worker group %s in RayCluster %s/%s", worker.GroupName, instance.Namespace, instance.Name)
			} else {
				requeueAfter = mergeMinRequeue(requeueAfter, waitDur)
			}
		}
		if len(workerPods) == 0 {
			for _, entry := range groupEntries {
				pruned, waitDur, err := r.tryPruneDeletingReplica(ctx, instance, entry, now)
				if err != nil {
					return 0, err
				}
				requeueAfter = mergeMinRequeue(requeueAfter, waitDur)
				if pruned {
					delete(statusByReplica, entry.ReplicaName)
				}
			}
		}
		return requeueAfter, nil
	}

	// Single-host suspended group without tracked multi-host entries.
	if !r.rayClusterScaleExpectation.IsSatisfied(ctx, instance.Namespace, instance.Name, worker.GroupName) {
		return 0, nil
	}
	if len(workerPods) == 0 {
		return 0, nil
	}
	pods, err := r.deleteAllPods(ctx, common.RayClusterGroupPodsAssociationOptions(instance, worker.GroupName))
	if err != nil {
		r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.FailedToDeleteWorkerPodCollection), string(utils.DeleteAction),
			"Failed deleting worker Pods for suspended group %s in RayCluster %s/%s, %v", worker.GroupName, instance.Namespace, instance.Name, err)
		return 0, errstd.Join(utils.ErrFailedDeleteWorkerPod, err)
	}
	if len(pods.Items) > 0 {
		result.allPods = nil
		result.headPods = nil
	}
	r.Recorder.Eventf(instance, nil, corev1.EventTypeNormal, string(utils.DeletedWorkerPod), string(utils.DeleteAction),
		"Deleted all pods for suspended worker group %s in RayCluster %s/%s", worker.GroupName, instance.Namespace, instance.Name)
	return 0, nil
}

// drainMultiHostBeforeSingleHost drains tracked MultiHostReplicaStatuses entries or Pods carrying
// ray.io/worker-group-replica-name before allowing single-host reconciliation (e.g., NumOfHosts 4 -> 1).
func (r *RayClusterReconciler) drainMultiHostBeforeSingleHost(
	ctx context.Context,
	instance *rayv1.RayCluster,
	worker *rayv1.WorkerGroupSpec,
	workerPods []corev1.Pod,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	persistedDeleting sets.Set[string],
	now time.Time,
) (bool, time.Duration, error) {
	podsByReplica := make(map[string][]corev1.Pod)
	for _, pod := range workerPods {
		if repName := pod.Labels[utils.RayWorkerReplicaNameKey]; repName != "" {
			podsByReplica[repName] = append(podsByReplica[repName], pod)
		}
	}

	trackedEntries := sortedGroupEntries(statusByReplica, worker.GroupName)
	if len(trackedEntries) == 0 && len(podsByReplica) == 0 {
		return false, 0, nil
	}

	var requeueAfter time.Duration

	// Adopt any untracked labeled multi-host Pods as Deleting (Pass 1).
	untrackedNames := make([]string, 0)
	for repName := range podsByReplica {
		if _, ok := statusByReplica[repName]; !ok {
			untrackedNames = append(untrackedNames, repName)
		}
	}
	slices.Sort(untrackedNames)
	for _, repName := range untrackedNames {
		insp := r.inspectReplicaPods(ctx, podsByReplica[repName], max(int32(1), worker.NumOfHosts), worker)
		expectedHosts := max(int32(1), utils.SafeInt64ToInt32(int64(len(podsByReplica[repName]))))
		entry := buildAdoptedReplicaStatus(worker.GroupName, repName, insp, rayv1.MultiHostReplicaDeleting, expectedHosts, now)
		statusByReplica[repName] = entry
		trackedEntries = append(trackedEntries, entry)
		requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
	}

	utils.SortMultiHostReplicaStatuses(trackedEntries)
	for _, entry := range trackedEntries {
		if !persistedDeleting.Has(entry.ReplicaName) {
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
			continue
		}
		pruned, waitDur, err := r.drainDeletingReplica(ctx, instance, entry, podsByReplica[entry.ReplicaName], now)
		if err != nil {
			return true, 0, err
		}
		requeueAfter = mergeMinRequeue(requeueAfter, waitDur)
		if pruned {
			delete(statusByReplica, entry.ReplicaName)
		}
	}

	// Check whether any multi-host entries or labeled Pods still remain for this group.
	if len(sortedGroupEntries(statusByReplica, worker.GroupName)) > 0 || len(podsByReplica) > 0 {
		return true, requeueAfter, nil
	}
	return false, requeueAfter, nil
}

// reconcileLegacyUnlabeledWorkerGroup reconciles a multi-host worker group that still has unlabeled
// Pods during a live operator upgrade (RayMultiHostIndexing: false -> true), delegating to the
// flat-pool worker reconciliation path with InjectMultiHostLabels suppressed.
func (r *RayClusterReconciler) reconcileLegacyUnlabeledWorkerGroup(
	ctx context.Context,
	instance *rayv1.RayCluster,
	worker *rayv1.WorkerGroupSpec,
	workerPods []corev1.Pod,
) error {
	return r.reconcileSingleHostWorkerGroup(ctx, instance, *worker, workerPods, true)
}
