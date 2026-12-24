package ray

import (
	"cmp"
	"context"
	errstd "errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

type replicaPodInspection struct {
	livePods                  []corev1.Pod
	terminatingPods           []corev1.Pod
	liveHostIndices           map[int]bool
	observedHostIndices       map[int]bool
	hasInvalidOrDuplicateHost bool
	hasUnhealthyPod           bool
	unhealthyReason           string
	newestLivePodCreation     time.Time
	earliestCreation          time.Time
	parsedReplicaIndex        int32
	hasValidReplicaIndex      bool
}

type multiHostGroupPlan struct {
	worker              rayv1.WorkerGroupSpec
	workerPods          []corev1.Pod
	numExpectedReplicas int
}

func (r *RayClusterReconciler) inspectReplicaPods(
	ctx context.Context,
	pods []corev1.Pod,
	expectedHosts int32,
	worker *rayv1.WorkerGroupSpec,
) replicaPodInspection {
	insp := replicaPodInspection{
		liveHostIndices:     make(map[int]bool, len(pods)),
		observedHostIndices: make(map[int]bool, len(pods)),
	}
	replicaIndexSet := false
	replicaIndexMismatch := false

	for i := range pods {
		pod := pods[i]
		if !pod.CreationTimestamp.IsZero() {
			if insp.earliestCreation.IsZero() || pod.CreationTimestamp.Time.Before(insp.earliestCreation) {
				insp.earliestCreation = pod.CreationTimestamp.Time
			}
		}

		if idxStr, ok := pod.Labels[utils.RayWorkerReplicaIndexKey]; ok {
			if parsed, err := strconv.ParseInt(idxStr, 10, 32); err == nil && parsed >= 0 {
				idx := utils.SafeInt64ToInt32(parsed)
				if !replicaIndexSet {
					insp.parsedReplicaIndex = idx
					insp.hasValidReplicaIndex = true
					replicaIndexSet = true
				} else if idx != insp.parsedReplicaIndex {
					replicaIndexMismatch = true
				}
			} else {
				replicaIndexMismatch = true
			}
		} else {
			replicaIndexMismatch = true
		}

		hostIdx, hostOK := parseValidHostIndex(pod, expectedHosts)
		if hostOK {
			insp.observedHostIndices[hostIdx] = true
		}

		if !pod.DeletionTimestamp.IsZero() {
			insp.terminatingPods = append(insp.terminatingPods, pod)
			continue
		}

		insp.livePods = append(insp.livePods, pod)
		if !pod.CreationTimestamp.IsZero() && pod.CreationTimestamp.Time.After(insp.newestLivePodCreation) {
			insp.newestLivePodCreation = pod.CreationTimestamp.Time
		}
		if !hostOK || insp.liveHostIndices[hostIdx] {
			insp.hasInvalidOrDuplicateHost = true
		} else {
			insp.liveHostIndices[hostIdx] = true
		}
		if !insp.hasUnhealthyPod {
			if shouldDelete, reason := r.shouldDeleteWorkerPod(ctx, pod, worker); shouldDelete {
				insp.hasUnhealthyPod = true
				insp.unhealthyReason = reason
			}
		}
	}

	if replicaIndexMismatch {
		insp.hasValidReplicaIndex = false
	}
	return insp
}

func parseValidHostIndex(pod corev1.Pod, expectedHosts int32) (int, bool) {
	hostStr, ok := pod.Labels[utils.RayHostIndexKey]
	if !ok || hostStr == "" {
		return 0, false
	}
	hostIdx, err := strconv.Atoi(hostStr)
	if err != nil || hostIdx < 0 || hostIdx >= int(expectedHosts) {
		return 0, false
	}
	return hostIdx, true
}

func buildAdoptedReplicaStatus(
	groupName string,
	replicaName string,
	insp replicaPodInspection,
	phase rayv1.MultiHostReplicaPhase,
	expectedHosts int32,
	now time.Time,
) rayv1.MultiHostReplicaStatus {
	var repIdx int32
	if insp.hasValidReplicaIndex {
		repIdx = insp.parsedReplicaIndex
	}
	startTime := now
	if !insp.earliestCreation.IsZero() {
		startTime = insp.earliestCreation
	}
	return rayv1.MultiHostReplicaStatus{
		GroupName:     groupName,
		ReplicaName:   replicaName,
		ReplicaIndex:  repIdx,
		Phase:         phase,
		ExpectedHosts: max(int32(1), expectedHosts),
		StartTime:     newMultiHostStartTime(startTime),
	}
}

func generateUniqueReplicaGroupName(groupName string, used sets.Set[string]) string {
	for range maxReplicaNameRetries {
		candidate := utils.GenerateRayWorkerReplicaGroupName(groupName)
		if !used.Has(candidate) {
			used.Insert(candidate)
			return candidate
		}
	}
	// Deterministic counter fallback guaranteed to be unique and <= 63 DNS-1123 chars.
	base := utils.GenerateRayWorkerReplicaGroupName(groupName)
	for seq := 1; ; seq++ {
		suffix := "-" + strconv.Itoa(seq)
		maxPrefix := 63 - len(suffix)
		prefix := base
		if len(prefix) > maxPrefix {
			prefix = strings.TrimRight(prefix[:maxPrefix], "-")
		}
		if prefix == "" {
			prefix = "g"
		}
		candidate := prefix + suffix
		if !used.Has(candidate) {
			used.Insert(candidate)
			return candidate
		}
	}
}

// reconcileAllWorkerGroups coordinates multi-host FSM Phase A, single-host / suspended / removed /
// 4->1 drain / legacy-fallback reconciliation, and multi-host Phase B fair-share chunked Pod creation.
func (r *RayClusterReconciler) reconcileAllWorkerGroups(
	ctx context.Context,
	instance *rayv1.RayCluster,
	allPods *corev1.PodList,
	workerPodsByGroup map[string][]corev1.Pod,
	result *reconcilePodsResult,
) error {
	now := r.now()
	key := client.ObjectKeyFromObject(instance)
	mhiEnabled := features.Enabled(features.RayMultiHostIndexing)

	// Working copy of MultiHostReplicaStatuses keyed by ReplicaName.
	statusByReplica := make(map[string]rayv1.MultiHostReplicaStatus, len(instance.Status.MultiHostReplicaStatuses))
	persistedDeleting := sets.New[string]()
	for _, entry := range instance.Status.MultiHostReplicaStatuses {
		statusByReplica[entry.ReplicaName] = entry
		if entry.Phase == rayv1.MultiHostReplicaDeleting {
			persistedDeleting.Insert(entry.ReplicaName)
		}
	}

	specGroupNames := sets.New[string]()
	for _, w := range instance.Spec.WorkerGroupSpecs {
		specGroupNames.Insert(w.GroupName)
	}

	var requeueAfter time.Duration
	var errs []error
	legacyFallbackGroups := sets.New[string]()

	// Always flush any statusByReplica mutations into result on every return path (including early
	// errors from later worker groups, or per-group suspend drains after a RayMultiHostIndexing
	// true -> false rollback) so Status and r.multiHostStates never diverge or livelock.
	defer func() {
		nextStatuses := buildNormalizedStatuses(statusByReplica)
		if mhiEnabled || !utils.EqualMultiHostReplicaStatuses(instance.Status.MultiHostReplicaStatuses, nextStatuses) {
			result.nextStatuses = nextStatuses
			result.statusesUpdated = true
		}
		if len(legacyFallbackGroups) > 0 {
			result.legacyFallbackGroups = legacyFallbackGroups
		}
		result.requeueAfter = mergeMinRequeue(result.requeueAfter, requeueAfter)
	}()

	// 1. Handle removed WorkerGroupSpec entries first (only when RayMultiHostIndexing is enabled)
	// so removed Provisioning entries transition to Deleting and never consume a
	// maxConcurrentProvisioningPerCluster slot.
	if mhiEnabled {
		removedEntries := make([]rayv1.MultiHostReplicaStatus, 0)
		for _, entry := range statusByReplica {
			if !specGroupNames.Has(entry.GroupName) {
				removedEntries = append(removedEntries, entry)
			}
		}
		utils.SortMultiHostReplicaStatuses(removedEntries)
		for _, entry := range removedEntries {
			if !persistedDeleting.Has(entry.ReplicaName) {
				entry.Phase = rayv1.MultiHostReplicaDeleting
				statusByReplica[entry.ReplicaName] = entry
				requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
				continue
			}
			var repPods []corev1.Pod
			for _, pod := range workerPodsByGroup[entry.GroupName] {
				if pod.Labels[utils.RayWorkerReplicaNameKey] == entry.ReplicaName {
					repPods = append(repPods, pod)
				}
			}
			pruned, waitDur, err := r.drainDeletingReplica(ctx, instance, entry, repPods, now)
			if err != nil {
				return err
			}
			requeueAfter = mergeMinRequeue(requeueAfter, waitDur)
			if pruned {
				delete(statusByReplica, entry.ReplicaName)
			}
		}
		// Clean up ephemeral group state for removed groups with no remaining tracked entries.
		r.multiHostMu.Lock()
		if state := r.multiHostStates[key]; state != nil && state.uid == instance.UID {
			activeTrackedGroups := sets.New[string]()
			for _, entry := range statusByReplica {
				activeTrackedGroups.Insert(entry.GroupName)
			}
			for groupName := range state.groups {
				if !specGroupNames.Has(groupName) && !activeTrackedGroups.Has(groupName) {
					delete(state.groups, groupName)
				}
			}
		}
		r.multiHostMu.Unlock()
	}

	// Collect pending Phase B work per active multi-host group and Phase A2 birth plans.
	pendingByGroup := make(map[string][]*pendingReplicaCreate)
	var birthPlans []multiHostGroupPlan

	// 2. Phase A1 + single-host / suspended / legacy-fallback / 4->1 drain across WorkerGroupSpecs.
	for _, worker := range instance.Spec.WorkerGroupSpecs {
		workerPods := workerPodsByGroup[worker.GroupName]

		// 2a. Per-group suspend.
		if worker.Suspend != nil && *worker.Suspend {
			requeueDur, err := r.reconcileSuspendedWorkerGroup(ctx, instance, &worker, workerPods, statusByReplica, persistedDeleting, result, now)
			if err != nil {
				return err
			}
			requeueAfter = mergeMinRequeue(requeueAfter, requeueDur)
			continue
		}

		// 2b. Multi-host worker group when RayMultiHostIndexing is enabled.
		if worker.NumOfHosts > 1 && mhiEnabled {
			hasUnlabeled := false
			labeledReplicaNames := sets.New[string]()
			for i := range workerPods {
				if repName := workerPods[i].Labels[utils.RayWorkerReplicaNameKey]; repName == "" {
					hasUnlabeled = true
				} else {
					labeledReplicaNames.Insert(repName)
				}
			}
			if hasUnlabeled {
				legacyFallbackGroups.Insert(worker.GroupName)
				emitUnlabeledEvent := false
				r.multiHostMu.Lock()
				state := r.getOrInitClusterStateLocked(key, instance.UID)
				grp := getOrInitGroupStateLocked(state, worker.GroupName, workerGroupSpecDigest(&worker))
				if !grp.unlabeledEventEmitted {
					grp.unlabeledEventEmitted = true
					emitUnlabeledEvent = true
				}
				r.multiHostMu.Unlock()
				if emitUnlabeledEvent {
					r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.UnlabeledMultiHostPodsDetected), string(utils.ReconcileAction),
						"Worker group %s in RayCluster %s/%s has unlabeled multi-host Pods; falling back to legacy reconciliation until they exit",
						worker.GroupName, instance.Namespace, instance.Name)
				}
				// Prune any MultiHostReplicaStatuses entries for this group whose labeled Pods
				// are no longer present (including all entries when no labeled Pods exist).
				for repName, entry := range statusByReplica {
					if entry.GroupName == worker.GroupName && !labeledReplicaNames.Has(repName) {
						delete(statusByReplica, repName)
						r.multiHostMu.Lock()
						if state := r.multiHostStates[key]; state != nil && state.uid == instance.UID {
							delete(state.replicas, repName)
						}
						r.multiHostMu.Unlock()
					}
				}
				if err := r.reconcileLegacyUnlabeledWorkerGroup(ctx, instance, &worker, workerPods); err != nil {
					if !errstd.Is(err, utils.ErrFailedCreateWorkerPod) {
						return err
					}
					errs = append(errs, err)
				}
				continue
			}

			plan, groupPending, groupRequeue, err := r.reconcileMultiHostGroupPhaseA1(ctx, instance, &worker, workerPods, statusByReplica, persistedDeleting, now)
			if err != nil {
				return err
			}
			requeueAfter = mergeMinRequeue(requeueAfter, groupRequeue)
			if len(groupPending) > 0 {
				pendingByGroup[worker.GroupName] = groupPending
			}
			if plan != nil {
				birthPlans = append(birthPlans, *plan)
			}
			continue
		}

		// 2c. NumOfHosts <= 1 while RayMultiHostIndexing is enabled: drain leftover multi-host
		// entries or labeled multi-host Pods (e.g., NumOfHosts mutated 4 -> 1) before single-host
		// reconcile. When RayMultiHostIndexing is disabled (emergency rollback true -> false), skip
		// draining so live labeled multi-host Pods are preserved.
		if mhiEnabled {
			draining, drainRequeue, err := r.drainMultiHostBeforeSingleHost(ctx, instance, &worker, workerPods, statusByReplica, persistedDeleting, now)
			if err != nil {
				return err
			}
			requeueAfter = mergeMinRequeue(requeueAfter, drainRequeue)
			if draining {
				continue
			}
		}

		// 2d. Standard single-host (or RayMultiHostIndexing=false) worker group reconciliation.
		if err := r.reconcileSingleHostWorkerGroup(ctx, instance, worker, workerPods, false); err != nil {
			if !errstd.Is(err, utils.ErrFailedCreateWorkerPod) {
				return err
			}
			errs = append(errs, err)
		}
	}

	// 3. Phase A2: Birth new Provisioning replicas across active multi-host groups using accurate
	// post-seal / post-eviction / post-removed-group cluster-wide Provisioning counts.
	if len(birthPlans) > 0 {
		birthRequeue, err := r.reconcileMultiHostBirthsPhaseA2(ctx, instance, allPods, birthPlans, statusByReplica, now)
		if err != nil {
			return err
		}
		requeueAfter = mergeMinRequeue(requeueAfter, birthRequeue)
	}

	// 4. Phase B: Fair-share B=64 / W=16 Pod creation across persisted Provisioning replicas.
	var phaseBErr error
	if len(pendingByGroup) > 0 {
		phaseBRequeue, err := r.executeMultiHostPodCreatePhaseB(ctx, instance, pendingByGroup, statusByReplica)
		if err != nil {
			phaseBErr = err
		}
		requeueAfter = mergeMinRequeue(requeueAfter, phaseBRequeue)
	}

	if phaseBErr != nil {
		if len(errs) == 0 {
			return phaseBErr
		}
		errs = append(errs, phaseBErr)
	}
	return errstd.Join(errs...)
}

// reconcileMultiHostGroupPhaseA1 evaluates existing tracked replicas and untracked labeled Pods
// for one multi-host worker group, handling Deleting drain, adoption, Active/Provisioning health &
// sealing, stall detection, WorkersToDelete, static scale-down, and collecting Phase B queues.
func (r *RayClusterReconciler) reconcileMultiHostGroupPhaseA1(
	ctx context.Context,
	instance *rayv1.RayCluster,
	worker *rayv1.WorkerGroupSpec,
	workerPods []corev1.Pod,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	persistedDeleting sets.Set[string],
	now time.Time,
) (*multiHostGroupPlan, []*pendingReplicaCreate, time.Duration, error) {
	key := client.ObjectKeyFromObject(instance)

	numExpectedWorkerPods := int(utils.GetWorkerGroupDesiredReplicas(*worker))
	if numExpectedWorkerPods%int(worker.NumOfHosts) != 0 {
		return nil, nil, 0, fmt.Errorf("desired worker pods (%d) is not a multiple of NumOfHosts (%d) for group %s",
			numExpectedWorkerPods, worker.NumOfHosts, worker.GroupName)
	}
	numExpectedReplicas := numExpectedWorkerPods / int(worker.NumOfHosts)

	// Reset group backoff on per-group spec digest change or when desired replicas drop to 0,
	// and clear any prior legacy unlabeled-Pod warning dedup flag.
	digest := workerGroupSpecDigest(worker)
	r.multiHostMu.Lock()
	state := r.getOrInitClusterStateLocked(key, instance.UID)
	g := getOrInitGroupStateLocked(state, worker.GroupName, digest)
	g.unlabeledEventEmitted = false
	if g.specDigest != digest {
		resetGroupHardBackoffLocked(g)
		resetGroupThrashBackoffLocked(g, true)
		g.specDigest = digest
	}
	if numExpectedReplicas == 0 {
		resetGroupHardBackoffLocked(g)
		resetGroupThrashBackoffLocked(g, true)
	}
	r.multiHostMu.Unlock()

	podsByReplica := make(map[string][]corev1.Pod)
	podNameToReplica := make(map[string]string, len(workerPods))
	for _, pod := range workerPods {
		if repName := pod.Labels[utils.RayWorkerReplicaNameKey]; repName != "" {
			podsByReplica[repName] = append(podsByReplica[repName], pod)
			podNameToReplica[pod.Name] = repName
		}
	}

	workersToDeleteReplicas := sets.New[string]()
	for _, podName := range worker.ScaleStrategy.WorkersToDelete {
		if repName, ok := podNameToReplica[podName]; ok {
			workersToDeleteReplicas.Insert(repName)
		}
	}

	requeueAfter := r.adoptUntrackedReplicas(ctx, worker, podsByReplica, workersToDeleteReplicas, statusByReplica, now)

	// Evaluate all tracked entries for this group in canonical order.
	groupEntries := sortedGroupEntries(statusByReplica, worker.GroupName)
	sealedActiveInGroup := false
	newFaultCount := 0
	var pendingCreates []*pendingReplicaCreate

	for _, entry := range groupEntries {
		pending, sealed, faulted, waitDur, err := r.reconcileTrackedReplica(
			ctx, instance, worker, entry, podsByReplica[entry.ReplicaName], workersToDeleteReplicas, statusByReplica, persistedDeleting, now,
		)
		if err != nil {
			return nil, nil, 0, err
		}
		requeueAfter = mergeMinRequeue(requeueAfter, waitDur)
		if sealed {
			sealedActiveInGroup = true
		}
		if faulted {
			newFaultCount++
		}
		if pending != nil {
			pendingCreates = append(pendingCreates, pending)
		}
	}

	r.updateGroupFaultsAndThrash(instance, worker, digest, numExpectedReplicas, sealedActiveInGroup, newFaultCount, now)

	evictRequeue, filteredPending := evictExcessReplicas(instance, worker, numExpectedReplicas, statusByReplica, pendingCreates)
	requeueAfter = mergeMinRequeue(requeueAfter, evictRequeue)

	plan := &multiHostGroupPlan{
		worker:              *worker.DeepCopy(),
		workerPods:          workerPods,
		numExpectedReplicas: numExpectedReplicas,
	}
	return plan, filteredPending, requeueAfter, nil
}

// adoptUntrackedReplicas adopts labeled Pods that are not yet present in MultiHostReplicaStatuses
// (e.g., upgrade from an existing RayMultiHostIndexing=true cluster with empty Status).
func (r *RayClusterReconciler) adoptUntrackedReplicas(
	ctx context.Context,
	worker *rayv1.WorkerGroupSpec,
	podsByReplica map[string][]corev1.Pod,
	workersToDeleteReplicas sets.Set[string],
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	now time.Time,
) time.Duration {
	usedIndices := make(map[int32]bool)
	for _, entry := range statusByReplica {
		if entry.GroupName == worker.GroupName {
			usedIndices[entry.ReplicaIndex] = true
		}
	}
	var untrackedReplicas []string
	for repName := range podsByReplica {
		if _, exists := statusByReplica[repName]; !exists {
			untrackedReplicas = append(untrackedReplicas, repName)
		}
	}
	if len(untrackedReplicas) == 0 {
		return 0
	}

	type adoptionCandidate struct {
		replicaName string
		insp        replicaPodInspection
	}
	candidates := make([]adoptionCandidate, 0, len(untrackedReplicas))
	for _, repName := range untrackedReplicas {
		candidates = append(candidates, adoptionCandidate{
			replicaName: repName,
			insp:        r.inspectReplicaPods(ctx, podsByReplica[repName], worker.NumOfHosts, worker),
		})
	}
	slices.SortFunc(candidates, func(a, b adoptionCandidate) int {
		idxA, idxB := int32(math.MaxInt32), int32(math.MaxInt32)
		if a.insp.hasValidReplicaIndex {
			idxA = a.insp.parsedReplicaIndex
		}
		if b.insp.hasValidReplicaIndex {
			idxB = b.insp.parsedReplicaIndex
		}
		return cmp.Or(cmp.Compare(idxA, idxB), cmp.Compare(a.replicaName, b.replicaName))
	})

	var requeueAfter time.Duration
	for _, cand := range candidates {
		isHealthyComplete := cand.insp.hasValidReplicaIndex &&
			!usedIndices[cand.insp.parsedReplicaIndex] &&
			len(cand.insp.livePods) == int(worker.NumOfHosts) &&
			len(cand.insp.terminatingPods) == 0 &&
			!cand.insp.hasInvalidOrDuplicateHost &&
			!cand.insp.hasUnhealthyPod &&
			!workersToDeleteReplicas.Has(cand.replicaName)

		phase := rayv1.MultiHostReplicaDeleting
		if isHealthyComplete {
			phase = rayv1.MultiHostReplicaActive
			usedIndices[cand.insp.parsedReplicaIndex] = true
		} else {
			requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
		}
		statusByReplica[cand.replicaName] = buildAdoptedReplicaStatus(
			worker.GroupName, cand.replicaName, cand.insp, phase, worker.NumOfHosts, now,
		)
	}
	return requeueAfter
}

func (r *RayClusterReconciler) reconcileTrackedReplica(
	ctx context.Context,
	instance *rayv1.RayCluster,
	worker *rayv1.WorkerGroupSpec,
	entry rayv1.MultiHostReplicaStatus,
	repPods []corev1.Pod,
	workersToDeleteReplicas sets.Set[string],
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	persistedDeleting sets.Set[string],
	now time.Time,
) (pending *pendingReplicaCreate, sealed bool, faulted bool, requeueAfter time.Duration, err error) {
	logger := ctrl.LoggerFrom(ctx)
	key := client.ObjectKeyFromObject(instance)

	switch entry.Phase {
	case rayv1.MultiHostReplicaDeleting:
		if !persistedDeleting.Has(entry.ReplicaName) {
			// Adopted as Deleting in this pass; wait for Pass 2 before DeleteAllOf.
			return nil, false, false, chunkFastRequeueDelay, nil
		}
		pruned, waitDur, err := r.drainDeletingReplica(ctx, instance, entry, repPods, now)
		if err != nil {
			return nil, false, false, 0, err
		}
		if pruned {
			delete(statusByReplica, entry.ReplicaName)
		}
		return nil, false, false, waitDur, nil

	case rayv1.MultiHostReplicaActive:
		if len(repPods) == 0 {
			delete(statusByReplica, entry.ReplicaName)
			r.multiHostMu.Lock()
			if cur := r.multiHostStates[key]; cur != nil && cur.uid == instance.UID {
				delete(cur.replicas, entry.ReplicaName)
			}
			r.multiHostMu.Unlock()
			// Unexpected total-loss (e.g., simultaneous multi-host TPU slice preemption) counts as a fault
			// unless NumOfHosts changed.
			return nil, false, entry.ExpectedHosts == worker.NumOfHosts, 0, nil
		}
		insp := r.inspectReplicaPods(ctx, repPods, entry.ExpectedHosts, worker)
		switch {
		case entry.ExpectedHosts != worker.NumOfHosts:
			logger.Info("NumOfHosts changed for Active multi-host replica; staging Deleting",
				"group", worker.GroupName, "replica", entry.ReplicaName, "expectedHosts", entry.ExpectedHosts, "newNumOfHosts", worker.NumOfHosts)
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			return nil, false, false, chunkFastRequeueDelay, nil
		case workersToDeleteReplicas.Has(entry.ReplicaName):
			logger.Info("WorkersToDelete matched Active multi-host replica; staging Deleting",
				"group", worker.GroupName, "replica", entry.ReplicaName)
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			return nil, false, false, chunkFastRequeueDelay, nil
		case len(insp.livePods) != int(entry.ExpectedHosts) || len(insp.terminatingPods) > 0 || insp.hasInvalidOrDuplicateHost || insp.hasUnhealthyPod:
			logger.Info("Fault detected in Active multi-host replica; staging Deleting",
				"group", worker.GroupName, "replica", entry.ReplicaName,
				"livePods", len(insp.livePods), "expectedHosts", entry.ExpectedHosts,
				"terminatingPods", len(insp.terminatingPods), "invalidHost", insp.hasInvalidOrDuplicateHost,
				"unhealthy", insp.hasUnhealthyPod, "reason", insp.unhealthyReason)
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			return nil, false, true, chunkFastRequeueDelay, nil
		}
		return nil, false, false, 0, nil

	case rayv1.MultiHostReplicaProvisioning:
		insp := r.inspectReplicaPods(ctx, repPods, entry.ExpectedHosts, worker)

		// Prune observed and expired inFlightCreates under lock.
		r.multiHostMu.Lock()
		if cur := r.multiHostStates[key]; cur != nil && cur.uid == instance.UID {
			if rep := cur.replicas[entry.ReplicaName]; rep != nil && len(rep.inFlightCreates) > 0 {
				for hostIdx := range insp.observedHostIndices {
					delete(rep.inFlightCreates, hostIdx)
				}
				for hostIdx, ts := range rep.inFlightCreates {
					if now.Sub(ts) >= inFlightCreateTTL {
						delete(rep.inFlightCreates, hostIdx)
					}
				}
			}
		}
		r.multiHostMu.Unlock()

		switch {
		case entry.ExpectedHosts != worker.NumOfHosts:
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			return nil, false, false, chunkFastRequeueDelay, nil
		case workersToDeleteReplicas.Has(entry.ReplicaName):
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			return nil, false, false, chunkFastRequeueDelay, nil
		case len(insp.terminatingPods) > 0 || insp.hasInvalidOrDuplicateHost || insp.hasUnhealthyPod:
			logger.Info("Unhealthy or terminating Pod in Provisioning multi-host replica; staging Deleting",
				"group", worker.GroupName, "replica", entry.ReplicaName,
				"terminatingPods", len(insp.terminatingPods), "invalidHost", insp.hasInvalidOrDuplicateHost,
				"unhealthy", insp.hasUnhealthyPod, "reason", insp.unhealthyReason)
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			return nil, false, insp.hasUnhealthyPod, chunkFastRequeueDelay, nil
		case len(insp.livePods) == int(entry.ExpectedHosts):
			logger.Info("Sealing Provisioning multi-host replica to Active",
				"group", worker.GroupName, "replica", entry.ReplicaName, "hosts", entry.ExpectedHosts)
			entry.Phase = rayv1.MultiHostReplicaActive
			statusByReplica[entry.ReplicaName] = entry
			r.multiHostMu.Lock()
			if cur := r.multiHostStates[key]; cur != nil && cur.uid == instance.UID {
				if rep := cur.replicas[entry.ReplicaName]; rep != nil {
					clear(rep.inFlightCreates)
				}
			}
			r.multiHostMu.Unlock()
			return nil, true, false, 0, nil
		default:
			// Zero-write stall detection: max(entry.StartTime, newestLivePod.CreationTimestamp).
			var lastProgress time.Time
			if entry.StartTime != nil {
				lastProgress = entry.StartTime.Time
			}
			if !insp.newestLivePodCreation.IsZero() && insp.newestLivePodCreation.After(lastProgress) {
				lastProgress = insp.newestLivePodCreation
			}
			if !lastProgress.IsZero() && now.Sub(lastProgress) > provisioningStallTimeout {
				logger.Info("Provisioning multi-host replica stalled; staging Deleting",
					"group", worker.GroupName, "replica", entry.ReplicaName, "lastProgress", lastProgress)
				entry.Phase = rayv1.MultiHostReplicaDeleting
				statusByReplica[entry.ReplicaName] = entry
				r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.MultiHostReplicaProvisioningStalled), string(utils.ReconcileAction),
					"Multi-host replica %s in group %s of RayCluster %s/%s stalled during provisioning for over %s; staging deletion",
					entry.ReplicaName, worker.GroupName, instance.Namespace, instance.Name, provisioningStallTimeout)
				return nil, false, true, chunkFastRequeueDelay, nil
			}

			// Determine missing hosts not suppressed by unexpired inFlightCreates.
			var creatableHosts []int
			var minInFlightRemaining time.Duration
			r.multiHostMu.Lock()
			var inFlight map[int]time.Time
			if cur := r.multiHostStates[key]; cur != nil && cur.uid == instance.UID {
				if rep := cur.replicas[entry.ReplicaName]; rep != nil {
					inFlight = rep.inFlightCreates
				}
			}
			for hostIdx := range int(entry.ExpectedHosts) {
				if insp.liveHostIndices[hostIdx] {
					continue
				}
				if ts, ok := inFlight[hostIdx]; ok && now.Sub(ts) < inFlightCreateTTL {
					rem := inFlightCreateTTL - now.Sub(ts)
					minInFlightRemaining = mergeMinRequeue(minInFlightRemaining, rem)
					continue
				}
				creatableHosts = append(creatableHosts, hostIdx)
			}
			r.multiHostMu.Unlock()

			if len(creatableHosts) > 0 {
				pending = &pendingReplicaCreate{
					groupName:    worker.GroupName,
					replicaName:  entry.ReplicaName,
					replicaIndex: entry.ReplicaIndex,
					worker:       *worker.DeepCopy(),
					missingHosts: creatableHosts,
				}
			}
			if minInFlightRemaining > 0 {
				requeueAfter = max(chunkFastRequeueDelay, minInFlightRemaining)
			}
			return pending, false, false, requeueAfter, nil
		}
	}

	return nil, false, false, 0, nil
}

func (r *RayClusterReconciler) updateGroupFaultsAndThrash(
	instance *rayv1.RayCluster,
	worker *rayv1.WorkerGroupSpec,
	specDigest string,
	numExpectedReplicas int,
	sealedActiveInGroup bool,
	newFaultCount int,
	now time.Time,
) {
	if !sealedActiveInGroup && newFaultCount == 0 {
		return
	}
	key := client.ObjectKeyFromObject(instance)
	var thrashEventBackoff time.Duration
	var thrashRecentCount int
	var thrashThreshold int

	r.multiHostMu.Lock()
	cur := r.getOrInitClusterStateLocked(key, instance.UID)
	grp := getOrInitGroupStateLocked(cur, worker.GroupName, specDigest)
	if sealedActiveInGroup {
		resetGroupHardBackoffLocked(grp)
		resetGroupThrashBackoffLocked(grp, false)
	}
	if newFaultCount > 0 {
		cutoff := now.Add(-thrashFaultWindow)
		pruned := grp.recentFaults[:0]
		for _, ts := range grp.recentFaults {
			if !ts.Before(cutoff) {
				pruned = append(pruned, ts)
			}
		}
		for range newFaultCount {
			pruned = append(pruned, now)
		}
		grp.recentFaults = pruned
		thrashThreshold = max(minThrashFaultThreshold, numExpectedReplicas)
		if len(grp.recentFaults) > thrashThreshold {
			grp.thrashAttempts++
			thrashEventBackoff = computeMultiHostBackoff(grp.thrashAttempts)
			grp.thrashNextRetryAt = now.Add(thrashEventBackoff)
			thrashRecentCount = len(grp.recentFaults)
		}
	}
	r.multiHostMu.Unlock()

	if thrashEventBackoff > 0 {
		r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, string(utils.MultiHostReplicaThrashing), string(utils.ReconcileAction),
			"Worker group %s in RayCluster %s/%s recorded %d multi-host replica faults in %s (threshold %d); backing off new replica births for %s",
			worker.GroupName, instance.Namespace, instance.Name, thrashRecentCount, thrashFaultWindow, thrashThreshold, thrashEventBackoff)
	}
}

// evictExcessReplicas performs static scale-down using split accounting (nonDeleting = Active + Provisioning),
// evicting Provisioning first (descending ReplicaIndex) then Active (descending ReplicaIndex, preserving index 0).
func evictExcessReplicas(
	instance *rayv1.RayCluster,
	worker *rayv1.WorkerGroupSpec,
	numExpectedReplicas int,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	pendingCreates []*pendingReplicaCreate,
) (time.Duration, []*pendingReplicaCreate) {
	var provList, activeList []rayv1.MultiHostReplicaStatus
	for _, entry := range statusByReplica {
		if entry.GroupName != worker.GroupName {
			continue
		}
		switch entry.Phase {
		case rayv1.MultiHostReplicaProvisioning:
			provList = append(provList, entry)
		case rayv1.MultiHostReplicaActive:
			activeList = append(activeList, entry)
		}
	}
	nonDeletingReplicas := len(provList) + len(activeList)
	replicasToRemove := nonDeletingReplicas - numExpectedReplicas
	if replicasToRemove <= 0 || !isRandomPodDeleteEnabled(&instance.Spec) {
		return 0, pendingCreates
	}

	sortDesc := func(a, b rayv1.MultiHostReplicaStatus) int {
		return cmp.Or(cmp.Compare(b.ReplicaIndex, a.ReplicaIndex), cmp.Compare(b.ReplicaName, a.ReplicaName))
	}
	slices.SortFunc(provList, sortDesc)
	slices.SortFunc(activeList, sortDesc)
	evictOrder := append(provList, activeList...)
	evicted := sets.New[string]()
	var requeueAfter time.Duration
	for i := range min(replicasToRemove, len(evictOrder)) {
		target := evictOrder[i]
		target.Phase = rayv1.MultiHostReplicaDeleting
		statusByReplica[target.ReplicaName] = target
		evicted.Insert(target.ReplicaName)
		requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
	}
	if len(evicted) > 0 && len(pendingCreates) > 0 {
		filtered := pendingCreates[:0]
		for _, p := range pendingCreates {
			if !evicted.Has(p.replicaName) {
				filtered = append(filtered, p)
			}
		}
		pendingCreates = filtered
	}
	return requeueAfter, pendingCreates
}

// reconcileMultiHostBirthsPhaseA2 stages new Provisioning replicas (Pass 1, 50ms requeue, no Pod
// creation) round-robin across active multi-host groups within per-group (2, or 1 while hardAttempts > 0)
// and cluster-wide (8) provisioning caps, respecting Tier-2 and thrash backoff deadlines and mTLS readiness.
func (r *RayClusterReconciler) reconcileMultiHostBirthsPhaseA2(
	ctx context.Context,
	instance *rayv1.RayCluster,
	allPods *corev1.PodList,
	plans []multiHostGroupPlan,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	now time.Time,
) (time.Duration, error) {
	logger := ctrl.LoggerFrom(ctx)
	key := client.ObjectKeyFromObject(instance)

	totalClusterProvisioning := 0
	usedReplicaNames := sets.New[string]()
	for repName, entry := range statusByReplica {
		usedReplicaNames.Insert(repName)
		if entry.Phase == rayv1.MultiHostReplicaProvisioning {
			totalClusterProvisioning++
		}
	}
	if allPods != nil {
		for i := range allPods.Items {
			if repName := allPods.Items[i].Labels[utils.RayWorkerReplicaNameKey]; repName != "" {
				usedReplicaNames.Insert(repName)
			}
		}
	}

	type groupBirthSlot struct {
		worker          rayv1.WorkerGroupSpec
		remainingBirths int
		usedIndices     map[int32]bool
		nextIdx         int32
	}

	var requeueAfter time.Duration
	eligibleGroups := make([]*groupBirthSlot, 0, len(plans))

	for _, plan := range plans {
		worker := plan.worker
		occupiedReplicas := 0
		groupProvisioning := 0
		usedIndices := make(map[int32]bool)

		for _, entry := range statusByReplica {
			if entry.GroupName != worker.GroupName {
				continue
			}
			occupiedReplicas++
			if entry.Phase == rayv1.MultiHostReplicaProvisioning {
				groupProvisioning++
			}
			if entry.ReplicaIndex >= 0 {
				usedIndices[entry.ReplicaIndex] = true
			}
		}
		for i := range plan.workerPods {
			if idxStr, ok := plan.workerPods[i].Labels[utils.RayWorkerReplicaIndexKey]; ok {
				if parsed, err := strconv.ParseInt(idxStr, 10, 32); err == nil && parsed >= 0 {
					usedIndices[utils.SafeInt64ToInt32(parsed)] = true
				}
			}
		}

		replicasToCreate := plan.numExpectedReplicas - occupiedReplicas
		if replicasToCreate <= 0 {
			continue
		}

		r.multiHostMu.Lock()
		cur := r.getOrInitClusterStateLocked(key, instance.UID)
		grp := getOrInitGroupStateLocked(cur, worker.GroupName, workerGroupSpecDigest(&worker))
		hardNextRetryAt := grp.hardNextRetryAt
		thrashNextRetryAt := grp.thrashNextRetryAt
		hardAttempts := grp.hardAttempts
		r.multiHostMu.Unlock()

		hardBackedOff := !hardNextRetryAt.IsZero() && now.Before(hardNextRetryAt)
		thrashBackedOff := !thrashNextRetryAt.IsZero() && now.Before(thrashNextRetryAt)
		if hardBackedOff || thrashBackedOff {
			var waitUntil time.Time
			if hardBackedOff && hardNextRetryAt.After(waitUntil) {
				waitUntil = hardNextRetryAt
			}
			if thrashBackedOff && thrashNextRetryAt.After(waitUntil) {
				waitUntil = thrashNextRetryAt
			}
			requeueAfter = mergeMinRequeue(requeueAfter, max(chunkFastRequeueDelay, waitUntil.Sub(now)))
			continue
		}

		effectiveMaxPerGroup := maxConcurrentProvisioningPerGroup
		if hardAttempts > 0 {
			effectiveMaxPerGroup = 1
		}
		groupSlots := effectiveMaxPerGroup - groupProvisioning
		remaining := min(replicasToCreate, groupSlots)
		if remaining <= 0 {
			continue
		}
		eligibleGroups = append(eligibleGroups, &groupBirthSlot{
			worker:          worker,
			remainingBirths: remaining,
			usedIndices:     usedIndices,
		})
	}

	if len(eligibleGroups) == 0 || totalClusterProvisioning >= maxConcurrentProvisioningPerCluster {
		return requeueAfter, nil
	}

	if utils.IsTLSEnabled(&instance.Spec) {
		if err := r.checkMTLSSecretsReady(ctx, instance); err != nil {
			logger.Info("mTLS secrets not ready, requeuing before multi-host replica birth", "error", err.Error())
			return 0, fmt.Errorf("mTLS secrets not ready: %w", err)
		}
	}

	// Fair-share round-robin: birth 1 replica per eligible group per round up to each group's
	// effectiveMaxPerGroup and the cluster-wide maxConcurrentProvisioningPerCluster cap.
	for totalClusterProvisioning < maxConcurrentProvisioningPerCluster {
		birthedAny := false
		for _, slot := range eligibleGroups {
			if totalClusterProvisioning >= maxConcurrentProvisioningPerCluster {
				break
			}
			if slot.remainingBirths <= 0 {
				continue
			}
			for slot.usedIndices[slot.nextIdx] {
				slot.nextIdx++
			}
			slot.usedIndices[slot.nextIdx] = true
			replicaName := generateUniqueReplicaGroupName(slot.worker.GroupName, usedReplicaNames)
			statusByReplica[replicaName] = rayv1.MultiHostReplicaStatus{
				GroupName:     slot.worker.GroupName,
				ReplicaName:   replicaName,
				ReplicaIndex:  slot.nextIdx,
				Phase:         rayv1.MultiHostReplicaProvisioning,
				ExpectedHosts: slot.worker.NumOfHosts,
				StartTime:     newMultiHostStartTime(now),
			}
			slot.remainingBirths--
			totalClusterProvisioning++
			birthedAny = true
			requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
			logger.Info("Pass 1: staged new Provisioning multi-host replica",
				"group", slot.worker.GroupName, "replica", replicaName, "replicaIndex", slot.nextIdx, "expectedHosts", slot.worker.NumOfHosts)
		}
		if !birthedAny {
			break
		}
	}

	return requeueAfter, nil
}
