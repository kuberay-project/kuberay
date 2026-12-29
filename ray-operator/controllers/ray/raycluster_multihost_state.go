package ray

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	errstd "errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

const (
	maxPodCreatesPerReconcile           = 64
	chunkCreateConcurrency              = 16
	maxConcurrentProvisioningPerGroup   = 2
	maxConcurrentProvisioningPerCluster = 8
	chunkFastRequeueDelay               = 50 * time.Millisecond
	chunkTransientRequeueDelay          = 200 * time.Millisecond
	provisioningStallTimeout            = 2 * time.Minute
	inFlightCreateTTL                   = 15 * time.Second
	deleteAllOfCooldown                 = 3 * time.Second
	thrashFaultWindow                   = 5 * time.Minute
	minThrashFaultThreshold             = 3
	maxReplicaNameRetries               = 16
)

type deleteCooldownScope int

const (
	deleteScopeCluster deleteCooldownScope = iota
	deleteScopeGroup
	deleteScopeReplica
)

type clusterMultiHostState struct {
	uid                    types.UID
	statusBarrierRV        string
	schemaPruningDetected  bool
	lastClusterDeleteAllOf time.Time
	replicas               map[string]*replicaEphemeral
	groups                 map[string]*groupBackoffState
}

type replicaEphemeral struct {
	inFlightCreates     map[int]time.Time
	lastCreateAttemptAt time.Time
	lastDeleteAllOf     time.Time
}

type groupBackoffState struct {
	// Tier-2 hard rejection backoff (birthing only).
	hardReason      string
	hardMessage     string
	hardNextRetryAt time.Time
	hardAttempts    int

	// Scaled fault-only thrash guard (birthing only).
	thrashNextRetryAt time.Time
	thrashAttempts    int
	recentFaults      []time.Time

	specDigest            string
	unlabeledEventEmitted bool
	lastDeleteAllOf       time.Time
}

func (r *RayClusterReconciler) now() time.Time {
	if r.nowFunc != nil {
		return r.nowFunc()
	}
	return time.Now()
}

func newMultiHostStartTime(t time.Time) *metav1.Time {
	return new(metav1.NewTime(t.UTC().Truncate(time.Second)))
}

// workerGroupSpecDigest computes a stable per-group spec digest over Template, NumOfHosts,
// Replicas, MinReplicas, and MaxReplicas (excluding WorkersToDelete) so unrelated group
// autoscaling updates do not reset another group's backoff state.
func workerGroupSpecDigest(worker *rayv1.WorkerGroupSpec) string {
	payload := struct {
		Template    corev1.PodTemplateSpec `json:"template"`
		NumOfHosts  int32                  `json:"numOfHosts"`
		Replicas    *int32                 `json:"replicas,omitempty"`
		MinReplicas *int32                 `json:"minReplicas,omitempty"`
		MaxReplicas *int32                 `json:"maxReplicas,omitempty"`
	}{
		Template:    worker.Template,
		NumOfHosts:  worker.NumOfHosts,
		Replicas:    worker.Replicas,
		MinReplicas: worker.MinReplicas,
		MaxReplicas: worker.MaxReplicas,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Sprintf("%s:%d", worker.GroupName, worker.NumOfHosts)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

func (r *RayClusterReconciler) getOrInitClusterStateLocked(key types.NamespacedName, uid types.UID) *clusterMultiHostState {
	if r.multiHostStates == nil {
		r.multiHostStates = make(map[types.NamespacedName]*clusterMultiHostState)
	}
	state := r.multiHostStates[key]
	if state == nil || state.uid != uid {
		state = &clusterMultiHostState{
			uid:      uid,
			replicas: make(map[string]*replicaEphemeral),
			groups:   make(map[string]*groupBackoffState),
		}
		r.multiHostStates[key] = state
	}
	return state
}

func getOrInitReplicaStateLocked(state *clusterMultiHostState, replicaName string) *replicaEphemeral {
	if state.replicas == nil {
		state.replicas = make(map[string]*replicaEphemeral)
	}
	rep := state.replicas[replicaName]
	if rep == nil {
		rep = &replicaEphemeral{
			inFlightCreates: make(map[int]time.Time),
		}
		state.replicas[replicaName] = rep
	} else if rep.inFlightCreates == nil {
		rep.inFlightCreates = make(map[int]time.Time)
	}
	return rep
}

func getOrInitGroupStateLocked(state *clusterMultiHostState, groupName, specDigest string) *groupBackoffState {
	if state.groups == nil {
		state.groups = make(map[string]*groupBackoffState)
	}
	g := state.groups[groupName]
	if g == nil {
		g = &groupBackoffState{
			specDigest: specDigest,
		}
		state.groups[groupName] = g
	}
	return g
}

func (r *RayClusterReconciler) deleteClusterMultiHostState(key types.NamespacedName) {
	r.multiHostMu.Lock()
	defer r.multiHostMu.Unlock()
	delete(r.multiHostStates, key)
}

func resetGroupHardBackoffLocked(g *groupBackoffState) {
	g.hardReason = ""
	g.hardMessage = ""
	g.hardNextRetryAt = time.Time{}
	g.hardAttempts = 0
}

func resetGroupThrashBackoffLocked(g *groupBackoffState, clearFaults bool) {
	g.thrashNextRetryAt = time.Time{}
	g.thrashAttempts = 0
	if clearFaults {
		g.recentFaults = nil
	}
}

func (r *RayClusterReconciler) resetAllGroupBackoffs(instance *rayv1.RayCluster) {
	key := client.ObjectKeyFromObject(instance)
	r.multiHostMu.Lock()
	defer r.multiHostMu.Unlock()
	state := r.multiHostStates[key]
	if state == nil || state.uid != instance.UID {
		return
	}
	for _, g := range state.groups {
		resetGroupHardBackoffLocked(g)
		resetGroupThrashBackoffLocked(g, true)
	}
}

func computeMultiHostBackoff(attempts int) time.Duration {
	switch {
	case attempts <= 1:
		return 30 * time.Second
	case attempts == 2:
		return time.Minute
	case attempts == 3:
		return 2 * time.Minute
	default:
		return 5 * time.Minute
	}
}

func mergeMinRequeue(current, candidate time.Duration) time.Duration {
	if candidate <= 0 {
		return current
	}
	if current <= 0 || candidate < current {
		return candidate
	}
	return current
}

func compareResourceVersions(a, b string) (int, bool) {
	na, errA := strconv.ParseUint(a, 10, 64)
	nb, errB := strconv.ParseUint(b, 10, 64)
	if errA != nil || errB != nil {
		return 0, false
	}
	return cmp.Compare(na, nb), true
}

func normalizeMultiHostReplicaStatuses(statuses []rayv1.MultiHostReplicaStatus) []rayv1.MultiHostReplicaStatus {
	if len(statuses) == 0 {
		return nil
	}
	out := slices.Clone(statuses)
	utils.SortMultiHostReplicaStatuses(out)
	return out
}

func buildNormalizedStatuses(statusByReplica map[string]rayv1.MultiHostReplicaStatus) []rayv1.MultiHostReplicaStatus {
	if len(statusByReplica) == 0 {
		return nil
	}
	out := make([]rayv1.MultiHostReplicaStatus, 0, len(statusByReplica))
	for _, entry := range statusByReplica {
		out = append(out, entry)
	}
	return normalizeMultiHostReplicaStatuses(out)
}

func sortedGroupEntries(statusByReplica map[string]rayv1.MultiHostReplicaStatus, groupName string) []rayv1.MultiHostReplicaStatus {
	var entries []rayv1.MultiHostReplicaStatus
	for _, entry := range statusByReplica {
		if entry.GroupName == groupName {
			entries = append(entries, entry)
		}
	}
	utils.SortMultiHostReplicaStatuses(entries)
	return entries
}

// stageEntriesDeleting marks any entry in entries that is not already in persistedDeleting as
// MultiHostReplicaDeleting inside statusByReplica, returning true if at least one entry was staged.
func stageEntriesDeleting(
	entries []rayv1.MultiHostReplicaStatus,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
	persistedDeleting sets.Set[string],
) bool {
	staged := false
	for _, entry := range entries {
		if !persistedDeleting.Has(entry.ReplicaName) {
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[entry.ReplicaName] = entry
			staged = true
		}
	}
	return staged
}

// effectiveLastDeleteAllOfLocked returns max(cluster, group, replica) DeleteAllOf timestamps
// so cluster-wide and group-wide cooldowns are honored across all narrower teardown paths.
func effectiveLastDeleteAllOfLocked(state *clusterMultiHostState, groupName, replicaName string) time.Time {
	if state == nil {
		return time.Time{}
	}
	last := state.lastClusterDeleteAllOf
	if groupName != "" {
		if g := state.groups[groupName]; g != nil && g.lastDeleteAllOf.After(last) {
			last = g.lastDeleteAllOf
		}
	}
	if replicaName != "" {
		if rep := state.replicas[replicaName]; rep != nil && rep.lastDeleteAllOf.After(last) {
			last = rep.lastDeleteAllOf
		}
	}
	return last
}

// deleteAllOfWithCooldown issues DeleteAllOf with DeletePropagationBackground if the 3s cooldown
// has elapsed relative to effectiveLastDeleteAllOfLocked, recording the timestamp at scope.
// Returns (deleted, waitDur, err).
func (r *RayClusterReconciler) deleteAllOfWithCooldown(
	ctx context.Context,
	instance *rayv1.RayCluster,
	filters common.AssociationOptions,
	scope deleteCooldownScope,
	groupName string,
	replicaName string,
	specDigest string,
	now time.Time,
) (bool, time.Duration, error) {
	key := client.ObjectKeyFromObject(instance)

	r.multiHostMu.Lock()
	var lastDelete time.Time
	if state := r.multiHostStates[key]; state != nil && state.uid == instance.UID {
		switch scope {
		case deleteScopeCluster:
			lastDelete = effectiveLastDeleteAllOfLocked(state, "", "")
		case deleteScopeGroup:
			lastDelete = effectiveLastDeleteAllOfLocked(state, groupName, "")
		case deleteScopeReplica:
			lastDelete = effectiveLastDeleteAllOfLocked(state, groupName, replicaName)
		}
	}
	r.multiHostMu.Unlock()

	elapsed := now.Sub(lastDelete)
	if !lastDelete.IsZero() && elapsed < deleteAllOfCooldown {
		return false, max(chunkFastRequeueDelay, deleteAllOfCooldown-elapsed), nil
	}

	deleteOpts := append(filters.ToDeleteOptions(), client.PropagationPolicy(metav1.DeletePropagationBackground))
	if err := r.DeleteAllOf(ctx, &corev1.Pod{}, deleteOpts...); err != nil {
		return false, 0, err
	}

	r.multiHostMu.Lock()
	state := r.getOrInitClusterStateLocked(key, instance.UID)
	switch scope {
	case deleteScopeCluster:
		state.lastClusterDeleteAllOf = now
	case deleteScopeGroup:
		g := getOrInitGroupStateLocked(state, groupName, specDigest)
		g.lastDeleteAllOf = now
	case deleteScopeReplica:
		rep := getOrInitReplicaStateLocked(state, replicaName)
		rep.lastDeleteAllOf = now
	}
	r.multiHostMu.Unlock()
	return true, 0, nil
}

// applyMultiHostStatusRVBarrier enforces causal read-your-writes consistency for MultiHostReplicaStatuses
// at the top of rayClusterReconcile, before setDefaults, spec validation, and DeepCopy.
// Returns (result, handled, err). When handled is true, rayClusterReconcile must return (result, err).
func (r *RayClusterReconciler) applyMultiHostStatusRVBarrier(ctx context.Context, instance *rayv1.RayCluster) (ctrl.Result, bool, error) {
	key := client.ObjectKeyFromObject(instance)
	cachedRV := instance.ResourceVersion

	r.multiHostMu.Lock()
	state := r.multiHostStates[key]
	if state == nil {
		r.multiHostMu.Unlock()
		return ctrl.Result{}, false, nil
	}
	if state.uid != instance.UID {
		delete(r.multiHostStates, key)
		r.multiHostMu.Unlock()
		return ctrl.Result{}, false, nil
	}
	writtenRV := state.statusBarrierRV
	if writtenRV == "" {
		r.multiHostMu.Unlock()
		return ctrl.Result{}, false, nil
	}

	rvCmp, bothNumeric := compareResourceVersions(cachedRV, writtenRV)
	if (bothNumeric && rvCmp >= 0) || (!bothNumeric && cachedRV == writtenRV) {
		state.statusBarrierRV = ""
		r.multiHostMu.Unlock()
		return ctrl.Result{}, false, nil
	}
	r.multiHostMu.Unlock()

	if r.APIReader == nil {
		return ctrl.Result{RequeueAfter: chunkFastRequeueDelay}, true, nil
	}

	fresh := &rayv1.RayCluster{}
	if err := r.APIReader.Get(ctx, key, fresh); err != nil {
		if errors.IsNotFound(err) {
			r.deleteClusterMultiHostState(key)
			r.rayClusterScaleExpectation.Delete(instance.Name, instance.Namespace)
			cleanUpRayClusterMetrics(r.options.RayClusterMetricsManager, instance.Name, instance.Namespace)
			return ctrl.Result{}, true, nil
		}
		return ctrl.Result{}, true, err
	}

	r.multiHostMu.Lock()
	if cur := r.multiHostStates[key]; cur != nil {
		if cur.uid != fresh.UID {
			r.multiHostStates[key] = &clusterMultiHostState{
				uid:      fresh.UID,
				replicas: make(map[string]*replicaEphemeral),
				groups:   make(map[string]*groupBackoffState),
			}
		} else if !bothNumeric && fresh.ResourceVersion == cachedRV && cur.statusBarrierRV == writtenRV {
			// Static fake client with non-numeric ResourceVersion that does not advance.
			cur.statusBarrierRV = ""
		}
	}
	r.multiHostMu.Unlock()

	*instance = *fresh
	return ctrl.Result{}, false, nil
}

func (r *RayClusterReconciler) recordMultiHostStatusBarrier(instance *rayv1.RayCluster) {
	if instance.ResourceVersion == "" {
		return
	}
	key := client.ObjectKeyFromObject(instance)
	r.multiHostMu.Lock()
	defer r.multiHostMu.Unlock()
	state := r.getOrInitClusterStateLocked(key, instance.UID)
	if state.statusBarrierRV == "" {
		state.statusBarrierRV = instance.ResourceVersion
		return
	}
	if rvCmp, bothNumeric := compareResourceVersions(instance.ResourceVersion, state.statusBarrierRV); !bothNumeric || rvCmp > 0 {
		state.statusBarrierRV = instance.ResourceVersion
	}
}

func (r *RayClusterReconciler) setSchemaPruningDetected(instance *rayv1.RayCluster, detected bool) {
	key := client.ObjectKeyFromObject(instance)
	r.multiHostMu.Lock()
	defer r.multiHostMu.Unlock()
	if !detected {
		if state := r.multiHostStates[key]; state != nil && state.uid == instance.UID {
			state.schemaPruningDetected = false
		}
		return
	}
	state := r.getOrInitClusterStateLocked(key, instance.UID)
	state.schemaPruningDetected = true
}

func hasActiveMultiHostGroup(instance *rayv1.RayCluster) bool {
	for _, w := range instance.Spec.WorkerGroupSpecs {
		if w.NumOfHosts > 1 && (w.Suspend == nil || !*w.Suspend) {
			return true
		}
	}
	return false
}

func usesMultiHostConvergence(instance *rayv1.RayCluster) bool {
	if !features.Enabled(features.RayMultiHostIndexing) {
		return false
	}
	return hasActiveMultiHostGroup(instance) || len(instance.Status.MultiHostReplicaStatuses) > 0
}

func hasActiveMultiHostWorkerGroupWithDesiredReplicas(instance *rayv1.RayCluster) bool {
	if !features.Enabled(features.RayMultiHostIndexing) || utils.IsRayClusterSuspendOrIdleSuspend(instance) {
		return false
	}
	for _, w := range instance.Spec.WorkerGroupSpecs {
		if w.NumOfHosts > 1 && (w.Suspend == nil || !*w.Suspend) && utils.GetWorkerGroupDesiredReplicas(w) > 0 {
			return true
		}
	}
	return false
}

// getMultiHostReplicaFailureCondition returns the active multi-host RayClusterReplicaFailure
// condition (from CRD schema pruning, Tier-2 hard rejections, or fault thrashing), if any.
func (r *RayClusterReconciler) getMultiHostReplicaFailureCondition(instance *rayv1.RayCluster) (metav1.Condition, bool) {
	key := client.ObjectKeyFromObject(instance)
	hasActiveDesiredMultiHost := hasActiveMultiHostWorkerGroupWithDesiredReplicas(instance)

	r.multiHostMu.Lock()
	defer r.multiHostMu.Unlock()
	state := r.multiHostStates[key]
	if state == nil || state.uid != instance.UID {
		return metav1.Condition{}, false
	}
	if !hasActiveDesiredMultiHost {
		state.schemaPruningDetected = false
	}
	if state.schemaPruningDetected {
		return metav1.Condition{
			Type:    string(rayv1.RayClusterReplicaFailure),
			Status:  metav1.ConditionTrue,
			Reason:  string(utils.MultiHostStatusSchemaMissing),
			Message: "RayCluster CRD is missing status.multiHostReplicaStatuses; upgrade the RayCluster CRD before using RayMultiHostIndexing.",
		}, true
	}
	if !features.Enabled(features.RayMultiHostIndexing) || utils.IsRayClusterSuspendOrIdleSuspend(instance) {
		return metav1.Condition{}, false
	}

	var firstReason, firstMessage string
	var failingGroups []string
	for _, w := range instance.Spec.WorkerGroupSpecs {
		if w.NumOfHosts <= 1 || (w.Suspend != nil && *w.Suspend) || utils.GetWorkerGroupDesiredReplicas(w) <= 0 {
			continue
		}
		g := state.groups[w.GroupName]
		if g == nil {
			continue
		}
		var reason, msg string
		switch {
		case g.hardReason != "":
			reason = g.hardReason
			msg = g.hardMessage
		case g.thrashAttempts > 0:
			reason = string(utils.MultiHostReplicaThrashing)
			msg = fmt.Sprintf("worker group %s is backing off new replica births due to repeated multi-host replica faults", w.GroupName)
		default:
			continue
		}
		failingGroups = append(failingGroups, w.GroupName)
		if firstReason == "" {
			firstReason = reason
			firstMessage = msg
		}
	}
	if len(failingGroups) == 0 {
		return metav1.Condition{}, false
	}
	message := firstMessage
	if len(failingGroups) == 1 {
		if !strings.Contains(message, failingGroups[0]) {
			message = fmt.Sprintf("worker group %s: %s", failingGroups[0], message)
		}
	} else {
		message = fmt.Sprintf("failing worker groups [%s]: %s", strings.Join(failingGroups, ", "), firstMessage)
	}
	return metav1.Condition{
		Type:    string(rayv1.RayClusterReplicaFailure),
		Status:  metav1.ConditionTrue,
		Reason:  firstReason,
		Message: message,
	}, true
}

func isRayClusterConverged(
	ctx context.Context,
	instance *rayv1.RayCluster,
	reconcileErr error,
	headPod *corev1.Pod,
	runtimePods corev1.PodList,
	podResult reconcilePodsResult,
) bool {
	if reconcileErr != nil {
		return false
	}
	if headPod == nil || !headPod.DeletionTimestamp.IsZero() {
		return false
	}
	if len(runtimePods.Items) != int(instance.Status.DesiredWorkerReplicas)+1 {
		return false
	}
	for i := range runtimePods.Items {
		if !runtimePods.Items[i].DeletionTimestamp.IsZero() {
			return false
		}
	}
	if !utils.CheckAllPodsRunning(ctx, runtimePods) {
		return false
	}
	if !features.Enabled(features.RayMultiHostIndexing) {
		return true
	}

	activeByGroup := make(map[string]int32)
	for _, entry := range instance.Status.MultiHostReplicaStatuses {
		if podResult.legacyFallbackGroups.Has(entry.GroupName) {
			continue
		}
		if entry.Phase != rayv1.MultiHostReplicaActive {
			return false
		}
		activeByGroup[entry.GroupName]++
	}

	if !hasActiveMultiHostGroup(instance) {
		return true
	}
	if !podResult.statusesUpdated {
		return false
	}

	for _, w := range instance.Spec.WorkerGroupSpecs {
		if w.NumOfHosts <= 1 || (w.Suspend != nil && *w.Suspend) {
			continue
		}
		if podResult.legacyFallbackGroups.Has(w.GroupName) {
			continue
		}
		desiredPods := utils.GetWorkerGroupDesiredReplicas(w)
		if desiredPods%w.NumOfHosts != 0 {
			return false
		}
		if activeByGroup[w.GroupName] != desiredPods/w.NumOfHosts {
			return false
		}
	}
	return true
}

// classifyMultiHostCreateError classifies a Pod creation error into Tier 2 (hard rejection)
// vs Tier 3 (transient). Returns (reason, isHard). Tier 1 (nil / AlreadyExists) must be handled
// by the caller before invoking this function.
func classifyMultiHostCreateError(err error) (string, bool) {
	if err == nil || errors.IsAlreadyExists(err) {
		return "", false
	}
	if errors.IsInvalid(err) || errors.IsBadRequest(err) || errors.IsRequestEntityTooLargeError(err) || errors.IsMethodNotSupported(err) {
		return string(utils.InvalidPodSpec), true
	}
	if errors.IsForbidden(err) {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "exceeded quota") {
			return string(utils.QuotaExceeded), true
		}
		if strings.Contains(msg, "podsecurity") ||
			strings.Contains(msg, "limitrange") ||
			strings.Contains(msg, "limit range") ||
			strings.Contains(msg, "usage per pod") ||
			strings.Contains(msg, "usage per container") ||
			strings.Contains(msg, "ratio per container") {
			return string(utils.InvalidPodSpec), true
		}
	}
	return "", false
}

// isDefiniteAPIRejection reports whether err is a definite HTTP APIStatus rejection (4xx/5xx)
// rather than an ambiguous transport/timeout error.
func isDefiniteAPIRejection(err error) bool {
	if err == nil || errors.IsAlreadyExists(err) {
		return false
	}
	var apiStatus errors.APIStatus
	return errstd.As(err, &apiStatus)
}
