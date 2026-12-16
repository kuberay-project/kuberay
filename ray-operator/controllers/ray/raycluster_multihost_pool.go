package ray

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	schedulerinterface "github.com/ray-project/kuberay/ray-operator/controllers/ray/batchscheduler/interface"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
)

type pendingReplicaCreate struct {
	groupName    string
	replicaName  string
	replicaIndex int32
	worker       rayv1.WorkerGroupSpec
	missingHosts []int
}

type podCreateTask struct {
	groupName    string
	replicaName  string
	replicaIndex int32
	hostIndex    int
	worker       rayv1.WorkerGroupSpec
}

type podCreateResult struct {
	err     error
	skipped bool
}

// executeMultiHostPodCreatePhaseB allocates up to B=64 missing-host creates round-robin across
// pending groups and replicas, builds Pods sequentially using *worker.DeepCopy(), dispatches
// r.Create across a W=16 worker pool with per-group stopGroup flags and lock-free results[i],
// and applies all state mutations on the single reconcile goroutine under r.multiHostMu.
func (r *RayClusterReconciler) executeMultiHostPodCreatePhaseB(
	ctx context.Context,
	instance *rayv1.RayCluster,
	pendingByGroup map[string][]*pendingReplicaCreate,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
) (time.Duration, error) {
	logger := ctrl.LoggerFrom(ctx)

	tasks, hasMoreRemaining := selectFairShareCreateTasks(instance, pendingByGroup)
	if len(tasks) == 0 {
		return 0, nil
	}

	if utils.IsTLSEnabled(&instance.Spec) {
		if err := r.checkMTLSSecretsReady(ctx, instance); err != nil {
			logger.Info("mTLS secrets not ready, requeuing before multi-host worker pod creation", "error", err.Error())
			return 0, fmt.Errorf("mTLS secrets not ready: %w", err)
		}
	}

	results, err := r.buildAndCreateWorkerPods(ctx, instance, tasks)
	if err != nil {
		return 0, err
	}

	return r.applyCreateChunkResults(ctx, instance, tasks, results, hasMoreRemaining, statusByReplica)
}

func selectFairShareCreateTasks(
	instance *rayv1.RayCluster,
	pendingByGroup map[string][]*pendingReplicaCreate,
) ([]podCreateTask, bool) {
	type groupQueue struct {
		groupName     string
		replicas      []*pendingReplicaCreate
		replicaCursor int
		hostCursors   []int
	}
	var queues []*groupQueue
	for _, w := range instance.Spec.WorkerGroupSpecs {
		reps := pendingByGroup[w.GroupName]
		if len(reps) == 0 {
			continue
		}
		queues = append(queues, &groupQueue{
			groupName:   w.GroupName,
			replicas:    reps,
			hostCursors: make([]int, len(reps)),
		})
	}

	tasks := make([]podCreateTask, 0, maxPodCreatesPerReconcile)
	for len(tasks) < maxPodCreatesPerReconcile {
		pickedAny := false
		for _, q := range queues {
			if len(tasks) >= maxPodCreatesPerReconcile {
				break
			}
			numReps := len(q.replicas)
			for tried := range numReps {
				rIdx := (q.replicaCursor + tried) % numReps
				rep := q.replicas[rIdx]
				hCursor := q.hostCursors[rIdx]
				if hCursor >= len(rep.missingHosts) {
					continue
				}
				tasks = append(tasks, podCreateTask{
					groupName:    rep.groupName,
					replicaName:  rep.replicaName,
					replicaIndex: rep.replicaIndex,
					hostIndex:    rep.missingHosts[hCursor],
					worker:       rep.worker,
				})
				q.hostCursors[rIdx] = hCursor + 1
				q.replicaCursor = (rIdx + 1) % numReps
				pickedAny = true
				break
			}
		}
		if !pickedAny {
			break
		}
	}

	hasMoreRemaining := false
	for _, q := range queues {
		for rIdx, rep := range q.replicas {
			if q.hostCursors[rIdx] < len(rep.missingHosts) {
				hasMoreRemaining = true
				break
			}
		}
		if hasMoreRemaining {
			break
		}
	}
	return tasks, hasMoreRemaining
}

func (r *RayClusterReconciler) buildAndCreateWorkerPods(
	ctx context.Context,
	instance *rayv1.RayCluster,
	tasks []podCreateTask,
) ([]podCreateResult, error) {
	var scheduler schedulerinterface.BatchScheduler
	if r.options.BatchSchedulerManager != nil {
		s, err := r.options.BatchSchedulerManager.GetScheduler()
		if err != nil {
			return nil, err
		}
		scheduler = s
	}

	builtPods := make([]*corev1.Pod, len(tasks))
	stopGroup := make(map[string]*atomic.Bool)
	for i, task := range tasks {
		if _, ok := stopGroup[task.groupName]; !ok {
			stopGroup[task.groupName] = &atomic.Bool{}
		}
		podName := utils.DeterministicWorkerPodName(instance.Name, task.replicaName, task.hostIndex)
		pod := r.buildWorkerPod(
			ctx,
			*instance,
			*task.worker.DeepCopy(),
			task.replicaName,
			int(task.replicaIndex),
			task.hostIndex,
			common.WorkerPodBuildOptions{DeterministicPodName: podName},
		)
		if scheduler != nil {
			scheduler.AddMetadataToChildResource(ctx, instance, &pod, task.groupName)
		}
		builtPods[i] = &pod
	}

	// Parallel W=16 r.Create pool writing only to pre-allocated results[i].
	results := make([]podCreateResult, len(tasks))
	taskCh := make(chan int, len(tasks))
	for i := range tasks {
		taskCh <- i
	}
	close(taskCh)

	numWorkers := min(chunkCreateConcurrency, len(tasks))
	var wg sync.WaitGroup
	for range numWorkers {
		wg.Go(func() {
			for idx := range taskCh {
				task := tasks[idx]
				if stopGroup[task.groupName].Load() {
					results[idx] = podCreateResult{skipped: true}
					continue
				}
				err := r.Create(ctx, builtPods[idx])
				results[idx] = podCreateResult{err: err}
				if err != nil && !errors.IsAlreadyExists(err) {
					if _, isHard := classifyMultiHostCreateError(err); isHard {
						stopGroup[task.groupName].Store(true)
					}
				}
			}
		})
	}
	wg.Wait()
	return results, nil
}

func (r *RayClusterReconciler) applyCreateChunkResults(
	ctx context.Context,
	instance *rayv1.RayCluster,
	tasks []podCreateTask,
	results []podCreateResult,
	hasMoreRemaining bool,
	statusByReplica map[string]rayv1.MultiHostReplicaStatus,
) (time.Duration, error) {
	logger := ctrl.LoggerFrom(ctx)
	key := client.ObjectKeyFromObject(instance)

	type hardFailureInfo struct {
		groupName string
		reason    string
		message   string
	}
	type hardGroupEvent struct {
		groupName string
		reason    string
		message   string
		backoff   time.Duration
	}

	nowAfter := r.now()
	totalChunkSucceeded := 0
	createdPerGroup := make(map[string]int)
	hardFailedReplicas := make(map[string]hardFailureInfo)
	hardFailedGroups := make(map[string]hardFailureInfo)
	var firstTransientErr error
	hasTransientErr := false
	var groupEvents []hardGroupEvent

	r.multiHostMu.Lock()
	state := r.getOrInitClusterStateLocked(key, instance.UID)
	for i, res := range results {
		if res.skipped {
			continue
		}
		task := tasks[i]
		if res.err == nil || errors.IsAlreadyExists(res.err) {
			totalChunkSucceeded++
			if res.err == nil {
				createdPerGroup[task.groupName]++
			}
			rep := getOrInitReplicaStateLocked(state, task.replicaName)
			rep.inFlightCreates[task.hostIndex] = nowAfter
			rep.lastCreateAttemptAt = nowAfter
			continue
		}
		if reason, isHard := classifyMultiHostCreateError(res.err); isHard {
			if _, exists := hardFailedReplicas[task.replicaName]; !exists {
				hardFailedReplicas[task.replicaName] = hardFailureInfo{
					groupName: task.groupName,
					reason:    reason,
					message:   res.err.Error(),
				}
			}
			if _, exists := hardFailedGroups[task.groupName]; !exists {
				hardFailedGroups[task.groupName] = hardFailureInfo{
					groupName: task.groupName,
					reason:    reason,
					message:   res.err.Error(),
				}
			}
			continue
		}
		// Tier-3 transient error: never stored in groupBackoffState.
		hasTransientErr = true
		if firstTransientErr == nil {
			firstTransientErr = res.err
		}
		// Record inFlightCreates/lastCreateAttemptAt ONLY on ambiguous transport/timeout errors,
		// never on definite APIStatus HTTP rejections (429, 403, 400, 422, 401, 5xx).
		if !isDefiniteAPIRejection(res.err) {
			rep := getOrInitReplicaStateLocked(state, task.replicaName)
			rep.inFlightCreates[task.hostIndex] = nowAfter
			rep.lastCreateAttemptAt = nowAfter
		}
	}

	for _, w := range instance.Spec.WorkerGroupSpecs {
		failure, ok := hardFailedGroups[w.GroupName]
		if !ok {
			continue
		}
		grp := getOrInitGroupStateLocked(state, w.GroupName, workerGroupSpecDigest(&w))
		grp.hardAttempts++
		grp.hardReason = failure.reason
		grp.hardMessage = failure.message
		backoff := computeMultiHostBackoff(grp.hardAttempts)
		grp.hardNextRetryAt = nowAfter.Add(backoff)
		groupEvents = append(groupEvents, hardGroupEvent{
			groupName: w.GroupName,
			reason:    failure.reason,
			message:   failure.message,
			backoff:   backoff,
		})
	}
	r.multiHostMu.Unlock()

	// Emit chunk-level Normal event per group with created Pods.
	for _, w := range instance.Spec.WorkerGroupSpecs {
		if count := createdPerGroup[w.GroupName]; count > 0 {
			r.Recorder.Eventf(instance, nil, corev1.EventTypeNormal, string(utils.CreatedWorkerPodChunk), string(utils.CreateAction),
				"Created %d worker Pods in chunk for group %s in RayCluster %s/%s",
				count, w.GroupName, instance.Namespace, instance.Name)
		}
	}

	var requeueAfter time.Duration

	// Transition ONLY failing Provisioning replicas to Deleting (Pass 1, 50ms requeue never delayed by backoff).
	for repName, failure := range hardFailedReplicas {
		if entry, ok := statusByReplica[repName]; ok && entry.Phase == rayv1.MultiHostReplicaProvisioning {
			entry.Phase = rayv1.MultiHostReplicaDeleting
			statusByReplica[repName] = entry
			requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
			logger.Info("Tier-2 hard rejection during Provisioning; staging failing replica as Deleting",
				"group", failure.groupName, "replica", repName, "reason", failure.reason, "error", failure.message)
		}
	}
	for _, ev := range groupEvents {
		r.Recorder.Eventf(instance, nil, corev1.EventTypeWarning, ev.reason, string(utils.CreateAction),
			"Hard rejection creating worker Pods for group %s in RayCluster %s/%s (backing off new births for %s): %s",
			ev.groupName, instance.Namespace, instance.Name, ev.backoff, ev.message)
	}

	if hasTransientErr {
		if totalChunkSucceeded > 0 {
			requeueAfter = mergeMinRequeue(requeueAfter, chunkTransientRequeueDelay)
			return requeueAfter, nil
		}
		// Return raw transient error (NOT joined with utils.ErrFailedCreateWorkerPod) so
		// RayClusterReplicaFailure stays unset and controller-runtime workqueue backs off natively.
		return requeueAfter, firstTransientErr
	}

	if hasMoreRemaining {
		requeueAfter = mergeMinRequeue(requeueAfter, chunkFastRequeueDelay)
	}
	return requeueAfter, nil
}
