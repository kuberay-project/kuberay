package ray

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/batchscheduler"
	schedulerinterface "github.com/ray-project/kuberay/ray-operator/controllers/ray/batchscheduler/interface"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/expectations"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

func newMultiHostTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(s))
	require.NoError(t, rayv1.AddToScheme(s))
	return s
}

func newMultiHostTestCluster(name string, groups ...rayv1.WorkerGroupSpec) *rayv1.RayCluster {
	return &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       "default",
			UID:             types.UID(name + "-uid-1"),
			Generation:      1,
			ResourceVersion: "10",
		},
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{
				RayStartParams: map[string]string{"port": "6379"},
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{Name: "ray-head", Image: "rayproject/ray:2.46.0"},
						},
					},
				},
			},
			WorkerGroupSpecs: groups,
		},
	}
}

func newMultiHostWorkerGroup(groupName string, replicas, numOfHosts int32) rayv1.WorkerGroupSpec {
	return rayv1.WorkerGroupSpec{
		GroupName:      groupName,
		Replicas:       new(replicas),
		MinReplicas:    ptr.To[int32](0),
		MaxReplicas:    ptr.To[int32](100),
		NumOfHosts:     numOfHosts,
		RayStartParams: map[string]string{},
		Template: corev1.PodTemplateSpec{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "ray-worker", Image: "rayproject/ray:2.46.0"},
				},
			},
		},
	}
}

func newReadyHeadPodAndService(cluster *rayv1.RayCluster) (*corev1.Pod, *corev1.Service) {
	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cluster.Name + "-head",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey:   cluster.Name,
				utils.RayNodeTypeLabelKey:  string(rayv1.HeadNode),
				utils.RayNodeGroupLabelKey: utils.RayNodeHeadGroupLabelValue,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ray-head", Image: "rayproject/ray:2.46.0"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.0.0.1",
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
	headSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cluster.Name + "-head-svc",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey:  cluster.Name,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
				utils.RayIDLabelKey:       utils.CheckLabel(utils.GenerateIdentifier(cluster.Name, rayv1.HeadNode)),
			},
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "10.96.0.10",
			Ports: []corev1.ServicePort{
				{Name: "gcs-server", Port: 6379, TargetPort: intstr.FromInt(6379)},
			},
		},
	}
	return headPod, headSvc
}

func newLabeledMultiHostWorkerPod(cluster *rayv1.RayCluster, groupName, replicaName string, replicaIndex, hostIndex int, createdAt time.Time) *corev1.Pod {
	podName := utils.DeterministicWorkerPodName(cluster.Name, replicaName, hostIndex)
	status := corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		},
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              podName,
			Namespace:         cluster.Namespace,
			CreationTimestamp: metav1.NewTime(createdAt),
			Labels: map[string]string{
				utils.RayClusterLabelKey:       cluster.Name,
				utils.RayNodeTypeLabelKey:      string(rayv1.WorkerNode),
				utils.RayNodeGroupLabelKey:     groupName,
				utils.RayWorkerReplicaNameKey:  replicaName,
				utils.RayWorkerReplicaIndexKey: strconv.Itoa(replicaIndex),
				utils.RayHostIndexKey:          strconv.Itoa(hostIndex),
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ray-worker", Image: "rayproject/ray:2.46.0"}},
		},
		Status: status,
	}
}

func setAllWorkerPodsRunningAndReady(ctx context.Context, t *testing.T, c client.Client, cluster *rayv1.RayCluster) {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, c.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	for i := range pods.Items {
		pod := pods.Items[i].DeepCopy()
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}
		require.NoError(t, c.Status().Update(ctx, pod))
	}
}

func drainRecorderEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

type staleReader struct {
	client.Reader
	getFunc  func(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error
	listFunc func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error
}

func (s *staleReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if s.getFunc != nil {
		return s.getFunc(ctx, key, obj, opts...)
	}
	return s.Reader.Get(ctx, key, obj, opts...)
}

func (s *staleReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if s.listFunc != nil {
		return s.listFunc(ctx, list, opts...)
	}
	return s.Reader.List(ctx, list, opts...)
}

func TestMultiHost_CausalRVBarrier(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()

	cluster := newMultiHostTestCluster("rv-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		Build()

	var apiReads atomic.Int32
	apiReader := &staleReader{
		Reader: fakeClient,
		getFunc: func(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			apiReads.Add(1)
			return fakeClient.Get(ctx, key, obj, opts...)
		},
	}

	// Struct-literal reconciler verifies lazy multiHostStates initialization without panic.
	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  apiReader,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// 1. Non-FSM status update must NOT set statusBarrierRV.
	orig := cluster.DeepCopy()
	nonFSM := cluster.DeepCopy()
	nonFSM.Status.ReadyWorkerReplicas = 1
	inconsistent, err := r.updateRayClusterStatus(ctx, orig, nonFSM)
	require.NoError(t, err)
	assert.True(t, inconsistent)
	r.multiHostMu.Lock()
	if st := r.multiHostStates[client.ObjectKeyFromObject(cluster)]; st != nil {
		assert.Empty(t, st.statusBarrierRV, "non-FSM status update must not set statusBarrierRV")
	}
	r.multiHostMu.Unlock()

	// 2. FSM status update sets statusBarrierRV.
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	orig = cluster.DeepCopy()
	fsmUpdated := cluster.DeepCopy()
	fsmUpdated.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{
			GroupName:     "tpu",
			ReplicaName:   "tpu-abcde",
			ReplicaIndex:  0,
			Phase:         rayv1.MultiHostReplicaProvisioning,
			ExpectedHosts: 2,
			StartTime:     newMultiHostStartTime(time.Now()),
		},
	}
	inconsistent, err = r.updateRayClusterStatus(ctx, orig, fsmUpdated)
	require.NoError(t, err)
	assert.True(t, inconsistent)
	writtenRV := fsmUpdated.ResourceVersion
	require.NotEmpty(t, writtenRV)

	// 3. Pass 2 with stale cachedRV (< writtenRV) and stale map key residue in instance.Annotations:
	// APIReader.Get must decode into a fresh struct and must NOT clear statusBarrierRV on freshRV!
	staleCopy := orig.DeepCopy()
	staleCopy.ResourceVersion = "1"
	staleCopy.Annotations = map[string]string{"stale-key": "must-not-survive"}
	res, handled, err := r.applyMultiHostStatusRVBarrier(ctx, staleCopy)
	require.NoError(t, err)
	assert.False(t, handled)
	assert.Zero(t, res)
	assert.Equal(t, int32(1), apiReads.Load())
	assert.Len(t, staleCopy.Status.MultiHostReplicaStatuses, 1)
	assert.NotContains(t, staleCopy.Annotations, "stale-key", "fresh decode must not retain stale map keys")

	// Pass 3 with still-stale informer cache: barrier must STILL be active (protected Pass 2 -> Pass 3).
	stalePass3 := orig.DeepCopy()
	stalePass3.ResourceVersion = "2"
	_, handled, err = r.applyMultiHostStatusRVBarrier(ctx, stalePass3)
	require.NoError(t, err)
	assert.False(t, handled)
	assert.Equal(t, int32(2), apiReads.Load(), "barrier must stay active across Pass 2 -> Pass 3 until cachedRV >= writtenRV")

	// 4. Informer cache catches up (cachedRV >= writtenRV): barrier clears and zero further APIReader calls happen.
	caughtUp := fsmUpdated.DeepCopy()
	_, handled, err = r.applyMultiHostStatusRVBarrier(ctx, caughtUp)
	require.NoError(t, err)
	assert.False(t, handled)
	assert.Equal(t, int32(2), apiReads.Load(), "caught-up cachedRV must clear barrier without calling APIReader")
	r.multiHostMu.Lock()
	assert.Empty(t, r.multiHostStates[client.ObjectKeyFromObject(cluster)].statusBarrierRV)
	r.multiHostMu.Unlock()

	// 5. UID mismatch resets ephemeral state before checking barrier.
	r.recordMultiHostStatusBarrier(fsmUpdated)
	recreated := orig.DeepCopy()
	recreated.UID = "rv-cluster-uid-2"
	recreated.ResourceVersion = "1"
	_, handled, err = r.applyMultiHostStatusRVBarrier(ctx, recreated)
	require.NoError(t, err)
	assert.False(t, handled)
	assert.Equal(t, int32(2), apiReads.Load(), "UID mismatch must reset state without calling APIReader")

	// 6. NotFound in Reconcile deletes cluster ephemeral state.
	r.recordMultiHostStatusBarrier(fsmUpdated)
	require.NoError(t, fakeClient.Delete(ctx, cluster))
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	r.multiHostMu.Lock()
	_, exists := r.multiHostStates[client.ObjectKeyFromObject(cluster)]
	r.multiHostMu.Unlock()
	assert.False(t, exists, "NotFound must remove cluster multi-host state")

	// 7. Concurrent -race check across multiple reconciles.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			c := newMultiHostTestCluster(fmt.Sprintf("race-cluster-%d", i), newMultiHostWorkerGroup("tpu", 1, 2))
			r.recordMultiHostStatusBarrier(c)
			_, _, _ = r.applyMultiHostStatusRVBarrier(ctx, c)
			r.deleteClusterMultiHostState(client.ObjectKeyFromObject(c))
		})
	}
	wg.Wait()
}

func TestMultiHost_ConvergenceGates(t *testing.T) {
	ctx := context.Background()
	s := newMultiHostTestScheme(t)

	t.Run("multi-host stays unprovisioned until all replicas Active and Ready", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
		features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)

		cluster := newMultiHostTestCluster("conv-cluster", newMultiHostWorkerGroup("tpu", 1, 4))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
			WithObjects(cluster, headPod, headSvc).
			Build()

		r := &RayClusterReconciler{
			Client:                     fakeClient,
			APIReader:                  fakeClient,
			Scheme:                     s,
			Recorder:                   events.NewFakeRecorder(32),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		}

		// Pass 1: stages Provisioning (50ms requeue, ahead of inconsistent).
		res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter)

		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
		assert.Equal(t, rayv1.MultiHostReplicaProvisioning, cluster.Status.MultiHostReplicaStatuses[0].Phase)
		assert.NotEqual(t, rayv1.Ready, cluster.Status.State)
		assert.False(t, meta.IsStatusConditionTrue(cluster.Status.Conditions, string(rayv1.RayClusterProvisioned)))

		// Pass 2: creates all 4 Pods, still Provisioning until next pass seals Active.
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		setAllWorkerPodsRunningAndReady(ctx, t, fakeClient, cluster)

		// Even if Pods are Running, if reconcileErr != nil, convergence must remain False.
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		calcErrInst, err := r.calculateStatusWithPods(ctx, cluster, errors.New("transient"), reconcilePodsResult{statusesUpdated: true})
		require.NoError(t, err)
		assert.NotEqual(t, rayv1.Ready, calcErrInst.Status.State)
		assert.False(t, meta.IsStatusConditionTrue(calcErrInst.Status.Conditions, string(rayv1.RayClusterProvisioned)))

		// Pass 3: seals Provisioning -> Active and converges to Ready + RayClusterProvisioned=True.
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
		assert.Equal(t, rayv1.MultiHostReplicaActive, cluster.Status.MultiHostReplicaStatuses[0].Phase)
		assert.Equal(t, rayv1.Ready, cluster.Status.State)
		assert.True(t, meta.IsStatusConditionTrue(cluster.Status.Conditions, string(rayv1.RayClusterProvisioned)))
	})

	t.Run("RayMultiHostIndexing=false still converges to Ready and Provisioned", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, false)
		features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)

		cluster := newMultiHostTestCluster("mhi-off-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
			WithObjects(cluster, headPod, headSvc).
			Build()
		r := &RayClusterReconciler{
			Client:                     fakeClient,
			APIReader:                  fakeClient,
			Scheme:                     s,
			Recorder:                   events.NewFakeRecorder(32),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		}

		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		setAllWorkerPodsRunningAndReady(ctx, t, fakeClient, cluster)
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)

		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		assert.Equal(t, rayv1.Ready, cluster.Status.State)
		assert.True(t, meta.IsStatusConditionTrue(cluster.Status.Conditions, string(rayv1.RayClusterProvisioned)))
	})
}

func TestMultiHost_CRDPruningFailClosedGuard(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()

	cluster := newMultiHostTestCluster("prune-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
	headPod, headSvc := newReadyHeadPodAndService(cluster)

	var pruneEnabled atomic.Bool
	pruneEnabled.Store(true)
	var statusUpdateCalls atomic.Int32

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if subResourceName == "status" {
					if rc, ok := obj.(*rayv1.RayCluster); ok {
						statusUpdateCalls.Add(1)
						if pruneEnabled.Load() {
							rc.Status.MultiHostReplicaStatuses = nil
						}
					}
				}
				return c.Status().Update(ctx, obj, opts...)
			},
		}).
		Build()

	rec := events.NewFakeRecorder(32)
	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  fakeClient,
		Scheme:                     s,
		Recorder:                   rec,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Reconcile 1 (old CRD): strips MultiHostReplicaStatuses -> fail closed, 1 follow-up Status update sets condition, 0 worker Pods created.
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.Error(t, err)
	assert.Equal(t, int32(2), statusUpdateCalls.Load(), "initial Status.Update + 1 follow-up setting RayClusterReplicaFailure")

	var pods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Empty(t, pods.Items, "fail-closed guard must never create worker Pods")

	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	cond := meta.FindStatusCondition(cluster.Status.Conditions, string(rayv1.RayClusterReplicaFailure))
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, string(utils.MultiHostStatusSchemaMissing), cond.Reason)
	r.multiHostMu.Lock()
	assert.Empty(t, r.multiHostStates[client.ObjectKeyFromObject(cluster)].statusBarrierRV, "pruned status write must not record statusBarrierRV")
	r.multiHostMu.Unlock()

	// Reconcile 2 (still old CRD): follow-up update is deduplicated (only 1 Status.Update call).
	statusUpdateCalls.Store(0)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.Error(t, err)
	assert.Equal(t, int32(1), statusUpdateCalls.Load(), "follow-up condition update must be deduplicated on retries")

	// Case A: CRD upgraded -> round-trips MultiHostReplicaStatuses -> clears schemaPruningDetected & condition.
	pruneEnabled.Store(false)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	assert.Nil(t, meta.FindStatusCondition(cluster.Status.Conditions, string(rayv1.RayClusterReplicaFailure)))
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Len(t, pods.Items, 2)

	// Case B: scaling desired multi-host replicas to 0 also clears schemaPruningDetected.
	r.setSchemaPruningDetected(cluster, true)
	cluster.Spec.WorkerGroupSpecs[0].Replicas = ptr.To[int32](0)
	require.NoError(t, fakeClient.Update(ctx, cluster))
	_, hasFailure := r.getMultiHostReplicaFailureCondition(cluster)
	assert.False(t, hasFailure, "schemaPruningDetected must clear when desired multi-host replicas drop to 0")
}

func TestMultiHost_ScaleDown_2To1_AndActivePartialLoss(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("scaledown-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
	headPod, headSvc := newReadyHeadPodAndService(cluster)

	// Two Active replicas (index 0 and index 1), desired Replicas = 1 -> must evict index 1 first (descending).
	rep0Pods := []*corev1.Pod{
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-rep0", 0, 0, now),
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-rep0", 0, 1, now),
	}
	rep1Pods := []*corev1.Pod{
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-rep1", 1, 0, now),
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-rep1", 1, 1, now),
	}
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-rep0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		{GroupName: "tpu", ReplicaName: "tpu-rep1", ReplicaIndex: 1, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	var gotBackgroundPolicy atomic.Bool
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, rep0Pods[0], rep0Pods[1], rep1Pods[0], rep1Pods[1]).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				delOpts := &client.DeleteAllOfOptions{}
				for _, opt := range opts {
					opt.ApplyToDeleteAllOf(delOpts)
				}
				if delOpts.PropagationPolicy != nil && *delOpts.PropagationPolicy == metav1.DeletePropagationBackground {
					gotBackgroundPolicy.Store(true)
				}
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  fakeClient,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Pass 1: transitions rep1 (index 1) to Deleting, preserves rep0 (index 0), does NOT call DeleteAllOf yet.
	res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter)
	assert.False(t, gotBackgroundPolicy.Load(), "Pass 1 must not call DeleteAllOf")

	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	require.Len(t, cluster.Status.MultiHostReplicaStatuses, 2)
	assert.Equal(t, rayv1.MultiHostReplicaActive, cluster.Status.MultiHostReplicaStatuses[0].Phase)
	assert.Equal(t, int32(0), cluster.Status.MultiHostReplicaStatuses[0].ReplicaIndex)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, cluster.Status.MultiHostReplicaStatuses[1].Phase)
	assert.Equal(t, int32(1), cluster.Status.MultiHostReplicaStatuses[1].ReplicaIndex)

	// Pass 2: executes DeleteAllOf with DeletePropagationBackground for rep1 only; split accounting does NOT touch rep0!
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.True(t, gotBackgroundPolicy.Load(), "Pass 2 DeleteAllOf must pass DeletePropagationBackground")

	// Pass 3: prunes rep1 now that its Pods are gone; rep0 stays Active.
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
	assert.Equal(t, "tpu-rep0", cluster.Status.MultiHostReplicaStatuses[0].ReplicaName)
	assert.Equal(t, rayv1.MultiHostReplicaActive, cluster.Status.MultiHostReplicaStatuses[0].Phase)

	// Now simulate Active partial-loss: delete 1 Pod of rep0 -> must transition Active -> Deleting (Pass 1) then DeleteAllOf (Pass 2).
	require.NoError(t, fakeClient.Delete(ctx, rep0Pods[1]))
	resLoss1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, resLoss1.RequeueAfter)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, cluster.Status.MultiHostReplicaStatuses[0].Phase)

	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	var remainingPods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &remainingPods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Empty(t, remainingPods.Items)
}

func TestMultiHost_TwoPassRecreate(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	recreateType := rayv1.RayClusterRecreate
	cluster := newMultiHostTestCluster("recreate-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
	cluster.Spec.UpgradeStrategy = &rayv1.RayClusterUpgradeStrategy{Type: &recreateType}
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	headPod.Annotations = map[string]string{
		utils.UpgradeStrategyRecreateHashKey: "old-spec-hash",
		utils.KubeRayVersion:                 utils.KUBERAY_VERSION,
	}
	w0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-old", 0, 0, now)
	w1 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-old", 0, 1, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-old", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	var deleteAllOfCalls atomic.Int32
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, w0, w1).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteAllOfCalls.Add(1)
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  fakeClient,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Pass 1: transitions tracked entries to Deleting and returns 50ms WITHOUT calling DeleteAllOf.
	res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter)
	assert.Equal(t, int32(0), deleteAllOfCalls.Load(), "Pass 1 Recreate must not delete Pods")
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, cluster.Status.MultiHostReplicaStatuses[0].Phase)

	// Pass 2: all entries persisted Deleting -> calls DeleteAllOf.
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, int32(1), deleteAllOfCalls.Load())
}

func TestMultiHost_SuspendCooldownAnd15sWindow(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("suspend-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
	cluster.Spec.Suspend = new(true)
	meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
		Type:   string(rayv1.RayClusterSuspending),
		Status: metav1.ConditionTrue,
		Reason: string(rayv1.RayClusterSuspending),
	})
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	w0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 0, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	var deleteAllOfCalls atomic.Int32
	var skipActualDelete atomic.Bool
	skipActualDelete.Store(true)

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, w0).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteAllOfCalls.Add(1)
				if skipActualDelete.Load() {
					return nil
				}
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()

	var apiListReturnsPod atomic.Bool
	apiListReturnsPod.Store(true)
	apiReader := &staleReader{
		Reader: fakeClient,
		listFunc: func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
			if apiListReturnsPod.Load() {
				if pl, ok := list.(*corev1.PodList); ok {
					pl.Items = []corev1.Pod{*w0.DeepCopy()}
					return nil
				}
			}
			return fakeClient.List(ctx, list, opts...)
		},
	}

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  apiReader,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}
	// Simulate recent create attempt inside 15s window.
	r.multiHostMu.Lock()
	st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
	rep := getOrInitReplicaStateLocked(st, "tpu-r0")
	rep.lastCreateAttemptAt = now
	r.multiHostMu.Unlock()

	// Pass 1: stages Deleting without DeleteAllOf.
	res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter)
	assert.Equal(t, int32(0), deleteAllOfCalls.Load())

	// Pass 2: calls DeleteAllOf once (simulating pod still cached right after).
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, int32(1), deleteAllOfCalls.Load())

	// Pass 3 (1s later): suppressed by 3s cooldown, returns ~2s requeueAfter.
	now = now.Add(time.Second)
	res3, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, int32(1), deleteAllOfCalls.Load(), "3s cooldown must suppress duplicate DeleteAllOf")
	assert.Equal(t, 2*time.Second, res3.RequeueAfter)

	// Delete pods from cache while still inside 15s window, with APIReader still reporting a Pod.
	skipActualDelete.Store(false)
	now = now.Add(3 * time.Second) // t = +4s
	require.NoError(t, fakeClient.Delete(ctx, w0))
	require.NoError(t, fakeClient.Delete(ctx, headPod))

	res4, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, time.Second, res4.RequeueAfter, "15s post-create window must defer pruning with <=1s wakeup while APIReader reports Pod")
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	assert.Len(t, cluster.Status.MultiHostReplicaStatuses, 1, "entry must not be pruned while APIReader finds a Pod")

	// Once APIReader confirms 0 Pods, entry prunes cleanly even inside 15s window.
	apiListReturnsPod.Store(false)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	assert.Empty(t, cluster.Status.MultiHostReplicaStatuses)
}

func TestMultiHost_NumOfHostsMutations_4To8_And_4To1(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	t.Run("4 to 8 transitions existing to Deleting and births 8-host replica", func(t *testing.T) {
		cluster := newMultiHostTestCluster("mutate-4-8", newMultiHostWorkerGroup("tpu", 1, 8))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		objs := []client.Object{cluster, headPod, headSvc}
		for h := range 4 {
			objs = append(objs, newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-old4", 0, h, now))
		}
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: "tpu-old4", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 4, StartTime: newMultiHostStartTime(now)},
		}
		fakeClient := clientFake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).WithObjects(objs...).Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		// Pass 1: old4 -> Deleting.
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
		assert.Equal(t, rayv1.MultiHostReplicaDeleting, cluster.Status.MultiHostReplicaStatuses[0].Phase)

		// Pass 2: DeleteAllOf old4.
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		// Pass 3: prunes old4 and births fresh 8-host Provisioning replica.
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
		assert.Equal(t, rayv1.MultiHostReplicaProvisioning, cluster.Status.MultiHostReplicaStatuses[0].Phase)
		assert.Equal(t, int32(8), cluster.Status.MultiHostReplicaStatuses[0].ExpectedHosts)
	})

	t.Run("4 to 1 drains multi-host before single-host Pod creation", func(t *testing.T) {
		cluster := newMultiHostTestCluster("mutate-4-1", newMultiHostWorkerGroup("tpu", 1, 1))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		objs := []client.Object{cluster, headPod, headSvc}
		for h := range 4 {
			objs = append(objs, newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-old4", 0, h, now))
		}
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: "tpu-old4", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 4, StartTime: newMultiHostStartTime(now)},
		}
		fakeClient := clientFake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).WithObjects(objs...).Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		// Pass 1: stages old4 Deleting and skips single-host creation.
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		var pods corev1.PodList
		require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
		assert.Len(t, pods.Items, 4, "must not create single-host Pods while multi-host Pods exist")

		// Pass 2: drains old4 via DeleteAllOf.
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
		assert.Empty(t, pods.Items)

		// Pass 3: prunes old4 and creates 1 single-host worker Pod.
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
		assert.Len(t, pods.Items, 1)
		assert.Empty(t, pods.Items[0].Labels[utils.RayWorkerReplicaNameKey])
	})
}

func TestMultiHost_RemovedWorkerGroupSpec(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// Active group "kept" has Replicas=0; removed group "gone" has both Provisioning and Active entries.
	cluster := newMultiHostTestCluster("removed-group", newMultiHostWorkerGroup("kept", 0, 2))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	goneProvPod := newLabeledMultiHostWorkerPod(cluster, "gone", "gone-prov", 0, 0, now)
	goneActPod0 := newLabeledMultiHostWorkerPod(cluster, "gone", "gone-act", 1, 0, now)
	goneActPod1 := newLabeledMultiHostWorkerPod(cluster, "gone", "gone-act", 1, 1, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "gone", ReplicaName: "gone-prov", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		{GroupName: "gone", ReplicaName: "gone-act", ReplicaIndex: 1, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, goneProvPod, goneActPod0, goneActPod1).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Pass 1: transitions BOTH Provisioning and Active entries of removed group to Deleting (excluded from Phase B).
	res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	require.Len(t, cluster.Status.MultiHostReplicaStatuses, 2)
	for _, entry := range cluster.Status.MultiHostReplicaStatuses {
		assert.Equal(t, rayv1.MultiHostReplicaDeleting, entry.Phase)
	}

	// Pass 2: DeleteAllOf drains both replicas.
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	var pods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Empty(t, pods.Items)

	// Pass 3: prunes both entries.
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	assert.Empty(t, cluster.Status.MultiHostReplicaStatuses)
}

func TestMultiHost_UpgradeAdoptionAndLegacyFallback(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	t.Run("MHI=true upgrade adoption adopts healthy as Active and colliding/incomplete as Deleting", func(t *testing.T) {
		cluster := newMultiHostTestCluster("adopt-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		// Healthy complete slice at index 0
		a0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-aaa", 0, 0, now)
		a1 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-aaa", 0, 1, now)
		// Colliding replicaIndex 0 duplicate
		b0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-bbb", 0, 0, now)
		b1 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-bbb", 0, 1, now)
		// Incomplete slice at index 1
		c0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-ccc", 1, 0, now)

		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
			WithObjects(cluster, headPod, headSvc, a0, a1, b0, b1, c0).
			Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))

		phaseByName := map[string]rayv1.MultiHostReplicaPhase{}
		for _, e := range cluster.Status.MultiHostReplicaStatuses {
			phaseByName[e.ReplicaName] = e.Phase
		}
		assert.Equal(t, rayv1.MultiHostReplicaActive, phaseByName["tpu-aaa"])
		assert.Equal(t, rayv1.MultiHostReplicaDeleting, phaseByName["tpu-bbb"])
		assert.Equal(t, rayv1.MultiHostReplicaDeleting, phaseByName["tpu-ccc"])
	})

	t.Run("legacy unlabeled multi-host fallback injects no MHI labels and converges", func(t *testing.T) {
		cluster := newMultiHostTestCluster("legacy-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		unlabeledPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "legacy-worker-0",
				Namespace: cluster.Namespace,
				Labels: map[string]string{
					utils.RayClusterLabelKey:   cluster.Name,
					utils.RayNodeTypeLabelKey:  string(rayv1.WorkerNode),
					utils.RayNodeGroupLabelKey: "tpu",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "ray-worker", Image: "rayproject/ray:2.46.0"}},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		}
		// Include a stale MultiHostReplicaStatuses entry to verify it gets pruned when 0 labeled Pods exist.
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: "tpu-stale", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		}

		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
			WithObjects(cluster, headPod, headSvc, unlabeledPod).
			Build()
		rec := events.NewFakeRecorder(32)
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: rec,
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		// Reconcile 1: creates 1 more legacy Pod without MHI labels, prunes stale status, emits UnlabeledMultiHostPodsDetected.
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		evs := drainRecorderEvents(rec)
		assert.True(t, func() bool {
			for _, ev := range evs {
				if ev != "" && strings.Contains(ev, string(utils.UnlabeledMultiHostPodsDetected)) {
					return true
				}
			}
			return false
		}(), "expected UnlabeledMultiHostPodsDetected warning event, got %v", evs)

		var pods corev1.PodList
		require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
		require.Len(t, pods.Items, 2)
		for _, p := range pods.Items {
			assert.Empty(t, p.Labels[utils.RayWorkerReplicaNameKey], "legacy fallback must not inject multi-host labels")
			assert.Empty(t, p.Labels[utils.RayWorkerReplicaIndexKey])
			assert.Empty(t, p.Labels[utils.RayHostIndexKey])
		}

		setAllWorkerPodsRunningAndReady(ctx, t, fakeClient, cluster)
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		assert.Empty(t, cluster.Status.MultiHostReplicaStatuses)
		assert.Equal(t, rayv1.Ready, cluster.Status.State)
		assert.True(t, meta.IsStatusConditionTrue(cluster.Status.Conditions, string(rayv1.RayClusterProvisioned)))
	})
}

func TestMultiHost_FairShareChunking_W16RaceSafety(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// Two groups with 1 replica of 40 hosts each (80 total > B=64).
	cluster := newMultiHostTestCluster("chunk-cluster",
		newMultiHostWorkerGroup("grp-a", 1, 40),
		newMultiHostWorkerGroup("grp-b", 1, 40),
	)
	headPod, headSvc := newReadyHeadPodAndService(cluster)

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		Build()
	rec := events.NewFakeRecorder(64)
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: rec,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Pass 1: stages 1 Provisioning replica per group, 0 Pods created.
	res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter)

	// Pass 2: creates exactly B=64 Pods (32 in grp-a, 32 in grp-b) with W=16 concurrency and 50ms requeue.
	res2, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res2.RequeueAfter)

	var pods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Len(t, pods.Items, maxPodCreatesPerReconcile)
	countA, countB := 0, 0
	for _, p := range pods.Items {
		switch p.Labels[utils.RayNodeGroupLabelKey] {
		case "grp-a":
			countA++
		case "grp-b":
			countB++
		}
		assert.NotEmpty(t, p.Name)
		assert.Empty(t, p.GenerateName, "multi-host Pods must use DeterministicPodName")
	}
	assert.Equal(t, 32, countA, "fair-share must split B=64 evenly across grp-a and grp-b")
	assert.Equal(t, 32, countB)

	evs := drainRecorderEvents(rec)
	chunkEventCount := 0
	for _, ev := range evs {
		if strings.Contains(ev, string(utils.CreatedWorkerPodChunk)) {
			chunkEventCount++
		}
	}
	assert.Equal(t, 2, chunkEventCount, "expected 1 chunk-level event per group instead of 64 per-Pod events")

	// Pass 3: creates remaining 16 Pods (8 per group) -> 80 total.
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Len(t, pods.Items, 80)
}

func TestMultiHost_InFlightCreatesRecordingAndWakeup(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("inflight-cluster", newMultiHostWorkerGroup("tpu", 1, 4))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 4, StartTime: newMultiHostStartTime(now)},
	}

	// Host 0: success; Host 1: AlreadyExists; Host 2: ambiguous transport error; Host 3: definite 429 APIStatus rejection.
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pod, ok := obj.(*corev1.Pod); ok {
					switch pod.Labels[utils.RayHostIndexKey] {
					case "0":
						return nil // simulate watch lag: created on server, not yet in cache
					case "1":
						return k8serrors.NewAlreadyExists(schema.GroupResource{Resource: "pods"}, pod.Name)
					case "2":
						return errors.New("connection reset by peer") // ambiguous transport error
					case "3":
						return k8serrors.NewTooManyRequests("rate limited", 1) // definite APIStatus rejection
					}
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	res, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err, "totalChunkSucceeded > 0 with Tier-3 error returns (200ms, nil)")
	assert.Equal(t, chunkTransientRequeueDelay, res.requeueAfter)

	r.multiHostMu.Lock()
	rep := r.multiHostStates[client.ObjectKeyFromObject(cluster)].replicas["tpu-r0"]
	require.NotNil(t, rep)
	_, has0 := rep.inFlightCreates[0]
	_, has1 := rep.inFlightCreates[1]
	_, has2 := rep.inFlightCreates[2]
	_, has3 := rep.inFlightCreates[3]
	r.multiHostMu.Unlock()

	assert.True(t, has0, "nil err must record inFlightCreates")
	assert.True(t, has1, "AlreadyExists must record inFlightCreates")
	assert.True(t, has2, "ambiguous transport error must record inFlightCreates")
	assert.False(t, has3, "definite 429 APIStatus rejection must NOT record inFlightCreates")

	// When all missing hosts are suppressed solely by unexpired inFlightCreates, minRequeueAfter wakes at remaining TTL.
	now = now.Add(5 * time.Second)
	r.multiHostMu.Lock()
	rep.inFlightCreates[3] = now.Add(-5 * time.Second)
	r.multiHostMu.Unlock()

	resWake, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	assert.Equal(t, 10*time.Second, resWake.requeueAfter, "must wake when inFlightCreateTTL expires instead of 300s default")
}

func TestMultiHost_Tier2QuotaPartialSiblingAndNoStall(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// Replicas=3, NumOfHosts=4. Two Provisioning replicas already exist (rep0 and rep1).
	// rep1 hits QuotaExceeded; rep0 must continue chunking and seal Active without 2m false stall!
	cluster := newMultiHostTestCluster("quota-sibling", newMultiHostWorkerGroup("tpu", 3, 4))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-rep0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 4, StartTime: newMultiHostStartTime(now)},
		{GroupName: "tpu", ReplicaName: "tpu-rep1", ReplicaIndex: 1, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 4, StartTime: newMultiHostStartTime(now)},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pod, ok := obj.(*corev1.Pod); ok {
					if pod.Labels[utils.RayWorkerReplicaNameKey] == "tpu-rep1" {
						return k8serrors.NewForbidden(corev1.Resource("pods"), pod.Name, errors.New("exceeded quota: compute-resources"))
					}
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}
	// Hold host 3 of rep0 as in-flight across Reconcile 1 and Reconcile 2 (+50ms < 15s TTL)
	// so rep0 stays Provisioning until after the 30s backoff expires at +31s.
	r.multiHostMu.Lock()
	st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
	rep0State := getOrInitReplicaStateLocked(st, "tpu-rep0")
	rep0State.inFlightCreates[3] = now
	r.multiHostMu.Unlock()

	// Reconcile 1: rep1 fails with QuotaExceeded -> ONLY rep1 transitions to Deleting (50ms requeue),
	// rep0 remains Provisioning, and RayClusterReplicaFailure=True (Reason: QuotaExceeded) is set.
	res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter, "Deleting transition must not be delayed by 30s backoff")

	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	phaseByName := map[string]rayv1.MultiHostReplicaPhase{}
	for _, e := range cluster.Status.MultiHostReplicaStatuses {
		phaseByName[e.ReplicaName] = e.Phase
	}
	assert.Equal(t, rayv1.MultiHostReplicaProvisioning, phaseByName["tpu-rep0"], "sibling rep0 must remain Provisioning")
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, phaseByName["tpu-rep1"], "failing rep1 must transition to Deleting")
	cond := meta.FindStatusCondition(cluster.Status.Conditions, string(rayv1.RayClusterReplicaFailure))
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, string(utils.QuotaExceeded), cond.Reason)

	// Reconcile 2 (50ms later, still within 30s backoff): rep1 drains/prunes, AND sibling rep0
	// finishes creating hosts 0..2 while birthing is backed off!
	now = now.Add(50 * time.Millisecond)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)

	var rep0Pods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &rep0Pods, common.RayClusterMultiHostReplicaPodsAssociationOptions(cluster, "tpu", "tpu-rep0").ToListOptions()...))
	assert.Len(t, rep0Pods.Items, 3, "sibling rep0 must continue chunking hosts 0..2 while birthing is backed off")

	// Advance past 30s backoff (and 15s inFlightCreateTTL) while rep0 is STILL Provisioning (3/4 Pods):
	// hardAttempts == 1 -> effectiveMaxConcurrentProvisioningPerGroup == 1 -> NO 2nd Provisioning replica birthed!
	now = now.Add(31 * time.Second)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	provCount := 0
	for _, e := range cluster.Status.MultiHostReplicaStatuses {
		if e.Phase == rayv1.MultiHostReplicaProvisioning {
			provCount++
		}
	}
	assert.Equal(t, 1, provCount, "effectiveMaxConcurrentProvisioningPerGroup must be lowered to 1 while hardAttempts > 0")

	// Verify rep0 now has all 4 hosts, and next reconcile seals rep0 Active and resets hardAttempts & condition!
	require.NoError(t, fakeClient.List(ctx, &rep0Pods, common.RayClusterMultiHostReplicaPodsAssociationOptions(cluster, "tpu", "tpu-rep0").ToListOptions()...))
	assert.Len(t, rep0Pods.Items, 4)

	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	assert.Nil(t, meta.FindStatusCondition(cluster.Status.Conditions, string(rayv1.RayClusterReplicaFailure)),
		"sealing a replica Active must reset Tier-2 backoff and clear RayClusterReplicaFailure")
}

func TestMultiHost_Tier3TransientErrors(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	transientErrors := []struct {
		name string
		err  error
	}{
		{"429 TooManyRequests", k8serrors.NewTooManyRequests("busy", 1)},
		{"500 InternalError", k8serrors.NewInternalError(errors.New("boom"))},
		{"401 Unauthorized", k8serrors.NewUnauthorized("expired token")},
		{"generic webhook 403", k8serrors.NewForbidden(corev1.Resource("pods"), "w", errors.New("admission webhook kuberay-tpu-webhook failed: lister not synced"))},
	}

	for _, tc := range transientErrors {
		t.Run(tc.name, func(t *testing.T) {
			cluster := newMultiHostTestCluster("tier3-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
			headPod, headSvc := newReadyHeadPodAndService(cluster)
			cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
				{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
			}
			fakeClient := clientFake.NewClientBuilder().
				WithScheme(s).
				WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
				WithObjects(cluster, headPod, headSvc).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
						return tc.err
					},
				}).
				Build()
			r := &RayClusterReconciler{
				Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
				nowFunc:                    func() time.Time { return now },
			}

			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
			require.Error(t, err)
			require.NotErrorIs(t, err, utils.ErrFailedCreateWorkerPod, "Tier-3 raw error must NOT be joined with ErrFailedCreateWorkerPod")

			require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
			assert.Nil(t, meta.FindStatusCondition(cluster.Status.Conditions, string(rayv1.RayClusterReplicaFailure)),
				"Tier-3 transient errors must never set RayClusterReplicaFailure=True")
			require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
			assert.Equal(t, rayv1.MultiHostReplicaProvisioning, cluster.Status.MultiHostReplicaStatuses[0].Phase,
				"Tier-3 transient errors must not tear down Provisioning replica")

			r.multiHostMu.Lock()
			if st := r.multiHostStates[client.ObjectKeyFromObject(cluster)]; st != nil {
				if g := st.groups["tpu"]; g != nil {
					assert.Zero(t, g.hardAttempts)
					assert.Empty(t, g.hardReason)
				}
			}
			r.multiHostMu.Unlock()
		})
	}

	// Verify Tier-2 InvalidPodSpec classification (Invalid + PodSecurity Forbidden).
	reason, isHard := classifyMultiHostCreateError(k8serrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, "p", field.ErrorList{field.Invalid(field.NewPath("spec"), "x", "bad")}))
	assert.True(t, isHard)
	assert.Equal(t, string(utils.InvalidPodSpec), reason)

	reason, isHard = classifyMultiHostCreateError(k8serrors.NewForbidden(corev1.Resource("pods"), "p", errors.New("violates PodSecurity \"restricted:latest\"")))
	assert.True(t, isHard)
	assert.Equal(t, string(utils.InvalidPodSpec), reason)

	reason, isHard = classifyMultiHostCreateError(k8serrors.NewForbidden(corev1.Resource("pods"), "p", errors.New("maximum cpu usage per Pod is 4, but limit is 8")))
	assert.True(t, isHard)
	assert.Equal(t, string(utils.InvalidPodSpec), reason)
}

func TestMultiHost_ScaledFaultOnlyThrashGuardAndStallDetection(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	t.Run("scaled fault-only thrash guard ignores WorkersToDelete and arms only on new faults", func(t *testing.T) {
		// Replicas=2 -> threshold = max(3, 2) = 3 faults in 5m; 4th fault arms 30s backoff.
		cluster := newMultiHostTestCluster("thrash-cluster", newMultiHostWorkerGroup("tpu", 2, 2))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
			WithObjects(cluster, headPod, headSvc).
			Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(64),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		// Non-fault WorkersToDelete transitions must NOT count toward recentFaults.
		wtdPod0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-wtd", 0, 0, now)
		wtdPod1 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-wtd", 0, 1, now)
		require.NoError(t, fakeClient.Create(ctx, wtdPod0))
		require.NoError(t, fakeClient.Create(ctx, wtdPod1))
		cluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{wtdPod0.Name}
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: "tpu-wtd", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		}
		_, err := r.reconcilePodsWithResult(ctx, cluster)
		require.NoError(t, err)
		r.multiHostMu.Lock()
		assert.Empty(t, r.multiHostStates[client.ObjectKeyFromObject(cluster)].groups["tpu"].recentFaults, "WorkersToDelete must not count as fault")
		r.multiHostMu.Unlock()
		require.NoError(t, fakeClient.Delete(ctx, wtdPod0))
		require.NoError(t, fakeClient.Delete(ctx, wtdPod1))
		cluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = nil

		// Trigger 4 Active -> Deleting partial-loss faults within 5m.
		for i := range 4 {
			repName := fmt.Sprintf("tpu-fault-%d", i)
			// Only host 0 present (partial loss on Active 2-host replica).
			p0 := newLabeledMultiHostWorkerPod(cluster, "tpu", repName, 0, 0, now)
			require.NoError(t, fakeClient.Create(ctx, p0))
			cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
				{GroupName: "tpu", ReplicaName: repName, ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
			}
			_, err := r.reconcilePodsWithResult(ctx, cluster)
			require.NoError(t, err)
			require.NoError(t, fakeClient.Delete(ctx, p0))
			now = now.Add(10 * time.Second)
		}

		// After 4th fault (> threshold 3), thrash guard is armed with 30s backoff (thrashAttempts == 1).
		r.multiHostMu.Lock()
		grp := r.multiHostStates[client.ObjectKeyFromObject(cluster)].groups["tpu"]
		assert.Equal(t, 1, grp.thrashAttempts)
		firstDeadline := grp.thrashNextRetryAt
		r.multiHostMu.Unlock()

		// Subsequent reconcile with NO new fault must NOT re-arm or escalate thrashAttempts!
		cluster.Status.MultiHostReplicaStatuses = nil
		resBackoff, err := r.reconcilePodsWithResult(ctx, cluster)
		require.NoError(t, err)
		assert.Empty(t, resBackoff.nextStatuses, "thrash backoff must block new replica births")
		assert.Positive(t, resBackoff.requeueAfter, "backed-off birth must schedule minRequeueAfter wakeup")

		r.multiHostMu.Lock()
		assert.Equal(t, 1, grp.thrashAttempts, "subsequent reconcile without new fault must not re-arm/escalate thrash guard")
		assert.Equal(t, firstDeadline, grp.thrashNextRetryAt)
		r.multiHostMu.Unlock()

		cond, ok := r.getMultiHostReplicaFailureCondition(cluster)
		require.True(t, ok)
		assert.Equal(t, string(utils.MultiHostReplicaThrashing), cond.Reason)
	})

	t.Run("zero-write stall detection transitions Provisioning to Deleting after 2m", func(t *testing.T) {
		cluster := newMultiHostTestCluster("stall-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
		headPod, headSvc := newReadyHeadPodAndService(cluster)
		startTime := now.Add(-3 * time.Minute)
		host0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-stalled", 0, 0, now.Add(-2*time.Minute-5*time.Second))
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: "tpu-stalled", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(startTime)},
		}

		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
			WithObjects(cluster, headPod, headSvc, host0).
			Build()
		rec := events.NewFakeRecorder(16)
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: rec,
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		res, err := r.reconcilePodsWithResult(ctx, cluster)
		require.NoError(t, err)
		assert.Equal(t, chunkFastRequeueDelay, res.requeueAfter)
		require.Len(t, res.nextStatuses, 1)
		assert.Equal(t, rayv1.MultiHostReplicaDeleting, res.nextStatuses[0].Phase)
		evs := drainRecorderEvents(rec)
		assert.True(t, func() bool {
			for _, ev := range evs {
				if strings.Contains(ev, string(utils.MultiHostReplicaProvisioningStalled)) {
					return true
				}
			}
			return false
		}(), "expected MultiHostReplicaProvisioningStalled warning event, got %v", evs)
	})
}

func TestMultiHost_PerGroupSuspendAndMultiGroupFailureOrdering(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	grpA := newMultiHostWorkerGroup("grp-a", 1, 2)
	grpA.Suspend = new(true)
	grpB := newMultiHostWorkerGroup("grp-b", 1, 2)
	cluster := newMultiHostTestCluster("group-suspend", grpA, grpB)
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	podA := newLabeledMultiHostWorkerPod(cluster, "grp-a", "grp-a-r0", 0, 0, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "grp-a", ReplicaName: "grp-a-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	var deleteCalls atomic.Int32
	var skipDelete atomic.Bool
	skipDelete.Store(true)
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, podA).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteCalls.Add(1)
				if skipDelete.Load() {
					return nil
				}
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Pass 1: stages grp-a-r0 Deleting without calling DeleteAllOf.
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, int32(0), deleteCalls.Load())

	// Pass 2: calls group DeleteAllOf.
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.NoError(t, err)
	assert.Equal(t, int32(1), deleteCalls.Load())

	// Pass 3 (1s later): suppressed by group 3s cooldown, returns 2s requeueAfter.
	now = now.Add(time.Second)
	res3, err := r.reconcilePodsWithResult(ctx, func() *rayv1.RayCluster {
		var c rayv1.RayCluster
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), &c))
		return &c
	}())
	require.NoError(t, err)
	assert.Equal(t, int32(1), deleteCalls.Load())
	assert.Equal(t, 2*time.Second, res3.requeueAfter)

	// Multi-group RayClusterReplicaFailure ordering: picks first failing group in Spec.WorkerGroupSpecs order
	// and lists all failing group names in Message.
	cluster.Spec.WorkerGroupSpecs[0].Suspend = nil
	r.multiHostMu.Lock()
	st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
	ga := getOrInitGroupStateLocked(st, "grp-a", workerGroupSpecDigest(&cluster.Spec.WorkerGroupSpecs[0]))
	ga.hardReason = string(utils.QuotaExceeded)
	ga.hardMessage = "exceeded quota"
	ga.hardAttempts = 1
	gb := getOrInitGroupStateLocked(st, "grp-b", workerGroupSpecDigest(&cluster.Spec.WorkerGroupSpecs[1]))
	gb.thrashAttempts = 1
	r.multiHostMu.Unlock()

	cond, ok := r.getMultiHostReplicaFailureCondition(cluster)
	require.True(t, ok)
	assert.Equal(t, string(utils.QuotaExceeded), cond.Reason, "must pick first failing group in Spec.WorkerGroupSpecs order")
	assert.Contains(t, cond.Message, "grp-a")
	assert.Contains(t, cond.Message, "grp-b")
}

func TestMultiHost_FeatureGateRollbackPreservesLivePods(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, false)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// Simulate an emergency rollback (RayMultiHostIndexing: true -> false) on a running
	// multi-host cluster whose healthy Pods carry ray.io/worker-group-replica-name.
	cluster := newMultiHostTestCluster("rollback-cluster", newMultiHostWorkerGroup("tpu", 1, 4))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	objs := []client.Object{cluster, headPod, headSvc}
	for h := range 4 {
		objs = append(objs, newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, h, now))
	}
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 4, StartTime: newMultiHostStartTime(now)},
	}

	var deleteCalls, deleteAllOfCalls atomic.Int32
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				deleteCalls.Add(1)
				return c.Delete(ctx, obj, opts...)
			},
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteAllOfCalls.Add(1)
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  fakeClient,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Run multiple reconciles after rollback; zero Pods may be deleted and cluster must remain Ready/Provisioned.
	for range 3 {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.NoError(t, err)
	}
	assert.Zero(t, deleteCalls.Load(), "rollback to RayMultiHostIndexing=false must not delete live labeled Pods")
	assert.Zero(t, deleteAllOfCalls.Load(), "rollback to RayMultiHostIndexing=false must not call DeleteAllOf on live labeled Pods")

	var pods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Len(t, pods.Items, 4)

	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	assert.Equal(t, rayv1.Ready, cluster.Status.State)
	assert.True(t, meta.IsStatusConditionTrue(cluster.Status.Conditions, string(rayv1.RayClusterProvisioned)))
}

func TestMultiHost_TryPruneDeletingReplica_ClusterDeleteCooldownRetry(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("prune-retry-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
	liveStraggler := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 0, now)
	entry := rayv1.MultiHostReplicaStatus{
		GroupName:     "tpu",
		ReplicaName:   "tpu-r0",
		ReplicaIndex:  0,
		Phase:         rayv1.MultiHostReplicaDeleting,
		ExpectedHosts: 2,
		StartTime:     newMultiHostStartTime(now),
	}

	var deleteAllOfCalls atomic.Int32
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithObjects(cluster).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteAllOfCalls.Add(1)
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()

	apiReader := &staleReader{
		Reader: fakeClient,
		listFunc: func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
			if pl, ok := list.(*corev1.PodList); ok {
				pl.Items = []corev1.Pod{*liveStraggler.DeepCopy()}
				return nil
			}
			return fakeClient.List(ctx, list, opts...)
		},
	}

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  apiReader,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(16),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Simulate Suspend/Recreate Pass 2 where lastClusterDeleteAllOf > lastCreateAttemptAt,
	// leaving rep.lastDeleteAllOf zero.
	r.multiHostMu.Lock()
	st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
	st.lastClusterDeleteAllOf = now.Add(time.Second)
	rep := getOrInitReplicaStateLocked(st, "tpu-r0")
	rep.lastCreateAttemptAt = now
	r.multiHostMu.Unlock()

	// At t=+2s (1s after cluster DeleteAllOf, < 3s cooldown): defers without retry DeleteAllOf.
	pruned, waitDur, err := r.tryPruneDeletingReplica(ctx, cluster, entry, now.Add(2*time.Second))
	require.NoError(t, err)
	assert.False(t, pruned)
	assert.Equal(t, time.Second, waitDur)
	assert.Zero(t, deleteAllOfCalls.Load(), "must respect 3s cooldown relative to lastClusterDeleteAllOf")

	// At t=+5s (4s after cluster DeleteAllOf, >= 3s cooldown, still inside 15s window):
	// must issue retry DeleteAllOf for the live straggler Pod even though rep.lastDeleteAllOf was zero.
	pruned, waitDur, err = r.tryPruneDeletingReplica(ctx, cluster, entry, now.Add(5*time.Second))
	require.NoError(t, err)
	assert.False(t, pruned)
	assert.Equal(t, time.Second, waitDur)
	assert.Equal(t, int32(1), deleteAllOfCalls.Load(), "must retry DeleteAllOf once cooldown elapses after lastClusterDeleteAllOf")
}

func TestMultiHost_MixedTier2AndTier3PreservesTier2Condition(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("mixed-t2-t3",
		newMultiHostWorkerGroup("grp-a", 1, 2),
		newMultiHostWorkerGroup("grp-b", 1, 2),
	)
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "grp-a", ReplicaName: "grp-a-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		{GroupName: "grp-b", ReplicaName: "grp-b-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
				if pod, ok := obj.(*corev1.Pod); ok {
					if pod.Labels[utils.RayNodeGroupLabelKey] == "grp-a" {
						return k8serrors.NewForbidden(corev1.Resource("pods"), pod.Name, errors.New("exceeded quota"))
					}
					return k8serrors.NewTooManyRequests("apiserver busy", 1)
				}
				return nil
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  fakeClient,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
	require.Error(t, err)
	assert.True(t, k8serrors.IsTooManyRequests(err))
	require.NotErrorIs(t, err, utils.ErrFailedCreateWorkerPod)

	require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
	cond := meta.FindStatusCondition(cluster.Status.Conditions, string(rayv1.RayClusterReplicaFailure))
	require.NotNil(t, cond, "Group A Tier-2 QuotaExceeded condition must remain visible when Group B hits Tier-3 429")
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, string(utils.QuotaExceeded), cond.Reason)
	assert.Contains(t, cond.Message, "grp-a")
}

func TestMultiHost_PartialReconcilePersistsStatusOnLaterGroupError(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	t.Run("Group A Active fault transition persists even when single-host Group B returns unhealthy-pod error", func(t *testing.T) {
		grpA := newMultiHostWorkerGroup("grp-a", 1, 2)
		grpB := newMultiHostWorkerGroup("grp-b", 1, 1)
		cluster := newMultiHostTestCluster("partial-err", grpA, grpB)
		headPod, headSvc := newReadyHeadPodAndService(cluster)

		// Group A has partial loss (only host 0 of 2) -> Active -> Deleting + recentFaults++.
		aPod0 := newLabeledMultiHostWorkerPod(cluster, "grp-a", "grp-a-r0", 0, 0, now)
		// Group B has a failed worker Pod -> reconcileSingleHostWorkerGroup deletes it and returns an error.
		bFailedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "grp-b-failed",
				Namespace: cluster.Namespace,
				Labels: map[string]string{
					utils.RayClusterLabelKey:       cluster.Name,
					utils.RayNodeTypeLabelKey:      string(rayv1.WorkerNode),
					utils.RayNodeGroupLabelKey:     "grp-b",
					utils.RayWorkerReplicaIndexKey: "0",
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: "ray-worker", Image: "rayproject/ray:2.46.0"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodFailed},
		}
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "grp-a", ReplicaName: "grp-a-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		}

		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
			WithObjects(cluster, headPod, headSvc, aPod0, bFailedPod).
			Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cluster)})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unhealthy worker Pods")

		require.NoError(t, fakeClient.Get(ctx, client.ObjectKeyFromObject(cluster), cluster))
		require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
		assert.Equal(t, rayv1.MultiHostReplicaDeleting, cluster.Status.MultiHostReplicaStatuses[0].Phase,
			"Group A's Deleting transition must be persisted even when Group B returns an error")

		r.multiHostMu.Lock()
		assert.Len(t, r.multiHostStates[client.ObjectKeyFromObject(cluster)].groups["grp-a"].recentFaults, 1)
		r.multiHostMu.Unlock()
	})

	t.Run("reconcileClusterSuspendMultiHost preserves pruned entries when later entry fails APIReader.List", func(t *testing.T) {
		cluster := newMultiHostTestCluster("suspend-partial-prune", newMultiHostWorkerGroup("tpu", 2, 2))
		cluster.Spec.Suspend = new(true)
		meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{
			Type:   string(rayv1.RayClusterSuspending),
			Status: metav1.ConditionTrue,
			Reason: string(rayv1.RayClusterSuspending),
		})
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaDeleting, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
			{GroupName: "tpu", ReplicaName: "tpu-r1", ReplicaIndex: 1, Phase: rayv1.MultiHostReplicaDeleting, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		}

		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}).
			WithObjects(cluster).
			Build()
		injectedErr := errors.New("apireader list failure")
		apiReader := &staleReader{
			Reader: fakeClient,
			listFunc: func(_ context.Context, _ client.ObjectList, _ ...client.ListOption) error {
				return injectedErr
			},
		}
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: apiReader, Scheme: s, Recorder: events.NewFakeRecorder(16),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			nowFunc:                    func() time.Time { return now },
		}

		// Entry 0 has no recent create attempt (prunes immediately); Entry 1 is inside 15s window (hits APIReader.List error).
		r.multiHostMu.Lock()
		st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
		rep1 := getOrInitReplicaStateLocked(st, "tpu-r1")
		rep1.lastCreateAttemptAt = now.Add(-2 * time.Second)
		rep1.lastDeleteAllOf = now
		r.multiHostMu.Unlock()

		res, err := r.reconcileClusterSuspendMultiHost(ctx, cluster)
		require.ErrorIs(t, err, injectedErr)
		assert.True(t, res.statusesUpdated)
		require.Len(t, res.nextStatuses, 1)
		assert.Equal(t, "tpu-r1", res.nextStatuses[0].ReplicaName, "already-pruned tpu-r0 must not be restored on error")
	})
}

func TestMultiHost_ThrashGuardCountsProvisioningFaultsStallsAndActiveTotalLoss(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// Replicas=1 -> thrashThreshold = max(3, 1) = 3; 4th fault arms thrash guard.
	cluster := newMultiHostTestCluster("thrash-all-faults", newMultiHostWorkerGroup("tpu", 1, 2))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Fault 1: Provisioning unhealthy Pod (RestartPolicy: Never + PodFailed).
	failedProvPod := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-prov-fail", 0, 0, now)
	failedProvPod.Spec.RestartPolicy = corev1.RestartPolicyNever
	failedProvPod.Status.Phase = corev1.PodFailed
	require.NoError(t, fakeClient.Create(ctx, failedProvPod))
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-prov-fail", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}
	res1, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	require.Len(t, res1.nextStatuses, 1)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, res1.nextStatuses[0].Phase)
	require.NoError(t, fakeClient.Delete(ctx, failedProvPod))

	// Fault 2: Provisioning 2m stall.
	now = now.Add(10 * time.Second)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-stall", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now.Add(-3 * time.Minute))},
	}
	res2, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	require.Len(t, res2.nextStatuses, 1)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, res2.nextStatuses[0].Phase)

	// Faults 3 & 4: Unexpected Active total-loss (0 Pods remaining, e.g., TPU slice preemption).
	for i := range 2 {
		now = now.Add(10 * time.Second)
		cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: fmt.Sprintf("tpu-preempt-%d", i), ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		}
		_, err := r.reconcilePodsWithResult(ctx, cluster)
		require.NoError(t, err)
	}

	r.multiHostMu.Lock()
	grp := r.multiHostStates[client.ObjectKeyFromObject(cluster)].groups["tpu"]
	assert.Len(t, grp.recentFaults, 4)
	assert.Equal(t, 1, grp.thrashAttempts, "4 faults across Provisioning crash, stall, and Active total-loss must arm thrash guard")
	r.multiHostMu.Unlock()

	// Next reconcile must block new births while backed off.
	cluster.Status.MultiHostReplicaStatuses = nil
	resBlocked, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	assert.Empty(t, resBlocked.nextStatuses)
	assert.Positive(t, resBlocked.requeueAfter)
}

func TestMultiHost_SharedDeleteCooldownAcrossClusterGroupAndReplica(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("shared-cooldown", newMultiHostWorkerGroup("tpu", 1, 2))
	entry := rayv1.MultiHostReplicaStatus{
		GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0,
		Phase: rayv1.MultiHostReplicaDeleting, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now),
	}

	var deleteAllOfCalls atomic.Int32
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithObjects(cluster).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteAllOfCalls.Add(1)
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()

	t.Run("tryPruneDeletingReplica honors group lastDeleteAllOf inside 15s window", func(t *testing.T) {
		deleteAllOfCalls.Store(0)
		liveStraggler := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 0, now)
		apiReader := &staleReader{
			Reader: fakeClient,
			listFunc: func(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
				if pl, ok := list.(*corev1.PodList); ok {
					pl.Items = []corev1.Pod{*liveStraggler.DeepCopy()}
				}
				return nil
			},
		}
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: apiReader, Scheme: s, Recorder: events.NewFakeRecorder(16),
			nowFunc: func() time.Time { return now },
		}
		r.multiHostMu.Lock()
		st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
		grp := getOrInitGroupStateLocked(st, "tpu", workerGroupSpecDigest(&cluster.Spec.WorkerGroupSpecs[0]))
		grp.lastDeleteAllOf = now.Add(time.Second)
		rep := getOrInitReplicaStateLocked(st, "tpu-r0")
		rep.lastCreateAttemptAt = now
		r.multiHostMu.Unlock()

		pruned, waitDur, err := r.tryPruneDeletingReplica(ctx, cluster, entry, now.Add(2*time.Second))
		require.NoError(t, err)
		assert.False(t, pruned)
		assert.Equal(t, time.Second, waitDur)
		assert.Zero(t, deleteAllOfCalls.Load(), "must not fire redundant per-replica DeleteAllOf when group DeleteAllOf ran 1s ago")
	})

	t.Run("drainDeletingReplica honors cluster lastClusterDeleteAllOf cooldown", func(t *testing.T) {
		deleteAllOfCalls.Store(0)
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(16),
			nowFunc: func() time.Time { return now },
		}
		r.multiHostMu.Lock()
		st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
		st.lastClusterDeleteAllOf = now
		r.multiHostMu.Unlock()

		livePod := *newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 0, now)
		pruned, waitDur, err := r.drainDeletingReplica(ctx, cluster, entry, []corev1.Pod{livePod}, now.Add(time.Second))
		require.NoError(t, err)
		assert.False(t, pruned)
		assert.Equal(t, 2*time.Second, waitDur)
		assert.Zero(t, deleteAllOfCalls.Load(), "drainDeletingReplica must respect cluster-wide 3s cooldown")
	})
}

func TestMultiHost_ConvergenceBlocksOnNonActiveDeletingEntryForRemovedOrSuspendedGroup(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// Single-host group (no active multi-host groups in Spec), but a removed/suspended multi-host
	// group still has a Deleting entry in Status inside the 15s post-create pruning window.
	cluster := newMultiHostTestCluster("conv-deleting", newMultiHostWorkerGroup("single", 0, 1))
	headPod, _ := newReadyHeadPodAndService(cluster)
	cluster.Status.DesiredWorkerReplicas = 0
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "removed-group", ReplicaName: "removed-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaDeleting, ExpectedHosts: 4, StartTime: newMultiHostStartTime(now)},
	}

	runtimePods := corev1.PodList{Items: []corev1.Pod{*headPod}}
	assert.False(t, isRayClusterConverged(ctx, cluster, nil, headPod, runtimePods, reconcilePodsResult{statusesUpdated: true}),
		"cluster must not report converged while any non-Active MultiHostReplicaStatuses entry remains")
}

func TestMultiHost_PerGroupSpecDigestIsolatesBackoffFromOtherGroups(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("digest-isolation",
		newMultiHostWorkerGroup("grp-a", 1, 2),
		newMultiHostWorkerGroup("grp-b", 1, 2),
	)
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// Arm Tier-2 backoff on Group A.
	r.multiHostMu.Lock()
	st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
	ga := getOrInitGroupStateLocked(st, "grp-a", workerGroupSpecDigest(&cluster.Spec.WorkerGroupSpecs[0]))
	ga.hardReason = string(utils.QuotaExceeded)
	ga.hardMessage = "exceeded quota"
	ga.hardAttempts = 2
	ga.hardNextRetryAt = now.Add(time.Minute)
	r.multiHostMu.Unlock()

	// Unrelated Group B autoscales (Replicas 1 -> 2, Generation 1 -> 2).
	cluster.Generation = 2
	cluster.Spec.WorkerGroupSpecs[1].Replicas = ptr.To[int32](2)
	_, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)

	r.multiHostMu.Lock()
	assert.Equal(t, 2, st.groups["grp-a"].hardAttempts, "Group B autoscaling must NOT wipe Group A backoff")
	assert.Equal(t, string(utils.QuotaExceeded), st.groups["grp-a"].hardReason)
	r.multiHostMu.Unlock()

	// Updating Group A's own Template resets Group A's backoff.
	cluster.Generation = 3
	cluster.Spec.WorkerGroupSpecs[0].Template.Spec.Containers[0].Image = "rayproject/ray:2.47.0"
	_, err = r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)

	r.multiHostMu.Lock()
	assert.Zero(t, st.groups["grp-a"].hardAttempts, "changing Group A's own spec must reset Group A backoff")
	assert.Empty(t, st.groups["grp-a"].hardReason)
	r.multiHostMu.Unlock()
}

func TestMultiHost_LegacyFallbackDeduplicatesEventAndPrunesStaleMixedEntries(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("legacy-mixed", newMultiHostWorkerGroup("tpu", 1, 2))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	unlabeledPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "legacy-unlabeled-0",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey:   cluster.Name,
				utils.RayNodeTypeLabelKey:  string(rayv1.WorkerNode),
				utils.RayNodeGroupLabelKey: "tpu",
			},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-worker", Image: "rayproject/ray:2.46.0"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	liveLabeledPod := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-live", 0, 0, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-live", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		{GroupName: "tpu", ReplicaName: "tpu-vanished", ReplicaIndex: 1, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, unlabeledPod, liveLabeledPod).
		Build()
	rec := events.NewFakeRecorder(32)
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: rec,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	// First reconcile: emits UnlabeledMultiHostPodsDetected once and prunes tpu-vanished while keeping tpu-live.
	res1, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	require.Len(t, res1.nextStatuses, 1)
	assert.Equal(t, "tpu-live", res1.nextStatuses[0].ReplicaName, "stale entry without Pods must be pruned in mixed group")

	// Second reconcile: must NOT emit duplicate UnlabeledMultiHostPodsDetected Warning Event.
	cluster.Status.MultiHostReplicaStatuses = res1.nextStatuses
	_, err = r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)

	evs := drainRecorderEvents(rec)
	unlabeledEvents := 0
	for _, ev := range evs {
		if strings.Contains(ev, string(utils.UnlabeledMultiHostPodsDetected)) {
			unlabeledEvents++
		}
	}
	assert.Equal(t, 1, unlabeledEvents, "UnlabeledMultiHostPodsDetected Warning Event must be deduplicated across reconciles")
}

func TestMultiHost_FeatureGateDisabledSkipsRemovedGroupDrain(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, false)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("disabled-removed", newMultiHostWorkerGroup("single", 0, 1))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	removedPod := newLabeledMultiHostWorkerPod(cluster, "gone-group", "gone-r0", 0, 0, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "gone-group", ReplicaName: "gone-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaDeleting, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	var deleteAllOfCalls atomic.Int32
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, removedPod).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteAllOfCalls.Add(1)
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(16),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
		options: RayClusterReconcilerOptions{
			AllowedNodeLabels: []string{"topology.kubernetes.io/zone"},
		},
	}

	res, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	assert.False(t, res.statusesUpdated)
	assert.Zero(t, deleteAllOfCalls.Load(), "RayMultiHostIndexing=false must skip removed-group DeleteAllOf drain")
}

func TestMultiHost_EphemeralStateCleanedOnExternalManagerAndDeletionTimestamp(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	t.Run("ManagedByExternalController deletes ephemeral state", func(t *testing.T) {
		cluster := newMultiHostTestCluster("ext-managed", newMultiHostWorkerGroup("tpu", 1, 2))
		cluster.Spec.ManagedBy = new("kueue.x-k8s.io/multikueue")
		fakeClient := clientFake.NewClientBuilder().WithScheme(s).WithObjects(cluster).Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(8),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		}
		key := client.ObjectKeyFromObject(cluster)
		r.multiHostMu.Lock()
		r.getOrInitClusterStateLocked(key, cluster.UID)
		r.multiHostMu.Unlock()

		_, err := r.rayClusterReconcile(ctx, cluster)
		require.NoError(t, err)

		r.multiHostMu.Lock()
		_, exists := r.multiHostStates[key]
		r.multiHostMu.Unlock()
		assert.False(t, exists, "ephemeral state must be cleaned up when cluster is managed by external controller")
	})

	t.Run("non-finalizer DeletionTimestamp deletes ephemeral state", func(t *testing.T) {
		cluster := newMultiHostTestCluster("deleting-no-fin", newMultiHostWorkerGroup("tpu", 1, 2))
		cluster.DeletionTimestamp = new(metav1.NewTime(now))
		fakeClient := clientFake.NewClientBuilder().WithScheme(s).Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(8),
			rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		}
		key := client.ObjectKeyFromObject(cluster)
		r.multiHostMu.Lock()
		r.getOrInitClusterStateLocked(key, cluster.UID)
		r.multiHostMu.Unlock()

		_, err := r.rayClusterReconcile(ctx, cluster)
		require.NoError(t, err)

		r.multiHostMu.Lock()
		_, exists := r.multiHostStates[key]
		r.multiHostMu.Unlock()
		assert.False(t, exists, "ephemeral state must be cleaned up when DeletionTimestamp is set")
	})
}

func TestMultiHost_PhaseA2FairShareRoundRobinAcrossGroups(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// 5 multi-host groups each requesting 3 replicas; cluster cap is 8.
	// Fair-share round-robin must give every group at least 1 slot (counts: 2, 2, 2, 1, 1), never starving grp-5.
	cluster := newMultiHostTestCluster("fair-births",
		newMultiHostWorkerGroup("grp-1", 3, 2),
		newMultiHostWorkerGroup("grp-2", 3, 2),
		newMultiHostWorkerGroup("grp-3", 3, 2),
		newMultiHostWorkerGroup("grp-4", 3, 2),
		newMultiHostWorkerGroup("grp-5", 3, 2),
	)
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(32),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	res, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	require.Len(t, res.nextStatuses, maxConcurrentProvisioningPerCluster)

	counts := make(map[string]int)
	for _, entry := range res.nextStatuses {
		counts[entry.GroupName]++
	}
	assert.Equal(t, map[string]int{
		"grp-1": 2,
		"grp-2": 2,
		"grp-3": 2,
		"grp-4": 1,
		"grp-5": 1,
	}, counts, "Phase A2 must allocate births round-robin without starving group 5")
}

func TestMultiHost_RVBarrierConflictNonNumericAndNilAPIReader(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	t.Run("Status Update 409 Conflict does not record statusBarrierRV", func(t *testing.T) {
		cluster := newMultiHostTestCluster("conflict-rv", newMultiHostWorkerGroup("tpu", 1, 2))
		conflictErr := k8serrors.NewConflict(schema.GroupResource{Group: "ray.io", Resource: "rayclusters"}, cluster.Name, errors.New("conflict"))
		fakeClient := clientFake.NewClientBuilder().
			WithScheme(s).
			WithStatusSubresource(&rayv1.RayCluster{}).
			WithObjects(cluster).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(_ context.Context, _ client.Client, _ string, _ client.Object, _ ...client.SubResourceUpdateOption) error {
					return conflictErr
				},
			}).
			Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(8),
		}

		updated := cluster.DeepCopy()
		updated.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
			{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		}
		_, err := r.updateRayClusterStatus(ctx, cluster, updated)
		require.ErrorIs(t, err, conflictErr)

		r.multiHostMu.Lock()
		st := r.multiHostStates[client.ObjectKeyFromObject(cluster)]
		r.multiHostMu.Unlock()
		assert.Nil(t, st, "409 Conflict must not record statusBarrierRV")
	})

	t.Run("non-numeric RV barrier advances and clears on static RV; APIReader error returns zero RequeueAfter", func(t *testing.T) {
		cluster := newMultiHostTestCluster("non-numeric-rv", newMultiHostWorkerGroup("tpu", 1, 2))
		cluster.ResourceVersion = "rv-beta"
		r := &RayClusterReconciler{
			Scheme: s, Recorder: events.NewFakeRecorder(8),
		}
		r.recordMultiHostStatusBarrier(cluster)

		// Advance non-numeric RV.
		cluster2 := cluster.DeepCopy()
		cluster2.ResourceVersion = "rv-gamma"
		r.recordMultiHostStatusBarrier(cluster2)
		r.multiHostMu.Lock()
		assert.Equal(t, "rv-gamma", r.multiHostStates[client.ObjectKeyFromObject(cluster)].statusBarrierRV)
		r.multiHostMu.Unlock()

		// APIReader.Get error returns ctrl.Result{} (zero RequeueAfter) alongside error.
		injectedErr := errors.New("apireader unavailable")
		r.APIReader = &staleReader{
			getFunc: func(_ context.Context, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
				return injectedErr
			},
		}
		staleObj := cluster.DeepCopy()
		staleObj.ResourceVersion = "rv-alpha"
		res, handled, err := r.applyMultiHostStatusRVBarrier(ctx, staleObj)
		require.ErrorIs(t, err, injectedErr)
		assert.True(t, handled)
		assert.Zero(t, res.RequeueAfter)

		// Static fake client returning same non-numeric RV clears the barrier cleanly.
		r.APIReader = &staleReader{
			getFunc: func(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
				*obj.(*rayv1.RayCluster) = *staleObj.DeepCopy()
				return nil
			},
		}
		res, handled, err = r.applyMultiHostStatusRVBarrier(ctx, staleObj)
		require.NoError(t, err)
		assert.False(t, handled)
		assert.Zero(t, res.RequeueAfter)
		r.multiHostMu.Lock()
		assert.Empty(t, r.multiHostStates[client.ObjectKeyFromObject(cluster)].statusBarrierRV)
		r.multiHostMu.Unlock()
	})

	t.Run("APIReader == nil fallback paths requeue safely", func(t *testing.T) {
		cluster := newMultiHostTestCluster("nil-apireader", newMultiHostWorkerGroup("tpu", 1, 2))
		cluster.ResourceVersion = "20"
		fakeClient := clientFake.NewClientBuilder().WithScheme(s).WithObjects(cluster).Build()
		r := &RayClusterReconciler{
			Client: fakeClient, APIReader: nil, Scheme: s, Recorder: events.NewFakeRecorder(8),
			nowFunc: func() time.Time { return now },
		}
		r.recordMultiHostStatusBarrier(cluster)

		staleObj := cluster.DeepCopy()
		staleObj.ResourceVersion = "19"
		res, handled, err := r.applyMultiHostStatusRVBarrier(ctx, staleObj)
		require.NoError(t, err)
		assert.True(t, handled)
		assert.Equal(t, chunkFastRequeueDelay, res.RequeueAfter)

		// tryPruneDeletingReplica with APIReader == nil waits inside 15s window without panicking.
		r.multiHostMu.Lock()
		st := r.getOrInitClusterStateLocked(client.ObjectKeyFromObject(cluster), cluster.UID)
		rep := getOrInitReplicaStateLocked(st, "tpu-r0")
		rep.lastCreateAttemptAt = now.Add(-2 * time.Second)
		rep.lastDeleteAllOf = now
		r.multiHostMu.Unlock()

		entry := rayv1.MultiHostReplicaStatus{
			GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0,
			Phase: rayv1.MultiHostReplicaDeleting, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now),
		}
		pruned, waitDur, err := r.tryPruneDeletingReplica(ctx, cluster, entry, now)
		require.NoError(t, err)
		assert.False(t, pruned)
		assert.Equal(t, time.Second, waitDur)
	})
}

func TestMultiHost_MTLSNotReadyBlocksPhaseA2AndPhaseB(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.RayClusterMTLS, true)
	s := newMultiHostTestScheme(t)
	require.NoError(t, certmanagerv1.AddToScheme(s))
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("mtls-cluster", newMultiHostWorkerGroup("tpu", 1, 2))
	cluster.Spec.TLSOptions = &rayv1.TLSOptions{Enabled: new(true)}
	headPod, headSvc := newReadyHeadPodAndService(cluster)

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(16),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
		options: RayClusterReconcilerOptions{
			AllowedNodeLabels: []string{"topology.kubernetes.io/zone"},
		},
	}

	// Phase A2 blocked when mTLS certificates/secrets are missing.
	resA2, err := r.reconcilePodsWithResult(ctx, cluster)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mTLS secrets not ready")
	assert.Empty(t, resA2.nextStatuses)

	// Phase B also blocked when an already-staged Provisioning entry tries to create Pods.
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}
	_, err = r.reconcilePodsWithResult(ctx, cluster)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mTLS secrets not ready")

	var pods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	assert.Empty(t, pods.Items)
}

func TestMultiHost_NodeLabelDeliveryMissedTriggersActiveTeardown(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	features.SetFeatureGateDuringTest(t, features.NodeLabelDelivery, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	grp := newMultiHostWorkerGroup("tpu", 1, 2)
	grp.LabelRefs = []rayv1.LabelRef{{
		Name: "zone",
		ValueFrom: rayv1.LabelRefSource{
			NodeRef: rayv1.NodeFieldRef{FieldPath: "metadata.labels['topology.kubernetes.io/zone']"},
		},
	}}
	cluster := newMultiHostTestCluster("node-label-delivery", grp)
	headPod, headSvc := newReadyHeadPodAndService(cluster)

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-1",
			Labels: map[string]string{"topology.kubernetes.io/zone": "us-central1-a"},
		},
	}
	pod0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 0, now)
	pod0.Spec.NodeName = node.Name
	pod0.Spec.Containers[0].Env = []corev1.EnvVar{{Name: utils.RAY_NODE_LABELS_JSON, Value: ""}}
	pod0.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:         pod0.Spec.Containers[0].Name,
		RestartCount: 1,
	}}
	pod1 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 1, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, node, pod0, pod1).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(16),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
		options: RayClusterReconcilerOptions{
			AllowedNodeLabels: []string{"topology.kubernetes.io/zone"},
		},
	}

	res, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	require.Len(t, res.nextStatuses, 1)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, res.nextStatuses[0].Phase,
		"missedNodeLabelDelivery on any host must trigger atomic multi-host replica teardown")
}

type metadataRecordingBatchScheduler struct {
	schedulerinterface.DefaultBatchScheduler
	mu      sync.Mutex
	podMeta map[string]string
}

func (s *metadataRecordingBatchScheduler) AddMetadataToChildResource(_ context.Context, _ metav1.Object, child metav1.Object, groupName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.podMeta == nil {
		s.podMeta = make(map[string]string)
	}
	s.podMeta[child.GetName()] = groupName
	labels := child.GetLabels()
	if labels == nil {
		labels = make(map[string]string)
	}
	labels["test.scheduler/injected-group"] = groupName
	child.SetLabels(labels)
}

func TestMultiHost_PhaseBBatchSchedulerAddMetadata(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("sched-meta", newMultiHostWorkerGroup("tpu", 1, 2))
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc).
		Build()
	recSched := &metadataRecordingBatchScheduler{}
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(16),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
		options: RayClusterReconcilerOptions{
			BatchSchedulerManager: batchscheduler.NewSchedulerManagerForTest(recSched),
		},
	}

	_, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)

	var pods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &pods, common.RayClusterWorkerPodsAssociationOptions(cluster).ToListOptions()...))
	require.Len(t, pods.Items, 2)
	for _, pod := range pods.Items {
		assert.Equal(t, "tpu", pod.Labels["test.scheduler/injected-group"], "Phase B must invoke BatchScheduler.AddMetadataToChildResource")
	}
}

func TestMultiHost_AutoscalingBlocksStaticScaleDownHonorsWorkersToDelete(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	t.Setenv(utils.ENABLE_RANDOM_POD_DELETE, "")
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	cluster := newMultiHostTestCluster("autoscale-mh", newMultiHostWorkerGroup("tpu", 1, 2))
	cluster.Spec.EnableInTreeAutoscaling = new(true)
	headPod, headSvc := newReadyHeadPodAndService(cluster)

	objs := []client.Object{
		cluster, headPod, headSvc,
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 0, now),
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 1, now),
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r1", 1, 0, now),
		newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r1", 1, 1, now),
	}
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
		{GroupName: "tpu", ReplicaName: "tpu-r1", ReplicaIndex: 1, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(objs...).
		Build()
	r := &RayClusterReconciler{
		Client: fakeClient, APIReader: fakeClient, Scheme: s, Recorder: events.NewFakeRecorder(16),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
		options: RayClusterReconcilerOptions{
			AllowedNodeLabels: []string{"topology.kubernetes.io/zone"},
		},
	}

	// Desired=1, Active=2 with autoscaling enabled and no WorkersToDelete: must NOT statically evict.
	res1, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	require.Len(t, res1.nextStatuses, 2)
	assert.Equal(t, rayv1.MultiHostReplicaActive, res1.nextStatuses[0].Phase)
	assert.Equal(t, rayv1.MultiHostReplicaActive, res1.nextStatuses[1].Phase)

	// Naming a Pod in WorkersToDelete MUST stage that replica as Deleting even with autoscaling enabled.
	cluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{utils.DeterministicWorkerPodName(cluster.Name, "tpu-r1", 0)}
	res2, err := r.reconcilePodsWithResult(ctx, cluster)
	require.NoError(t, err)
	require.Len(t, res2.nextStatuses, 2)
	assert.Equal(t, rayv1.MultiHostReplicaActive, res2.nextStatuses[0].Phase)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, res2.nextStatuses[1].Phase)
}

func TestMultiHost_FeatureGateDisabledGroupSuspendDrainsAndPrunes(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, false)
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)
	s := newMultiHostTestScheme(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	grp := newMultiHostWorkerGroup("tpu", 1, 2)
	grp.Suspend = new(true)
	cluster := newMultiHostTestCluster("rollback-suspend", grp)
	headPod, headSvc := newReadyHeadPodAndService(cluster)
	pod0 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 0, now)
	pod1 := newLabeledMultiHostWorkerPod(cluster, "tpu", "tpu-r0", 0, 1, now)
	cluster.Status.MultiHostReplicaStatuses = []rayv1.MultiHostReplicaStatus{
		{GroupName: "tpu", ReplicaName: "tpu-r0", ReplicaIndex: 0, Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 2, StartTime: newMultiHostStartTime(now)},
	}

	var deleteAllOfCalls atomic.Int32
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&rayv1.RayCluster{}, &corev1.Pod{}).
		WithObjects(cluster, headPod, headSvc, pod0, pod1).
		WithInterceptorFuncs(interceptor.Funcs{
			DeleteAllOf: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteAllOfOption) error {
				deleteAllOfCalls.Add(1)
				return c.DeleteAllOf(ctx, obj, opts...)
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		APIReader:                  fakeClient,
		Scheme:                     s,
		Recorder:                   events.NewFakeRecorder(16),
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		nowFunc:                    func() time.Time { return now },
	}

	key := client.ObjectKeyFromObject(cluster)

	// Pass 1: stages Deleting in Status and requeues at 50ms without calling DeleteAllOf.
	res1, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	assert.Equal(t, chunkFastRequeueDelay, res1.RequeueAfter)
	assert.Zero(t, deleteAllOfCalls.Load())
	require.NoError(t, fakeClient.Get(ctx, key, cluster))
	require.Len(t, cluster.Status.MultiHostReplicaStatuses, 1)
	assert.Equal(t, rayv1.MultiHostReplicaDeleting, cluster.Status.MultiHostReplicaStatuses[0].Phase,
		"Pass 1 must persist Deleting even when RayMultiHostIndexing=false")

	// Pass 2: executes DeleteAllOf for the suspended group's worker Pods.
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	assert.Equal(t, int32(1), deleteAllOfCalls.Load())

	var workerPods corev1.PodList
	require.NoError(t, fakeClient.List(ctx, &workerPods, common.RayClusterGroupPodsAssociationOptions(cluster, "tpu").ToListOptions()...))
	assert.Empty(t, workerPods.Items)

	// Pass 3: with 0 worker Pods remaining, prunes the Deleting status entry without livelocking.
	res3, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	assert.NotEqual(t, chunkFastRequeueDelay, res3.RequeueAfter)
	require.NoError(t, fakeClient.Get(ctx, key, cluster))
	assert.Empty(t, cluster.Status.MultiHostReplicaStatuses)

	// Pass 4: steady-state reconcile is a no-op falling through to the default 300s unconditional requeue.
	res4, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	assert.Equal(t, time.Duration(utils.RAYCLUSTER_DEFAULT_REQUEUE_SECONDS)*time.Second, res4.RequeueAfter)
	assert.Equal(t, int32(1), deleteAllOfCalls.Load())
}
