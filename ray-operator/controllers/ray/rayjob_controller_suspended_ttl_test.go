package ray

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
)

func TestSuspendedTTLReconcile(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		ttl                                   *int32
		age                                   time.Duration
		missingTime, resume, deleted, requeue bool
	}{
		{name: "unset retains indefinitely", age: 24 * time.Hour},
		{name: "unset preserves legacy idle behavior", missingTime: true},
		{name: "wait until expiry", ttl: ptr.To(int32(3600)), age: time.Minute, requeue: true},
		{name: "expired", ttl: ptr.To(int32(60)), age: time.Hour, deleted: true},
		{name: "zero", ttl: ptr.To(int32(0)), age: time.Second, deleted: true},
		{name: "legacy timestamp backfill", ttl: ptr.To(int32(60)), missingTime: true, requeue: true},
		{name: "resume wins over expiry", ttl: ptr.To(int32(0)), age: time.Hour, resume: true, requeue: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			job := rayJobTemplate("suspended-ttl", "default")
			job.Spec.Suspend = !tc.resume
			job.Spec.TTLSecondsAfterSuspended = tc.ttl
			job.Status.JobDeploymentStatus = rayv1.JobDeploymentStatusSuspended
			job.Status.JobStatus = rayv1.JobStatusNew
			if !tc.missingTime {
				job.Status.SuspendedAt = &metav1.Time{Time: time.Now().Add(-tc.age)}
			}
			scheme := runtime.NewScheme()
			require.NoError(t, rayv1.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			c := clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(job).WithStatusSubresource(job).Build()
			r := &RayJobReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(100)}
			result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(job)})
			require.NoError(t, err)
			require.Equal(t, tc.requeue, result.RequeueAfter > 0)
			got := &rayv1.RayJob{}
			err = c.Get(ctx, client.ObjectKeyFromObject(job), got)
			if tc.deleted {
				require.True(t, apierrors.IsNotFound(err))
				return
			}
			require.NoError(t, err)
			if tc.resume {
				require.Equal(t, rayv1.JobDeploymentStatusNew, got.Status.JobDeploymentStatus)
				require.Nil(t, got.Status.SuspendedAt)
			} else if tc.ttl != nil {
				require.NotNil(t, got.Status.SuspendedAt)
				if tc.missingTime {
					require.WithinDuration(t, time.Now(), got.Status.SuspendedAt.Time, 5*time.Second)
				}
			}
		})
	}
}

func TestSuspendedTimestampTransitions(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(scheme))
	for _, initial := range []rayv1.JobDeploymentStatus{rayv1.JobDeploymentStatusNew, rayv1.JobDeploymentStatusSuspending} {
		t.Run(string(initial), func(t *testing.T) {
			job := rayJobTemplate("timestamp", "default")
			job.Status.JobDeploymentStatus = initial
			c := clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(job).WithStatusSubresource(job).Build()
			r := &RayJobReconciler{Client: c}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(job), job))
			for _, status := range []rayv1.JobDeploymentStatus{rayv1.JobDeploymentStatusSuspended, rayv1.JobDeploymentStatusNew, rayv1.JobDeploymentStatusSuspended} {
				old := job.DeepCopy()
				job.Status.JobDeploymentStatus = status
				require.NoError(t, r.updateRayJobStatus(ctx, old, job))
				require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(job), job))
				if status == rayv1.JobDeploymentStatusSuspended {
					require.NotNil(t, job.Status.SuspendedAt)
					require.WithinDuration(t, time.Now(), job.Status.SuspendedAt.Time, 5*time.Second)
				} else {
					require.Nil(t, job.Status.SuspendedAt)
				}
			}
		})
	}
}

func TestSuspendedTTLDeletePreconditions(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(scheme))
	job := rayJobTemplate("delete-race", "default")
	job.UID = "original-job"
	job.Spec.Suspend = true
	job.Spec.TTLSecondsAfterSuspended = ptr.To(int32(0))
	job.Status.SuspendedAt = &metav1.Time{Time: time.Now().Add(-time.Hour)}
	called := false
	c := clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(job).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			called = true
			options := (&client.DeleteOptions{}).ApplyOptions(opts)
			require.NotNil(t, options.Preconditions)
			require.Equal(t, job.UID, *options.Preconditions.UID)
			require.Equal(t, job.ResourceVersion, *options.Preconditions.ResourceVersion)
			// Simulate a concurrent resume after the controller read the job.
			latest := &rayv1.RayJob{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), latest))
			latest.Spec.Suspend = false
			require.NoError(t, c.Update(ctx, latest))
			return c.Delete(ctx, obj, opts...)
		},
	}).Build()
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(job), job))
	r := &RayJobReconciler{Client: c}
	result, err := r.handleSuspendedTTL(ctx, job)
	require.NoError(t, err)
	require.True(t, called)
	require.Positive(t, result.RequeueAfter)
	got := &rayv1.RayJob{}
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(job), got))
	require.False(t, got.Spec.Suspend)
}

func TestSuspendedTTLLifecycle(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	job := rayJobTemplate("ttl-lifecycle", "default")
	job.Spec.Suspend = true
	job.Spec.TTLSecondsAfterSuspended = ptr.To(int32(3600))
	c := clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(job).WithStatusSubresource(job).Build()
	r := &RayJobReconciler{Client: c, Scheme: scheme, Recorder: events.NewFakeRecorder(100)}
	key := client.ObjectKeyFromObject(job)
	reconcile := func() ctrl.Result {
		result, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
		return result
	}
	reconcile()
	require.NoError(t, c.Get(ctx, key, job))
	require.Equal(t, rayv1.JobDeploymentStatusSuspended, job.Status.JobDeploymentStatus)
	require.NotNil(t, job.Status.SuspendedAt)
	require.Empty(t, job.Status.RayClusterName)
	baseline := job.Status.SuspendedAt.DeepCopy()
	require.Positive(t, reconcile().RequeueAfter)

	// Removing the TTL cancels scheduled cleanup without resetting the baseline.
	require.NoError(t, c.Get(ctx, key, job))
	job.Spec.TTLSecondsAfterSuspended = nil
	require.NoError(t, c.Update(ctx, job))
	require.Zero(t, reconcile().RequeueAfter)
	require.NoError(t, c.Get(ctx, key, job))
	require.True(t, baseline.Equal(job.Status.SuspendedAt))

	// Changing the TTL uses the original suspension time.
	job.Spec.TTLSecondsAfterSuspended = ptr.To(int32(7200))
	require.NoError(t, c.Update(ctx, job))
	remaining := reconcile().RequeueAfter
	require.Greater(t, remaining, time.Hour)
	require.LessOrEqual(t, remaining, 2*time.Hour+2*time.Second)
	require.NoError(t, c.Get(ctx, key, job))
	require.True(t, baseline.Equal(job.Status.SuspendedAt))
	job.Spec.TTLSecondsAfterSuspended = ptr.To(int32(0))
	require.NoError(t, c.Update(ctx, job))
	reconcile()
	require.NoError(t, c.Get(ctx, key, job))
	require.NotNil(t, job.DeletionTimestamp)
	// Finalization must not contact the dashboard of an already released cluster.
	reconcile()
	require.True(t, apierrors.IsNotFound(c.Get(ctx, key, &rayv1.RayJob{})))
}

func TestSuspendedTTLValidation(t *testing.T) {
	job := rayJobTemplate("validation", "default")
	job.Spec.Suspend = true
	job.Spec.TTLSecondsAfterSuspended = ptr.To(int32(-1))
	require.ErrorContains(t, utils.ValidateRayJobSpec(job), "TTLSecondsAfterSuspended")
	for _, ttl := range []*int32{nil, ptr.To(int32(0)), ptr.To(int32(60))} {
		job.Spec.TTLSecondsAfterSuspended = ttl
		require.NoError(t, utils.ValidateRayJobSpec(job))
	}
	// The new TTL does not relax the existing suspend validation.
	job.Spec.ShutdownAfterJobFinishes = false
	require.ErrorContains(t, utils.ValidateRayJobSpec(job), "shutdownAfterJobFinishes")
}
