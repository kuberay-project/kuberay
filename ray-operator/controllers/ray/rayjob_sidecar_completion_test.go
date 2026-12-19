package ray

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/dashboardclient"
	utiltypes "github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/types"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

func earlySidecarFixture(t *testing.T) (*RayJobReconciler, *rayv1.RayJob, *rayv1.RayCluster, *corev1.Pod, *corev1.Service) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, rayv1.AddToScheme(scheme))

	now := metav1.Now()
	job := &rayv1.RayJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sidecar-job",
			Namespace: "default",
		},
		Spec: rayv1.RayJobSpec{
			SubmissionMode: rayv1.SidecarMode,
			Entrypoint:     "python main.py",
			JobId:          "sidecar-job-id",
			RayClusterSpec: &rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							RestartPolicy: corev1.RestartPolicyNever,
							Containers: []corev1.Container{
								{Name: "ray-head", Image: "rayproject/ray:latest"},
							},
						},
					},
				},
			},
		},
		Status: rayv1.RayJobStatus{
			JobId:               "sidecar-job-id",
			RayClusterName:      "sidecar-cluster",
			JobDeploymentStatus: rayv1.JobDeploymentStatusInitializing,
			StartTime:           &now,
		},
	}

	cluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sidecar-cluster",
			Namespace: "default",
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: rayv1.GroupVersion.String(),
					Kind:       "RayJob",
					Name:       job.Name,
					UID:        job.UID,
					Controller: new(true),
				},
			},
		},
		Spec: *job.Spec.RayClusterSpec.DeepCopy(),
		Status: rayv1.RayClusterStatus{
			State: "", // Deliberately not Ready (e.g. workers still Pending or head unready due to terminated submitter).
		},
	}

	head := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sidecar-cluster-head-0",
			Namespace: "default",
			Labels: map[string]string{
				utils.RayClusterLabelKey:  cluster.Name,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:  "ray-head",
					Ready: true,
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				},
				{
					Name:  utils.SubmitterContainerName,
					Ready: false,
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ExitCode:   0,
							Reason:     "Completed",
							FinishedAt: now,
						},
					},
				},
			},
		},
	}

	headSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sidecar-cluster-head-svc",
			Namespace: "default",
			Labels: map[string]string{
				utils.RayClusterLabelKey:  cluster.Name,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
			},
		},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{
				{Name: utils.DashboardPortName, Port: 8265},
			},
		},
	}

	reconciler := &RayJobReconciler{
		Scheme:   scheme,
		Recorder: events.NewFakeRecorder(10),
	}
	return reconciler, job, cluster, head, headSvc
}

func TestRayJobSidecarEarlyCompletion(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.SidecarSubmitterRestart, false)

	for _, initial := range []rayv1.JobDeploymentStatus{rayv1.JobDeploymentStatusInitializing, rayv1.JobDeploymentStatusRunning} {
		t.Run(string(initial), func(t *testing.T) {
			for _, tc := range []struct {
				name       string
				jobStatus  rayv1.JobStatus
				exitCode   int32
				lookupErr  error
				factoryErr error
				finishedAt time.Time
				wantError  bool
				wantStatus rayv1.JobDeploymentStatus
				wantReason rayv1.JobFailedReason
			}{
				{
					name:       "application failed before RayCluster ready",
					jobStatus:  rayv1.JobStatusFailed,
					exitCode:   1,
					wantStatus: rayv1.JobDeploymentStatusFailed,
					wantReason: rayv1.AppFailed,
				},
				{
					name:       "application succeeded before RayCluster ready",
					jobStatus:  rayv1.JobStatusSucceeded,
					exitCode:   0,
					wantStatus: rayv1.JobDeploymentStatusComplete,
				},
				{
					name:       "application stopped before RayCluster ready",
					jobStatus:  rayv1.JobStatusStopped,
					exitCode:   0,
					wantStatus: rayv1.JobDeploymentStatusComplete,
				},
				{
					name:       "application succeeded despite nonzero CLI exit",
					jobStatus:  rayv1.JobStatusSucceeded,
					exitCode:   1,
					wantStatus: rayv1.JobDeploymentStatusComplete,
				},
				{
					name:       "application stopped despite nonzero CLI exit",
					jobStatus:  rayv1.JobStatusStopped,
					exitCode:   1,
					wantStatus: rayv1.JobDeploymentStatusComplete,
				},
				{
					name:       "submission failed without Ray job",
					exitCode:   1,
					lookupErr:  apierrors.NewBadRequest("job not found"),
					wantStatus: rayv1.JobDeploymentStatusFailed,
					wantReason: rayv1.SubmissionFailed,
				},
				{
					name:       "transient dashboard error retries within window",
					exitCode:   1,
					lookupErr:  fmt.Errorf("dashboard unavailable"),
					wantError:  true,
					wantStatus: rayv1.JobDeploymentStatusRunning,
				},
				{
					name:       "dashboard client error retries within window",
					exitCode:   1,
					factoryErr: fmt.Errorf("client unavailable"),
					wantError:  true,
					wantStatus: rayv1.JobDeploymentStatusRunning,
				},
				{
					name:       "missing status retries within window",
					exitCode:   1,
					wantError:  true,
					wantStatus: rayv1.JobDeploymentStatusRunning,
				},
				{
					name:       "transient dashboard error falls back after retry budget expires",
					exitCode:   1,
					lookupErr:  fmt.Errorf("dashboard unavailable"),
					finishedAt: time.Now().Add(-sidecarResultLookupTimeout - time.Second),
					wantStatus: rayv1.JobDeploymentStatusFailed,
					wantReason: rayv1.SubmissionFailed,
				},
				{
					name:       "late terminal confirmation is not clobbered by submitter finished timeout",
					jobStatus:  rayv1.JobStatusSucceeded,
					exitCode:   1,
					finishedAt: time.Now().Add(-DefaultSubmitterFinishedTimeout - time.Minute),
					wantStatus: rayv1.JobDeploymentStatusComplete,
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					r, job, cluster, head, headSvc := earlySidecarFixture(t)
					job.Status.JobDeploymentStatus = initial
					if initial == rayv1.JobDeploymentStatusRunning {
						job.Status.DashboardURL = "sidecar-cluster-head-svc.default.svc.cluster.local:8265"
					}
					head.Status.ContainerStatuses[1].State.Terminated.ExitCode = tc.exitCode
					if tc.exitCode != 0 {
						head.Status.ContainerStatuses[1].State.Terminated.Reason = "Error"
					}
					if !tc.finishedAt.IsZero() {
						head.Status.ContainerStatuses[1].State.Terminated.FinishedAt = metav1.NewTime(tc.finishedAt)
					}

					r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).
						WithStatusSubresource(job).
						WithObjects(job, cluster, head, headSvc).
						Build()

					dashboard := &utils.FakeRayDashboardClient{}
					setJobInfoMock(t, dashboard, job.Status.JobId, &utiltypes.RayJobInfo{JobStatus: tc.jobStatus, Message: "application result"}, tc.lookupErr)
					r.dashboardClientFunc = func(c *rayv1.RayCluster, url string) (dashboardclient.RayDashboardClientInterface, error) {
						require.Equal(t, cluster.Name, c.Name)
						require.NotEmpty(t, url)
						return dashboard, tc.factoryErr
					}

					ctx := context.Background()
					key := client.ObjectKeyFromObject(job)

					if initial == rayv1.JobDeploymentStatusInitializing {
						_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
						require.NoError(t, err)
						observed := &rayv1.RayJob{}
						require.NoError(t, r.Get(ctx, key, observed))
						require.Equal(t, rayv1.JobDeploymentStatusRunning, observed.Status.JobDeploymentStatus)
						require.NotEmpty(t, observed.Status.DashboardURL)
					}

					_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
					if tc.wantError {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
					}

					observed := &rayv1.RayJob{}
					require.NoError(t, r.Get(ctx, key, observed))
					require.Equal(t, tc.wantStatus, observed.Status.JobDeploymentStatus)
					require.Equal(t, tc.wantReason, observed.Status.Reason)

					observedCluster := &rayv1.RayCluster{}
					require.NoError(t, r.Get(ctx, client.ObjectKeyFromObject(cluster), observedCluster))
					require.NotEqual(t, rayv1.Ready, observedCluster.Status.State)
				})
			}
		})
	}
}

func TestRayJobSidecarSubmitterRestartGate(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.SidecarSubmitterRestart, true)
	ctx := context.Background()

	t.Run("transient nonzero exit below backoff limit stays Initializing", func(t *testing.T) {
		r, job, cluster, head, headSvc := earlySidecarFixture(t)
		head.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         utils.SubmitterContainerName,
			RestartCount: 1,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", FinishedAt: metav1.Now()},
			},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", FinishedAt: metav1.Now()},
			},
		}
		r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).
			WithStatusSubresource(job).
			WithObjects(job, cluster, head, headSvc).
			Build()

		key := client.ObjectKeyFromObject(job)
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
		observed := &rayv1.RayJob{}
		require.NoError(t, r.Get(ctx, key, observed))
		require.Equal(t, rayv1.JobDeploymentStatusInitializing, observed.Status.JobDeploymentStatus)
	})

	t.Run("exceeding backoff limit transitions and classifies via Dashboard", func(t *testing.T) {
		r, job, cluster, head, headSvc := earlySidecarFixture(t)
		head.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         utils.SubmitterContainerName,
			RestartCount: 2,
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", FinishedAt: metav1.Now()},
			},
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
			},
		}
		r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).
			WithStatusSubresource(job).
			WithObjects(job, cluster, head, headSvc).
			Build()

		dashboard := &utils.FakeRayDashboardClient{}
		setJobInfoMock(t, dashboard, job.Status.JobId, &utiltypes.RayJobInfo{JobStatus: rayv1.JobStatusFailed, Message: "app crashed"}, nil)
		r.dashboardClientFunc = func(_ *rayv1.RayCluster, _ string) (dashboardclient.RayDashboardClientInterface, error) {
			return dashboard, nil
		}

		key := client.ObjectKeyFromObject(job)
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
		_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
		require.NoError(t, err)

		observed := &rayv1.RayJob{}
		require.NoError(t, r.Get(ctx, key, observed))
		require.Equal(t, rayv1.JobDeploymentStatusFailed, observed.Status.JobDeploymentStatus)
		require.Equal(t, rayv1.AppFailed, observed.Status.Reason)
	})
}

func setJobInfoMock(t *testing.T, dashboard *utils.FakeRayDashboardClient, expectedJobID string, info *utiltypes.RayJobInfo, err error) {
	t.Helper()
	lookup := func(_ context.Context, id string) (*utiltypes.RayJobInfo, error) {
		require.Equal(t, expectedJobID, id)
		return info, err
	}
	dashboard.GetJobInfoMock.Store(&lookup)
}

func TestRayJobNonSidecarModesWaitForReadyCluster(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []rayv1.JobSubmissionMode{rayv1.K8sJobMode, rayv1.HTTPMode} {
		t.Run(string(mode), func(t *testing.T) {
			r, job, cluster, head, headSvc := earlySidecarFixture(t)
			job.Spec.SubmissionMode = mode
			r.Client = fake.NewClientBuilder().WithScheme(r.Scheme).
				WithStatusSubresource(job).
				WithObjects(job, cluster, head, headSvc).
				Build()

			key := client.ObjectKeyFromObject(job)
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			observed := &rayv1.RayJob{}
			require.NoError(t, r.Get(ctx, key, observed))
			require.Equal(t, rayv1.JobDeploymentStatusInitializing, observed.Status.JobDeploymentStatus)
		})
	}
}
