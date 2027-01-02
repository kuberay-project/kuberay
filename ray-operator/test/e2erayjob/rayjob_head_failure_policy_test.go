package e2erayjob

import (
	"fmt"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	rayv1ac "github.com/ray-project/kuberay/ray-operator/pkg/client/applyconfiguration/ray/v1"
	. "github.com/ray-project/kuberay/ray-operator/test/support"
)

func TestRayJobHeadFailurePolicy(t *testing.T) {
	test := With(t)
	g := NewWithT(t)

	namespace := test.NewTestNamespace()

	jobsAC := NewConfigMap(namespace.Name, Files(test, "fail.py"))
	jobs, err := test.Client().Core().CoreV1().ConfigMaps(namespace.Name).Apply(test.Ctx(), jobsAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())

	// One representative ValidationFailed path; other Fail validation combinations are covered by unit tests.
	test.T().Run("Fail with backoffLimit > 0 is ValidationFailed", func(_ *testing.T) {
		rayJobAC := rayv1ac.RayJob("head-fail-backoff", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(1).
				WithEntrypoint("python -c 'print(1)'").
				WithRayClusterSpec(NewRayClusterSpec()))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutShort).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusValidationFailed)))
	})

	test.T().Run("Fail policy retains failed head Pod and fails RayJob", func(_ *testing.T) {
		clusterSpec := failingHeadClusterSpec()

		rayJobAC := rayv1ac.RayJob("head-fail-policy", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(0).
				WithEntrypoint("python -c 'print(1)'").
				WithShutdownAfterJobFinishes(false).
				WithRayClusterSpec(clusterSpec))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created RayJob %s/%s successfully", rayJob.Namespace, rayJob.Name)

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutMedium).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusFailed)))

		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayJob.Status.Reason).To(Equal(rayv1.HeadPodFailed))
		g.Expect(rayJob.Status.RayClusterName).NotTo(BeEmpty())

		rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayCluster.Spec.HeadGroupSpec.Template.Spec.RestartPolicy).To(Equal(corev1.RestartPolicyNever))
		g.Expect(rayCluster.Annotations[utils.HeadFailurePolicyAnnotationKey]).To(Equal(string(rayv1.HeadFailurePolicyFail)))
		g.Expect(meta.IsStatusConditionTrue(rayCluster.Status.Conditions, string(rayv1.RayClusterHeadPodFailed))).To(BeTrue())

		headPod, err := GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(headPod.DeletionTimestamp).To(BeNil())
		g.Expect(headPod.Status.Phase).To(Equal(corev1.PodFailed))

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})

	test.T().Run("Fail policy with SidecarMode retains failed head and fails RayJob", func(t *testing.T) {
		if !isSidecarSubmitterRestartEnabled(t, test) {
			t.Skip("SidecarSubmitterRestart feature gate is not active; skipping")
		}

		clusterSpec := failingHeadClusterSpec()
		rayJobAC := rayv1ac.RayJob("head-fail-sidecar", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithSubmissionMode(rayv1.SidecarMode).
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(0).
				WithEntrypoint("python -c 'print(1)'").
				WithShutdownAfterJobFinishes(false).
				WithRayClusterSpec(clusterSpec))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created SidecarMode RayJob %s/%s with headFailurePolicy=Fail", rayJob.Namespace, rayJob.Name)

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutMedium).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusFailed)))

		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayJob.Status.Reason).To(Equal(rayv1.HeadPodFailed))
		g.Expect(rayJob.Status.RayClusterName).NotTo(BeEmpty())

		rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayCluster.Labels[utils.RayJobSubmissionModeLabelKey]).To(Equal(string(rayv1.SidecarMode)))
		g.Expect(rayCluster.Annotations[utils.HeadFailurePolicyAnnotationKey]).To(Equal(string(rayv1.HeadFailurePolicyFail)))
		g.Expect(meta.IsStatusConditionTrue(rayCluster.Status.Conditions, string(rayv1.RayClusterHeadPodFailed))).To(BeTrue())

		headPod, err := GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(headPod.DeletionTimestamp).To(BeNil())
		g.Expect(headPod.Status.Phase).To(Equal(corev1.PodFailed))

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})

	test.T().Run("Fail policy still completes a successful job", func(_ *testing.T) {
		rayJobAC := rayv1ac.RayJob("head-fail-success", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(0).
				WithEntrypoint("python -c 'import ray; ray.init(); print(\"ok\")'").
				WithShutdownAfterJobFinishes(true).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()).
				WithRayClusterSpec(stableFailPolicyClusterSpec()))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())

		g.Eventually(func(gomega Gomega) {
			job, err := GetRayJob(test, rayJob.Namespace, rayJob.Name)
			gomega.Expect(err).NotTo(HaveOccurred())
			if job.Status.JobDeploymentStatus == rayv1.JobDeploymentStatusFailed {
				gomega.Expect(job.Status.JobDeploymentStatus).To(
					Equal(rayv1.JobDeploymentStatusComplete),
					fmt.Sprintf("RayJob failed instead of Complete; reason=%q message=%q", job.Status.Reason, job.Status.Message),
				)
			}
			gomega.Expect(job.Status.JobDeploymentStatus).To(Equal(rayv1.JobDeploymentStatusComplete))
		}, TestTimeoutLong, 2*time.Second).Should(Succeed())

		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayJob.Status.JobStatus).To(Equal(rayv1.JobStatusSucceeded))
		g.Expect(rayJob.Status.Reason).NotTo(Equal(rayv1.HeadPodFailed))

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})

	test.T().Run("Fail policy reports AppFailed for application failure", func(_ *testing.T) {
		rayJobAC := rayv1ac.RayJob("head-fail-appfailed", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(0).
				WithEntrypoint("python /home/ray/jobs/fail.py").
				WithShutdownAfterJobFinishes(false).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()).
				WithRayClusterSpec(stableFailPolicyClusterSpec(
					MountConfigMap[rayv1ac.RayClusterSpecApplyConfiguration](jobs, "/home/ray/jobs"),
				)))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutLong).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusFailed)))
		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayJob.Status.Reason).To(Equal(rayv1.AppFailed))
		g.Expect(rayJob.Status.Reason).NotTo(Equal(rayv1.HeadPodFailed))

		if rayJob.Status.RayClusterName != "" {
			rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(rayCluster.Status.Conditions, string(rayv1.RayClusterHeadPodFailed))).To(BeFalse())
		}

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})

	test.T().Run("Fail policy fails RayJob with HeadPodFailed when head dies while job is running", func(_ *testing.T) {
		rayJobAC := rayv1ac.RayJob("head-fail-running", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(0).
				WithEntrypoint("python -c \"import time; time.sleep(300)\"").
				WithShutdownAfterJobFinishes(false).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()).
				WithRayClusterSpec(stableFailPolicyClusterSpec()))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created RayJob %s/%s successfully", rayJob.Namespace, rayJob.Name)

		g.Eventually(func(gomega Gomega) {
			job, err := GetRayJob(test, rayJob.Namespace, rayJob.Name)
			gomega.Expect(err).NotTo(HaveOccurred())
			if job.Status.JobDeploymentStatus == rayv1.JobDeploymentStatusFailed {
				gomega.Expect(job.Status.Reason).NotTo(Equal(rayv1.HeadPodFailed),
					fmt.Sprintf("head failed before the test killed it; message=%q", job.Status.Message))
			}
			gomega.Expect(job.Status.JobDeploymentStatus).To(Equal(rayv1.JobDeploymentStatusRunning))
			gomega.Expect(job.Status.RayClusterName).NotTo(BeEmpty())
		}, TestTimeoutLong, 2*time.Second).Should(Succeed())

		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayCluster.Spec.HeadGroupSpec.Template.Spec.RestartPolicy).To(Equal(corev1.RestartPolicyNever))

		g.Eventually(HeadPod(test, rayCluster), TestTimeoutLong).
			Should(WithTransform(IsPodRunningAndReady, BeTrue()))
		headPod, err := GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		firstUID := headPod.UID
		LogWithTimestamp(test.T(), "Killing Ray processes in head Pod %s/%s", headPod.Namespace, headPod.Name)
		_, _, _ = ExecPodCmdWithError(test, headPod, common.RayHeadContainer, []string{"bash", "-c", "ray stop --force"})

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutLong).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusFailed)))
		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayJob.Status.Reason).To(Equal(rayv1.HeadPodFailed))

		rayCluster, err = GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(meta.IsStatusConditionTrue(rayCluster.Status.Conditions, string(rayv1.RayClusterHeadPodFailed))).To(BeTrue())

		headPod, err = GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(headPod.UID).To(Equal(firstUID), "head Pod should be retained under Fail policy")
		g.Expect(headPod.DeletionTimestamp).To(BeNil())

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})

	test.T().Run("Fail policy fails InteractiveMode RayJob with HeadPodFailed when head dies in Waiting", func(_ *testing.T) {
		rayJobAC := rayv1ac.RayJob("head-fail-interactive", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithSubmissionMode(rayv1.InteractiveMode).
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(0).
				WithShutdownAfterJobFinishes(false).
				WithRayClusterSpec(stableFailPolicyClusterSpec()))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created InteractiveMode RayJob %s/%s successfully", rayJob.Namespace, rayJob.Name)

		// InteractiveMode has no submitter: the RayJob stays in Waiting once the RayCluster is up.
		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutLong).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusWaiting)))
		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())

		g.Eventually(HeadPod(test, rayCluster), TestTimeoutLong).
			Should(WithTransform(IsPodRunningAndReady, BeTrue()))
		headPod, err := GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		firstUID := headPod.UID
		LogWithTimestamp(test.T(), "Killing Ray processes in head Pod %s/%s", headPod.Namespace, headPod.Name)
		_, _, _ = ExecPodCmdWithError(test, headPod, common.RayHeadContainer, []string{"bash", "-c", "ray stop --force"})

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutLong).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusFailed)))
		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayJob.Status.Reason).To(Equal(rayv1.HeadPodFailed))

		rayCluster, err = GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(meta.IsStatusConditionTrue(rayCluster.Status.Conditions, string(rayv1.RayClusterHeadPodFailed))).To(BeTrue())

		headPod, err = GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(headPod.UID).To(Equal(firstUID), "head Pod should be retained under Fail policy")
		g.Expect(headPod.DeletionTimestamp).To(BeNil())

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})

	test.T().Run("Fail policy does not affect worker Pods: a killed worker is recreated and the RayJob keeps running", func(_ *testing.T) {
		clusterSpec := stableFailPolicyClusterSpec()
		clusterSpec.WorkerGroupSpecs[0].WithReplicas(1).WithMinReplicas(1)

		rayJobAC := rayv1ac.RayJob("head-fail-worker", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithHeadFailurePolicy(rayv1.HeadFailurePolicyFail).
				WithBackoffLimit(0).
				WithEntrypoint("python -c \"import time; time.sleep(300)\"").
				WithShutdownAfterJobFinishes(false).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()).
				WithRayClusterSpec(clusterSpec))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created RayJob %s/%s successfully", rayJob.Namespace, rayJob.Name)

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutLong).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusRunning)))
		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())

		g.Eventually(HeadPod(test, rayCluster), TestTimeoutLong).
			Should(WithTransform(IsPodRunningAndReady, BeTrue()))
		g.Eventually(func(gomega Gomega) {
			pods, err := GetWorkerPods(test, rayCluster)
			gomega.Expect(err).NotTo(HaveOccurred())
			gomega.Expect(pods).To(HaveLen(1))
			gomega.Expect(IsPodRunningAndReady(&pods[0])).To(BeTrue())
		}, TestTimeoutLong, 2*time.Second).Should(Succeed())

		workerPods, err := GetWorkerPods(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		firstWorkerUID := workerPods[0].UID
		LogWithTimestamp(test.T(), "Deleting worker Pod %s/%s", workerPods[0].Namespace, workerPods[0].Name)
		err = test.Client().Core().CoreV1().Pods(namespace.Name).Delete(test.Ctx(), workerPods[0].Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())

		// The worker is recreated by the RayCluster controller.
		g.Eventually(func(gomega Gomega) {
			pods, err := GetWorkerPods(test, rayCluster)
			gomega.Expect(err).NotTo(HaveOccurred())
			gomega.Expect(pods).To(HaveLen(1))
			gomega.Expect(pods[0].UID).NotTo(Equal(firstWorkerUID), "worker Pod should be recreated")
			gomega.Expect(IsPodRunningAndReady(&pods[0])).To(BeTrue())
		}, TestTimeoutLong, 2*time.Second).Should(Succeed())

		// A worker failure must not be treated as a head failure.
		g.Consistently(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutShort, 2*time.Second).
			Should(WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusRunning)))
		g.Consistently(func(gomega Gomega) {
			rc, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
			gomega.Expect(err).NotTo(HaveOccurred())
			gomega.Expect(meta.IsStatusConditionTrue(rc.Status.Conditions, string(rayv1.RayClusterHeadPodFailed))).To(BeFalse())
		}, TestTimeoutShort, 2*time.Second).Should(Succeed())

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})

	test.T().Run("unset headFailurePolicy recreates failed head Pod", func(_ *testing.T) {
		clusterSpec := failingHeadClusterSpec()
		rayJobAC := rayv1ac.RayJob("head-recreate-unset", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithBackoffLimit(0).
				WithEntrypoint("python -c 'print(1)'").
				WithShutdownAfterJobFinishes(false).
				WithRayClusterSpec(clusterSpec))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created RayJob %s/%s for Recreate regression", rayJob.Namespace, rayJob.Name)

		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutMedium).
			Should(WithTransform(RayJobClusterName, Not(BeEmpty())))

		rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
		g.Expect(err).NotTo(HaveOccurred())
		rayCluster, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(rayCluster.Annotations[utils.HeadFailurePolicyAnnotationKey]).To(BeEmpty())

		var firstUID types.UID
		g.Eventually(func(gomega Gomega) {
			headPod, err := GetHeadPod(test, rayCluster)
			gomega.Expect(err).NotTo(HaveOccurred())
			firstUID = headPod.UID
		}, TestTimeoutMedium, 2*time.Second).Should(Succeed())

		g.Eventually(func(gomega Gomega) {
			headPod, err := GetHeadPod(test, rayCluster)
			gomega.Expect(err).NotTo(HaveOccurred())
			gomega.Expect(headPod.UID).NotTo(Equal(firstUID), "head Pod should be recreated under default Recreate behavior")
		}, TestTimeoutMedium, 2*time.Second).Should(Succeed())

		g.Consistently(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutShort, 2*time.Second).
			Should(WithTransform(RayJobReason, Not(Equal(rayv1.HeadPodFailed))))
		g.Consistently(func(gomega Gomega) {
			rc, err := GetRayCluster(test, namespace.Name, rayJob.Status.RayClusterName)
			gomega.Expect(err).NotTo(HaveOccurred())
			gomega.Expect(meta.IsStatusConditionTrue(rc.Status.Conditions, string(rayv1.RayClusterHeadPodFailed))).To(BeFalse())
		}, TestTimeoutShort, 2*time.Second).Should(Succeed())

		err = test.Client().Ray().RayV1().RayJobs(namespace.Name).Delete(test.Ctx(), rayJob.Name, metav1.DeleteOptions{})
		g.Expect(err).NotTo(HaveOccurred())
	})
}

func failingHeadClusterSpec() *rayv1ac.RayClusterSpecApplyConfiguration {
	clusterSpec := NewRayClusterSpec()
	clusterSpec.HeadGroupSpec.Template.Spec.
		WithRestartPolicy(corev1.RestartPolicyNever).
		WithInitContainers(corev1ac.Container().
			WithName("fail-init").
			WithImage(GetRayImage()).
			WithCommand("sh", "-c", "exit 1"))
	clusterSpec.WorkerGroupSpecs[0].WithReplicas(0).WithMinReplicas(0)
	return clusterSpec
}

// stableFailPolicyClusterSpec builds a RayClusterSpec for Fail-policy cases that need a healthy head.
func stableFailPolicyClusterSpec(options ...SupportOption[rayv1ac.RayClusterSpecApplyConfiguration]) *rayv1ac.RayClusterSpecApplyConfiguration {
	clusterSpec := NewRayClusterSpec(options...)
	clusterSpec.WorkerGroupSpecs[0].WithReplicas(0).WithMinReplicas(0)
	// With Fail the head Pod is never recreated, so an OOMKill or a slow Ray dashboard start
	// (NewRayClusterSpec's 500m CPU / 2G memory is too tight on kind) would turn into a
	// permanent HeadPodFailed. Give the head enough resources to boot reliably.
	clusterSpec.HeadGroupSpec.Template.Spec.Containers[0].WithResources(
		corev1ac.ResourceRequirements().
			WithRequests(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("2G"),
			}).
			WithLimits(corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("2"),
				corev1.ResourceMemory: resource.MustParse("4G"),
			}),
	)
	return clusterSpec
}

// isSidecarSubmitterRestartEnabled reports whether the running operator has
// SidecarSubmitterRestart=true. Returns false (caller should Skip) when the
// operator Deployment cannot be found or the gate is off — do not Fail, so
// local Helm installs without the Kustomize component label still pass.
func isSidecarSubmitterRestartEnabled(t *testing.T, test Test) bool {
	t.Helper()

	operatorDeploymentList, err := test.Client().Core().AppsV1().Deployments("").List(t.Context(), metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/component=kuberay-operator",
	})
	if err != nil {
		t.Logf("warning: failed to list kuberay-operator deployments: %v; skipping SidecarSubmitterRestart case", err)
		return false
	}
	if len(operatorDeploymentList.Items) == 0 {
		t.Log("warning: no Deployment with label app.kubernetes.io/component=kuberay-operator " +
			"(common with Helm installs); skipping SidecarSubmitterRestart case")
		return false
	}
	if len(operatorDeploymentList.Items) > 1 {
		t.Logf("warning: found %d kuberay-operator deployments; using the first", len(operatorDeploymentList.Items))
	}

	for _, container := range operatorDeploymentList.Items[0].Spec.Template.Spec.Containers {
		if container.Name != "kuberay-operator" {
			continue
		}
		for _, arg := range container.Args {
			if strings.Contains(arg, "SidecarSubmitterRestart=true") {
				return true
			}
		}
	}
	t.Log("warning: SidecarSubmitterRestart=true not found in operator args; skipping")
	return false
}
