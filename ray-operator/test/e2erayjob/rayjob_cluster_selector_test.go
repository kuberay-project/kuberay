package e2erayjob

import (
	"strings"
	"testing"
	"time"

	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	rayv1ac "github.com/ray-project/kuberay/ray-operator/pkg/client/applyconfiguration/ray/v1"
	. "github.com/ray-project/kuberay/ray-operator/test/support"
)

func TestRayJobWithClusterSelector(t *testing.T) {
	test := With(t)
	g := NewWithT(t)

	// Create a namespace
	namespace := test.NewTestNamespace()

	// Job scripts
	jobsAC := NewConfigMap(namespace.Name, Files(test, "counter.py", "fail.py", "long_running.py"))
	jobs, err := test.Client().Core().CoreV1().ConfigMaps(namespace.Name).Apply(test.Ctx(), jobsAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	LogWithTimestamp(test.T(), "Created ConfigMap %s/%s successfully", jobs.Namespace, jobs.Name)

	// RayCluster
	rayClusterAC := rayv1ac.RayCluster("raycluster", namespace.Name).
		WithSpec(NewRayClusterSpec(MountConfigMap[rayv1ac.RayClusterSpecApplyConfiguration](jobs, "/home/ray/jobs")))

	rayCluster, err := test.Client().Ray().RayV1().RayClusters(namespace.Name).Apply(test.Ctx(), rayClusterAC, TestApplyOptions)
	g.Expect(err).NotTo(HaveOccurred())
	LogWithTimestamp(test.T(), "Created RayCluster %s/%s successfully", rayCluster.Namespace, rayCluster.Name)

	LogWithTimestamp(test.T(), "Waiting for RayCluster %s/%s to become ready", rayCluster.Namespace, rayCluster.Name)
	g.Eventually(RayCluster(test, rayCluster.Namespace, rayCluster.Name), TestTimeoutMedium).
		Should(WithTransform(RayClusterState, Equal(rayv1.Ready)))

	test.T().Run("Successful RayJob", func(t *testing.T) {
		t.Parallel()

		// RayJob
		rayJobAC := rayv1ac.RayJob("counter", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithClusterSelector(map[string]string{utils.RayClusterLabelKey: rayCluster.Name}).
				WithEntrypoint("python /home/ray/jobs/counter.py").
				WithRuntimeEnvYAML(`
env_vars:
  counter_name: test_counter
`).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created RayJob %s/%s successfully", rayJob.Namespace, rayJob.Name)

		LogWithTimestamp(test.T(), "Waiting for RayJob %s/%s to complete", rayJob.Namespace, rayJob.Name)
		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutMedium).
			Should(WithTransform(RayJobStatus, Satisfy(rayv1.IsJobTerminal)))

		// Assert the Ray job has completed successfully
		g.Expect(GetRayJob(test, rayJob.Namespace, rayJob.Name)).
			To(WithTransform(RayJobStatus, Equal(rayv1.JobStatusSucceeded)))
	})

	test.T().Run("Failing RayJob", func(t *testing.T) {
		t.Parallel()

		// RayJob
		rayJobAC := rayv1ac.RayJob("fail", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithClusterSelector(map[string]string{utils.RayClusterLabelKey: rayCluster.Name}).
				WithEntrypoint("python /home/ray/jobs/fail.py").
				WithShutdownAfterJobFinishes(false).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created RayJob %s/%s successfully", rayJob.Namespace, rayJob.Name)

		LogWithTimestamp(test.T(), "Waiting for RayJob %s/%s to complete", rayJob.Namespace, rayJob.Name)
		g.Eventually(RayJob(test, rayJob.Namespace, rayJob.Name), TestTimeoutMedium).
			Should(WithTransform(RayJobStatus, Satisfy(rayv1.IsJobTerminal)))

		// Assert the Ray job has failed
		g.Expect(GetRayJob(test, rayJob.Namespace, rayJob.Name)).
			To(WithTransform(RayJobStatus, Equal(rayv1.JobStatusFailed)))
	})

	test.T().Run("Deleting a running RayJob stops the job on the shared cluster", func(t *testing.T) {
		g := NewWithT(t)
		head, err := GetHeadPod(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		workers, err := GetWorkerPods(test, rayCluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(workers).To(HaveLen(1))

		jobAC := rayv1ac.RayJob("delete-running", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithClusterSelector(map[string]string{utils.RayJobClusterSelectorKey: rayCluster.Name}).
				WithEntrypoint("python /home/ray/jobs/long_running.py").
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()))
		rayJobs := test.Client().Ray().RayV1().RayJobs(namespace.Name)
		job, err := rayJobs.Apply(test.Ctx(), jobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		g.Eventually(RayJob(test, namespace.Name, job.Name), TestTimeoutMedium).
			Should(WithTransform(RayJobStatus, Equal(rayv1.JobStatusRunning)))

		// Save the submission ID before deleting the CR so we can query Ray directly.
		job, err = GetRayJob(test, namespace.Name, job.Name)
		g.Expect(err).NotTo(HaveOccurred())
		jobID := job.Status.JobId
		g.Expect(jobID).NotTo(BeEmpty())
		g.Expect(rayJobs.Delete(test.Ctx(), job.Name, metav1.DeleteOptions{})).To(Succeed())
		g.Eventually(func() error {
			_, err := GetRayJob(test, namespace.Name, job.Name)
			return err
		}, TestTimeoutMedium).Should(WithTransform(errors.IsNotFound, BeTrue()))

		// Removing the finalizer does not guarantee that Ray stopped the job.
		cmd := []string{"python", "-c", `
import sys
from ray.job_submission import JobSubmissionClient
client = JobSubmissionClient("http://127.0.0.1:8265")
print(client.get_job_status(sys.argv[1]).value)
`, jobID}
		g.Eventually(func(gg Gomega) {
			stdout, stderr, err := ExecPodCmdWithError(test, head, common.RayHeadContainer, cmd)
			gg.Expect(err).NotTo(HaveOccurred(), "querying Ray job %s: %s", jobID, stderr.String())
			gg.Expect(strings.TrimSpace(stdout.String())).To(Equal(string(rayv1.JobStatusStopped)))
		}, TestTimeoutShort, 3*time.Second).Should(Succeed())

		cluster, err := GetRayCluster(test, namespace.Name, rayCluster.Name)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(cluster.UID).To(Equal(rayCluster.UID))
		g.Expect(cluster.DeletionTimestamp.IsZero()).To(BeTrue())
		g.Expect(cluster.Status.State).To(Equal(rayv1.Ready))
		currentHead, err := GetHeadPod(test, cluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(currentHead.UID).To(Equal(head.UID))
		g.Expect(currentHead.DeletionTimestamp.IsZero()).To(BeTrue())
		g.Expect(IsPodRunningAndReady(currentHead)).To(BeTrue())
		currentWorkers, err := GetWorkerPods(test, cluster)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(currentWorkers).To(HaveLen(1))
		g.Expect(currentWorkers[0].UID).To(Equal(workers[0].UID))
		g.Expect(currentWorkers[0].DeletionTimestamp.IsZero()).To(BeTrue())
		g.Expect(AllPodsRunningAndReady(currentWorkers)).To(BeTrue())
	})

	test.T().Run("RayJob should be created but not to be updated when managed externally", func(_ *testing.T) {
		t.Parallel()

		// RayJob
		rayJobAC := rayv1ac.RayJob("managed-externally", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithClusterSelector(map[string]string{utils.RayClusterLabelKey: rayCluster.Name}).
				WithEntrypoint("python /home/ray/jobs/counter.py").
				WithRuntimeEnvYAML(`
env_vars:
  counter_name: test_counter
`).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()).
				WithManagedBy("kueue.x-k8s.io/multikueue"))

		rayJob, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(err).NotTo(HaveOccurred())
		LogWithTimestamp(test.T(), "Created RayJob %s/%s successfully", rayJob.Namespace, rayJob.Name)

		// Assert the Ray job status has not been updated
		g.Consistently(func(gg Gomega) {
			rayJob, err = GetRayJob(test, rayJob.Namespace, rayJob.Name)
			gg.Expect(err).ToNot(HaveOccurred())
			gg.Expect(rayJob.Status.JobDeploymentStatus).To(Equal(rayv1.JobDeploymentStatusNew))
		}, time.Second*3, time.Millisecond*500).Should(Succeed())
	})

	test.T().Run("RayJob should not be created due to managedBy invalid value", func(_ *testing.T) {
		// RayJob
		rayJobAC := rayv1ac.RayJob("managed-externally-invalid", namespace.Name).
			WithSpec(rayv1ac.RayJobSpec().
				WithClusterSelector(map[string]string{utils.RayClusterLabelKey: rayCluster.Name}).
				WithEntrypoint("python /home/ray/jobs/counter.py").
				WithRuntimeEnvYAML(`
env_vars:
  counter_name: test_counter
`).
				WithSubmitterPodTemplate(JobSubmitterPodTemplateApplyConfiguration()).
				WithManagedBy("invalid.com/controller"))

		_, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Apply(test.Ctx(), rayJobAC, TestApplyOptions)
		g.Expect(errors.IsInvalid(err)).To(BeTrue(), "error: %v", err)
	})
}
