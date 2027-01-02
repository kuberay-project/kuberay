package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	. "github.com/ray-project/kuberay/historyserver/test/support"
	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	. "github.com/ray-project/kuberay/ray-operator/test/support"
)

const (
	archivedMetricsNamespace         = "prometheus-system"
	archivedMetricsPrometheusService = "prometheus-kube-prometheus-prometheus"
	archivedMetricsGrafanaHost       = "http://prometheus-grafana.prometheus-system.svc:80"
	archivedMetricsPrometheusHost    = "http://" + archivedMetricsPrometheusService + "." + archivedMetricsNamespace + ".svc:9090"
)

type archivedMetricSample [2]json.RawMessage // Prometheus matrix pair: stored UNIX timestamp and quoted sample value.

type archivedMetricSeries struct {
	Metric map[string]string      `json:"metric"`
	Values []archivedMetricSample `json:"values"`
}

func testArchivedMetrics(test Test, g *WithT, namespace *corev1.Namespace, s3Client *S3TestClient) {
	InstallGrafanaAndPrometheus(test, g)
	installArchivedMetricsPodMonitor(test, g, namespace.Name)

	// Reuse the head-only RayJob's collector wiring for the generated RayCluster name
	// and the RayJob owner. Keep the cluster alive until a real scrape succeeds.
	job := DeserializeRayJobYAML(test, "../testdata/ray-data.yaml")
	job.Namespace = namespace.Name
	job.Spec.Entrypoint = `python -c "import ray; ray.init()"`
	job.Spec.ShutdownAfterJobFinishes = false
	job.Spec.TTLSecondsAfterFinished = 0
	job, err := test.Client().Ray().RayV1().RayJobs(namespace.Name).Create(test.Ctx(), job, metav1.CreateOptions{})
	g.Expect(err).NotTo(HaveOccurred())
	g.Eventually(RayJob(test, namespace.Name, job.Name), TestTimeoutMedium).Should(SatisfyAll(
		WithTransform(RayJobStatus, Equal(rayv1.JobStatusSucceeded)),
		WithTransform(RayJobDeploymentStatus, Equal(rayv1.JobDeploymentStatusComplete)),
	))
	job, err = GetRayJob(test, namespace.Name, job.Name)
	g.Expect(err).NotTo(HaveOccurred())
	clusterName := job.Status.RayClusterName
	g.Expect(clusterName).NotTo(BeEmpty())
	g.Expect(clusterName).NotTo(Equal(job.Name))
	cluster, err := GetRayCluster(test, namespace.Name, clusterName)
	g.Expect(err).NotTo(HaveOccurred())
	head, err := GetHeadPod(test, cluster)
	g.Expect(err).NotTo(HaveOccurred())
	session := GetSessionIDFromHeadPod(test, g, cluster)
	g.Expect(session).NotTo(BeEmpty())
	g.Expect(session).NotTo(Equal(LiveSessionName))

	ApplyHistoryServer(test, g, namespace, "",
		"--grafana-host="+archivedMetricsGrafanaHost,
		"--grafana-iframe-host="+RayGrafanaIframeHost,
		"--prometheus-host="+archivedMetricsPrometheusHost,
	)
	historyServerURL := GetHistoryServerURL(test, g, namespace)
	prometheusClient := CreateHTTPClientWithCookieJar(test, g)
	prometheusURL := fmt.Sprintf("%s/api/v1/namespaces/%s/services/%s:9090/proxy/api/v1/query",
		test.Client().Config().Host, archivedMetricsNamespace, archivedMetricsPrometheusService)
	// The provisioned Ray dashboard uses this series for its template variables.
	// A range vector against the instant API returns the original scrape timestamps.
	query := fmt.Sprintf("ray_node_network_receive_speed{namespace=%s,pod=%s,ray_io_cluster=%s,SessionName=%s}[2m]",
		strconv.Quote(namespace.Name), strconv.Quote(head.Name), strconv.Quote(clusterName), strconv.Quote(session))
	var seriesLabels map[string]string
	var sample archivedMetricSample
	g.Eventually(func(gg Gomega) {
		series := queryArchivedMetric(gg, prometheusClient, prometheusURL, query, "")
		gg.Expect(series).NotTo(BeEmpty(), "Prometheus must scrape an actual Ray metric before teardown")
		gg.Expect(series[0].Values).NotTo(BeEmpty())
		candidate := series[0].Values[len(series[0].Values)-1]
		var scrapeTime float64
		gg.Expect(json.Unmarshal(candidate[0], &scrapeTime)).To(Succeed())
		gg.Expect(scrapeTime).To(BeNumerically(">=", head.CreationTimestamp.Unix()))
		seriesLabels, sample = series[0].Metric, candidate
	}, TestTimeoutMedium, 2*time.Second).Should(Succeed())
	LogWithTimestamp(test.T(), "Captured Ray metrics for %s/%s %s at %s", namespace.Name, clusterName, session, string(sample[0]))

	DeleteRayClusterAndWait(test, g, namespace.Name, clusterName)
	g.Eventually(func() error {
		_, err := test.Client().Core().CoreV1().Pods(namespace.Name).Get(test.Ctx(), head.Name, metav1.GetOptions{})
		return err
	}, TestTimeoutMedium).Should(WithTransform(k8serrors.IsNotFound, BeTrue()), "Ray head must be gone before querying the archive")

	historyClient := CreateHTTPClientWithCookieJar(test, g)
	enterURL := fmt.Sprintf("%s/enter_cluster/%s/rayjob/%s/%s", historyServerURL, namespace.Name, job.Name, session)
	g.Eventually(func(gg Gomega) {
		req, err := http.NewRequestWithContext(test.Ctx(), http.MethodGet, enterURL, nil)
		gg.Expect(err).NotTo(HaveOccurred())
		req.Header.Set("Accept", "application/json")
		resp, err := historyClient.Do(req)
		gg.Expect(err).NotTo(HaveOccurred())
		defer resp.Body.Close()
		gg.Expect(resp.StatusCode).To(Equal(http.StatusOK), "the exact archived session must be enterable by its RayJob name")
		var entry map[string]string
		gg.Expect(json.NewDecoder(resp.Body).Decode(&entry)).To(Succeed())
		gg.Expect(entry).To(Equal(map[string]string{
			"result": "success", "namespace": namespace.Name, "name": clusterName, "session": session,
		}))
	}, TestTimeoutMedium).Should(Succeed())

	verifyArchivedGrafanaHealthEndpoint(g, historyClient, historyServerURL, clusterName, session)
	verifyHistoryServerPrometheusHealthEndpoint(test, g, historyClient, historyServerURL)

	retained := queryArchivedMetric(g, prometheusClient, prometheusURL, query, string(sample[0]))
	g.Expect(retained).To(ContainElement(And(
		WithTransform(func(series archivedMetricSeries) map[string]string { return series.Metric }, Equal(seriesLabels)),
		WithTransform(func(series archivedMetricSeries) []archivedMetricSample { return series.Values }, ContainElement(sample)),
	)), "the same labeled sample must remain queryable at its original scrape time")
	DeleteS3Bucket(test, g, s3Client)
}

func verifyArchivedGrafanaHealthEndpoint(g *WithT, client *http.Client, historyServerURL, clusterName, session string) {
	g.Eventually(func(gg Gomega) {
		body := getHistoryServerJSON(gg, client, historyServerURL+HistoryServerEndpointGrafanaHealth)
		var response struct {
			Result bool `json:"result"`
			Data   struct {
				GrafanaHost          string `json:"grafanaHost"`
				GrafanaClusterFilter string `json:"grafanaClusterFilter"`
				SessionName          string `json:"sessionName"`
			} `json:"data"`
		}
		gg.Expect(json.Unmarshal(body, &response)).To(Succeed())
		gg.Expect(response.Result).To(BeTrue(), "%s", body)
		gg.Expect(response.Data.GrafanaHost).To(Equal(RayGrafanaIframeHost))
		gg.Expect(response.Data.GrafanaClusterFilter).To(Equal(clusterName))
		gg.Expect(response.Data.SessionName).To(Equal(session))
	}, TestTimeoutShort).Should(Succeed())
}

func queryArchivedMetric(g Gomega, client *http.Client, endpoint, query, at string) []archivedMetricSeries {
	params := url.Values{"query": {query}}
	if at != "" {
		params.Set("time", at)
	}
	body := getHistoryServerJSON(g, client, endpoint+"?"+params.Encode())
	var response struct {
		Status string `json:"status"`
		Data   struct {
			ResultType string                 `json:"resultType"`
			Result     []archivedMetricSeries `json:"result"`
		} `json:"data"`
	}
	g.Expect(json.Unmarshal(body, &response)).To(Succeed())
	g.Expect(response.Status).To(Equal("success"))
	g.Expect(response.Data.ResultType).To(Equal("matrix"))
	return response.Data.Result
}

func installArchivedMetricsPodMonitor(test Test, g *WithT, namespace string) {
	// The stock monitors select only "default". Use a head-only test monitor
	// with the same RayCluster label relabeling used by the Grafana dashboards.
	monitor := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "monitoring.coreos.com/v1",
		"kind":       "PodMonitor",
		"metadata": map[string]any{
			"name":   "archived-ray-metrics",
			"labels": map[string]any{"release": "prometheus"},
		},
		"spec": map[string]any{
			"namespaceSelector": map[string]any{"matchNames": []any{namespace}},
			"selector":          map[string]any{"matchLabels": map[string]any{"ray.io/node-type": "head"}},
			"podMetricsEndpoints": []any{map[string]any{
				"port": "metrics",
				"relabelings": []any{map[string]any{
					"sourceLabels": []any{"__meta_kubernetes_pod_label_ray_io_cluster"},
					"targetLabel":  "ray_io_cluster",
				}},
			}},
		},
	}}
	podMonitors := schema.GroupVersionResource{Group: "monitoring.coreos.com", Version: "v1", Resource: "podmonitors"}
	_, err := test.Client().Dynamic().Resource(podMonitors).Namespace(archivedMetricsNamespace).Create(test.Ctx(), monitor, metav1.CreateOptions{})
	g.Expect(err).NotTo(HaveOccurred())
}
