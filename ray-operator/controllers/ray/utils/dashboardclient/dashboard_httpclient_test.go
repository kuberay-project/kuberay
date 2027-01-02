package dashboardclient

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/jarcoal/httpmock"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	utiltypes "github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/types"
)

const (
	runtimeEnvStr = `working_dir: "./"
pip:
- requests==2.26.0
- pendulum==2.1.2
conda:
  dependencies:
  - pytorch
  - torchvision
  - pip
  - pip:
    - pendulum
eager_install: false`
)

var _ = Describe("RayFrameworkGenerator", func() {
	var (
		rayJob             *rayv1.RayJob
		expectJobId        string
		errorJobId         string
		rayDashboardClient *RayDashboardClient
	)

	BeforeEach(func() {
		expectJobId = "raysubmit_test001"
		rayJob = &rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rayjob-sample",
				Namespace: "default",
			},
			Spec: rayv1.RayJobSpec{
				Entrypoint: "python samply.py",
				Metadata: map[string]string{
					"owner": "test1",
				},
				RuntimeEnvYAML: runtimeEnvStr,
			},
		}

		rayDashboardClient = &RayDashboardClient{}
		rayDashboardClient.dashboardURL = "http://127.0.0.1:8090"
		rayDashboardClient.client = &http.Client{}
	})

	It("Test ConvertRayJobToReq", func() {
		rayJobRequest, err := ConvertRayJobToReq(rayJob)
		Expect(err).ToNot(HaveOccurred())
		Expect(rayJobRequest.RuntimeEnv).To(HaveLen(4))
		Expect(rayJobRequest.RuntimeEnv["working_dir"]).To(Equal("./"))
	})

	It("Test ConvertRayJobToReq with EntrypointResources", func() {
		rayJobRequest, err := ConvertRayJobToReq(&rayv1.RayJob{
			Spec: rayv1.RayJobSpec{
				EntrypointResources: `{"r1": 0.1, "r2": 0.2}`,
				EntrypointNumCpus:   1.1,
				EntrypointNumGpus:   2.2,
			},
		})
		Expect(err).ToNot(HaveOccurred())
		Expect(rayJobRequest.NumCpus).To(Equal(float32(1.1)))
		Expect(rayJobRequest.NumGpus).To(Equal(float32(2.2)))
		Expect(rayJobRequest.Resources).To(Equal(map[string]float32{"r1": 0.1, "r2": 0.2}))
	})

	It("Test ConvertRayJobToReq with invalid EntrypointResources", func() {
		_, err := ConvertRayJobToReq(&rayv1.RayJob{
			Spec: rayv1.RayJobSpec{
				EntrypointResources: `{"r1": "string"}`,
			},
		})
		Expect(err).Should(MatchError(ContainSubstring("json: cannot unmarshal")))
	})

	It("Test submitting/getting rayJob", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()
		httpmock.RegisterResponder(http.MethodPost, rayDashboardClient.dashboardURL+JobPath,
			func(_ *http.Request) (*http.Response, error) {
				body := &utiltypes.RayJobResponse{
					JobId: expectJobId,
				}
				bodyBytes, _ := json.Marshal(body)
				return httpmock.NewBytesResponse(200, bodyBytes), nil
			})
		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+JobPath+expectJobId,
			func(_ *http.Request) (*http.Response, error) {
				body := &utiltypes.RayJobInfo{
					JobStatus:  rayv1.JobStatusRunning,
					Entrypoint: rayJob.Spec.Entrypoint,
					Metadata:   rayJob.Spec.Metadata,
				}
				bodyBytes, _ := json.Marshal(body)
				return httpmock.NewBytesResponse(200, bodyBytes), nil
			})
		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+JobPath+errorJobId,
			func(_ *http.Request) (*http.Response, error) {
				// return a string in the body
				return httpmock.NewStringResponse(200, "Ray misbehaved and sent string, not JSON"), nil
			})

		jobId, err := rayDashboardClient.SubmitJob(context.TODO(), rayJob)
		Expect(err).ToNot(HaveOccurred())
		Expect(jobId).To(Equal(expectJobId))

		rayJobInfo, err := rayDashboardClient.GetJobInfo(context.TODO(), jobId)
		Expect(err).ToNot(HaveOccurred())
		Expect(rayJobInfo.Entrypoint).To(Equal(rayJob.Spec.Entrypoint))
		Expect(rayJobInfo.JobStatus).To(Equal(rayv1.JobStatusRunning))

		_, err = rayDashboardClient.GetJobInfo(context.TODO(), errorJobId)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("GetJobInfo fail"))
		Expect(err.Error()).To(ContainSubstring("Ray misbehaved"))
	})

	It("Test stop job", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()
		httpmock.RegisterResponder(http.MethodPost, rayDashboardClient.dashboardURL+JobPath+"stop-job-1/stop",
			func(_ *http.Request) (*http.Response, error) {
				body := &utiltypes.RayJobStopResponse{
					Stopped: true,
				}
				bodyBytes, _ := json.Marshal(body)
				return httpmock.NewBytesResponse(200, bodyBytes), nil
			})

		err := rayDashboardClient.StopJob(context.TODO(), "stop-job-1")
		Expect(err).ToNot(HaveOccurred())
	})

	It("Test stop succeeded job", func() {
		// StopJob only returns an error when JobStatus is not in terminated states (STOPPED / SUCCEEDED / FAILED)
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()
		httpmock.RegisterResponder(http.MethodPost, rayDashboardClient.dashboardURL+JobPath+"stop-job-1/stop",
			func(_ *http.Request) (*http.Response, error) {
				body := &utiltypes.RayJobStopResponse{
					Stopped: false,
				}
				bodyBytes, _ := json.Marshal(body)
				return httpmock.NewBytesResponse(200, bodyBytes), nil
			})
		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+JobPath+"stop-job-1",
			func(_ *http.Request) (*http.Response, error) {
				body := &utiltypes.RayJobInfo{
					JobStatus:  rayv1.JobStatusSucceeded,
					Entrypoint: rayJob.Spec.Entrypoint,
					Metadata:   rayJob.Spec.Metadata,
				}
				bodyBytes, _ := json.Marshal(body)
				return httpmock.NewBytesResponse(200, bodyBytes), nil
			})

		err := rayDashboardClient.StopJob(context.TODO(), "stop-job-1")
		Expect(err).ToNot(HaveOccurred())
	})

	It("Test GetServeDetails URL construction with query parameters", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()

		// Mock the response
		expectedResponse := &utiltypes.ServeDetails{
			Applications: map[string]utiltypes.ServeApplicationDetails{
				"app1": {
					ServeApplicationStatus: utiltypes.ServeApplicationStatus{
						Name:   "app1",
						Status: "RUNNING",
					},
					Deployments: map[string]utiltypes.ServeDeploymentDetails{},
				},
			},
			DeployMode: "MULTI_APP",
		}
		responseBytes, _ := json.Marshal(expectedResponse)

		// Register responder that checks the URL includes the query parameter
		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+ServeDetailsPath,
			func(req *http.Request) (*http.Response, error) {
				// Verify the query parameter is present
				Expect(req.URL.Query().Get("api_type")).To(Equal("declarative"))
				return httpmock.NewBytesResponse(200, responseBytes), nil
			})

		details, err := rayDashboardClient.GetServeDetails(context.TODO())
		Expect(err).ToNot(HaveOccurred())
		Expect(details.Applications).To(HaveKey("app1"))
		Expect(details.DeployMode).To(Equal("MULTI_APP"))
	})

	It("Test GetServeDetails with invalid dashboard URL", func() {
		invalidClient := &RayDashboardClient{
			dashboardURL: "://invalid-url",
			client:       &http.Client{},
		}

		_, err := invalidClient.GetServeDetails(context.TODO())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("failed to parse dashboard URL"))
	})

	It("Test GetServeDetails with HTTP 400 Bad Request", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()

		// Test 400 Bad Request (might happen with older Ray versions)
		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+ServeDetailsPath,
			func(_ *http.Request) (*http.Response, error) {
				return httpmock.NewStringResponse(400, "Bad Request: unknown parameter api_type"), nil
			})

		_, err := rayDashboardClient.GetServeDetails(context.TODO())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("GetServeDetails fail: 400"))
		Expect(err.Error()).To(ContainSubstring("Bad Request: unknown parameter api_type"))
	})

	It("Test GetServeDetails with HTTP 500 Internal Server Error", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+ServeDetailsPath,
			func(_ *http.Request) (*http.Response, error) {
				return httpmock.NewStringResponse(500, "Internal Server Error"), nil
			})

		_, err := rayDashboardClient.GetServeDetails(context.TODO())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("GetServeDetails fail: 500"))
	})

	It("Test GetServeDetails with invalid JSON response", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+ServeDetailsPath,
			func(_ *http.Request) (*http.Response, error) {
				return httpmock.NewStringResponse(200, "invalid json response"), nil
			})

		_, err := rayDashboardClient.GetServeDetails(context.TODO())
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("GetServeDetails failed. Failed to unmarshal bytes"))
		Expect(err.Error()).To(ContainSubstring("invalid json response"))
	})

	It("Test GetServeDetails with empty response", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()

		// Test with empty but valid JSON
		emptyResponse := &utiltypes.ServeDetails{
			Applications: map[string]utiltypes.ServeApplicationDetails{},
			DeployMode:   "",
		}
		responseBytes, _ := json.Marshal(emptyResponse)

		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+ServeDetailsPath,
			func(req *http.Request) (*http.Response, error) {
				// Verify the query parameter is present
				Expect(req.URL.Query().Get("api_type")).To(Equal("declarative"))
				return httpmock.NewBytesResponse(200, responseBytes), nil
			})

		details, err := rayDashboardClient.GetServeDetails(context.TODO())
		Expect(err).ToNot(HaveOccurred())
		Expect(details.Applications).To(BeEmpty())
		Expect(details.DeployMode).To(Equal(""))
	})

	It("Test GetServeDetails with network error", func() {
		httpmock.Activate()
		defer httpmock.DeactivateAndReset()

		httpmock.RegisterResponder(http.MethodGet, rayDashboardClient.dashboardURL+ServeDetailsPath,
			httpmock.NewErrorResponder(context.DeadlineExceeded))

		_, err := rayDashboardClient.GetServeDetails(context.TODO())
		Expect(err).To(HaveOccurred())
		Expect(errors.Is(err, context.DeadlineExceeded)).To(BeTrue())
	})
})

func gzipBytes(data []byte) []byte {
	GinkgoHelper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, err := gw.Write(data)
	Expect(err).ToNot(HaveOccurred())
	Expect(gw.Close()).To(Succeed())
	return buf.Bytes()
}

type countingReadCloser struct {
	rc    io.ReadCloser
	count *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	c.count.Add(int64(n))
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}

type countingRoundTripper struct {
	base  http.RoundTripper
	count *atomic.Int64
}

func (c *countingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := c.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	resp.Body = &countingReadCloser{rc: resp.Body, count: c.count}
	return resp, nil
}

func buildNestedObjectJSON(wrapperPrefix string, count int, suffix string) []byte {
	var buf bytes.Buffer
	buf.WriteString(wrapperPrefix)
	for i := range count {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteByte('"')
		buf.WriteString(strconv.Itoa(i))
		buf.WriteString(`":{}`)
	}
	buf.WriteString(suffix)
	return buf.Bytes()
}

var _ = Describe("RayDashboardClient response size limits", func() {
	var (
		server    *httptest.Server
		client    *RayDashboardClient
		bytesRead atomic.Int64
	)

	startServer := func(handler http.HandlerFunc) {
		bytesRead.Store(0)
		server = httptest.NewServer(handler)
		client = &RayDashboardClient{}
		client.InitClient(&http.Client{
			Transport: &countingRoundTripper{base: http.DefaultTransport, count: &bytesRead},
		}, server.URL, "")
	}

	AfterEach(func() {
		if server != nil {
			server.Close()
			server = nil
		}
	})

	Describe("GetJobInfo", func() {
		It("accepts a valid gzipped response within the limit", func() {
			payload, err := json.Marshal(&utiltypes.RayJobInfo{
				JobStatus:  rayv1.JobStatusRunning,
				Entrypoint: "echo ok",
			})
			Expect(err).ToNot(HaveOccurred())
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			info, err := client.GetJobInfo(context.Background(), "job-1")
			Expect(err).ToNot(HaveOccurred())
			Expect(info.JobStatus).To(Equal(rayv1.JobStatusRunning))
			Expect(info.Entrypoint).To(Equal("echo ok"))
		})

		It("accepts a response at the exact maximum allowed size", func() {
			prefix := []byte(`{"status":"RUNNING","entrypoint":"echo ok"}`)
			paddingLen := int(defaultMaxResponseBodyBytes) - len(prefix)
			payload := append(bytes.Repeat([]byte(" "), paddingLen), prefix...)
			Expect(int64(len(payload))).To(Equal(defaultMaxResponseBodyBytes))
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			info, err := client.GetJobInfo(context.Background(), "job-exact")
			Expect(err).ToNot(HaveOccurred())
			Expect(info.JobStatus).To(Equal(rayv1.JobStatusRunning))
		})

		It("accepts a full RayJobInfo with nested runtime_env, metadata, and unknown fields", func() {
			raw := []byte(`{
				"error_type": "SCRIPT_ERROR",
				"metadata": {"owner": "team-a", "env": "dev"},
				"runtime_env": {
					"working_dir": "./",
					"pip": ["requests==2.32.0"],
					"env_vars": {"FOO": "bar"},
					"eager_install": false,
					"retries": 2
				},
				"status": "RUNNING",
				"entrypoint": "python main.py",
				"job_id": "01000000",
				"submission_id": "sub-1",
				"message": "running",
				"start_time": 1700000000000,
				"end_time": 1700000005000,
				"extra_ignored": {"nested": [1, 2, 3]}
			}`)
			gz := gzipBytes(raw)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			info, err := client.GetJobInfo(context.Background(), "job-full")
			Expect(err).ToNot(HaveOccurred())
			Expect(info.ErrorType).ToNot(BeNil())
			Expect(*info.ErrorType).To(Equal("SCRIPT_ERROR"))
			Expect(info.Metadata).To(Equal(map[string]string{"owner": "team-a", "env": "dev"}))
			Expect(info.RuntimeEnv["working_dir"]).To(Equal("./"))
			Expect(info.RuntimeEnv["pip"]).To(Equal([]any{"requests==2.32.0"}))
			Expect(info.RuntimeEnv["env_vars"]).To(Equal(map[string]any{"FOO": "bar"}))
			Expect(info.RuntimeEnv["eager_install"]).To(BeFalse())
			Expect(info.RuntimeEnv["retries"]).To(Equal(float64(2)))
			Expect(info.JobStatus).To(Equal(rayv1.JobStatusRunning))
			Expect(info.Entrypoint).To(Equal("python main.py"))
			Expect(info.JobId).To(Equal("01000000"))
			Expect(info.SubmissionId).To(Equal("sub-1"))
			Expect(info.Message).To(Equal("running"))
			Expect(info.StartTime).To(Equal(uint64(1700000000000)))
			Expect(info.EndTime).To(Equal(uint64(1700000005000)))
		})

		It("rejects a gzipped response exceeding the limit", func() {
			payload := append(bytes.Repeat([]byte(" "), int(defaultMaxResponseBodyBytes)), []byte(`{"status":"RUNNING"}`)...)
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.GetJobInfo(context.Background(), "job-gz")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("rejects a large gzipped invalid payload without reading the whole body", func() {
			gz := gzipBytes(make([]byte, 16<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.GetJobInfo(context.Background(), "job-nul")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetJobInfo fail:"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
			Expect(bytesRead.Load()).To(BeNumerically("<", 64<<10))
		})

		It("rejects runtime_env with too many values within the byte limit", func() {
			var buf bytes.Buffer
			buf.WriteString(`{"status":"RUNNING","runtime_env":{"a":[`)
			for i := range maxJobRuntimeEnvValues + 10 {
				if i > 0 {
					buf.WriteByte(',')
				}
				buf.WriteString(`{}`)
			}
			buf.WriteString(`]}}`)
			Expect(int64(buf.Len())).To(BeNumerically("<", defaultMaxResponseBodyBytes))
			gz := gzipBytes(buf.Bytes())

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.GetJobInfo(context.Background(), "job-env-count")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed values"))
		})

		It("rejects runtime_env exceeding maximum nesting depth", func() {
			depth := maxRuntimeEnvDepth + 2
			raw := `{"status":"RUNNING","runtime_env":` + strings.Repeat(`{"a":`, depth) + `1` + strings.Repeat(`}`, depth) + `}`

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(raw))
			})

			_, err := client.GetJobInfo(context.Background(), "job-env-depth")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed nesting depth"))
		})

		It("rejects metadata with too many entries within the byte limit", func() {
			var buf bytes.Buffer
			buf.WriteString(`{"status":"RUNNING","metadata":{`)
			for i := range maxJobMetadataEntries + 1 {
				if i > 0 {
					buf.WriteByte(',')
				}
				buf.WriteByte('"')
				buf.WriteString(strconv.Itoa(i))
				buf.WriteString(`":""`)
			}
			buf.WriteString(`}}`)
			Expect(int64(buf.Len())).To(BeNumerically("<", defaultMaxResponseBodyBytes))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(buf.Bytes())
			})

			_, err := client.GetJobInfo(context.Background(), "job-metadata-count")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed entries"))
		})

		It("rejects an uncompressed response exceeding the limit with Content-Length", func() {
			payload := bytes.Repeat([]byte("a"), int(defaultMaxResponseBodyBytes)+1)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				_, _ = w.Write(payload)
			})

			_, err := client.GetJobInfo(context.Background(), "job-cl")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("rejects a chunked uncompressed response exceeding the limit without Content-Length", func() {
			chunk := bytes.Repeat([]byte(" "), 64<<10)
			target := int(defaultMaxResponseBodyBytes) + 1

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				flusher, ok := w.(http.Flusher)
				Expect(ok).To(BeTrue())
				written := 0
				for written < target {
					if _, err := w.Write(chunk); err != nil {
						return
					}
					flusher.Flush()
					written += len(chunk)
				}
			})

			_, err := client.GetJobInfo(context.Background(), "job-chunked")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("truncates large invalid JSON bodies in errors", func() {
			payload := strings.Repeat("a", 4096)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(payload))
			})

			_, err := client.GetJobInfo(context.Background(), "job-invalid")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetJobInfo fail:"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
		})

		It("truncates large gzipped HTTP 500 error bodies", func() {
			gz := gzipBytes(bytes.Repeat([]byte("e"), 16<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write(gz)
			})

			_, err := client.GetJobInfo(context.Background(), "job-500")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetJobInfo fail: 500"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
		})
	})

	Describe("GetServeDetails", func() {
		It("accepts Ray Serve JSON with null fields, unknown fields, and a large skipped replicas array", func() {
			largeReplicas := strings.Repeat(`{"replica_id":"r1","state":"RUNNING"},`, 100000) + `{"replica_id":"last","state":"RUNNING"}`
			Expect(len(largeReplicas)).To(BeNumerically(">", 3<<20))
			raw := fmt.Sprintf(`{
				"deploy_mode": "MULTI_APP",
				"proxies": {"node-1": {"status": "HEALTHY"}},
				"applications": {
					"app1": {
						"name": "app1",
						"route_prefix": null,
						"docs_path": null,
						"status": "RUNNING",
						"message": "",
						"last_deployed_time_s": 1700000000.5,
						"deployments": {
							"dep1": {
								"name": "dep1",
								"status": "HEALTHY",
								"message": "ok",
								"route_prefix": null,
								"deployment_config": {"num_replicas": 1},
								"replicas": [%s]
							}
						}
					}
				}
			}`, largeReplicas)
			gz := gzipBytes([]byte(raw))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			statuses, err := client.GetMultiApplicationStatus(context.Background())
			Expect(err).ToNot(HaveOccurred())
			Expect(statuses).To(HaveKey("app1"))
			Expect(statuses["app1"].Status).To(Equal("RUNNING"))
			Expect(statuses["app1"].Deployments["dep1"].Status).To(Equal("HEALTHY"))
			Expect(statuses["app1"].Deployments["dep1"].Message).To(Equal("ok"))
		})

		It("converts ServeDetails directly including nil and empty maps", func() {
			statuses, err := client.ConvertServeDetailsToApplicationStatuses(nil)
			Expect(err).ToNot(HaveOccurred())
			Expect(statuses).To(BeEmpty())

			statuses, err = client.ConvertServeDetailsToApplicationStatuses(&utiltypes.ServeDetails{
				Applications: map[string]utiltypes.ServeApplicationDetails{
					"nil-deps": {
						ServeApplicationStatus: utiltypes.ServeApplicationStatus{Name: "nil-deps", Status: "DEPLOYING"},
						Deployments:            nil,
					},
					"empty-deps": {
						ServeApplicationStatus: utiltypes.ServeApplicationStatus{Name: "empty-deps", Status: "RUNNING", Message: "ready"},
						Deployments:            map[string]utiltypes.ServeDeploymentDetails{},
					},
					"with-deps": {
						ServeApplicationStatus: utiltypes.ServeApplicationStatus{Name: "with-deps", Status: "RUNNING"},
						Deployments: map[string]utiltypes.ServeDeploymentDetails{
							"d1": {
								ServeDeploymentStatus: utiltypes.ServeDeploymentStatus{Name: "d1", Status: "HEALTHY", Message: "ok"},
								RoutePrefix:           "/d1",
							},
						},
					},
				},
			})
			Expect(err).ToNot(HaveOccurred())
			Expect(statuses["nil-deps"].Deployments).To(BeNil())
			Expect(statuses["empty-deps"].Deployments).ToNot(BeNil())
			Expect(statuses["empty-deps"].Deployments).To(BeEmpty())
			Expect(statuses["with-deps"].Deployments["d1"]).To(Equal(utiltypes.ServeDeploymentStatus{
				Name:    "d1",
				Status:  "HEALTHY",
				Message: "ok",
			}))
		})

		It("rejects a 10 MiB gzipped applications map early with bounded memory", func() {
			payload := buildNestedObjectJSON(`{"applications":{`, 883068, `}}`)
			Expect(int64(len(payload))).To(BeNumerically("<", maxServeDetailsResponseBodyBytes))
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			_, err := client.GetMultiApplicationStatus(context.Background())
			runtime.ReadMemStats(&after)

			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed applications"))
			Expect(bytesRead.Load()).To(BeNumerically("<", 1<<20))
			Expect(after.TotalAlloc - before.TotalAlloc).To(BeNumerically("<", 10<<20))
		})

		It("rejects a single application exceeding maxServeDeployments", func() {
			payload := buildNestedObjectJSON(`{"applications":{"app1":{"deployments":{`, maxServeDeployments+1, `}}}}`)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(payload)
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed deployments"))
		})

		It("rejects cumulative deployments across applications exceeding maxServeDeployments", func() {
			var buf bytes.Buffer
			buf.WriteString(`{"applications":{`)
			for appIdx := range 5 {
				if appIdx > 0 {
					buf.WriteByte(',')
				}
				fmt.Fprintf(&buf, `"app%d":{"deployments":{`, appIdx)
				for depIdx := range 1000 {
					if depIdx > 0 {
						buf.WriteByte(',')
					}
					fmt.Fprintf(&buf, `"d%d":{}`, depIdx)
				}
				buf.WriteString(`}}`)
			}
			buf.WriteString(`}}`)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(buf.Bytes())
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed deployments"))
		})

		It("rejects duplicate application keys exceeding maxServeApplications", func() {
			var buf bytes.Buffer
			buf.WriteString(`{"applications":{`)
			for i := range maxServeApplications + 1 {
				if i > 0 {
					buf.WriteByte(',')
				}
				buf.WriteString(`"dup":{}`)
			}
			buf.WriteString(`}}`)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(buf.Bytes())
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed applications"))
		})

		It("rejects repeated top-level applications keys whose sum exceeds maxServeApplications", func() {
			half := buildNestedObjectJSON(`{`, maxServeApplications/2+1, `}`)
			payload := fmt.Sprintf(`{"applications":%s,"applications":%s}`, half, half)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(payload))
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed applications"))
		})

		It("rejects retained strings exceeding maxServeDetailsExtractedBytes", func() {
			payload := fmt.Sprintf(`{"applications":{"app1":{"message":"%s"}}}`, strings.Repeat("m", maxServeDetailsExtractedBytes+1))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(payload))
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("serve details strings exceed maximum allowed size"))
		})

		It("rejects trailing JSON tokens", func() {
			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"applications":{}}{}`))
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetServeDetails failed. Failed to unmarshal bytes:"))
		})

		It("rejects a gzipped response exceeding the limit", func() {
			payload := append(bytes.Repeat([]byte(" "), int(maxServeDetailsResponseBodyBytes)), []byte(`{"applications":{}}`)...)
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("rejects a large gzipped invalid payload early", func() {
			gz := gzipBytes(make([]byte, 12<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetServeDetails failed. Failed to unmarshal bytes:"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
			Expect(bytesRead.Load()).To(BeNumerically("<", 64<<10))
		})

		It("truncates large invalid JSON bodies in errors", func() {
			payload := strings.Repeat("s", 4096)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(payload))
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetServeDetails failed. Failed to unmarshal bytes:"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
		})

		It("truncates large gzipped HTTP 500 error bodies", func() {
			gz := gzipBytes(bytes.Repeat([]byte("e"), 12<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write(gz)
			})

			_, err := client.GetServeDetails(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetServeDetails fail: 500"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
		})
	})

	Describe("UpdateDeployments", func() {
		It("rejects a gzipped 200 OK response exceeding the limit", func() {
			gz := gzipBytes(make([]byte, 2<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			err := client.UpdateDeployments(context.Background(), []byte(`{}`))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("truncates large gzipped HTTP 500 error bodies", func() {
			gz := gzipBytes(bytes.Repeat([]byte("u"), 2<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write(gz)
			})

			err := client.UpdateDeployments(context.Background(), []byte(`{}`))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("UpdateDeployments fail: 500"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
		})
	})

	Describe("ListJobs", func() {
		It("accepts a valid gzipped JSON array within the limit", func() {
			payload, err := json.Marshal([]utiltypes.RayJobInfo{{JobId: "job-1", JobStatus: rayv1.JobStatusRunning}})
			Expect(err).ToNot(HaveOccurred())
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			jobs, err := client.ListJobs(context.Background())
			Expect(err).ToNot(HaveOccurred())
			Expect(jobs).ToNot(BeNil())
			Expect(*jobs).To(HaveLen(1))
			Expect((*jobs)[0].JobId).To(Equal("job-1"))
		})

		It("rejects a gzipped response exceeding the limit", func() {
			payload := append(bytes.Repeat([]byte(" "), int(maxListJobsResponseBodyBytes)), []byte(`[]`)...)
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.ListJobs(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("rejects a job list exceeding maxListJobsCount within the byte limit", func() {
			var buf bytes.Buffer
			buf.WriteByte('[')
			for i := range maxListJobsCount + 1 {
				if i > 0 {
					buf.WriteByte(',')
				}
				buf.WriteString(`{}`)
			}
			buf.WriteByte(']')
			Expect(int64(buf.Len())).To(BeNumerically("<", maxListJobsResponseBodyBytes))
			gz := gzipBytes(buf.Bytes())

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.ListJobs(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed entries"))
			Expect(bytesRead.Load()).To(BeNumerically("<", 256<<10))
		})

		It("rejects a job list exceeding cumulative runtime_env values", func() {
			var buf bytes.Buffer
			buf.WriteString(`[{"runtime_env":{"a":[`)
			for i := range maxListJobsRuntimeEnvValues + 1 {
				if i > 0 {
					buf.WriteByte(',')
				}
				buf.WriteString(`{}`)
			}
			buf.WriteString(`]}}]`)
			Expect(int64(buf.Len())).To(BeNumerically("<", maxListJobsResponseBodyBytes))
			gz := gzipBytes(buf.Bytes())

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.ListJobs(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed values"))
		})

		It("rejects a job list exceeding cumulative metadata entries", func() {
			var buf bytes.Buffer
			buf.WriteString(`[{"metadata":{`)
			for i := range maxListJobsMetadataEntries + 1 {
				if i > 0 {
					buf.WriteByte(',')
				}
				buf.WriteByte('"')
				buf.WriteString(strconv.Itoa(i))
				buf.WriteString(`":""`)
			}
			buf.WriteString(`}}]`)
			Expect(int64(buf.Len())).To(BeNumerically("<", maxListJobsResponseBodyBytes))
			gz := gzipBytes(buf.Bytes())

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.ListJobs(context.Background())
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed entries"))
		})
	})

	Describe("SubmitJobReq", func() {
		It("rejects a gzipped response exceeding the limit", func() {
			gz := gzipBytes(make([]byte, 2<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.SubmitJobReq(context.Background(), &utiltypes.RayJobRequest{Entrypoint: "echo hi"})
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("detects duplicate submission_id in a long HTTP 500 response", func() {
			body := strings.Repeat("x", 4096) + " Please use a different submission_id"

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(body))
			})

			jobID, err := client.SubmitJobReq(context.Background(), &utiltypes.RayJobRequest{
				Entrypoint:   "echo hi",
				SubmissionId: "dup-job",
			})
			Expect(jobID).To(Equal("dup-job"))
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("already used, Please use a different submission_id"))
		})

		It("truncates non-duplicate HTTP 500 error bodies", func() {
			body := strings.Repeat("y", 4096)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(body))
			})

			_, err := client.SubmitJobReq(context.Background(), &utiltypes.RayJobRequest{Entrypoint: "echo hi"})
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("SubmitJob fail: 500"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
		})
	})

	Describe("GetJobLog", func() {
		It("accepts a valid gzipped log response with unknown fields", func() {
			gz := gzipBytes([]byte(`{"logs":"line1\nline2","extra":[1,2,3]}`))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			logs, err := client.GetJobLog(context.Background(), "job-log")
			Expect(err).ToNot(HaveOccurred())
			Expect(logs).ToNot(BeNil())
			Expect(*logs).To(Equal("line1\nline2"))
		})

		It("rejects a gzipped response exceeding the limit", func() {
			payload := append(bytes.Repeat([]byte(" "), int(maxJobLogResponseBodyBytes)), []byte(`{"logs":""}`)...)
			gz := gzipBytes(payload)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			_, err := client.GetJobLog(context.Background(), "job-log")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("truncates large invalid JSON bodies in errors", func() {
			body := strings.Repeat("l", 4096)

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			})

			_, err := client.GetJobLog(context.Background(), "job-log")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("GetJobLog fail:"))
			Expect(err.Error()).To(ContainSubstring("...(truncated)"))
			Expect(len(err.Error())).To(BeNumerically("<=", maxErrorBodySnippetBytes+128))
		})
	})

	Describe("StopJob", func() {
		It("rejects a gzipped response exceeding the limit", func() {
			gz := gzipBytes(make([]byte, 2<<20))

			startServer(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", "gzip")
				w.Header().Set("Content-Length", strconv.Itoa(len(gz)))
				_, _ = w.Write(gz)
			})

			err := client.StopJob(context.Background(), "job-stop")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("exceeds maximum allowed size"))
		})

		It("bounds error length when job remains non-terminal with a large message", func() {
			startServer(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					_, _ = w.Write([]byte(`{"stopped":false}`))
					return
				}
				payload, err := json.Marshal(&utiltypes.RayJobInfo{
					JobStatus: rayv1.JobStatusRunning,
					Message:   strings.Repeat("m", 4096),
				})
				Expect(err).ToNot(HaveOccurred())
				_, _ = w.Write(payload)
			})

			err := client.StopJob(context.Background(), "job-stop")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(Equal(fmt.Sprintf("failed to stop job %s: status %s", "job-stop", rayv1.JobStatusRunning)))
		})
	})
})
