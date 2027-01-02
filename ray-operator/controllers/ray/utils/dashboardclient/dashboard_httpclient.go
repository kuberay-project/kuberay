package dashboardclient

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/yaml"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	utiltypes "github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/types"
)

var (
	// Multi-application URL paths
	ServeDetailsPath = "/api/serve/applications/"
	APITypeParam     = "declarative"
	DeployPathV2     = "/api/serve/applications/"
	// Job URL paths
	JobPath = "/api/jobs/"
)

const (
	defaultMaxResponseBodyBytes      int64 = 1 << 20  // 1 MiB
	maxServeDetailsResponseBodyBytes int64 = 10 << 20 // 10 MiB
	maxListJobsResponseBodyBytes     int64 = 10 << 20 // 10 MiB
	maxJobLogResponseBodyBytes       int64 = 10 << 20 // 10 MiB
	maxErrorBodySnippetBytes               = 1024
)

func readResponseBody(resp *http.Response, maxBytes int64) ([]byte, error) {
	if resp.ContentLength > maxBytes {
		return nil, fmt.Errorf("response body size %d exceeds maximum allowed size of %d bytes", resp.ContentLength, maxBytes)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > maxBytes {
		return nil, fmt.Errorf("response body exceeds maximum allowed size of %d bytes", maxBytes)
	}
	return body, nil
}

func drainResponseBody(resp *http.Response, maxBytes int64) error {
	if resp.ContentLength > maxBytes {
		return fmt.Errorf("response body size %d exceeds maximum allowed size of %d bytes", resp.ContentLength, maxBytes)
	}
	n, err := io.Copy(io.Discard, io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return err
	}
	if n > maxBytes {
		return fmt.Errorf("response body exceeds maximum allowed size of %d bytes", maxBytes)
	}
	return nil
}

func readErrorResponseBody(r io.Reader) (string, error) {
	body, err := io.ReadAll(io.LimitReader(r, maxErrorBodySnippetBytes+1))
	if err != nil {
		return "", err
	}
	return truncateBodyForError(body), nil
}

func truncateBodyForError(body []byte) string {
	if len(body) <= maxErrorBodySnippetBytes {
		return string(body)
	}
	return string(body[:maxErrorBodySnippetBytes]) + "...(truncated)"
}

type RayDashboardClientInterface interface {
	UpdateDeployments(ctx context.Context, configJson []byte) error
	// V2/multi-app Rest API
	GetServeDetails(ctx context.Context) (*utiltypes.ServeDetails, error)
	GetMultiApplicationStatus(context.Context) (map[string]*utiltypes.ServeApplicationStatus, error)
	GetJobInfo(ctx context.Context, jobId string) (*utiltypes.RayJobInfo, error)
	ListJobs(ctx context.Context) (*[]utiltypes.RayJobInfo, error)
	SubmitJob(ctx context.Context, rayJob *rayv1.RayJob) (string, error)
	SubmitJobReq(ctx context.Context, request *utiltypes.RayJobRequest) (string, error)
	GetJobLog(ctx context.Context, jobName string) (*string, error)
	StopJob(ctx context.Context, jobName string) error
	DeleteJob(ctx context.Context, jobName string) error
}

type RayDashboardClient struct {
	client       *http.Client
	dashboardURL string
	authToken    string
}

func (r *RayDashboardClient) InitClient(client *http.Client, dashboardURL string, authToken string) {
	r.client = client
	r.dashboardURL = dashboardURL
	r.authToken = authToken
}

func (r *RayDashboardClient) setAuthHeader(req *http.Request) {
	if r.authToken != "" {
		req.Header.Set("x-ray-authorization", fmt.Sprintf("Bearer %s", r.authToken))
	}
}

// UpdateDeployments update the deployments in the Ray cluster.
func (r *RayDashboardClient) UpdateDeployments(ctx context.Context, configJson []byte) error {
	var req *http.Request
	var err error
	if req, err = http.NewRequestWithContext(ctx, http.MethodPut, r.dashboardURL+DeployPathV2, bytes.NewBuffer(configJson)); err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, err := readErrorResponseBody(resp.Body)
		if err != nil {
			return fmt.Errorf("failed to read response when updating deployments: %w", err)
		}
		return fmt.Errorf("UpdateDeployments fail: %s %s", resp.Status, body)
	}
	if err := drainResponseBody(resp, defaultMaxResponseBodyBytes); err != nil {
		return fmt.Errorf("failed to read response when updating deployments: %w", err)
	}

	return nil
}

func (r *RayDashboardClient) GetMultiApplicationStatus(ctx context.Context) (map[string]*utiltypes.ServeApplicationStatus, error) {
	serveDetails, err := r.GetServeDetails(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get serve details: %w", err)
	}

	return r.ConvertServeDetailsToApplicationStatuses(serveDetails)
}

// GetServeDetails gets details on all declarative applications on the Ray cluster.
func (r *RayDashboardClient) GetServeDetails(ctx context.Context) (*utiltypes.ServeDetails, error) {
	serveDetailsURL, err := url.Parse(r.dashboardURL + ServeDetailsPath)
	if err != nil {
		return nil, fmt.Errorf("failed to parse dashboard URL: %w", err)
	}
	q := serveDetailsURL.Query()
	q.Set("api_type", APITypeParam)
	serveDetailsURL.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, "GET", serveDetailsURL.String(), nil)
	if err != nil {
		return nil, err
	}

	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, err := readErrorResponseBody(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("failed to read response when getting serve details: %w", err)
		}
		return nil, fmt.Errorf("GetServeDetails fail: %s %s", resp.Status, body)
	}

	if resp.ContentLength > maxServeDetailsResponseBodyBytes {
		return nil, fmt.Errorf("failed to read response when getting serve details: response body size %d exceeds maximum allowed size of %d bytes", resp.ContentLength, maxServeDetailsResponseBodyBytes)
	}

	lr := newLimitedSnippetReader(resp.Body, maxServeDetailsResponseBodyBytes)
	serveDetails, err := decodeServeDetails(lr)
	if err != nil {
		return nil, classifyDecodeError(lr, err, "getting serve details", "GetServeDetails failed", "GetServeDetails failed. Failed to unmarshal bytes")
	}

	return serveDetails, nil
}

func (r *RayDashboardClient) ConvertServeDetailsToApplicationStatuses(serveDetails *utiltypes.ServeDetails) (map[string]*utiltypes.ServeApplicationStatus, error) {
	if serveDetails == nil {
		return map[string]*utiltypes.ServeApplicationStatus{}, nil
	}
	applicationStatuses := make(map[string]*utiltypes.ServeApplicationStatus, len(serveDetails.Applications))
	for name, appDetails := range serveDetails.Applications {
		var deployments map[string]utiltypes.ServeDeploymentStatus
		if appDetails.Deployments != nil {
			deployments = make(map[string]utiltypes.ServeDeploymentStatus, len(appDetails.Deployments))
			for depName, depDetails := range appDetails.Deployments {
				deployments[depName] = depDetails.ServeDeploymentStatus
			}
		}
		applicationStatuses[name] = &utiltypes.ServeApplicationStatus{
			Deployments: deployments,
			Name:        appDetails.Name,
			Status:      appDetails.Status,
			Message:     appDetails.Message,
		}
	}

	return applicationStatuses, nil
}

// Note that RayJobInfo and error can't be nil at the same time.
// Please make sure if the Ray job with JobId can't be found. Return a BadRequest error.
func (r *RayDashboardClient) GetJobInfo(ctx context.Context, jobId string) (*utiltypes.RayJobInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.dashboardURL+JobPath+jobId, nil)
	if err != nil {
		return nil, err
	}

	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, errors.NewBadRequest("Job " + jobId + " does not exist on the cluster")
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, err := readErrorResponseBody(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("failed to read response when getting job info: %w", err)
		}
		return nil, fmt.Errorf("GetJobInfo fail: %s %s", resp.Status, body)
	}

	if resp.ContentLength > defaultMaxResponseBodyBytes {
		return nil, fmt.Errorf("failed to read response when getting job info: response body size %d exceeds maximum allowed size of %d bytes", resp.ContentLength, defaultMaxResponseBodyBytes)
	}

	lr := newLimitedSnippetReader(resp.Body, defaultMaxResponseBodyBytes)
	jobInfo, err := decodeRayJobInfo(lr)
	if err != nil {
		return nil, classifyDecodeError(lr, err, "getting job info", "GetJobInfo fail", "GetJobInfo fail")
	}

	return jobInfo, nil
}

func (r *RayDashboardClient) ListJobs(ctx context.Context) (*[]utiltypes.RayJobInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.dashboardURL+JobPath, nil)
	if err != nil {
		return nil, err
	}

	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, err := readErrorResponseBody(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("failed to read response when listing jobs: %w", err)
		}
		return nil, fmt.Errorf("ListJobs fail: %s %s", resp.Status, body)
	}

	if resp.ContentLength > maxListJobsResponseBodyBytes {
		return nil, fmt.Errorf("failed to read response when listing jobs: response body size %d exceeds maximum allowed size of %d bytes", resp.ContentLength, maxListJobsResponseBodyBytes)
	}

	lr := newLimitedSnippetReader(resp.Body, maxListJobsResponseBodyBytes)
	jobInfo, err := decodeRayJobList(lr)
	if err != nil {
		return nil, classifyDecodeError(lr, err, "listing jobs", "ListJobs fail", "ListJobs fail")
	}

	return jobInfo, nil
}

func (r *RayDashboardClient) SubmitJob(ctx context.Context, rayJob *rayv1.RayJob) (jobId string, err error) {
	request, err := ConvertRayJobToReq(rayJob)
	if err != nil {
		return "", err
	}
	return r.SubmitJobReq(ctx, request)
}

func (r *RayDashboardClient) SubmitJobReq(ctx context.Context, request *utiltypes.RayJobRequest) (jobId string, err error) {
	rayJobJson, err := json.Marshal(request)
	if err != nil {
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.dashboardURL+JobPath, bytes.NewBuffer(rayJobJson))
	if err != nil {
		return
	}

	req.Header.Set("Content-Type", "application/json")
	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()

	body, err := readResponseBody(resp, defaultMaxResponseBodyBytes)
	if err != nil {
		return "", fmt.Errorf("failed to read response when submitting job: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// If the submission_id is already used, the dashboard will return status code 500; we return the submission_id directly.
		if resp.StatusCode == http.StatusInternalServerError && bytes.Contains(body, []byte("Please use a different submission_id")) {
			return request.SubmissionId, fmt.Errorf("submission ID '%s' already used, Please use a different submission_id", request.SubmissionId)
		}
		return "", fmt.Errorf("SubmitJob fail: %s %s", resp.Status, truncateBodyForError(body))
	}

	var jobResp utiltypes.RayJobResponse
	if err = json.Unmarshal(body, &jobResp); err != nil {
		// Maybe body is not valid json, raise an error with a truncated body snippet.
		return "", fmt.Errorf("SubmitJob fail: %s", truncateBodyForError(body))
	}

	return jobResp.JobId, nil
}

// Get Job Log
func (r *RayDashboardClient) GetJobLog(ctx context.Context, jobName string) (*string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.dashboardURL+JobPath+jobName+"/logs", nil)
	if err != nil {
		return nil, err
	}

	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		// This does the right thing, but breaks E2E test
		//		return nil, errors.NewBadRequest("Job " + jobId + " does not exist on the cluster")
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, err := readErrorResponseBody(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("failed to read response when getting job log: %w", err)
		}
		return nil, fmt.Errorf("GetJobLog fail: %s %s", resp.Status, body)
	}

	if resp.ContentLength > maxJobLogResponseBodyBytes {
		return nil, fmt.Errorf("failed to read response when getting job log: response body size %d exceeds maximum allowed size of %d bytes", resp.ContentLength, maxJobLogResponseBodyBytes)
	}

	lr := newLimitedSnippetReader(resp.Body, maxJobLogResponseBodyBytes)
	jobLog, err := decodeJobLog(lr)
	if err != nil {
		return nil, classifyDecodeError(lr, err, "getting job log", "GetJobLog fail", "GetJobLog fail")
	}

	return &jobLog.Logs, nil
}

func (r *RayDashboardClient) StopJob(ctx context.Context, jobName string) (err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.dashboardURL+JobPath+jobName+"/stop", nil)
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		body, err := readErrorResponseBody(resp.Body)
		if err != nil {
			return fmt.Errorf("failed to read response when stopping job: %w", err)
		}
		return fmt.Errorf("StopJob fail: %s %s", resp.Status, body)
	}

	body, err := readResponseBody(resp, defaultMaxResponseBodyBytes)
	if err != nil {
		return fmt.Errorf("failed to read response when stopping job: %w", err)
	}

	var jobStopResp utiltypes.RayJobStopResponse
	if err = json.Unmarshal(body, &jobStopResp); err != nil {
		return err
	}

	if !jobStopResp.Stopped {
		jobInfo, err := r.GetJobInfo(ctx, jobName)
		if err != nil {
			return err
		}
		// StopJob only returns an error when JobStatus is not in terminal states (STOPPED / SUCCEEDED / FAILED)
		if !rayv1.IsJobTerminal(jobInfo.JobStatus) {
			return fmt.Errorf("failed to stop job %s: status %s", jobName, jobInfo.JobStatus)
		}
	}
	return nil
}

func (r *RayDashboardClient) DeleteJob(ctx context.Context, jobName string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, r.dashboardURL+JobPath+jobName, nil)
	if err != nil {
		return err
	}

	req.Header.Set("Content-Type", "application/json")
	r.setAuthHeader(req)

	resp, err := r.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	return nil
}

func ConvertRayJobToReq(rayJob *rayv1.RayJob) (*utiltypes.RayJobRequest, error) {
	req := &utiltypes.RayJobRequest{
		Entrypoint:   rayJob.Spec.Entrypoint,
		SubmissionId: rayJob.Status.JobId,
		Metadata:     rayJob.Spec.Metadata,
	}
	if len(rayJob.Spec.RuntimeEnvYAML) != 0 {
		runtimeEnv, err := UnmarshalRuntimeEnvYAML(rayJob.Spec.RuntimeEnvYAML)
		if err != nil {
			return nil, err
		}
		req.RuntimeEnv = runtimeEnv
	}
	req.NumCpus = rayJob.Spec.EntrypointNumCpus
	req.NumGpus = rayJob.Spec.EntrypointNumGpus
	if rayJob.Spec.EntrypointResources != "" {
		if err := json.Unmarshal([]byte(rayJob.Spec.EntrypointResources), &req.Resources); err != nil {
			return nil, err
		}
	}
	return req, nil
}

func UnmarshalRuntimeEnvYAML(runtimeEnvYAML string) (utiltypes.RuntimeEnvType, error) {
	var runtimeEnv utiltypes.RuntimeEnvType
	if err := yaml.Unmarshal([]byte(runtimeEnvYAML), &runtimeEnv); err != nil {
		return nil, fmt.Errorf("failed to unmarshal RuntimeEnvYAML: %v: %w", runtimeEnvYAML, err)
	}
	return runtimeEnv, nil
}
