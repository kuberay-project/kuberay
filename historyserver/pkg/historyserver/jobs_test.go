package historyserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver"
	eventtypes "github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

const (
	jobLookupClusterName = "cluster"
	jobLookupNamespace   = "default"
	jobLookupSessionName = "session"
)

var jobLookupSessionKey = utils.BuildClusterSessionKey(jobLookupClusterName, jobLookupNamespace, jobLookupSessionName)

func newJobLookupHandler(t *testing.T, jobs map[string]eventtypes.Job, submissionJobs map[string]eventtypes.SubmissionJob) *ServerHandler {
	t.Helper()
	loader := newTestLoader(t, &fakeProcessor{}, loaderTestConfig{cacheSize: 1})
	require.NoError(t, loader.putSnapshot(jobLookupSessionKey, &eventserver.SessionSnapshot{
		SessionKey:     jobLookupSessionKey,
		Jobs:           jobs,
		SubmissionJobs: submissionJobs,
	}, utils.ClusterInfo{}, false, false))
	return &ServerHandler{sessionLoader: loader}
}

func serveJobDetail(t *testing.T, handler *ServerHandler, id string) *httptest.ResponseRecorder {
	t.Helper()
	container := restful.NewContainer()
	ws := new(restful.WebService)
	ws.Path("/api").Produces(restful.MIME_JSON)
	ws.Route(ws.GET("/jobs/{job_id}").To(handler.getJob).Filter(handler.CookieHandle))
	container.Add(ws)
	request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/jobs/"+id, nil)
	for key, value := range map[string]string{
		COOKIE_CLUSTER_NAME_KEY:      jobLookupClusterName,
		COOKIE_CLUSTER_NAMESPACE_KEY: jobLookupNamespace,
		COOKIE_SESSION_NAME_KEY:      jobLookupSessionName,
	} {
		request.AddCookie(&http.Cookie{Name: key, Value: value})
	}
	response := httptest.NewRecorder()
	container.ServeHTTP(response, request)
	return response
}

func decodeJob(t *testing.T, response *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var job map[string]any
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &job))
	return job
}

func TestFindJobByID(t *testing.T) {
	// One snapshot covers every lookup path: explicit and metadata submission
	// IDs, multiple drivers for one submission, and unrelated jobs.
	jobs := map[string]eventtypes.Job{
		"01000000": {
			JobID: "01000000", SubmissionID: "raysubmit-explicit", Status: eventtypes.JOBFAILED,
			Config: eventtypes.DriverJobConfig{Metadata: map[string]string{"job_submission_id": "raysubmit-stale"}},
		},
		"02000000": {JobID: "02000000", Status: eventtypes.JOBRUNNING},
		"03000000": {
			JobID: "03000000", Status: eventtypes.SUCCEEDED,
			Config: eventtypes.DriverJobConfig{Metadata: map[string]string{"job_submission_id": "raysubmit-metadata"}},
		},
		"04000000": {JobID: "04000000", SubmissionID: "raysubmit-multi", Status: eventtypes.JOBFAILED},
		"05000000": {
			JobID: "05000000", Status: eventtypes.SUCCEEDED,
			Config: eventtypes.DriverJobConfig{Metadata: map[string]string{"job_submission_id": "raysubmit-multi"}},
		},
		"06000000": {JobID: "06000000", SubmissionID: "02000000", Status: eventtypes.JOBFAILED},
	}
	tests := []struct {
		name      string
		id        string
		wantJobID string
		wantFound bool
	}{
		{"core id", "03000000", "03000000", true},
		{"core id takes precedence over submission id", "02000000", "02000000", true},
		{"submission id from explicit field", "raysubmit-explicit", "01000000", true},
		{"submission id from metadata", "raysubmit-metadata", "03000000", true},
		{"stale metadata is not resolvable", "raysubmit-stale", "", false},
		{"multiple drivers use last core id", "raysubmit-multi", "05000000", true},
		{"no submission id does not match", "raysubmit-unknown", "", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			job, found := findJobByID(jobs, test.id)
			require.Equal(t, test.wantFound, found)
			if !test.wantFound {
				require.Equal(t, eventtypes.Job{}, job)
				return
			}
			require.Equal(t, jobs[test.wantJobID], job)
		})
	}

	t.Run("nil map", func(t *testing.T) {
		job, found := findJobByID(nil, "raysubmit-explicit")
		require.False(t, found)
		require.Equal(t, eventtypes.Job{}, job)
	})

	t.Run("empty id", func(t *testing.T) {
		// A direct map lookup would find the empty key; the guard must not.
		job, found := findJobByID(map[string]eventtypes.Job{"": {}}, "")
		require.False(t, found)
		require.Equal(t, eventtypes.Job{}, job)
	})
}

func TestGetJobHTTP(t *testing.T) {
	const submissionID = "raysubmit-metadata"
	handler := newJobLookupHandler(t, map[string]eventtypes.Job{
		"03000000": {
			JobID: "03000000", Status: eventtypes.SUCCEEDED, StartTime: time.UnixMilli(2000),
			Config: eventtypes.DriverJobConfig{Metadata: map[string]string{"job_submission_id": submissionID}},
		},
	}, nil)

	t.Run("core job id returns 200", func(t *testing.T) {
		response := serveJobDetail(t, handler, "03000000")
		require.Equal(t, http.StatusOK, response.Code)
		job := decodeJob(t, response)
		require.Equal(t, "03000000", job["job_id"])
		require.Equal(t, submissionID, job["submission_id"])
		require.Equal(t, "SUCCEEDED", job["status"])
		require.InDelta(t, 2000, job["start_time"], 0)
	})

	t.Run("submission id returns the same job", func(t *testing.T) {
		core := serveJobDetail(t, handler, "03000000")
		submission := serveJobDetail(t, handler, submissionID)
		require.Equal(t, http.StatusOK, submission.Code)
		require.JSONEq(t, core.Body.String(), submission.Body.String())
	})

	t.Run("unknown job id returns 404", func(t *testing.T) {
		response := serveJobDetail(t, handler, "raysubmit-unknown")
		require.Equal(t, http.StatusNotFound, response.Code)
		require.Equal(t, "Job raysubmit-unknown does not exist", response.Body.String())
	})

	t.Run("submission job without a driver returns a null job_id", func(t *testing.T) {
		jobs, submissionJobs := submissionJobsSession()
		response := serveJobDetail(t, newJobLookupHandler(t, jobs, submissionJobs), "sub-no-driver")
		require.Equal(t, http.StatusOK, response.Code)
		job := decodeJob(t, response)
		require.Equal(t, "FAILED", job["status"])
		require.Contains(t, job, "job_id")
		require.Nil(t, job["job_id"])
	})

	t.Run("missing snapshot returns 503", func(t *testing.T) {
		loader := newTestLoader(t, &fakeProcessor{}, loaderTestConfig{cacheSize: 1})
		response := serveJobDetail(t, &ServerHandler{sessionLoader: loader}, "03000000")
		require.Equal(t, http.StatusServiceUnavailable, response.Code)
	})
}

func TestGetJobDoesNotMutateSnapshot(t *testing.T) {
	handler := newJobLookupHandler(t, map[string]eventtypes.Job{
		"02000000": {
			JobID: "02000000", Status: eventtypes.JOBFAILED,
			Config: eventtypes.DriverJobConfig{Metadata: map[string]string{"job_submission_id": "raysubmit-metadata"}},
		},
	}, nil)
	snapshot, found := handler.sessionLoader.GetSnapshot(jobLookupSessionKey)
	require.True(t, found)
	before, err := json.Marshal(snapshot)
	require.NoError(t, err)
	response := serveJobDetail(t, handler, "raysubmit-metadata")
	require.Equal(t, http.StatusOK, response.Code)
	require.Equal(t, "raysubmit-metadata", decodeJob(t, response)["submission_id"])
	after, err := json.Marshal(snapshot)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

// submissionJobsSession returns the drivers and submission jobs of one session:
//   - sub-ok: a submission job with two drivers, 04000000 and 05000000
//   - sub-no-driver: a submission job whose entrypoint never started a driver
//   - 01000000: a driver that was not submitted through the Jobs API
//   - 06000000: a driver of sub-legacy, which has no submission job events
func submissionJobsSession() (map[string]eventtypes.Job, map[string]eventtypes.SubmissionJob) {
	driver := func(jobID, submissionID string) eventtypes.Job {
		job := eventtypes.Job{JobID: jobID, DriverPID: "4242"}
		if submissionID != "" {
			job.Config.Metadata = map[string]string{"job_submission_id": submissionID}
		}
		return job
	}
	jobs := map[string]eventtypes.Job{
		"01000000": driver("01000000", ""),
		"04000000": driver("04000000", "sub-ok"),
		"05000000": driver("05000000", "sub-ok"),
		"06000000": driver("06000000", "sub-legacy"),
	}

	at := func(sec int64) time.Time { return time.Unix(sec, 0).UTC() }
	exitZero, exitThree := 0, 3
	submissionJobs := map[string]eventtypes.SubmissionJob{
		"sub-ok": {
			SubmissionID: "sub-ok",
			EntryPoint:   "python driver.py",
			Config: eventtypes.SubmissionJobConfig{
				Metadata:             map[string]string{"owner": "team-a"},
				SerializedRuntimeEnv: `{"env_vars":{"HF_TOKEN":"<redacted>"}}`,
			},
			StateTransitions: []eventtypes.SubmissionJobStateTransition{
				{State: eventtypes.PENDING, Timestamp: at(100), Message: "Job has not started yet."},
				{State: eventtypes.JOBRUNNING, Timestamp: at(101), Message: "Job is currently running.", DriverNodeID: "aaaa", DriverAgentHttpAddress: "http://10.0.0.1:52365"},
				{State: eventtypes.SUCCEEDED, Timestamp: at(105), Message: "Job finished successfully.", DriverNodeID: "aaaa", DriverAgentHttpAddress: "http://10.0.0.1:52365", DriverExitCode: &exitZero},
			},
		},
		"sub-no-driver": {
			SubmissionID: "sub-no-driver",
			EntryPoint:   "sh -c 'exit 3'",
			Config:       eventtypes.SubmissionJobConfig{Metadata: map[string]string{}, SerializedRuntimeEnv: "{}"},
			StateTransitions: []eventtypes.SubmissionJobStateTransition{
				{State: eventtypes.PENDING, Timestamp: at(200), Message: "Job has not started yet."},
				{State: eventtypes.JOBFAILED, Timestamp: at(202), Message: "Job entrypoint command failed with exit code 3", ErrorType: "JOB_ENTRYPOINT_COMMAND_ERROR", DriverNodeID: "aaaa", DriverExitCode: &exitThree},
			},
		},
	}
	return jobs, submissionJobs
}

// jobRowID identifies a row of /api/jobs/ by its type, submission ID and job ID.
func jobRowID(row map[string]any) [3]any {
	return [3]any{row["type"], row["submission_id"], row["job_id"]}
}

func TestFormatJobsForResponse(t *testing.T) {
	var got [][3]any
	for _, row := range formatJobsForResponse(submissionJobsSession()) {
		got = append(got, jobRowID(row))
	}
	// A submission job takes one row with its last driver. The driver of sub-legacy
	// keeps its own row because sub-legacy has no submission job events.
	require.ElementsMatch(t, [][3]any{
		{"SUBMISSION", "sub-ok", "05000000"},
		{"SUBMISSION", "sub-no-driver", nil},
		{"DRIVER", "", "01000000"},
		{"SUBMISSION", "sub-legacy", "06000000"},
	}, got)
}

func TestFormatSubmissionJobForResponse(t *testing.T) {
	jobs, submissionJobs := submissionJobsSession()
	driver := jobs["05000000"]
	running := submissionJobs["sub-ok"]
	running.StateTransitions = running.StateTransitions[:2]

	tests := []struct {
		name   string
		job    eventtypes.SubmissionJob
		driver *eventtypes.Job
		want   string
	}{
		{
			// Metadata comes from the submission, not from the driver's config.
			name: "finished with a driver", job: submissionJobs["sub-ok"], driver: &driver,
			want: `{
				"type": "SUBMISSION", "submission_id": "sub-ok", "job_id": "05000000",
				"driver_info": {"id": "05000000", "node_ip_address": "", "pid": "4242"},
				"status": "SUCCEEDED", "message": "Job finished successfully.", "error_type": null,
				"start_time": 100000, "end_time": 105000, "driver_exit_code": 0,
				"driver_node_id": "aaaa", "driver_agent_http_address": "http://10.0.0.1:52365",
				"entrypoint": "python driver.py", "metadata": {"owner": "team-a"},
				"runtime_env": {"env_vars": {"HF_TOKEN": "<redacted>"}}
			}`,
		},
		{
			name: "failed without a driver", job: submissionJobs["sub-no-driver"],
			want: `{
				"type": "SUBMISSION", "submission_id": "sub-no-driver", "job_id": null, "driver_info": null,
				"status": "FAILED", "message": "Job entrypoint command failed with exit code 3",
				"error_type": "JOB_ENTRYPOINT_COMMAND_ERROR",
				"start_time": 200000, "end_time": 202000, "driver_exit_code": 3,
				"driver_node_id": "aaaa", "driver_agent_http_address": null,
				"entrypoint": "sh -c 'exit 3'", "metadata": {}, "runtime_env": {}
			}`,
		},
		{
			name: "running", job: running,
			want: `{
				"type": "SUBMISSION", "submission_id": "sub-ok", "job_id": null, "driver_info": null,
				"status": "RUNNING", "message": "Job is currently running.", "error_type": null,
				"start_time": 100000, "end_time": null, "driver_exit_code": null,
				"driver_node_id": "aaaa", "driver_agent_http_address": "http://10.0.0.1:52365",
				"entrypoint": "python driver.py", "metadata": {"owner": "team-a"},
				"runtime_env": {"env_vars": {"HF_TOKEN": "<redacted>"}}
			}`,
		},
		{
			name: "only a definition", job: eventtypes.SubmissionJob{SubmissionID: "sub-def", EntryPoint: "echo hi"},
			want: `{
				"type": "SUBMISSION", "submission_id": "sub-def", "job_id": null, "driver_info": null,
				"status": "", "message": null, "error_type": null,
				"start_time": null, "end_time": null, "driver_exit_code": null,
				"driver_node_id": null, "driver_agent_http_address": null,
				"entrypoint": "echo hi", "metadata": null, "runtime_env": null
			}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := json.Marshal(formatSubmissionJobForResponse(test.job, test.driver))
			require.NoError(t, err)
			require.JSONEq(t, test.want, string(got))
		})
	}
}

func TestFindJobForResponse(t *testing.T) {
	jobs, submissionJobs := submissionJobsSession()
	tests := []struct {
		name string
		id   string
		want [3]any
	}{
		{"driver without a submission", "01000000", [3]any{"DRIVER", "", "01000000"}},
		{"driver of a submission job keeps that driver", "04000000", [3]any{"SUBMISSION", "sub-ok", "04000000"}},
		{"submission ID uses the last driver", "sub-ok", [3]any{"SUBMISSION", "sub-ok", "05000000"}},
		{"submission job without a driver", "sub-no-driver", [3]any{"SUBMISSION", "sub-no-driver", nil}},
		{"submission ID without events", "sub-legacy", [3]any{"SUBMISSION", "sub-legacy", "06000000"}},
		{"driver of a submission without events", "06000000", [3]any{"SUBMISSION", "sub-legacy", "06000000"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			row, found := findJobForResponse(jobs, submissionJobs, test.id)
			require.True(t, found)
			require.Equal(t, test.want, jobRowID(row))
		})
	}

	for _, id := range []string{"", "sub-unknown", "07000000"} {
		t.Run("not found: "+id, func(t *testing.T) {
			_, found := findJobForResponse(jobs, submissionJobs, id)
			require.False(t, found)
		})
	}
}
