package historyserver

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

type growingArchiveReader struct {
	mockStorageReader
	jobFiles []string
}

func (r *growingArchiveReader) ListFiles(_, dir string) []string {
	session := r.clusters[0].SessionName
	switch dir {
	case session:
		return []string{"node/"}
	case session + "/node/job_events/":
		return []string{"01000000/"}
	case session + "/node/job_events/01000000/":
		return r.jobFiles
	}
	return nil
}

func (r *growingArchiveReader) GetContent(_, file string) io.Reader {
	if len(r.jobFiles) == 0 || file != r.clusters[0].SessionName+"/node/job_events/01000000/"+r.jobFiles[0] {
		return nil
	}
	return strings.NewReader(`{"eventType":"DRIVER_JOB_DEFINITION_EVENT","driverJobDefinitionEvent":{"jobId":"AQAAAA=="}}`)
}

func TestStorageOnlyReplayRefreshesJobs(t *testing.T) {
	reader := &growingArchiveReader{}
	reader.clusters = []utils.ClusterInfo{testClusterInfo()}
	processor := NewStorageOnlySessionProcessor(reader, time.Hour)
	loader := newTestLoader(t, processor, loaderTestConfig{})
	t.Cleanup(loader.Wait)
	handler, err := NewServerHandler(&types.RayHistoryServerConfig{}, "", reader, nil, loader, false, false, false)
	require.NoError(t, err)

	previous := restful.DefaultContainer
	restful.DefaultContainer = restful.NewContainer()
	t.Cleanup(func() { restful.DefaultContainer = previous })
	routerClusters(handler)
	routerRayClusterSet(handler)
	routerAPI(handler)

	get := func(path string, want int, cookies ...*http.Cookie) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		for _, cookie := range cookies {
			req.AddCookie(cookie)
		}
		resp := httptest.NewRecorder()
		restful.DefaultContainer.ServeHTTP(resp, req)
		require.Equal(t, want, resp.Code, "%s: %s", path, resp.Body)
		return resp
	}

	var clusters []utils.ClusterInfo
	require.NoError(t, json.Unmarshal(get("/clusters", http.StatusOK).Body.Bytes(), &clusters))
	require.Equal(t, reader.clusters, clusters)
	info := clusters[0]
	enter := "/enter_cluster/" + info.Namespace + "/raycluster/" + info.Name + "/"
	get(enter+"live", http.StatusNotFound)
	cookies := get(enter+info.SessionName, http.StatusOK).Result().Cookies()
	type job struct {
		JobID string `json:"job_id"`
	}
	jobs := func() []job {
		t.Helper()
		var results []job
		require.NoError(t, json.Unmarshal(get("/api/jobs/", http.StatusOK, cookies...).Body.Bytes(), &results))
		return results
	}
	require.Equal(t, []job{}, jobs())

	// The collector uploads a job after the initial snapshot. A dashboard poll
	// should refresh the archive without having to re-enter the session.
	loader.Wait()
	reader.jobFiles = []string{"node-2026-04-22-10.jsonl"}
	expireLivenessThrottle(t, loader)
	jobs()
	loader.Wait()
	require.Equal(t, []job{{JobID: "01000000"}}, jobs())
}
