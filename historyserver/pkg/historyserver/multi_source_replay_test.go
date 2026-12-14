package historyserver

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"testing"

	"github.com/emicklei/go-restful/v3"
	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/clusterlogs"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/clustermetadata"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/gcs"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/multiroot"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

func TestMultiSourceArchiveReplay(t *testing.T) {
	// All identifiers and object paths below the archive roots are identical.
	// Only the payloads differ, so choosing the wrong reader or cached snapshot is observable.
	const bucket = "history"
	const root = "ray/events"
	cluster := testClusterInfo()
	cluster.OwnerKind, cluster.OwnerName = "rayjob", "train"
	sources := []string{"", "team-a", "team-b"}

	server := fakestorage.NewServer(nil)
	t.Cleanup(server.Stop)
	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: bucket})
	writeObject := func(key, content string) {
		server.CreateObject(fakestorage.Object{
			ObjectAttrs: fakestorage.ObjectAttrs{BucketName: bucket, Name: key},
			Content:     []byte(content),
		})
	}
	writeJob := func(source, entrypoint string) {
		t.Helper()
		prefix := clusterlogs.SessionDir(path.Join(root, source), cluster)
		event := fmt.Sprintf(`{"eventType":"DRIVER_JOB_DEFINITION_EVENT","driverJobDefinitionEvent":{"jobId":"AwAAAA==","entrypoint":%q}}`, entrypoint)
		writeObject(path.Join(prefix, "node/job_events/03000000/node-2026-04-22-10.jsonl"), event+"\n")
	}
	metadataKey := utils.EndpointPathToStorageKey("/api/v0/cluster_metadata")
	for _, source := range sources {
		dir := path.Join(root, source)
		prefix := clusterlogs.SessionDir(dir, cluster)
		writeObject(clustermetadata.EncodePath(cluster, dir, cluster.SessionName), "")
		writeJob(source, "train-"+source)
		writeObject(path.Join(prefix, "node/logs/driver.log"), "log-"+source)
		writeObject(path.Join(prefix, "fetched_endpoints", metadataKey), fmt.Sprintf(`{"marker":%q}`, source))
	}

	client := server.Client()
	reader, err := multiroot.New(root, "team-a,team-b", func(dir string) (storage.StorageReader, error) {
		return &gcs.RayLogsHandler{StorageClient: client, GCSBucket: bucket, RootDir: dir}, nil
	})
	require.NoError(t, err)
	processor := NewSessionProcessor(reader, newTestClientManager().Client(), true)
	handler := &ServerHandler{reader: reader, sessionLoader: newTestLoader(t, processor, loaderTestConfig{cacheSize: 3})}
	previous := restful.DefaultContainer
	restful.DefaultContainer = restful.NewContainer()
	t.Cleanup(func() { restful.DefaultContainer = previous })
	routerClusters(handler)
	routerRayClusterSet(handler)
	routerAPI(handler)

	get := func(endpoint string, cookies []*http.Cookie) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, endpoint, nil)
		for _, cookie := range cookies {
			req.AddCookie(cookie)
		}
		resp := httptest.NewRecorder()
		restful.DefaultContainer.ServeHTTP(resp, req)
		require.Equal(t, http.StatusOK, resp.Code, "%s: %s", endpoint, resp.Body.String())
		return resp
	}
	var sessions []utils.ClusterInfo
	require.NoError(t, json.Unmarshal(get("/clusters", nil).Body.Bytes(), &sessions))
	var listed []string
	for _, session := range sessions {
		require.Equal(t, cluster.Name, session.Name)
		require.Equal(t, cluster.OwnerName, session.OwnerName)
		require.Equal(t, cluster.SessionName, session.SessionName)
		listed = append(listed, session.Source)
	}
	require.ElementsMatch(t, sources, listed)

	enter := "/enter_cluster/default/rayjob/train/" + cluster.SessionName + "?source="
	cookies := make(map[string][]*http.Cookie)
	for _, source := range sources {
		cookies[source] = get(enter+source, nil).Result().Cookies()
	}
	// Reload one source while clients for the other two keep their sessions.
	writeJob("team-a", "train-team-a-updated")
	get(enter+"team-a&reload=true", cookies["team-a"])
	for _, source := range []string{"team-b", "team-a", ""} {
		rows := []map[string]any{}
		require.NoError(t, json.Unmarshal(get("/api/jobs/", cookies[source]).Body.Bytes(), &rows))
		require.Len(t, rows, 1)
		wantEntrypoint := "train-" + source
		if source == "team-a" {
			wantEntrypoint = "train-team-a-updated"
		}
		require.Equal(t, "03000000", rows[0]["job_id"])
		require.Equal(t, wantEntrypoint, rows[0]["entrypoint"])
		var detail map[string]any
		require.NoError(t, json.Unmarshal(get("/api/jobs/03000000", cookies[source]).Body.Bytes(), &detail))
		require.Equal(t, rows[0], detail)
		require.Equal(t, "log-"+source, get("/api/v0/logs/file?node_id=node&filename=driver.log&lines=-1", cookies[source]).Body.String())
		require.JSONEq(t, fmt.Sprintf(`{"marker":%q}`, source), get("/api/v0/cluster_metadata", cookies[source]).Body.String())
	}
}
