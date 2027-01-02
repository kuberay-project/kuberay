package tos_test

import (
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/collector"
	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

func TestLiveTOSArchiveRoundTrip(t *testing.T) {
	if os.Getenv("TOS_LIVE_TEST") != "1" {
		t.Skip("set TOS_LIVE_TEST=1 and TOS_LIVE_ROOT to test a real bucket")
	}
	root := os.Getenv("TOS_LIVE_ROOT")
	require.NotContains(t, strings.Split(root, "/"), "..", "live test prefix must not contain parent directory segments")
	root = path.Clean(root)
	require.True(t, root != "." && root != "/", "select a new isolated prefix before writing live test objects")
	writer := collector.GetWriterRegistry()["tos"]
	reader := collector.GetReaderRegistry()["tos"]
	require.NotNil(t, writer)
	require.NotNil(t, reader)
	w, err := writer(&types.RayCollectorConfig{RootDir: root}, nil)
	require.NoError(t, err)
	r, err := reader(&types.RayHistoryServerConfig{RootDir: root}, nil)
	require.NoError(t, err)
	now := time.Now().UTC()
	session := fmt.Sprintf("session_%s_%06d_1", now.Format("2006-01-02_15-04-05"), now.Nanosecond()/1000)
	metadataDir := path.Join(root, "cluster-metadata/raycluster/default_native-tos")
	require.NoError(t, w.CreateDirectory(metadataDir))
	require.NoError(t, w.WriteFile(path.Join(metadataDir, session), strings.NewReader("")))
	clusterID := "cluster-history/raycluster/default/native-tos"
	objects := map[string]string{
		path.Join(session, "node-1/logs/worker.log"):          "native TOS archive test\n",
		path.Join(session, "node-1/node_events/events.jsonl"): "{\"test\":\"native-tos\"}\n",
	}
	for file, content := range objects {
		require.NoError(t, w.WriteFile(path.Join(root, clusterID, file), strings.NewReader(content)))
	}
	clusters := r.List()
	require.Len(t, clusters, 1)
	require.Equal(t, "native-tos", clusters[0].Name)
	require.Equal(t, "default", clusters[0].Namespace)
	require.Equal(t, session, clusters[0].SessionName)
	require.Equal(t, []string{"node-1/"}, r.ListFiles(clusterID, session))
	require.Equal(t, []string{"worker.log"}, r.ListFiles(clusterID, path.Join(session, "node-1/logs")))
	for file, content := range objects {
		body := r.GetContent(clusterID, file)
		require.NotNil(t, body)
		data, err := io.ReadAll(body)
		require.NoError(t, err)
		require.Equal(t, content, string(data))
	}
	bucket := os.Getenv("RAY_HISTORY_TOS_BUCKET")
	if bucket == "" {
		bucket = os.Getenv("TOS_BUCKET")
	}
	t.Logf("Verified archive: tos://%s/%s/ session=%s (4 objects retained)", bucket, root, session)
}
