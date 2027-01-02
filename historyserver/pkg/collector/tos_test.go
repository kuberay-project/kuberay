package collector

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

func TestTOSBackendSelection(t *testing.T) {
	writer, ok := GetWriterRegistry()["tos"]
	require.True(t, ok, "Collector must accept --storage-backend=tos")
	reader, ok := GetReaderRegistry()["tos"]
	require.True(t, ok, "History Server must accept --storage-backend=tos")

	t.Setenv("TOS_ACCESS_KEY", "test-access-key")
	t.Setenv("TOS_SECRET_KEY", "test-secret-key")
	t.Setenv("RAY_HISTORY_TOS_ACCESS_KEY", "")
	t.Setenv("RAY_HISTORY_TOS_SECRET_KEY", "")
	config := map[string]any{
		"tosBucket":   "history-test",
		"tosEndpoint": "https://tos-cn-beijing.ivolces.com",
		"tosRegion":   "cn-beijing",
	}
	// Selecting either backend must not require bucket administration or contact TOS.
	w, err := writer(&types.RayCollectorConfig{RootDir: "archive"}, config)
	require.NoError(t, err)
	require.NotNil(t, w)
	r, err := reader(&types.RayHistoryServerConfig{RootDir: "archive"}, config)
	require.NoError(t, err)
	require.NotNil(t, r)
}
