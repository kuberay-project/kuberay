package localtest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

func TestReaderSessionTimezone(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)

	for _, tc := range []struct {
		name     string
		config   *types.RayHistoryServerConfig
		firstUTC time.Time
	}{
		{"default", nil, time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"Shanghai", &types.RayHistoryServerConfig{SessionLocation: shanghai}, time.Date(2022, 12, 31, 16, 0, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader, err := NewReader(tc.config, nil)
			require.NoError(t, err)
			clusters := reader.List()
			require.Len(t, clusters, 2)
			for i, cluster := range clusters {
				want := tc.firstUTC.AddDate(0, 0, i)
				require.Equal(t, want.Format(time.RFC3339), cluster.CreateTime)
				require.Equal(t, want.Unix(), cluster.CreateTimeStamp)

				var metadata utils.ClusterInfo
				require.NoError(t, json.NewDecoder(reader.GetContent(cluster.Name, "metadata.json")).Decode(&metadata))
				require.Equal(t, cluster.SessionName, metadata.SessionName)
				require.Equal(t, cluster.CreateTime, metadata.CreateTime)
			}
		})
	}
}
