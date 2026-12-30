package localtest

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

// MockReader is a mock implementation of the StorageReader interface
type MockReader struct {
	data     map[string]map[string]string
	clusters []utils.ClusterInfo
}

// NewMockReader creates a new mock reader
func NewMockReader() *MockReader {
	reader, err := newMockReader(time.UTC)
	if err != nil {
		panic(err) // Only the hard-coded session names can fail to parse.
	}
	return reader
}

func newMockReader(location *time.Location) (*MockReader, error) {
	clusters := []utils.ClusterInfo{
		{Name: "cluster-1", SessionName: "session_2023-01-01_00-00-00_000000"},
		{Name: "cluster-2", SessionName: "session_2023-01-02_00-00-00_000000"},
	}
	data := make(map[string]map[string]string, len(clusters))
	for i := range clusters {
		c := &clusters[i]
		created, err := utils.GetDateTimeFromSessionID(c.SessionName, location)
		if err != nil {
			return nil, err
		}
		c.CreateTime = created.UTC().Format(time.RFC3339)
		c.CreateTimeStamp = created.Unix()
		data[c.Name] = map[string]string{
			"log.txt": "This is log content for " + c.Name + "\nMultiple lines\nof log content",
			"metadata.json": fmt.Sprintf(`{
  "name": %q,
  "sessionName": %q,
  "createTime": %q
}`, c.Name, c.SessionName, c.CreateTime),
		}
	}
	return &MockReader{clusters: clusters, data: data}, nil
}

// List returns all available files from backend
func (r *MockReader) List() []utils.ClusterInfo {
	return r.clusters
}

// GetContent returns content for a specific file
func (r *MockReader) GetContent(prefix string, fileName string) io.Reader {
	if clusterData, ok := r.data[prefix]; ok {
		if content, ok := clusterData[fileName]; ok {
			return strings.NewReader(content)
		}
	}
	return strings.NewReader("")
}

func (r *MockReader) ListFiles(prefix string, _ string) []string {
	if clusterData, ok := r.data[prefix]; ok {
		files := make([]string, 0, len(clusterData))
		for fileName := range clusterData {
			files = append(files, fileName)
		}
		return files
	}
	return []string{}
}

// NewReader creates a new StorageReader
func NewReader(c *types.RayHistoryServerConfig, _ map[string]any) (storage.StorageReader, error) {
	if c == nil {
		return NewMockReader(), nil
	}
	return newMockReader(c.SessionLocation)
}
