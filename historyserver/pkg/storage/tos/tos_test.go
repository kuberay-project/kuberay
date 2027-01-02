package tos_test

import (
	"encoding/json"
	"hash/crc64"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/collector"
	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
)

func newBackend(t *testing.T, handler http.HandlerFunc) (storage.StorageWriter, storage.StorageReader) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("TOS_ACCESS_KEY", "test-access-key")
	t.Setenv("TOS_SECRET_KEY", "test-secret-key")
	t.Setenv("TOS_SECURITY_TOKEN", "test-security-token")
	for _, name := range []string{"TOS_ACCESS_KEY", "TOS_SECRET_KEY", "TOS_SECURITY_TOKEN", "TOS_BUCKET", "TOS_REGION", "TOS_ENDPOINT"} {
		t.Setenv("RAY_HISTORY_"+name, "")
	}
	config := map[string]any{
		"tosBucket": "history-test", "tosRegion": "cn-beijing", "tosEndpoint": server.URL,
	}
	writer, ok := collector.GetWriterRegistry()["tos"]
	require.True(t, ok, "Collector must support the native TOS backend")
	reader, ok := collector.GetReaderRegistry()["tos"]
	require.True(t, ok, "History Server must support the native TOS backend")
	w, err := writer(&types.RayCollectorConfig{RootDir: "archive"}, config)
	require.NoError(t, err)
	r, err := reader(&types.RayHistoryServerConfig{RootDir: "archive"}, config)
	require.NoError(t, err)
	return w, r
}

func writeJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	assert.NoError(t, json.NewEncoder(w).Encode(value))
}

func writeContent(t *testing.T, w http.ResponseWriter, content []byte) {
	t.Helper()
	w.Header().Set("X-Tos-Hash-Crc64ecma", strconv.FormatUint(crc64.Checksum(content, crc64.MakeTable(crc64.ECMA)), 10))
	w.Header().Set("Content-Length", strconv.Itoa(len(content)))
	_, err := w.Write(content)
	assert.NoError(t, err)
}

func TestArchiveRoundTrip(t *testing.T) {
	// Catch wrong key construction, S3 signing, lost bytes, or incompatible session metadata.
	var mu sync.Mutex
	objects := map[string][]byte{}
	w, reader := newBackend(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.Header.Get("Authorization"), "/cn-beijing/tos/request")
		assert.Equal(t, "test-security-token", r.Header.Get("X-Tos-Security-Token"))
		key := strings.TrimPrefix(r.URL.Path, "/history-test/")
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Query().Get("list-type") == "2" {
			assert.Equal(t, "/history-test", r.URL.Path)
			prefix := r.URL.Query().Get("prefix")
			var entries []map[string]string
			for k := range objects {
				if strings.HasPrefix(k, prefix) {
					entries = append(entries, map[string]string{"Key": k})
				}
			}
			writeJSON(t, w, map[string]any{"Contents": entries, "IsTruncated": false})
			return
		}
		assert.True(t, strings.HasPrefix(r.URL.Path, "/history-test/"))
		switch r.Method {
		case http.MethodHead:
			if _, ok := objects[key]; !ok {
				w.WriteHeader(http.StatusNotFound)
			}
		case http.MethodPut:
			data, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			objects[key] = data
		case http.MethodGet:
			data, ok := objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			writeContent(t, w, data)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	const session = "session_2026-12-14_10-00-00_000000_1"
	const metadataDir = "archive/cluster-metadata/raycluster/default_test"
	require.NoError(t, w.CreateDirectory(metadataDir))
	require.NoError(t, w.WriteFile(metadataDir+"/"+session, strings.NewReader("")))
	require.NoError(t, w.WriteFile("archive/cluster-history/raycluster/default/test/"+session+"/node/logs/worker.log", strings.NewReader("hello TOS\n")))
	clusters := reader.List()
	require.Len(t, clusters, 1)
	assert.Equal(t, "test", clusters[0].Name)
	assert.Equal(t, "default", clusters[0].Namespace)
	assert.Equal(t, session, clusters[0].SessionName)
	content := reader.GetContent("cluster-history/raycluster/default/test", session+"/node/logs/worker.log")
	require.NotNil(t, content)
	data, err := io.ReadAll(content)
	require.NoError(t, err)
	assert.Equal(t, "hello TOS\n", string(data))
}

func TestListPaginatesAndSortsSessions(t *testing.T) {
	var calls atomic.Int32
	_, reader := newBackend(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		assert.Equal(t, "archive/cluster-metadata/", r.URL.Query().Get("prefix"))
		assert.Empty(t, r.URL.Query().Get("delimiter"))
		if r.URL.Query().Get("continuation-token") == "" {
			writeJSON(t, w, map[string]any{
				"IsTruncated": true, "NextContinuationToken": "page-2",
				"Contents": []map[string]string{{"Key": "archive/cluster-metadata/raycluster/default_old/session_2026-12-13_10-00-00_000000_1"}},
			})
			return
		}
		assert.Equal(t, "page-2", r.URL.Query().Get("continuation-token"))
		writeJSON(t, w, map[string]any{"Contents": []map[string]string{
			{"Key": "archive/cluster-metadata/rayjob/default_job_new/session_2026-12-14_10-00-00_000000_1"},
			{"Key": "archive/cluster-metadata/raycluster/default_old/"},
			{"Key": "archive/cluster-metadata/invalid"},
		}})
	})
	clusters := reader.List()
	require.Len(t, clusters, 2)
	assert.Equal(t, int32(2), calls.Load())
	assert.Equal(t, "new", clusters[0].Name)
	assert.Equal(t, "job", clusters[0].OwnerName)
	assert.Equal(t, "rayjob", clusters[0].OwnerKind)
	assert.Equal(t, "old", clusters[1].Name)
}

func TestListFilesPaginatesAndPreservesDirectoryNames(t *testing.T) {
	_, reader := newBackend(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "archive/default_test/session/logs/", r.URL.Query().Get("prefix"))
		assert.Equal(t, "/", r.URL.Query().Get("delimiter"))
		if r.URL.Query().Get("continuation-token") == "" {
			writeJSON(t, w, map[string]any{
				"IsTruncated": true, "NextContinuationToken": "page-2",
				"Contents":       []map[string]string{{"Key": "archive/default_test/session/logs/"}, {"Key": "archive/default_test/session/logs/a.log"}},
				"CommonPrefixes": []map[string]string{{"Prefix": "archive/default_test/session/logs/node-a/"}},
			})
			return
		}
		writeJSON(t, w, map[string]any{
			"Contents":       []map[string]string{{"Key": "archive/default_test/session/logs/b.log"}},
			"CommonPrefixes": []map[string]string{{"Prefix": "archive/default_test/session/logs/node-b/"}},
		})
	})
	assert.ElementsMatch(t, []string{"a.log", "b.log", "node-a/", "node-b/"}, reader.ListFiles("default_test", "session/logs/"))
}

func TestListErrorDiscardsPartialResults(t *testing.T) {
	_, reader := newBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("continuation-token") == "" {
			writeJSON(t, w, map[string]any{
				"IsTruncated": true, "NextContinuationToken": "page-2",
				"Contents": []map[string]string{{"Key": "archive/cluster-metadata/raycluster/default_old/session_2026-12-13_10-00-00_000000_1"}},
			})
			return
		}
		w.WriteHeader(http.StatusForbidden)
	})
	assert.Empty(t, reader.List())
	assert.Empty(t, reader.ListFiles("default_test", "session/logs"))
}

func TestListRejectsNonAdvancingPagination(t *testing.T) {
	for _, token := range []string{"", "repeat"} {
		t.Run("token="+token, func(t *testing.T) {
			var calls atomic.Int32
			_, reader := newBackend(t, func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) > 2 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				writeJSON(t, w, map[string]any{"IsTruncated": true, "NextContinuationToken": token})
			})
			assert.Empty(t, reader.List())
			assert.LessOrEqual(t, calls.Load(), int32(2))
		})
	}
}

func TestCreateDirectoryPreservesExistingMarker(t *testing.T) {
	var methods []string
	var mu sync.Mutex
	w, _ := newBackend(t, func(_ http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		methods = append(methods, r.Method)
		assert.Equal(t, "/history-test/archive/logs/", r.URL.Path)
	})
	require.NoError(t, w.CreateDirectory("archive/logs/"))
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{http.MethodHead}, methods)
}

func TestCreateDirectoryPropagatesPermissionFailure(t *testing.T) {
	var puts atomic.Int32
	w, _ := newBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			puts.Add(1)
		}
		w.WriteHeader(http.StatusForbidden)
	})
	require.Error(t, w.CreateDirectory("archive/logs"))
	assert.Zero(t, puts.Load())
}

func TestWriteFilePropagatesFailure(t *testing.T) {
	w, _ := newBackend(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	assert.Error(t, w.WriteFile("archive/file", strings.NewReader("log data")))
}

func TestGetContentFailureReturnsNil(t *testing.T) {
	logger := logrus.StandardLogger()
	oldHooks := logger.ReplaceHooks(make(logrus.LevelHooks))
	defer logger.ReplaceHooks(oldHooks)
	defer logger.SetLevel(logger.GetLevel())
	logger.SetLevel(logrus.DebugLevel)
	hook := logtest.NewGlobal()

	for _, tc := range []struct {
		name   string
		status int
		code   string
		level  logrus.Level
	}{
		{"missing object", http.StatusNotFound, "NoSuchKey", logrus.DebugLevel},
		{"missing bucket", http.StatusNotFound, "NoSuchBucket", logrus.ErrorLevel},
		{"unclassified 404", http.StatusNotFound, "", logrus.ErrorLevel},
		{"forbidden", http.StatusForbidden, "AccessDenied", logrus.ErrorLevel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, reader := newBackend(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				if tc.code != "" {
					assert.NoError(t, json.NewEncoder(w).Encode(map[string]string{"Code": tc.code}))
				}
			})
			hook.Reset()
			assert.Nil(t, reader.GetContent("default_test", "missing.log"))
			entries := hook.AllEntries()
			require.Len(t, entries, 1)
			assert.Equal(t, tc.level, entries[0].Level)
		})
	}
}

func TestGetContentEmptyObject(t *testing.T) {
	_, reader := newBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		writeContent(t, w, []byte{})
	})
	content := reader.GetContent("default_test", "empty.log")
	require.NotNil(t, content)
	data, err := io.ReadAll(content)
	require.NoError(t, err)
	assert.Empty(t, data)
}

func TestGetContentRejectsChecksumMismatch(t *testing.T) {
	_, reader := newBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Tos-Hash-Crc64ecma", "1")
		_, err := io.WriteString(w, "corrupted content")
		assert.NoError(t, err)
	})
	assert.Nil(t, reader.GetContent("default_test", "worker.log"))
}

func TestConfigurationValidation(t *testing.T) {
	for _, name := range []string{"TOS_ACCESS_KEY", "TOS_SECRET_KEY", "TOS_SECURITY_TOKEN", "TOS_BUCKET", "TOS_REGION", "TOS_ENDPOINT"} {
		t.Setenv(name, "")
		t.Setenv("RAY_HISTORY_"+name, "")
	}
	t.Setenv("TOS_ACCESS_KEY", "test-access-key")
	t.Setenv("TOS_SECRET_KEY", "private-secret-never-log")
	writer, ok := collector.GetWriterRegistry()["tos"]
	require.True(t, ok)
	cases := []struct {
		name   string
		values map[string]any
	}{
		{"missing bucket", map[string]any{}},
		{"wrong type", map[string]any{"tosBucket": 123}},
		{"missing region", map[string]any{"tosBucket": "history-test"}},
		{"missing endpoint", map[string]any{"tosBucket": "history-test", "tosRegion": "cn-beijing"}},
		{"endpoint without hostname", map[string]any{"tosBucket": "history-test", "tosRegion": "cn-beijing", "tosEndpoint": "http://:9876"}},
		{"endpoint with path", map[string]any{"tosBucket": "history-test", "tosRegion": "cn-beijing", "tosEndpoint": "https://example.com/bucket"}},
		{"endpoint with userinfo", map[string]any{"tosBucket": "history-test", "tosRegion": "cn-beijing", "tosEndpoint": "https://test-user@example.com"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := writer(&types.RayCollectorConfig{}, tc.values)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "private-secret-never-log")
			assert.NotContains(t, err.Error(), "test-user@example.com")
		})
	}
}

func TestConfigurationUsesEnvironmentAndPartialJSONOverride(t *testing.T) {
	for name, value := range map[string]string{
		"TOS_ACCESS_KEY": "test-access-key", "TOS_SECRET_KEY": "test-secret-key",
		"TOS_BUCKET": "from-env", "TOS_REGION": "cn-beijing", "TOS_ENDPOINT": "tos-cn-beijing.ivolces.com",
	} {
		t.Setenv(name, value)
		t.Setenv("RAY_HISTORY_"+name, "")
	}
	reader, ok := collector.GetReaderRegistry()["tos"]
	require.True(t, ok)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/from-json", r.URL.Path)
		assert.Equal(t, "cluster-metadata/", r.URL.Query().Get("prefix"))
		writeJSON(t, w, map[string]any{})
	}))
	defer server.Close()
	r, err := reader(&types.RayHistoryServerConfig{}, map[string]any{"tosBucket": "from-json", "tosEndpoint": server.URL})
	require.NoError(t, err)
	assert.Empty(t, r.List())
	t.Setenv("TOS_ACCESS_KEY", "")
	_, err = reader(&types.RayHistoryServerConfig{}, nil)
	require.Error(t, err)
}

func TestListFilesEmptyDirectory(t *testing.T) {
	_, reader := newBackend(t, func(w http.ResponseWriter, _ *http.Request) { writeJSON(t, w, map[string]any{}) })
	files := reader.ListFiles("default_test", "session/logs")
	assert.Empty(t, files)
}
