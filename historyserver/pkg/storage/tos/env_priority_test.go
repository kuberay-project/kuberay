package tos_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/collector"
	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

func TestHistoryEnvironmentDrivesReaderAndWriterRequests(t *testing.T) {
	var primaryCalls, legacyCalls atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryCalls.Add(1)
		assert.Contains(t, r.Header.Get("Authorization"), "Credential=history-access/")
		assert.Contains(t, r.Header.Get("Authorization"), "/cn-beijing/tos/request")
		assert.Equal(t, "history-token", r.Header.Get("X-Tos-Security-Token"))
		if r.Method == http.MethodPut {
			assert.Equal(t, "/history-bucket/archive/probe", r.URL.Path)
			body, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.Equal(t, "history environment", string(body))
		} else {
			assert.Equal(t, "/history-bucket", r.URL.Path)
			assert.Equal(t, "archive/cluster-metadata/", r.URL.Query().Get("prefix"))
			writeJSON(t, w, map[string]any{})
		}
	}))
	defer primary.Close()
	legacy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		legacyCalls.Add(1)
		writeJSON(t, w, map[string]any{})
	}))
	defer legacy.Close()
	old := map[string]string{
		"TOS_BUCKET": "business-bucket", "TOS_REGION": "cn-shanghai", "TOS_ENDPOINT": legacy.URL,
		"TOS_ACCESS_KEY": "business-access", "TOS_SECRET_KEY": "business-secret", "TOS_SECURITY_TOKEN": "business-token",
	}
	newValues := map[string]string{
		"TOS_BUCKET": "history-bucket", "TOS_REGION": "cn-beijing", "TOS_ENDPOINT": primary.URL,
		"TOS_ACCESS_KEY": "history-access", "TOS_SECRET_KEY": "history-secret", "TOS_SECURITY_TOKEN": "history-token",
	}
	for name, value := range old {
		t.Setenv(name, value)
		t.Setenv("RAY_HISTORY_"+name, newValues[name])
	}
	w, err := collector.GetWriterRegistry()["tos"](&types.RayCollectorConfig{RootDir: "archive"}, nil)
	require.NoError(t, err)
	require.NoError(t, w.WriteFile("archive/probe", strings.NewReader("history environment")))
	r, err := collector.GetReaderRegistry()["tos"](&types.RayHistoryServerConfig{RootDir: "archive"}, nil)
	require.NoError(t, err)
	assert.Empty(t, r.List())
	assert.Equal(t, int32(2), primaryCalls.Load())
	assert.Zero(t, legacyCalls.Load())
}
