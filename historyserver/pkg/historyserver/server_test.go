package historyserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

// In Kubernetes proxy mode the proxy client carries the History Server's Kubernetes credentials, so a
// redirect relayed from a live cluster must go back to the caller as it is and no request may reach the
// redirect target.
func TestRedirectRequestDoesNotFollowRedirectsInKubernetesProxyMode(t *testing.T) {
	var targetRequests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetRequests.Add(1)
		_, _ = w.Write([]byte("{}"))
	}))
	defer target.Close()

	// Stands in for the API server proxy relaying the Ray head's response.
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer apiServer.Close()

	clientManager := &ClientManager{configs: []*rest.Config{{Host: apiServer.URL}}}
	handler, err := NewServerHandler(&types.RayHistoryServerConfig{}, "", nil, clientManager, nil, true, false, true)
	require.NoError(t, err)

	req := restful.NewRequest(httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v0/tasks", nil))
	req.SetAttribute(ATTRIBUTE_SERVICE_NAME, ServiceInfo{ServiceName: "raycluster-head-svc", Namespace: "default", Port: 8265})
	recorder := httptest.NewRecorder()

	handler.redirectRequest(req, restful.NewResponse(recorder))

	assert.Equal(t, http.StatusFound, recorder.Code)
	assert.Equal(t, target.URL, recorder.Header().Get("Location"))
	assert.Zero(t, targetRequests.Load())
}
