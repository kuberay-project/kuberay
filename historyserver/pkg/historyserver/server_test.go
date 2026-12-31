package historyserver

import (
	"context"
	"fmt"
	"net"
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

// A redirect from a live cluster must go back to the caller as it is, and no request may reach the
// redirect target. In Kubernetes proxy mode the proxy client also carries the History Server's
// Kubernetes credentials.
func TestRedirectRequestDoesNotFollowRedirects(t *testing.T) {
	var targetRequests atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetRequests.Add(1)
		_, _ = w.Write([]byte("{}"))
	}))
	defer target.Close()

	// Stands in for the Ray head, or for the API server proxy relaying the Ray head's response.
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	for _, useKubernetesProxy := range []bool{false, true} {
		t.Run(fmt.Sprintf("useKubernetesProxy=%t", useKubernetesProxy), func(t *testing.T) {
			targetRequests.Store(0)

			clientManager := &ClientManager{configs: []*rest.Config{{Host: redirector.URL}}}
			handler, err := NewServerHandler(&types.RayHistoryServerConfig{}, "", nil, clientManager, nil, useKubernetesProxy, false, true)
			require.NoError(t, err)

			if !useKubernetesProxy {
				// Direct mode addresses the head by its in-cluster DNS name; send only that connection to the
				// redirector, so that a followed redirect still reaches the target.
				transport := &http.Transport{
					DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
						if addr == "raycluster-head-svc.default.svc:8265" {
							addr = redirector.Listener.Addr().String()
						}
						return (&net.Dialer{}).DialContext(ctx, network, addr)
					},
				}
				defer transport.CloseIdleConnections()
				handler.httpClient.Transport = transport
			}

			req := restful.NewRequest(httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v0/tasks", nil))
			req.SetAttribute(ATTRIBUTE_SERVICE_NAME, ServiceInfo{ServiceName: "raycluster-head-svc", Namespace: "default", Port: 8265})
			recorder := httptest.NewRecorder()

			handler.redirectRequest(req, restful.NewResponse(recorder))

			assert.Equal(t, http.StatusFound, recorder.Code)
			assert.Equal(t, target.URL, recorder.Header().Get("Location"))
			assert.Zero(t, targetRequests.Load())
		})
	}
}
