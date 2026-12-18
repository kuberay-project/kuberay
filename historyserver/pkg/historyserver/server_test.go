package historyserver

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

func TestNewServerHandlerHTTPClientDoesNotFollowRedirects(t *testing.T) {
	tests := []struct {
		name               string
		expectedAuthHeader string
		useKubernetesProxy bool
	}{
		{
			name:               "Kubernetes proxy",
			useKubernetesProxy: true,
			expectedAuthHeader: "Bearer test-token",
		},
		{
			name:               "direct connection",
			useKubernetesProxy: false,
			expectedAuthHeader: "",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var targetHits atomic.Int32
			target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				targetHits.Add(1)
			}))
			defer target.Close()

			var backendAuthHeader atomic.Value
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				backendAuthHeader.Store(r.Header.Get("Authorization"))
				http.Redirect(w, r, target.URL, http.StatusFound)
			}))
			defer backend.Close()

			clientManager := &ClientManager{
				configs: []*rest.Config{{Host: backend.URL, BearerToken: "test-token"}},
			}
			handler, err := NewServerHandler(&types.RayHistoryServerConfig{}, "", nil, clientManager, nil, test.useKubernetesProxy, false, true)
			require.NoError(t, err)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, backend.URL, nil)
			require.NoError(t, err)
			resp, err := handler.httpClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()

			// The redirect is returned as is, so it can be passed back to the browser.
			assert.Equal(t, http.StatusFound, resp.StatusCode)
			assert.Equal(t, target.URL, resp.Header.Get("Location"))
			assert.Equal(t, test.expectedAuthHeader, backendAuthHeader.Load())
			assert.Zero(t, targetHits.Load(), "redirect target must not be contacted")
		})
	}
}
