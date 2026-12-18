package historyserver

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

// The History Server must not follow a redirect from a Ray Pod.
func TestNewServerHandlerHTTPClientDoesNotFollowRedirects(t *testing.T) {
	for _, useKubernetesProxy := range []bool{true, false} {
		t.Run(fmt.Sprintf("useKubernetesProxy=%t", useKubernetesProxy), func(t *testing.T) {
			redirectTarget := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("History Server followed the redirect")
			}))
			defer redirectTarget.Close()

			redirectingServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// Only the Kubernetes proxy mode sends the History Server's token.
				assert.Equal(t, useKubernetesProxy, r.Header.Get("Authorization") == "Bearer history-server-token")
				http.Redirect(w, r, redirectTarget.URL, http.StatusFound)
			}))
			defer redirectingServer.Close()

			clientManager := &ClientManager{
				configs: []*rest.Config{{Host: redirectingServer.URL, BearerToken: "history-server-token"}},
			}
			handler, err := NewServerHandler(&types.RayHistoryServerConfig{}, "", nil, clientManager, nil, useKubernetesProxy, false, true)
			require.NoError(t, err)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, redirectingServer.URL, nil)
			require.NoError(t, err)
			resp, err := handler.httpClient.Do(req)
			if resp != nil {
				resp.Body.Close()
			}
			require.ErrorContains(t, err, "refusing to follow redirect")
		})
	}
}
