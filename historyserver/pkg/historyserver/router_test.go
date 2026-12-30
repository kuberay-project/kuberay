package historyserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

func TestClustersSessionTimezone(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	cluster := utils.ClusterInfo{CreateTime: "2026-12-22T03:05:39Z", CreateTimeStamp: 1797908739}
	for _, tc := range []struct {
		location *time.Location
		zone     string
		display  string
	}{
		{nil, "UTC", "2026-12-22 03:05:39"},
		{shanghai, "Asia/Shanghai", "2026-12-22 11:05:39"},
	} {
		t.Run(tc.zone, func(t *testing.T) {
			s := &ServerHandler{
				reader:          &mockStorageReader{clusters: []utils.ClusterInfo{cluster}},
				sessionLocation: tc.location,
			}
			recorder := httptest.NewRecorder()
			s.getClusters(nil, restful.NewResponse(recorder))
			require.Equal(t, tc.zone, recorder.Header().Get("X-Ray-Session-Timezone"))
			var entries []clusterListEntry
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &entries))
			require.Len(t, entries, 1)
			require.Equal(t, cluster, entries[0].ClusterInfo)
			require.Equal(t, tc.display, entries[0].DisplayCreateTime)
		})
	}
}

func TestRouterAPI(t *testing.T) {
	previousContainer := restful.DefaultContainer
	restful.DefaultContainer = restful.NewContainer()
	t.Cleanup(func() {
		restful.DefaultContainer = previousContainer
	})
	routerAPI(&ServerHandler{})

	cases := []struct {
		name       string
		method     string
		path       string
		cookies    map[string]string
		wantStatus int
	}{
		{"authentication_mode", http.MethodGet, "/api/authentication_mode", nil, http.StatusNotFound},
		{"authenticate", http.MethodPost, "/api/authenticate", nil, http.StatusNotFound},
		{"authentication_mode_with_cluster_cookies", http.MethodGet, "/api/authentication_mode", liveCookies(), http.StatusNotFound},
		{"authenticate_with_cluster_cookies", http.MethodPost, "/api/authenticate", liveCookies(), http.StatusNotFound},
		{"cluster_status_requires_cookies", http.MethodGet, "/api/cluster_status", nil, http.StatusBadRequest},
		{"fallback_requires_cookies", http.MethodGet, "/api/custom_endpoint", nil, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			req.Header.Set("Content-Type", restful.MIME_JSON)
			for name, value := range tc.cookies {
				req.AddCookie(&http.Cookie{Name: name, Value: value})
			}
			resp := httptest.NewRecorder()
			restful.DefaultContainer.ServeHTTP(resp, req)

			if resp.Code != tc.wantStatus {
				t.Fatalf("expected %d, got %d: %s", tc.wantStatus, resp.Code, resp.Body.String())
			}
		})
	}
}
