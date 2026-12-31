package historyserver

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/emicklei/go-restful/v3"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

type sourceSelectionReader struct{ mockStorageReader }

func (*sourceSelectionReader) HasSource(source string) bool {
	return source == "" || source == "team-a" || source == "team-b"
}

func TestEnterArchiveSource(t *testing.T) {
	session := testClusterInfo()
	session.OwnerName, session.OwnerKind = "train", "rayjob"
	first, second, unique := session, session, session
	first.Source, second.Source = "team-a", "team-b"
	unique.Name, unique.Source = "only-in-team-b", "team-b"

	handler := &ServerHandler{
		reader:        &sourceSelectionReader{mockStorageReader{clusters: []utils.ClusterInfo{session, first, second, unique}}},
		sessionLoader: newTestLoader(t, &fakeProcessor{}, loaderTestConfig{}),
	}
	previous := restful.DefaultContainer
	restful.DefaultContainer = restful.NewContainer()
	t.Cleanup(func() { restful.DefaultContainer = previous })
	routerRayClusterSet(handler)

	for _, tc := range []struct {
		name, path, source string
		status             int
	}{
		{"ambiguous exact session", "raycluster/" + session.Name + "/" + session.SessionName, "", http.StatusConflict},
		{"ambiguous latest by owner", "rayjob/train", "", http.StatusConflict},
		{"explicit source", "rayjob/train/" + session.SessionName + "?source=team-a", "team-a", http.StatusOK},
		{"qualified latest", "raycluster/" + session.Name + "?source=team-b", "team-b", http.StatusOK},
		{"explicit original root", "raycluster/" + session.Name + "/" + session.SessionName + "?source=", "", http.StatusOK},
		{"unqualified unique session", "raycluster/only-in-team-b/" + session.SessionName, "team-b", http.StatusOK},
		{"wrong configured source", "raycluster/only-in-team-b/" + session.SessionName + "?source=team-a", "", http.StatusNotFound},
		{"unknown source", "rayjob/train?source=other", "", http.StatusBadRequest},
		{"duplicate source", "rayjob/train?source=team-a&source=team-b", "", http.StatusBadRequest},
		{"malformed source must not fall back to a unique match", "raycluster/only-in-team-b?source=%zz&reload=true", "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/enter_cluster/default/"+tc.path, nil)
			req.Header.Set("Accept", restful.MIME_JSON)
			// The prior browser selection must never affect resolution of a new link.
			req.AddCookie(&http.Cookie{Name: COOKIE_ARCHIVE_SOURCE_KEY, Value: "team-a"})
			resp := httptest.NewRecorder()
			restful.DefaultContainer.ServeHTTP(resp, req)
			require.Equal(t, tc.status, resp.Code, resp.Body.String())
			if tc.status == http.StatusOK {
				var selected *http.Cookie
				for _, c := range resp.Result().Cookies() {
					if c.Name == COOKIE_ARCHIVE_SOURCE_KEY {
						selected = c
					}
				}
				require.NotNil(t, selected)
				require.Equal(t, tc.source, selected.Value)
				if tc.source == "" {
					require.Negative(t, selected.MaxAge)
				}
			}
		})
	}
}

func TestCookieHandleRejectsInvalidArchiveSource(t *testing.T) {
	handler := &ServerHandler{reader: &sourceSelectionReader{}, enableLiveClusters: true}
	for _, tc := range []struct{ key, value string }{
		{COOKIE_ARCHIVE_SOURCE_KEY, "unknown"},
		{COOKIE_ARCHIVE_SOURCE_KEY, "team-b"}, // Named archives cannot address a live cluster.
		{COOKIE_CLUSTER_NAME_KEY, "team-b/cluster-a"},
		{COOKIE_CLUSTER_NAMESPACE_KEY, "team-a/default"},
		{COOKIE_SESSION_NAME_KEY, "team-a/live"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			cookies := liveCookies()
			cookies[tc.key] = tc.value
			resp, reached := serveThroughCookieHandle(handler, cookies)
			require.Equal(t, http.StatusBadRequest, resp.Code)
			require.False(t, reached)
		})
	}
}
