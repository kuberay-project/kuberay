package historyserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/emicklei/go-restful/v3"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

const (
	prefixTestSession     = "session_2026-04-22_10-00-00_000000_1"
	prefixTestLiveSession = "session_2026-04-22_10-00-00_000000_2"
)

// newPrefixTestHandler builds a ServerHandler with two stored sessions: job-a's cluster has
// stopped, job-b's is still running.
func newPrefixTestHandler(t *testing.T, enableLiveClusters bool) (*ServerHandler, *mockStorageReader, *fakeProcessor) {
	t.Helper()

	reader := &mockStorageReader{
		clusters: []utils.ClusterInfo{
			{Namespace: "default", Name: "cluster-a", SessionName: prefixTestSession, OwnerKind: "rayjob", OwnerName: "job-a"},
			{Namespace: "default", Name: "cluster-b", SessionName: prefixTestLiveSession, OwnerKind: "rayjob", OwnerName: "job-b"},
		},
	}
	fp := &fakeProcessor{
		fn: func(_ context.Context, info utils.ClusterInfo) (SessionStatus, *eventserver.SessionSnapshot, error) {
			if info.SessionName == prefixTestLiveSession {
				return SessionStatusLive, nil, nil
			}
			return SessionStatusProcessed, &eventserver.SessionSnapshot{}, nil
		},
	}
	handler := &ServerHandler{
		enableLiveClusters: enableLiveClusters,
		reader:             reader,
		clientManager:      newTestClientManager(liveRayCluster("default", "cluster-b")),
		sessionLoader:      newTestLoader(t, fp, loaderTestConfig{}),
		sessionPrefixCache: newSessionPrefixCache(),
	}
	return handler, reader, fp
}

// servePrefixed sends one request through sessionPrefixHandler and returns the request the next
// handler received, or nil when the prefix handler answered by itself.
func servePrefixed(handler *ServerHandler, target string) (*httptest.ResponseRecorder, *http.Request) {
	var got *http.Request
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		w.WriteHeader(http.StatusOK)
	})

	resp := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, target, nil)
	handler.sessionPrefixHandler(next).ServeHTTP(resp, req)
	return resp, got
}

func TestSessionPrefixHandlerScopesRequest(t *testing.T) {
	handler, _, _ := newPrefixTestHandler(t, true)

	resp, got := servePrefixed(handler, "/sessions/default/rayjob/job-a/"+prefixTestSession+"/api/v0/tasks?limit=5")
	if resp.Code != http.StatusOK || got == nil {
		t.Fatalf("expected the request to reach the next handler, got %d: %s", resp.Code, resp.Body.String())
	}

	if got.URL.Path != "/api/v0/tasks" {
		t.Errorf("expected the prefix to be stripped, got path %q", got.URL.Path)
	}
	if got.URL.RawQuery != "limit=5" {
		t.Errorf("expected the query to be preserved, got %q", got.URL.RawQuery)
	}

	info, ok := sessionInfoFromContext(got.Context())
	if !ok {
		t.Fatal("expected the session to be attached to the request context")
	}
	// The owner is resolved by the server, not read from the URL: without it the log endpoints
	// look under the wrong storage prefix and answer with an empty list.
	want := utils.ClusterInfo{Namespace: "default", Name: "cluster-a", SessionName: prefixTestSession, OwnerKind: "rayjob", OwnerName: "job-a"}
	if info != want {
		t.Errorf("unexpected session info:\n got  %+v\n want %+v", info, want)
	}

	// The snapshot has to be loaded by the prefix itself, since no /enter_cluster call preceded it.
	key := utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
	if _, ok := handler.sessionLoader.GetSnapshot(key); !ok {
		t.Error("expected the session snapshot to be loaded")
	}
}

func TestSessionPrefixHandlerPassesThroughOtherPaths(t *testing.T) {
	handler, reader, _ := newPrefixTestHandler(t, true)

	for _, target := range []string{"/api/v0/tasks", "/clusters", "/enter_cluster/default/rayjob/job-a", "/sessions"} {
		resp, got := servePrefixed(handler, target)
		if resp.Code != http.StatusOK || got == nil {
			t.Fatalf("%s: expected a pass-through, got %d", target, resp.Code)
		}
		if got.URL.Path != target {
			t.Errorf("%s: path was rewritten to %q", target, got.URL.Path)
		}
		if _, ok := sessionInfoFromContext(got.Context()); ok {
			t.Errorf("%s: unexpected session in the request context", target)
		}
	}
	if reader.listCount != 0 {
		t.Errorf("pass-through requests must not resolve a session, storage was listed %d times", reader.listCount)
	}
}

func TestSessionPrefixHandlerKeepsEncodedEndpoint(t *testing.T) {
	handler, _, _ := newPrefixTestHandler(t, true)

	// Actor IDs are Base64 and can contain "/", which the dashboard sends encoded.
	resp, got := servePrefixed(handler, "/sessions/default/rayjob/job-a/"+prefixTestSession+"/logical/actors/ab%2Fcd")
	if resp.Code != http.StatusOK || got == nil {
		t.Fatalf("expected the request to reach the next handler, got %d: %s", resp.Code, resp.Body.String())
	}
	if got.URL.EscapedPath() != "/logical/actors/ab%2Fcd" {
		t.Errorf("expected the encoded endpoint to survive, got %q", got.URL.EscapedPath())
	}
	if got.URL.Path != "/logical/actors/ab/cd" {
		t.Errorf("unexpected decoded path %q", got.URL.Path)
	}
}

func TestSessionPrefixHandlerRejects(t *testing.T) {
	tests := []struct {
		name   string
		target string
		want   int
	}{
		{"no endpoint separator", "/sessions/default/rayjob/job-a/" + prefixTestSession, http.StatusNotFound},
		{"too few segments", "/sessions/default/rayjob/", http.StatusNotFound},
		{"empty segment", "/sessions/default/rayjob//" + prefixTestSession + "/api/v0/tasks", http.StatusBadRequest},
		{"encoded slash in a segment", "/sessions/default/rayjob/job%2Fa/" + prefixTestSession + "/api/v0/tasks", http.StatusBadRequest},
		{"parent directory segment", "/sessions/default/rayjob/%2E%2E/" + prefixTestSession + "/api/v0/tasks", http.StatusBadRequest},
		{"unsupported kind", "/sessions/default/deployment/job-a/" + prefixTestSession + "/api/v0/tasks", http.StatusBadRequest},
		{"latest is not a fixed address", "/sessions/default/rayjob/job-a/latest/api/v0/tasks", http.StatusBadRequest},
		{"unknown session", "/sessions/default/rayjob/job-a/session_2020-01-01_00-00-00_000000_1/api/v0/tasks", http.StatusNotFound},
		{"unknown owner", "/sessions/default/rayjob/nope/" + prefixTestSession + "/api/v0/tasks", http.StatusNotFound},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, _, _ := newPrefixTestHandler(t, true)
			resp, got := servePrefixed(handler, tc.target)
			if got != nil {
				t.Fatal("the next handler must not run")
			}
			if resp.Code != tc.want {
				t.Errorf("expected %d, got %d: %s", tc.want, resp.Code, resp.Body.String())
			}
		})
	}
}

func TestSessionPrefixHandlerLiveCluster(t *testing.T) {
	target := "/sessions/default/rayjob/job-b/" + prefixTestLiveSession + "/api/v0/tasks"

	t.Run("a running cluster is served as the live session", func(t *testing.T) {
		handler, _, _ := newPrefixTestHandler(t, true)
		resp, got := servePrefixed(handler, target)
		if resp.Code != http.StatusOK || got == nil {
			t.Fatalf("expected the request to reach the next handler, got %d: %s", resp.Code, resp.Body.String())
		}
		info, _ := sessionInfoFromContext(got.Context())
		if info.SessionName != sessionLive || info.Name != "cluster-b" {
			t.Errorf("expected cluster-b under the live session, got %+v", info)
		}
	})

	t.Run("a running cluster is not found when live clusters are disabled", func(t *testing.T) {
		handler, _, _ := newPrefixTestHandler(t, false)
		resp, got := servePrefixed(handler, target)
		if got != nil || resp.Code != http.StatusNotFound {
			t.Errorf("expected 404 without reaching the next handler, got %d", resp.Code)
		}
	})

	t.Run("the live session is not found when live clusters are disabled", func(t *testing.T) {
		handler, _, _ := newPrefixTestHandler(t, false)
		resp, got := servePrefixed(handler, "/sessions/default/rayjob/job-b/live/api/v0/tasks")
		if got != nil || resp.Code != http.StatusNotFound {
			t.Errorf("expected 404 without reaching the next handler, got %d", resp.Code)
		}
	})
}

func TestSessionPrefixHandlerCachesResolution(t *testing.T) {
	handler, reader, fp := newPrefixTestHandler(t, true)
	target := "/sessions/default/rayjob/job-a/" + prefixTestSession + "/api/v0/tasks"

	for range 3 {
		if resp, got := servePrefixed(handler, target); got == nil {
			t.Fatalf("expected the request to reach the next handler, got %d: %s", resp.Code, resp.Body.String())
		}
	}
	if reader.listCount != 1 {
		t.Errorf("expected storage to be listed once for three requests, got %d", reader.listCount)
	}
	if fp.callCount() != 1 {
		t.Errorf("expected the session to be processed once, got %d", fp.callCount())
	}

	// A snapshot evicted while the prefix is still remembered must be loaded again, instead of
	// leaving the handlers to answer 503 until someone calls /enter_cluster.
	key := utils.BuildClusterSessionKey("cluster-a", "default", prefixTestSession)
	handler.sessionLoader.mu.Lock()
	handler.sessionLoader.cache.Remove(key)
	handler.sessionLoader.mu.Unlock()

	if resp, got := servePrefixed(handler, target); got == nil {
		t.Fatalf("expected the request to reach the next handler, got %d: %s", resp.Code, resp.Body.String())
	}
	if _, ok := handler.sessionLoader.GetSnapshot(key); !ok {
		t.Error("expected the evicted snapshot to be loaded again")
	}
	if fp.callCount() != 2 {
		t.Errorf("expected the session to be processed again after the eviction, got %d calls", fp.callCount())
	}
}

// serveThroughPrefixAndCookieHandle drives one request through sessionPrefixHandler into a route
// guarded by CookieHandle, the way the real server chains them, and returns the session attributes
// the route saw.
func serveThroughPrefixAndCookieHandle(handler *ServerHandler, target string, cookies map[string]string) (*httptest.ResponseRecorder, map[string]string) {
	var seen map[string]string

	container := restful.NewContainer()
	ws := new(restful.WebService)
	ws.Path("/probe").Consumes(restful.MIME_JSON).Produces(restful.MIME_JSON)
	ws.Route(ws.GET("").To(func(req *restful.Request, resp *restful.Response) {
		seen = map[string]string{}
		for _, key := range []string{COOKIE_CLUSTER_NAME_KEY, COOKIE_CLUSTER_NAMESPACE_KEY, COOKIE_SESSION_NAME_KEY, COOKIE_OWNER_KIND_KEY, COOKIE_OWNER_NAME_KEY} {
			seen[key], _ = req.Attribute(key).(string)
		}
		resp.WriteHeader(http.StatusOK)
	}).Filter(handler.CookieHandle))
	container.Add(ws)

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, target, nil)
	for name, value := range cookies {
		req.AddCookie(&http.Cookie{Name: name, Value: value})
	}
	resp := httptest.NewRecorder()
	handler.sessionPrefixHandler(container).ServeHTTP(resp, req)
	return resp, seen
}

func TestCookieHandleUsesSessionFromURL(t *testing.T) {
	handler, _, _ := newPrefixTestHandler(t, true)

	// Cookies left by another tab that is looking at a different cluster.
	otherTab := map[string]string{
		COOKIE_CLUSTER_NAME_KEY:      "cluster-z",
		COOKIE_CLUSTER_NAMESPACE_KEY: "other",
		COOKIE_SESSION_NAME_KEY:      "session_2026-01-01_00-00-00_000000_9",
		COOKIE_OWNER_KIND_KEY:        "rayservice",
		COOKIE_OWNER_NAME_KEY:        "svc-z",
	}

	t.Run("the URL wins over the cookies and leaves them alone", func(t *testing.T) {
		resp, seen := serveThroughPrefixAndCookieHandle(handler, "/sessions/default/rayjob/job-a/"+prefixTestSession+"/probe", otherTab)
		if resp.Code != http.StatusOK || seen == nil {
			t.Fatalf("expected the route to run, got %d: %s", resp.Code, resp.Body.String())
		}
		want := map[string]string{
			COOKIE_CLUSTER_NAME_KEY:      "cluster-a",
			COOKIE_CLUSTER_NAMESPACE_KEY: "default",
			COOKIE_SESSION_NAME_KEY:      prefixTestSession,
			COOKIE_OWNER_KIND_KEY:        "rayjob",
			COOKIE_OWNER_NAME_KEY:        "job-a",
		}
		for key, value := range want {
			if seen[key] != value {
				t.Errorf("attribute %s: got %q, want %q", key, seen[key], value)
			}
		}
		// Path=/ cookies are shared by every tab, so a response that set them here would switch
		// the other tab to this cluster.
		if cookies := resp.Header().Values("Set-Cookie"); len(cookies) != 0 {
			t.Errorf("expected no Set-Cookie on a URL-scoped response, got %v", cookies)
		}
	})

	t.Run("no cookies are needed", func(t *testing.T) {
		resp, seen := serveThroughPrefixAndCookieHandle(handler, "/sessions/default/rayjob/job-a/"+prefixTestSession+"/probe", nil)
		if resp.Code != http.StatusOK || seen == nil {
			t.Fatalf("expected the route to run, got %d: %s", resp.Code, resp.Body.String())
		}
	})

	t.Run("cookie-scoped requests still renew their cookies", func(t *testing.T) {
		resp, seen := serveThroughPrefixAndCookieHandle(handler, "/probe", otherTab)
		if resp.Code != http.StatusOK || seen == nil {
			t.Fatalf("expected the route to run, got %d: %s", resp.Code, resp.Body.String())
		}
		if seen[COOKIE_CLUSTER_NAME_KEY] != "cluster-z" {
			t.Errorf("expected the cookie's cluster, got %q", seen[COOKIE_CLUSTER_NAME_KEY])
		}
		if cookies := resp.Header().Values("Set-Cookie"); len(cookies) != 5 {
			t.Errorf("expected the five context cookies to be renewed, got %d", len(cookies))
		}
	})
}

// TestSessionPrefixHandlerRevalidatesAfterClusterStops follows a client that polls a running
// cluster by its session name and keeps polling when the cluster stops. The prefix moves from
// the live session to the stored one by itself, at a moment when the collector may still be
// uploading, so the snapshot it loads then has to be refreshed once the upload is over.
func TestSessionPrefixHandlerRevalidatesAfterClusterStops(t *testing.T) {
	handler, _, fp := newPrefixTestHandler(t, true)
	target := "/sessions/default/rayjob/job-b/" + prefixTestLiveSession + "/api/v0/tasks"
	key := utils.BuildClusterSessionKey("cluster-b", "default", prefixTestLiveSession)

	_, got := servePrefixed(handler, target)
	if got == nil {
		t.Fatal("expected the running cluster to be served")
	}
	if info, _ := sessionInfoFromContext(got.Context()); info.SessionName != sessionLive {
		t.Fatalf("expected the live session, got %+v", info)
	}

	// The cluster stops. Its first snapshot misses what the collector has not uploaded yet.
	var loads int
	fp.setFn(func(context.Context, utils.ClusterInfo) (SessionStatus, *eventserver.SessionSnapshot, error) {
		loads++
		if loads == 1 {
			return SessionStatusProcessed, testSnapshot("partial"), nil
		}
		return SessionStatusProcessed, testSnapshot("complete"), nil
	})
	fp.dead.Store(true)
	// Stands in for sessionPrefixCacheTTL passing.
	handler.sessionPrefixCache.Remove("default/rayjob/job-b/" + prefixTestLiveSession)

	_, got = servePrefixed(handler, target)
	if got == nil {
		t.Fatal("expected the stored session to be served")
	}
	if info, _ := sessionInfoFromContext(got.Context()); info.SessionName != prefixTestLiveSession {
		t.Fatalf("expected the stored session, got %+v", info)
	}
	if snap, ok := handler.sessionLoader.GetSnapshot(key); !ok || snap.SessionKey != "partial" {
		t.Fatalf("expected the partial snapshot to be served first, got %+v (cached: %t)", snap, ok)
	}

	// Stands in for livenessCheckInterval passing; the next request then triggers the reload,
	// as CookieHandle revalidates the session of every request.
	handler.sessionLoader.Wait()
	entry, _ := handler.sessionLoader.cache.Peek(key)
	entry.livenessMu.Lock()
	entry.lastLivenessCheck = time.Time{}
	entry.livenessMu.Unlock()
	handler.sessionLoader.Revalidate(key)
	handler.sessionLoader.Wait()

	if snap, ok := handler.sessionLoader.GetSnapshot(key); !ok || snap.SessionKey != "complete" {
		t.Errorf("expected the snapshot to be reloaded after the collector finished, got %+v (cached: %t)", snap, ok)
	}
}

// newRedirectTestMux stands in for the routes behind the prefix: one real endpoint, plus handlers
// that redirect the way a handler behind the prefix could.
func newRedirectTestMux(t *testing.T) *http.ServeMux {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/jobs/", func(w http.ResponseWriter, r *http.Request) {
		if _, ok := sessionInfoFromContext(r.Context()); !ok {
			t.Error("the endpoint was reached without a session")
		}
		w.WriteHeader(http.StatusOK)
	})
	for path, location := range map[string]string{
		"/to-endpoint":      "/api/jobs/?limit=5",
		"/to-other-session": "/sessions/default/rayjob/job-b/live/api/jobs/",
		"/to-other-host":    "https://example.com/api/jobs/",
		"/to-scheme-less":   "//example.com/api/jobs/",
		"/to-relative":      "jobs/",
	} {
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", location)
			w.WriteHeader(http.StatusFound)
		})
	}
	return mux
}

func TestSessionPrefixHandlerKeepsRedirectsInSession(t *testing.T) {
	const prefix = "/sessions/default/rayjob/job-a/" + prefixTestSession
	handler, _, _ := newPrefixTestHandler(t, true)
	server := handler.sessionPrefixHandler(newRedirectTestMux(t))

	serve := func(target string) *httptest.ResponseRecorder {
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, httptest.NewRequestWithContext(context.Background(), http.MethodGet, target, nil))
		return resp
	}

	tests := []struct {
		name   string
		target string
		want   string
	}{
		// http.ServeMux redirects a path that is not clean to the clean one.
		{"doubled slash", prefix + "/api//jobs/", prefix + "/api/jobs/"},
		{"parent directory", prefix + "/api/../api/jobs/", prefix + "/api/jobs/"},
		{"current directory", prefix + "/./api/jobs/", prefix + "/api/jobs/"},
		{"the query is kept", prefix + "/api//jobs/?limit=5", prefix + "/api/jobs/?limit=5"},
		// The prefix is echoed back as the client wrote it.
		{"kind in another case", "/sessions/default/RayJob/job-a/" + prefixTestSession + "/api//jobs/", "/sessions/default/RayJob/job-a/" + prefixTestSession + "/api/jobs/"},
		{"redirect sent by a handler", prefix + "/to-endpoint", prefix + "/api/jobs/?limit=5"},
		// Redirects that do not point at a bare endpoint of this server are left as they are.
		{"redirect to another session", prefix + "/to-other-session", "/sessions/default/rayjob/job-b/live/api/jobs/"},
		{"redirect to another host", prefix + "/to-other-host", "https://example.com/api/jobs/"},
		{"scheme-less redirect to another host", prefix + "/to-scheme-less", "//example.com/api/jobs/"},
		{"relative redirect", prefix + "/to-relative", "jobs/"},
		// Outside the prefix nothing changes.
		{"no prefix, doubled slash", "/api//jobs/", "/api/jobs/"},
		{"no prefix, redirect sent by a handler", "/to-endpoint", "/api/jobs/?limit=5"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp := serve(tc.target)
			if resp.Code < 300 || resp.Code > 399 {
				t.Fatalf("expected a redirect, got %d: %s", resp.Code, resp.Body.String())
			}
			if got := resp.Header().Get("Location"); got != tc.want {
				t.Errorf("Location:\n got  %q\n want %q", got, tc.want)
			}
		})
	}

	t.Run("following the redirect stays in the session", func(t *testing.T) {
		resp := serve(prefix + "/api//jobs/")
		if followed := serve(resp.Header().Get("Location")); followed.Code != http.StatusOK {
			t.Errorf("expected the redirect target to be served, got %d: %s", followed.Code, followed.Body.String())
		}
	})
}

func TestSessionPrefixHandlerKeepsStreaming(t *testing.T) {
	handler, _, _ := newPrefixTestHandler(t, true)

	var flushed bool
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("expected the response writer behind the prefix to support flushing")
		}
		_, _ = w.Write([]byte("chunk"))
		flusher.Flush()
		flushed = http.NewResponseController(w).Flush() == nil
	})

	resp := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/sessions/default/rayjob/job-a/"+prefixTestSession+"/api/v0/logs/file", nil)
	handler.sessionPrefixHandler(next).ServeHTTP(resp, req)

	if !resp.Flushed || !flushed {
		t.Errorf("expected the flush to reach the client (recorder flushed: %t, controller flush ok: %t)", resp.Flushed, flushed)
	}
	if resp.Body.String() != "chunk" {
		t.Errorf("unexpected body %q", resp.Body.String())
	}
}

// TestSessionPrefixHandlerDoesNotServeSessionlessRoutes drives the real /enter_cluster and
// /clusters routes. Behind the prefix they would otherwise answer like any other endpoint, and
// /enter_cluster would set the Path=/ context cookies of whichever cluster its own path names,
// switching the other tabs to it.
func TestSessionPrefixHandlerDoesNotServeSessionlessRoutes(t *testing.T) {
	const prefix = "/sessions/default/rayjob/job-a/" + prefixTestSession

	previousContainer := restful.DefaultContainer
	restful.DefaultContainer = restful.NewContainer()
	t.Cleanup(func() { restful.DefaultContainer = previousContainer })

	handler, _, _ := newPrefixTestHandler(t, true)
	routerRayClusterSet(handler)
	routerClusters(handler)
	server := handler.sessionPrefixHandler(restful.DefaultContainer)

	serve := func(target string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, target, nil)
		req.Header.Set("Accept", restful.MIME_JSON)
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, req)
		return resp
	}

	for _, endpoint := range []string{
		"/enter_cluster/default/rayjob/job-a/" + prefixTestSession,
		"/enter_cluster/default/rayjob/job-a",
		"/clusters/",
	} {
		t.Run("under the prefix "+endpoint, func(t *testing.T) {
			resp := serve(prefix + endpoint)
			if resp.Code != http.StatusNotFound {
				t.Errorf("expected 404, got %d: %s", resp.Code, resp.Body.String())
			}
			if cookies := resp.Header().Values("Set-Cookie"); len(cookies) != 0 {
				t.Errorf("expected no Set-Cookie on a URL-scoped response, got %v", cookies)
			}
		})
		t.Run("without the prefix "+endpoint, func(t *testing.T) {
			if resp := serve(endpoint); resp.Code != http.StatusOK {
				t.Errorf("expected 200, got %d: %s", resp.Code, resp.Body.String())
			}
		})
	}

	// The way in: an unclean path is redirected back under the prefix, where it is refused too.
	t.Run("reached through a redirect", func(t *testing.T) {
		resp := serve(prefix + "/x/../enter_cluster/default/rayjob/job-a/" + prefixTestSession)
		location := resp.Header().Get("Location")
		if want := prefix + "/enter_cluster/default/rayjob/job-a/" + prefixTestSession; location != want {
			t.Fatalf("Location:\n got  %q\n want %q", location, want)
		}
		if followed := serve(location); followed.Code != http.StatusNotFound {
			t.Errorf("expected 404 after the redirect, got %d", followed.Code)
		}
	})
}

func TestSessionlessRoute(t *testing.T) {
	var ran bool
	route := sessionlessRoute(func(w http.ResponseWriter, _ *http.Request) {
		ran = true
		w.WriteHeader(http.StatusOK)
	})

	resp := httptest.NewRecorder()
	route(resp, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/select_cluster", nil))
	if !ran || resp.Code != http.StatusOK {
		t.Errorf("expected the route to run without a session in the URL, got %d", resp.Code)
	}

	ran = false
	resp = httptest.NewRecorder()
	scoped := withSessionInfo(context.Background(), utils.ClusterInfo{Namespace: "default", Name: "cluster-a", SessionName: prefixTestSession})
	route(resp, httptest.NewRequestWithContext(scoped, http.MethodGet, "/select_cluster", nil))
	if ran || resp.Code != http.StatusNotFound {
		t.Errorf("expected 404 without running the route for a URL-scoped request, got %d (ran: %t)", resp.Code, ran)
	}
}
