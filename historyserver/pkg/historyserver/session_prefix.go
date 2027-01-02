package historyserver

import (
	"context"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/emicklei/go-restful/v3"
	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/util/cache"

	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

const (
	// sessionPathPrefix scopes a request to a cluster session by URL instead of by cookie:
	//
	//	/sessions/{namespace}/{kind}/{name}/{session}/<endpoint>
	//
	// The four segments have the same meaning as in /enter_cluster, and <endpoint> is any
	// endpoint that otherwise needs the cluster context cookies, e.g. api/v0/tasks.
	sessionPathPrefix = "/sessions/"

	// sessionLive is the session name of a cluster that is served by proxying to its head.
	sessionLive = "live"

	// sessionPrefixCacheTTL bounds how long a prefix keeps its resolved session. Resolving scans
	// the stored cluster list and, for a running cluster, asks Kubernetes, which is too much for
	// every request of a dashboard that polls. It is also how long a cluster that just stopped
	// keeps being proxied to before its stored session takes over.
	sessionPrefixCacheTTL = 10 * time.Second
	// sessionPrefixCacheMaxSize bounds the number of prefixes remembered at once.
	sessionPrefixCacheMaxSize = 1024
)

// statusError is an error that carries the HTTP status it should be answered with.
type statusError struct {
	msg  string
	code int
}

func (e *statusError) Error() string { return e.msg }

func newStatusError(code int, format string, args ...any) *statusError {
	return &statusError{code: code, msg: fmt.Sprintf(format, args...)}
}

// enterSession resolves (namespace, kind, name, session) to a concrete cluster session and makes
// it ready to serve: a stored session is loaded into the snapshot cache, and one whose RayCluster
// is still running is switched to the "live" session. The returned ClusterInfo carries the session
// name to serve under.
func (s *ServerHandler) enterSession(ctx context.Context, namespace, kind, name, session string, reload bool) (utils.ClusterInfo, *statusError) {
	kindLower := strings.ToLower(kind)
	if kindLower != utils.RayClusterKind && kindLower != utils.RayJobKind && kindLower != utils.RayServiceKind {
		return utils.ClusterInfo{}, newStatusError(http.StatusBadRequest,
			"unsupported resource kind: %q (must be raycluster, rayjob, or rayservice)", kind)
	}

	info, found, err := s.resolveSession(ctx, namespace, kind, name, session)
	if err != nil {
		logrus.Errorf("Failed to resolve session %s/%s/%s/%s: %v", namespace, kind, name, session, err)
		return utils.ClusterInfo{}, &statusError{code: http.StatusInternalServerError, msg: err.Error()}
	}
	if !found {
		return utils.ClusterInfo{}, newStatusError(http.StatusNotFound,
			"cluster %s/%s/%s with session %s not found", namespace, kind, name, session)
	}

	return s.loadResolvedSession(ctx, info, reload)
}

// loadResolvedSession makes an already resolved session ready to serve. See enterSession.
func (s *ServerHandler) loadResolvedSession(ctx context.Context, info utils.ClusterInfo, reload bool) (utils.ClusterInfo, *statusError) {
	if info.SessionName == sessionLive {
		return info, nil
	}
	if ParseSessionTimestamp(info.SessionName).IsZero() {
		logrus.Warnf("Rejecting invalid session name: %s/%s/%s", info.Namespace, info.Name, info.SessionName)
		return utils.ClusterInfo{}, newStatusError(http.StatusBadRequest, "invalid session name: %q", info.SessionName)
	}

	var live bool
	var err error
	if reload {
		live, err = s.sessionLoader.Reload(ctx, info)
	} else {
		live, err = s.sessionLoader.LoadSession(ctx, info)
	}
	if err != nil {
		logrus.Errorf("Failed to load session %s/%s/%s: %v", info.Namespace, info.Name, info.SessionName, err)
		return utils.ClusterInfo{}, &statusError{code: http.StatusInternalServerError, msg: err.Error()}
	}

	// Users might use the complete session name to enter a live cluster,
	// so "live" sentinel is set to avoid querying empty in-memory state.
	if live {
		if !s.enableLiveClusters {
			return utils.ClusterInfo{}, newStatusError(http.StatusNotFound,
				"RayCluster %s/%s is still running, so session %q has no stored replay to serve; --enable-live-clusters is disabled on this History Server",
				info.Namespace, info.Name, info.SessionName)
		}
		info.SessionName = sessionLive
	}
	return info, nil
}

type sessionContextKey struct{}

// withSessionInfo returns a context that scopes the request to the given cluster session.
func withSessionInfo(ctx context.Context, info utils.ClusterInfo) context.Context {
	return context.WithValue(ctx, sessionContextKey{}, info)
}

// sessionInfoFromContext returns the cluster session the request was scoped to by its URL.
func sessionInfoFromContext(ctx context.Context) (utils.ClusterInfo, bool) {
	info, ok := ctx.Value(sessionContextKey{}).(utils.ClusterInfo)
	return info, ok
}

// newSessionPrefixCache builds the cache used by resolvePrefixSession.
func newSessionPrefixCache() *cache.LRUExpireCache {
	return cache.NewLRUExpireCache(sessionPrefixCacheMaxSize)
}

// resolvePrefixSession is enterSession for a request under sessionPathPrefix. The resolved session
// is remembered for sessionPrefixCacheTTL, but a stored session is still loaded on every request,
// which is a cache lookup unless its snapshot was evicted, so a request never meets a missing
// snapshot the way a cookie that outlived its snapshot does.
func (s *ServerHandler) resolvePrefixSession(ctx context.Context, namespace, kind, name, session string) (utils.ClusterInfo, *statusError) {
	// Segments cannot contain "/", so joining them with it cannot make two prefixes collide.
	cacheKey := strings.Join([]string{namespace, strings.ToLower(kind), name, session}, "/")
	if s.sessionPrefixCache != nil {
		if cached, ok := s.sessionPrefixCache.Get(cacheKey); ok {
			return s.loadResolvedSession(ctx, cached.(utils.ClusterInfo), false)
		}
	}

	info, statusErr := s.enterSession(ctx, namespace, kind, name, session, false)
	if statusErr != nil {
		return utils.ClusterInfo{}, statusErr
	}
	if s.sessionPrefixCache != nil {
		s.sessionPrefixCache.Add(cacheKey, info, sessionPrefixCacheTTL)
	}
	return info, nil
}

// sessionPrefixHandler serves requests under sessionPathPrefix by resolving the cluster session
// named in the URL, attaching it to the request context, and handing the request to next with the
// prefix removed. Every route behind CookieHandle is therefore reachable without cookies and
// without being registered twice. Routes that are not about one session opt out with
// sessionlessRoute. Requests outside the prefix pass through untouched.
func (s *ServerHandler) sessionPrefixHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Work on the escaped path so that an encoded "/" inside the endpoint (IDs can contain
		// one) is neither taken for a segment boundary nor decoded on the way through.
		escapedPath := r.URL.EscapedPath()
		if !strings.HasPrefix(escapedPath, sessionPathPrefix) {
			next.ServeHTTP(w, r)
			return
		}

		w.Header().Set("X-Content-Type-Options", "nosniff")

		parts := strings.SplitN(strings.TrimPrefix(escapedPath, sessionPathPrefix), "/", 5)
		if len(parts) < 5 {
			http.Error(w, "expected "+sessionPathPrefix+"{namespace}/{kind}/{name}/{session}/<endpoint>", http.StatusNotFound)
			return
		}

		segments := make([]string, 4)
		for i := range segments {
			segment, err := url.PathUnescape(parts[i])
			// The values come from the client, so hold them to the same rule as the cookies.
			if err != nil || !fs.ValidPath(segment) || strings.Contains(segment, "/") {
				http.Error(w, "invalid session path: "+sessionPathPrefix+"{namespace}/{kind}/{name}/{session} must be four plain path segments", http.StatusBadRequest)
				return
			}
			segments[i] = segment
		}
		namespace, kind, name, session := segments[0], segments[1], segments[2], segments[3]

		// "latest" moves as new sessions appear, so it cannot name a fixed address.
		if session == "latest" {
			http.Error(w, `session "latest" is not addressable under `+sessionPathPrefix+`; use a session name from /clusters, or "live"`, http.StatusBadRequest)
			return
		}

		endpoint, err := url.PathUnescape(parts[4])
		if err != nil {
			http.Error(w, "invalid endpoint path", http.StatusBadRequest)
			return
		}

		info, statusErr := s.resolvePrefixSession(r.Context(), namespace, kind, name, session)
		if statusErr != nil {
			http.Error(w, statusErr.msg, statusErr.code)
			return
		}

		scoped := r.Clone(withSessionInfo(r.Context(), info))
		scoped.URL.Path = "/" + endpoint
		scoped.URL.RawPath = "/" + parts[4]
		next.ServeHTTP(&sessionResponseWriter{
			ResponseWriter: w,
			// The segments as the client sent them, so the redirect matches the URL it asked for.
			prefix: sessionPathPrefix + strings.Join(parts[:4], "/"),
		}, scoped)
	})
}

// sessionResponseWriter keeps a redirect answered from behind sessionPathPrefix inside the
// session. The handlers there never see the prefix, so a redirect they send points at the bare
// endpoint: http.ServeMux, for one, answers a path that is not clean, such as api//jobs/, with a
// redirect to /api/jobs/. A client that followed it would lose the session named in its URL and
// be served whatever its cookies say instead, which may be another cluster.
type sessionResponseWriter struct {
	http.ResponseWriter
	// prefix is sessionPathPrefix plus the four session segments, without a trailing slash.
	prefix string
}

func (w *sessionResponseWriter) WriteHeader(statusCode int) {
	// Only a path on this server is put back under the prefix: "//host/..." and absolute URLs
	// point elsewhere, and a path already under sessionPathPrefix names its own session.
	location := w.Header().Get("Location")
	if strings.HasPrefix(location, "/") && !strings.HasPrefix(location, "//") && !strings.HasPrefix(location, sessionPathPrefix) {
		w.Header().Set("Location", w.prefix+location)
	}
	w.ResponseWriter.WriteHeader(statusCode)
}

// Flush keeps streaming available to the handlers behind the prefix.
func (w *sessionResponseWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Unwrap lets http.ResponseController reach the underlying ResponseWriter.
func (w *sessionResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// sessionlessRoute keeps a route that is not about one cluster session out of sessionPathPrefix.
// The prefix hands every endpoint to the same routes, so without this it would also serve the
// ones that list the sessions or pick one. /enter_cluster is the one that matters: it sets the
// cluster context cookies, which a request scoped by its URL must leave alone.
func sessionlessRoute(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, ok := sessionInfoFromContext(r.Context()); ok {
			http.Error(w, "this endpoint is not served under "+sessionPathPrefix+"; request it without the session prefix", http.StatusNotFound)
			return
		}
		next(w, r)
	}
}

// sessionlessFilter is sessionlessRoute for a go-restful route or web service.
func sessionlessFilter(req *restful.Request, resp *restful.Response, chain *restful.FilterChain) {
	sessionlessRoute(func(http.ResponseWriter, *http.Request) {
		chain.ProcessFilter(req, resp)
	})(resp, req.Request)
}
