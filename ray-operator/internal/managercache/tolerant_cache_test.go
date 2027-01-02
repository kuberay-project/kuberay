package managercache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

type recordingSink struct {
	errors []string
}

func (r *recordingSink) Init(logr.RuntimeInfo)          {}
func (r *recordingSink) Enabled(int) bool               { return true }
func (r *recordingSink) Info(int, string, ...any)       {}
func (r *recordingSink) WithValues(...any) logr.LogSink { return r }
func (r *recordingSink) WithName(string) logr.LogSink   { return r }
func (r *recordingSink) Error(_ error, msg string, keysAndValues ...any) {
	r.errors = append(r.errors, fmt.Sprintf("%s %v", msg, keysAndValues))
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, rayv1.AddToScheme(s))
	return s
}

func newTestRoundTripper(t *testing.T, base http.RoundTripper) (*tolerantRayRoundTripper, *recordingSink) {
	t.Helper()
	sink := &recordingSink{}
	return &tolerantRayRoundTripper{
		base:    base,
		decoder: serializer.NewCodecFactory(newTestScheme(t)).UniversalDeserializer(),
		logger:  logr.New(sink),
	}, sink
}

func TestMatchRayV1Collection(t *testing.T) {
	tests := []struct {
		path string
		kind string
		ok   bool
	}{
		{"/apis/ray.io/v1/rayclusters", "RayCluster", true},
		{"/apis/ray.io/v1/rayjobs", "RayJob", true},
		{"/apis/ray.io/v1/rayservices", "RayService", true},
		{"/apis/ray.io/v1/raycronjobs", "RayCronJob", true},
		{"/apis/ray.io/v1/namespaces/ns-a/rayclusters", "RayCluster", true},
		{"/apis/ray.io/v1/namespaces/ns-a/rayjobs/", "RayJob", true},
		{"/proxy/apis/ray.io/v1/namespaces/ns-a/rayservices", "RayService", true},
		{"/apis/ray.io/v1/namespaces/ns-a/rayclusters/my-cluster", "", false},
		{"/apis/ray.io/v1/namespaces/ns-a/rayclusters/my-cluster/status", "", false},
		{"/apis/ray.io/v1alpha1/rayclusters", "", false},
		{"/api/v1/pods", "", false},
		{"/apis/ray.io/v1/unknown", "", false},
	}
	for _, tc := range tests {
		info, ok := matchRayV1Collection(tc.path)
		assert.Equal(t, tc.ok, ok, "path=%s", tc.path)
		if tc.ok {
			assert.Equal(t, tc.kind, info.gvk.Kind, "path=%s", tc.path)
		}
	}
}

func TestTolerantRoundTripper_ListFiltersMalformedItems(t *testing.T) {
	tests := []struct {
		name      string
		path      string
		kind      string
		listKind  string
		validItem string
		badItem   string
	}{
		{
			name:      "RayCluster",
			path:      "/apis/ray.io/v1/rayclusters",
			kind:      "RayCluster",
			listKind:  "RayClusterList",
			validItem: `{"metadata":{"name":"good","namespace":"ns-b","resourceVersion":"1"}}`,
			badItem:   `{"metadata":{"name":"bad","namespace":"ns-a","uid":"u1","resourceVersion":"2"},"spec":{"headGroupSpec":{"template":{"spec":{"containers":[{"name":"ray-head","readinessProbe":{"tcpSocket":{"port":3000000000}}}]}}}}}`,
		},
		{
			name:      "RayJob",
			path:      "/apis/ray.io/v1/namespaces/ns-a/rayjobs",
			kind:      "RayJob",
			listKind:  "RayJobList",
			validItem: `{"metadata":{"name":"good","namespace":"ns-a","resourceVersion":"1"},"spec":{"entrypointNumCpus":1.5}}`,
			badItem:   `{"metadata":{"name":"bad","namespace":"ns-a","uid":"u2","resourceVersion":"2"},"spec":{"entrypointNumCpus":1e39}}`,
		},
		{
			name:      "RayService",
			path:      "/proxy/apis/ray.io/v1/rayservices",
			kind:      "RayService",
			listKind:  "RayServiceList",
			validItem: `{"metadata":{"name":"good","namespace":"ns-b","resourceVersion":"1"}}`,
			badItem:   `{"metadata":{"name":"bad","namespace":"ns-a","uid":"u3","resourceVersion":"2"},"spec":{"serveService":{"spec":{"ports":[{"port":8000,"targetPort":3000000000}]}}}}`,
		},
		{
			name:      "RayCronJob",
			path:      "/apis/ray.io/v1/raycronjobs",
			kind:      "RayCronJob",
			listKind:  "RayCronJobList",
			validItem: `{"metadata":{"name":"good","namespace":"ns-b","resourceVersion":"1"}}`,
			badItem:   `{"metadata":{"name":"bad","namespace":"ns-a","uid":"u4","resourceVersion":"2"},"spec":{"jobTemplate":{"spec":{"entrypointNumCpus":1e39}}}}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"apiVersion":"ray.io/v1","kind":"%s","metadata":{"resourceVersion":"10","continue":"next"},"items":[%s,%s]}`,
					tc.listKind, tc.validItem, tc.badItem)
			}))
			defer srv.Close()

			rt, sink := newTestRoundTripper(t, http.DefaultTransport)
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+tc.path, nil)
			require.NoError(t, err)

			resp, err := rt.RoundTrip(req)
			require.NoError(t, err)
			defer resp.Body.Close()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			var parsed struct {
				Metadata struct {
					ResourceVersion string `json:"resourceVersion"`
					Continue        string `json:"continue"`
				} `json:"metadata"`
				Items []struct {
					Metadata struct {
						Name string `json:"name"`
					} `json:"metadata"`
				} `json:"items"`
			}
			require.NoError(t, json.Unmarshal(body, &parsed))
			assert.Equal(t, "10", parsed.Metadata.ResourceVersion)
			assert.Equal(t, "next", parsed.Metadata.Continue)
			require.Len(t, parsed.Items, 1)
			assert.Equal(t, "good", parsed.Items[0].Metadata.Name)
			assert.Equal(t, int64(len(body)), resp.ContentLength)
			require.Len(t, sink.errors, 1)
			assert.Contains(t, sink.errors[0], "bad")
			assert.Contains(t, sink.errors[0], "ns-a")
		})
	}
}

func TestTolerantRoundTripper_ListAllMalformedReturnsEmptySlice(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"apiVersion":"ray.io/v1","kind":"RayJobList","metadata":{"resourceVersion":"42","continue":"c1"},"items":[{"metadata":{"name":"bad","namespace":"ns-a","uid":"u1","resourceVersion":"42"},"spec":{"entrypointNumCpus":1e39}}]}`)
	}))
	defer srv.Close()

	rt, _ := newTestRoundTripper(t, http.DefaultTransport)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/apis/ray.io/v1/rayjobs", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Contains(t, string(body), `"items":[]`)
	assert.Contains(t, string(body), `"resourceVersion":"42"`)
	assert.Contains(t, string(body), `"continue":"c1"`)
}

func TestTolerantRoundTripper_WatchHandlesMalformedEvents(t *testing.T) {
	stream := strings.Join([]string{
		`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"good-1","namespace":"ns-b","resourceVersion":"1"},"spec":{"entrypointNumCpus":1}}}`,
		`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"bad-1","namespace":"ns-a","uid":"u1","resourceVersion":"2"},"spec":{"entrypointNumCpus":1e39}}}`,
		`{"type":"DELETED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"bad-1","namespace":"ns-a","uid":"u1","resourceVersion":"3"},"spec":{"entrypointNumCpus":1e39}}}`,
		`{"type":"MODIFIED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"bad-2","namespace":"ns-a","uid":"u2","resourceVersion":"4"},"spec":{"entrypointNumGpus":1e39}}}`,
		`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"good-2","namespace":"ns-b","resourceVersion":"5"},"spec":{"entrypointNumCpus":2}}}`,
	}, "\n") + "\n"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, stream)
	}))
	defer srv.Close()

	rt, sink := newTestRoundTripper(t, http.DefaultTransport)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/apis/ray.io/v1/rayjobs?watch=true&resourceVersion=0", nil)
	require.NoError(t, err)

	resp, err := rt.RoundTrip(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, int64(-1), resp.ContentLength)

	dec := json.NewDecoder(resp.Body)
	var events []struct {
		Type   string `json:"type"`
		Object struct {
			Metadata metav1.ObjectMeta `json:"metadata"`
		} `json:"object"`
	}
	for {
		var ev struct {
			Type   string `json:"type"`
			Object struct {
				Metadata metav1.ObjectMeta `json:"metadata"`
			} `json:"object"`
		}
		err := dec.Decode(&ev)
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		events = append(events, ev)
	}

	require.Len(t, events, 5)
	assert.Equal(t, "ADDED", events[0].Type)
	assert.Equal(t, "good-1", events[0].Object.Metadata.Name)

	assert.Equal(t, "BOOKMARK", events[1].Type)
	assert.Equal(t, "2", events[1].Object.Metadata.ResourceVersion)
	assert.Empty(t, events[1].Object.Metadata.Annotations)

	assert.Equal(t, "DELETED", events[2].Type)
	assert.Equal(t, "bad-1", events[2].Object.Metadata.Name)
	assert.Equal(t, "ns-a", events[2].Object.Metadata.Namespace)
	assert.Equal(t, "3", events[2].Object.Metadata.ResourceVersion)

	assert.Equal(t, "BOOKMARK", events[3].Type)
	assert.Equal(t, "4", events[3].Object.Metadata.ResourceVersion)

	assert.Equal(t, "ADDED", events[4].Type)
	assert.Equal(t, "good-2", events[4].Object.Metadata.Name)

	assert.Len(t, sink.errors, 3)
}

func TestTolerantRoundTripper_PassThroughCases(t *testing.T) {
	rawBody := `{"not":"filtered"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apis/ray.io/v1/rayjobs/bad-status":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
		case "/apis/ray.io/v1/rayjobs":
			if r.URL.Query().Get("ct") == "yaml" {
				w.Header().Set("Content-Type", "application/yaml")
			} else {
				w.Header().Set("Content-Type", "application/json")
			}
		default:
			w.Header().Set("Content-Type", "application/json")
		}
		_, _ = io.WriteString(w, rawBody)
	}))
	defer srv.Close()

	rt, _ := newTestRoundTripper(t, http.DefaultTransport)
	assert.Equal(t, http.DefaultTransport, rt.WrappedRoundTripper())

	cases := []struct {
		name   string
		method string
		path   string
		accept string
	}{
		{"non-GET", http.MethodPost, "/apis/ray.io/v1/rayjobs", "application/json"},
		{"single-object", http.MethodGet, "/apis/ray.io/v1/namespaces/ns/rayjobs/foo", "application/json"},
		{"non-ray", http.MethodGet, "/api/v1/pods", "application/json"},
		{"partial-metadata-accept", http.MethodGet, "/apis/ray.io/v1/rayjobs", "application/json;as=PartialObjectMetadataList;v=v1;g=meta.k8s.io"},
		{"table-accept", http.MethodGet, "/apis/ray.io/v1/rayjobs", "application/json;as=Table;v=v1;g=meta.k8s.io"},
		{"non-json-content-type", http.MethodGet, "/apis/ray.io/v1/rayjobs?ct=yaml", "application/json"},
		{"non-200", http.MethodGet, "/apis/ray.io/v1/rayjobs/bad-status", "application/json"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(context.Background(), tc.method, srv.URL+tc.path, nil)
			require.NoError(t, err)
			req.Header.Set("Accept", tc.accept)
			resp, err := rt.RoundTrip(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			got, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			assert.Equal(t, rawBody, string(got))
		})
	}
}

func TestNewCache_WatchListSyncsPastMalformedItems(t *testing.T) {
	var watchCalls atomic.Int32
	prevLogger := logf.Log
	sink := &recordingSink{}
	logf.Log = logr.New(sink)
	t.Cleanup(func() { logf.Log = prevLogger })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Query().Get("watch") == "true" {
			call := watchCalls.Add(1)
			flusher, _ := w.(http.Flusher)
			if call == 1 && r.URL.Query().Get("sendInitialEvents") == "true" {
				lines := []string{
					`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"bad-init","namespace":"ns-a","uid":"u1","resourceVersion":"1"},"spec":{"entrypointNumCpus":1e39}}}`,
					`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"good-init","namespace":"ns-b","uid":"u2","resourceVersion":"2"},"spec":{"entrypointNumCpus":1}}}`,
					`{"type":"BOOKMARK","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"resourceVersion":"2","annotations":{"k8s.io/initial-events-end":"true"}}}}`,
					`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"bad-live","namespace":"ns-a","uid":"u3","resourceVersion":"3"},"spec":{"entrypointNumCpus":1e39}}}`,
					`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"good-live","namespace":"ns-b","uid":"u4","resourceVersion":"4"},"spec":{"entrypointNumCpus":2}}}`,
				}
				for _, line := range lines {
					_, _ = io.WriteString(w, line+"\n")
					if flusher != nil {
						flusher.Flush()
					}
				}
				<-r.Context().Done()
				return
			}
			<-r.Context().Done()
			return
		}
		// Fallback list path if WatchList is disabled.
		_, _ = io.WriteString(w, `{"apiVersion":"ray.io/v1","kind":"RayJobList","metadata":{"resourceVersion":"2"},"items":[{"metadata":{"name":"bad-init","namespace":"ns-a","uid":"u1","resourceVersion":"1"},"spec":{"entrypointNumCpus":1e39}},{"metadata":{"name":"good-init","namespace":"ns-b","uid":"u2","resourceVersion":"2"},"spec":{"entrypointNumCpus":1}}]}`)
	}))
	defer srv.Close()

	s := newTestScheme(t)
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{rayv1.GroupVersion})
	mapper.Add(rayv1.GroupVersion.WithKind("RayJob"), meta.RESTScopeNamespace)

	cfg := &rest.Config{Host: srv.URL}
	c, err := NewCache(cfg, cache.Options{
		Scheme: s,
		Mapper: mapper,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Register RayJob informer before starting cache.
	_, err = c.GetInformer(ctx, &rayv1.RayJob{}, cache.BlockUntilSynced(false))
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() {
		errCh <- c.Start(ctx)
	}()

	require.True(t, c.WaitForCacheSync(ctx), "expected cache to sync despite malformed items")

	var got rayv1.RayJob
	require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: "ns-b", Name: "good-init"}, &got))
	assert.InDelta(t, float32(1), got.Spec.EntrypointNumCpus, 0)

	require.Eventually(t, func() bool {
		var live rayv1.RayJob
		return c.Get(ctx, types.NamespacedName{Namespace: "ns-b", Name: "good-live"}, &live) == nil
	}, 2*time.Second, 20*time.Millisecond)

	var list rayv1.RayJobList
	require.NoError(t, c.List(ctx, &list, client.InNamespace("ns-a")))
	assert.Empty(t, list.Items)

	cancel()
	require.NoError(t, <-errCh)
	assert.NotEmpty(t, sink.errors)
}

func TestNewCache_DoesNotMutateCallerHTTPClient(t *testing.T) {
	baseRT := http.DefaultTransport
	callerClient := &http.Client{Transport: baseRT}
	s := newTestScheme(t)
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{rayv1.GroupVersion})
	mapper.Add(rayv1.GroupVersion.WithKind("RayCluster"), meta.RESTScopeNamespace)

	_, err := NewCache(&rest.Config{Host: "http://127.0.0.1:1"}, cache.Options{
		HTTPClient: callerClient,
		Scheme:     s,
		Mapper:     mapper,
	})
	require.NoError(t, err)
	assert.Equal(t, baseRT, callerClient.Transport)
}

func TestTolerantWatchBody_SmallBufferAndClose(t *testing.T) {
	closed := false
	rc := &trackingReadCloser{
		Reader: strings.NewReader(`{"type":"ADDED","object":{"apiVersion":"ray.io/v1","kind":"RayJob","metadata":{"name":"good","namespace":"ns-b","resourceVersion":"1"},"spec":{"entrypointNumCpus":1}}}` + "\n"),
		onClose: func() {
			closed = true
		},
	}
	rt, _ := newTestRoundTripper(t, http.DefaultTransport)
	wb := &tolerantWatchBody{
		rc:                 rc,
		dec:                json.NewDecoder(rc),
		info:               rayV1CollectionResources["rayjobs"],
		decoder:            rt.decoder,
		logger:             rt.logger,
		initialEventsEnded: true,
	}

	var out bytes.Buffer
	buf := make([]byte, 7)
	for {
		n, err := wb.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
	}
	assert.Contains(t, out.String(), `"name":"good"`)
	require.NoError(t, wb.Close())
	assert.True(t, closed)
}

type trackingReadCloser struct {
	io.Reader
	onClose func()
}

func (t *trackingReadCloser) Close() error {
	if t.onClose != nil {
		t.onClose()
	}
	return nil
}
