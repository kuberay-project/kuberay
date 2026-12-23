package managercache

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

type rayResourceInfo struct {
	gvk    schema.GroupVersionKind
	newObj func() runtime.Object
}

var rayV1CollectionResources = map[string]rayResourceInfo{
	"rayclusters": {
		gvk:    rayv1.GroupVersion.WithKind("RayCluster"),
		newObj: func() runtime.Object { return &rayv1.RayCluster{} },
	},
	"rayjobs": {
		gvk:    rayv1.GroupVersion.WithKind("RayJob"),
		newObj: func() runtime.Object { return &rayv1.RayJob{} },
	},
	"rayservices": {
		gvk:    rayv1.GroupVersion.WithKind("RayService"),
		newObj: func() runtime.Object { return &rayv1.RayService{} },
	},
	"raycronjobs": {
		gvk:    rayv1.GroupVersion.WithKind("RayCronJob"),
		newObj: func() runtime.Object { return &rayv1.RayCronJob{} },
	},
}

// NewCache builds a controller-runtime cache whose HTTP client validates individual
// ray.io/v1 items in JSON list and watch responses before they reach the informer's
// typed decoder. Items that cannot be decoded into their Go struct are logged and
// skipped so a single malformed resource does not stall cache sync or watches.
//
// The HTTP client is cloned before wrapping its Transport so the manager's write
// client and APIReader keep their unmodified behavior.
func NewCache(config *rest.Config, opts cache.Options) (cache.Cache, error) {
	httpClient := opts.HTTPClient
	if httpClient == nil {
		var err error
		httpClient, err = rest.HTTPClientFor(config)
		if err != nil {
			return nil, err
		}
	}

	scheme := opts.Scheme
	if scheme == nil {
		scheme = runtime.NewScheme()
		if err := rayv1.AddToScheme(scheme); err != nil {
			return nil, err
		}
	}

	cloned := *httpClient
	base := cloned.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	cloned.Transport = &tolerantRayRoundTripper{
		base:    base,
		decoder: serializer.NewCodecFactory(scheme).UniversalDeserializer(),
		logger:  logf.Log.WithName("tolerant-cache"),
	}
	opts.HTTPClient = &cloned

	return cache.New(config, opts)
}

type tolerantRayRoundTripper struct {
	base    http.RoundTripper
	decoder runtime.Decoder
	logger  logr.Logger
}

func (rt *tolerantRayRoundTripper) WrappedRoundTripper() http.RoundTripper {
	return rt.base
}

func (rt *tolerantRayRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || shouldSkipAccept(req.Header) {
		return rt.base.RoundTrip(req)
	}
	info, ok := matchRayV1Collection(req.URL.Path)
	if !ok {
		return rt.base.RoundTrip(req)
	}

	resp, err := rt.base.RoundTrip(req)
	if err != nil || resp == nil || resp.StatusCode != http.StatusOK || resp.Body == nil {
		return resp, err
	}
	if !isJSONResponse(resp.Header) {
		return resp, nil
	}

	q := req.URL.Query()
	if parseBoolQuery(q, "watch") {
		sendInitialEvents := parseBoolQuery(q, "sendInitialEvents")
		resp.ContentLength = -1
		resp.Header.Del("Content-Length")
		resp.Body = &tolerantWatchBody{
			rc:                 resp.Body,
			dec:                json.NewDecoder(resp.Body),
			info:               info,
			decoder:            rt.decoder,
			logger:             rt.logger,
			initialEventsEnded: !sendInitialEvents,
		}
		return resp, nil
	}

	return rt.filterListResponse(resp, info)
}

func (rt *tolerantRayRoundTripper) filterListResponse(resp *http.Response, info rayResourceInfo) (*http.Response, error) {
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}

	filtered, changed := rt.filterListBody(body, info)
	if !changed {
		resp.Body = io.NopCloser(bytes.NewReader(body))
		return resp, nil
	}

	resp.Body = io.NopCloser(bytes.NewReader(filtered))
	resp.ContentLength = int64(len(filtered))
	resp.Header.Set("Content-Length", strconv.Itoa(len(filtered)))
	return resp, nil
}

func (rt *tolerantRayRoundTripper) filterListBody(body []byte, info rayResourceInfo) ([]byte, bool) {
	var envelope map[string]json.RawMessage
	if json.Unmarshal(body, &envelope) != nil {
		return nil, false
	}
	rawItems, ok := envelope["items"]
	if !ok {
		return nil, false
	}

	var items []json.RawMessage
	if json.Unmarshal(rawItems, &items) != nil {
		return nil, false
	}

	kept := make([]json.RawMessage, 0, len(items))
	dropped := 0
	for _, rawItem := range items {
		gvk := info.gvk
		if _, _, err := rt.decoder.Decode(rawItem, &gvk, info.newObj()); err != nil {
			meta := extractPartialMeta(rawItem)
			rt.logger.Error(err, "skipping undecodable object in list response",
				"kind", info.gvk.Kind,
				"namespace", meta.Namespace,
				"name", meta.Name,
				"uid", meta.UID,
				"resourceVersion", meta.ResourceVersion,
			)
			dropped++
			continue
		}
		kept = append(kept, rawItem)
	}

	if dropped == 0 {
		return nil, false
	}

	keptBytes, err := json.Marshal(kept)
	if err != nil {
		return nil, false
	}
	envelope["items"] = keptBytes
	filtered, err := json.Marshal(envelope)
	if err != nil {
		return nil, false
	}
	return filtered, true
}

type tolerantWatchBody struct {
	rc                 io.ReadCloser
	dec                *json.Decoder
	info               rayResourceInfo
	decoder            runtime.Decoder
	logger             logr.Logger
	initialEventsEnded bool
	pending            []byte
}

func (w *tolerantWatchBody) Read(p []byte) (int, error) {
	for len(w.pending) == 0 {
		var raw json.RawMessage
		if err := w.dec.Decode(&raw); err != nil {
			return 0, err
		}
		out := w.filterEvent(raw)
		if len(out) == 0 {
			continue
		}
		w.pending = out
	}
	n := copy(p, w.pending)
	w.pending = w.pending[n:]
	return n, nil
}

func (w *tolerantWatchBody) Close() error {
	return w.rc.Close()
}

func (w *tolerantWatchBody) filterEvent(raw json.RawMessage) []byte {
	var ev struct {
		Type   string          `json:"type"`
		Object json.RawMessage `json:"object"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		return appendNewline(raw)
	}

	switch watch.EventType(ev.Type) {
	case watch.Bookmark:
		if hasInitialEventsEndAnnotation(ev.Object) {
			w.initialEventsEnded = true
		}
		return appendNewline(raw)
	case watch.Error:
		return appendNewline(raw)
	case watch.Added, watch.Modified, watch.Deleted:
		gvk := w.info.gvk
		_, _, err := w.decoder.Decode(ev.Object, &gvk, w.info.newObj())
		if err == nil {
			return appendNewline(raw)
		}
		meta := extractPartialMeta(ev.Object)
		w.logger.Error(err, "skipping undecodable object in watch stream",
			"eventType", ev.Type,
			"kind", w.info.gvk.Kind,
			"namespace", meta.Namespace,
			"name", meta.Name,
			"uid", meta.UID,
			"resourceVersion", meta.ResourceVersion,
		)
		if watch.EventType(ev.Type) == watch.Deleted && meta.Name != "" {
			return marshalMinimalDeletedEvent(w.info.gvk, meta)
		}
		if w.initialEventsEnded && meta.ResourceVersion != "" {
			return marshalBookmarkEvent(w.info.gvk, meta.ResourceVersion)
		}
		return nil
	default:
		return appendNewline(raw)
	}
}

type partialMeta struct {
	Namespace       string            `json:"namespace,omitempty"`
	Name            string            `json:"name,omitempty"`
	UID             string            `json:"uid,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty"`
	Annotations     map[string]string `json:"annotations,omitempty"`
}

func extractPartialMeta(raw json.RawMessage) partialMeta {
	var wrapper struct {
		Metadata partialMeta `json:"metadata"`
	}
	_ = json.Unmarshal(raw, &wrapper)
	return wrapper.Metadata
}

func hasInitialEventsEndAnnotation(raw json.RawMessage) bool {
	return extractPartialMeta(raw).Annotations[metav1.InitialEventsAnnotationKey] == "true"
}

func marshalMinimalDeletedEvent(gvk schema.GroupVersionKind, meta partialMeta) []byte {
	type minimalMetadata struct {
		Name            string `json:"name"`
		Namespace       string `json:"namespace,omitempty"`
		UID             string `json:"uid,omitempty"`
		ResourceVersion string `json:"resourceVersion,omitempty"`
	}
	type minimalObject struct {
		APIVersion string          `json:"apiVersion"`
		Kind       string          `json:"kind"`
		Metadata   minimalMetadata `json:"metadata"`
	}
	type watchEvent struct {
		Type   string        `json:"type"`
		Object minimalObject `json:"object"`
	}
	b, err := json.Marshal(watchEvent{
		Type: string(watch.Deleted),
		Object: minimalObject{
			APIVersion: gvk.GroupVersion().String(),
			Kind:       gvk.Kind,
			Metadata: minimalMetadata{
				Name:            meta.Name,
				Namespace:       meta.Namespace,
				UID:             meta.UID,
				ResourceVersion: meta.ResourceVersion,
			},
		},
	})
	if err != nil {
		return nil
	}
	return appendNewline(b)
}

func marshalBookmarkEvent(gvk schema.GroupVersionKind, resourceVersion string) []byte {
	type bookmarkMetadata struct {
		ResourceVersion string `json:"resourceVersion"`
	}
	type bookmarkObject struct {
		APIVersion string           `json:"apiVersion"`
		Kind       string           `json:"kind"`
		Metadata   bookmarkMetadata `json:"metadata"`
	}
	type watchEvent struct {
		Type   string         `json:"type"`
		Object bookmarkObject `json:"object"`
	}
	b, err := json.Marshal(watchEvent{
		Type: string(watch.Bookmark),
		Object: bookmarkObject{
			APIVersion: gvk.GroupVersion().String(),
			Kind:       gvk.Kind,
			Metadata: bookmarkMetadata{
				ResourceVersion: resourceVersion,
			},
		},
	})
	if err != nil {
		return nil
	}
	return appendNewline(b)
}

func appendNewline(b []byte) []byte {
	return append(b, '\n')
}

func matchRayV1Collection(path string) (rayResourceInfo, bool) {
	prefix := "/apis/" + rayv1.GroupVersion.String() + "/"
	_, after, ok := strings.Cut(path, prefix)
	if !ok {
		return rayResourceInfo{}, false
	}
	restPath := strings.TrimSuffix(after, "/")
	if restPath == "" {
		return rayResourceInfo{}, false
	}
	parts := strings.Split(restPath, "/")
	switch len(parts) {
	case 1:
		info, ok := rayV1CollectionResources[parts[0]]
		return info, ok
	case 3:
		if parts[0] != "namespaces" || parts[1] == "" {
			return rayResourceInfo{}, false
		}
		info, ok := rayV1CollectionResources[parts[2]]
		return info, ok
	default:
		return rayResourceInfo{}, false
	}
}

func shouldSkipAccept(header http.Header) bool {
	for _, val := range header.Values("Accept") {
		if strings.Contains(val, "PartialObjectMetadata") || strings.Contains(val, "Table") {
			return true
		}
	}
	return false
}

func isJSONResponse(header http.Header) bool {
	mediaType, _, err := mime.ParseMediaType(header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return false
	}
	ce := strings.TrimSpace(header.Get("Content-Encoding"))
	return ce == "" || strings.EqualFold(ce, "identity")
}

func parseBoolQuery(q url.Values, key string) bool {
	v := q.Get(key)
	if v == "" {
		return false
	}
	b, err := strconv.ParseBool(v)
	return err == nil && b
}
