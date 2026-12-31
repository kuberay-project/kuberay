// Package telemetry records bounded-cardinality session load measurements.
package telemetry

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"

	"github.com/ray-project/kuberay/historyserver/pkg/storage"
)

var (
	Duration  = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "historyserver_session_load_seconds", Help: "Session load latency.", Buckets: []float64{.1, 1, 5, 15, 30, 60, 120, 300, 600}}, []string{"outcome"})
	Bytes     = prometheus.NewCounter(prometheus.CounterOpts{Name: "historyserver_bytes_read_total", Help: "Source event bytes read."})
	Objects   = prometheus.NewCounter(prometheus.CounterOpts{Name: "historyserver_objects_read_total", Help: "Source objects opened."})
	Events    = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "historyserver_events_processed_total", Help: "Events seen by type."}, []string{"type"})
	Hits      = prometheus.NewCounter(prometheus.CounterOpts{Name: "historyserver_cache_hits_total", Help: "Session cache hits."})
	Misses    = prometheus.NewCounter(prometheus.CounterOpts{Name: "historyserver_cache_misses_total", Help: "Session cache misses."})
	Evictions = prometheus.NewCounter(prometheus.CounterOpts{Name: "historyserver_cache_evictions_total", Help: "Session cache removals, including expiry."})
	InFlight  = prometheus.NewGauge(prometheus.GaugeOpts{Name: "historyserver_in_flight_loads", Help: "Session loads in progress."})
)

func init() {
	prometheus.MustRegister(Duration, Bytes, Objects, Events, Hits, Misses, Evictions, InFlight)
}

type contextKey struct{}

// Load is shared by the loader, processor, and reader for one load attempt.
type Load struct {
	mu                            sync.Mutex
	started                       time.Time
	phases                        map[string]time.Duration
	events                        map[string]int
	unsupported                   map[string]int
	bytes, objects, snapshotBytes int64
}

func New() *Load {
	return &Load{started: time.Now(), phases: make(map[string]time.Duration), events: make(map[string]int), unsupported: make(map[string]int)}
}

func WithLoad(ctx context.Context, l *Load) context.Context {
	return context.WithValue(ctx, contextKey{}, l)
}
func FromContext(ctx context.Context) *Load { l, _ := ctx.Value(contextKey{}).(*Load); return l }

func (l *Load) Phase(name string, started time.Time) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.phases[name] += time.Since(started)
}

func (l *Load) SnapshotSize(n int) {
	if l != nil {
		l.mu.Lock()
		l.snapshotBytes = int64(n)
		l.mu.Unlock()
	}
}

// Event records known types individually and folds arbitrary input into one metric label.
// The summary retains original unsupported type names for diagnosis.
func (l *Load) Event(kind string, supported bool) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events[kind]++
	label := kind
	if !supported {
		label = "unsupported"
		l.unsupported[kind]++
		if l.unsupported[kind] == 1 {
			logrus.WithField("event_type", kind).Info("Unsupported event type; skipping")
		}
	}
	Events.WithLabelValues(label).Inc()
}

// Finish emits exactly one structured record for the attempt.
func (l *Load) Finish(session, outcome string, hit bool) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	elapsed := time.Since(l.started)
	Duration.WithLabelValues(outcome).Observe(elapsed.Seconds())
	fields := logrus.Fields{"session": session, "outcome": outcome, "duration_seconds": elapsed.Seconds(), "objects": l.objects, "bytes_read": l.bytes, "events_by_type": l.events, "unsupported_by_type": l.unsupported, "snapshot_bytes": l.snapshotBytes, "cache_hit": hit}
	for _, phase := range []string{"list", "fetch_read", "decode_process", "snapshot_build", "snapshot_encode", "cache_store"} {
		fields[phase+"_seconds"] = l.phases[phase].Seconds()
	}
	logrus.WithFields(fields).Info("Session load summary")
}

// Reader instruments existing storage operations without changing their contracts.
func Reader(r storage.StorageReader, l *Load) storage.StorageReader {
	if l == nil {
		return r
	}
	return &reader{StorageReader: r, load: l}
}

type reader struct {
	storage.StorageReader
	load *Load
}

func (r *reader) ListFiles(prefix, dir string) []string {
	start := time.Now()
	defer r.load.Phase("list", start)
	return r.StorageReader.ListFiles(prefix, dir)
}

func (r *reader) GetContent(prefix, file string) io.Reader {
	start := time.Now()
	defer r.load.Phase("fetch_read", start)
	body := r.StorageReader.GetContent(prefix, file)
	if body == nil {
		return nil
	}
	r.load.mu.Lock()
	r.load.objects++
	r.load.mu.Unlock()
	Objects.Inc()
	return &countReader{Reader: body, load: r.load}
}

type countReader struct {
	io.Reader
	load *Load
}

func (r *countReader) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := r.Reader.Read(p)
	r.load.Phase("fetch_read", start)
	r.load.mu.Lock()
	r.load.bytes += int64(n)
	r.load.mu.Unlock()
	Bytes.Add(float64(n))
	return n, err
}

func (r *countReader) Close() error {
	if c, ok := r.Reader.(io.Closer); ok {
		return c.Close()
	}
	return nil
}
