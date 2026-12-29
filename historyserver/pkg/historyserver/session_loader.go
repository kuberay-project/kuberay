package historyserver

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"time"
	"weak"

	"github.com/hashicorp/golang-lru/v2/expirable"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

const (
	// DefaultSessionProcessTimeout caps how long cold-load for a single session can run.
	DefaultSessionProcessTimeout = 2 * time.Minute
	// DefaultSessionCacheSize is the LRU capacity for dead-session snapshots.
	DefaultSessionCacheSize = 100
	// DefaultSessionCacheTTL is how long a dead-session snapshot stays cached after last access.
	// 0 disables expiry.
	DefaultSessionCacheTTL time.Duration = 0
	// DefaultSessionCacheMaxMemory bounds the memory held by cached dead-session
	// snapshots, as a Kubernetes quantity. "0" disables the bound.
	//
	// This is a soft bound on the idle resident cache, not a hard cap on process memory.
	// Real usage can exceed it in three ways:
	//   - add-then-evict: cache momentarily holds oldTotal + newEntry
	//   - one large session: a single snapshot bigger than the whole budget is kept
	//   - decoded copies: in-flight requests hold a decoded *SessionSnapshot outside the
	//     budget; concurrent requests for one session share a single copy
	DefaultSessionCacheMaxMemory = "2Gi"

	// livenessCheckInterval throttles how often Revalidate asks Kubernetes
	// whether the RayCluster behind a running-built snapshot is gone.
	livenessCheckInterval = 30 * time.Second
	// livenessCheckTimeout bounds Revalidate's Kubernetes GET. It stays below
	// livenessCheckInterval so two checks never overlap.
	livenessCheckTimeout = 10 * time.Second
)

// ParseSessionCacheMaxMemory converts a Kubernetes quantity into a
// byte count.
func ParseSessionCacheMaxMemory(s string) (int, error) {
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return 0, fmt.Errorf("%q is not a valid resource quantity: %w", s, err)
	}
	if q.Sign() < 0 {
		return 0, fmt.Errorf("%q cannot be negative", s)
	}
	if q.CmpInt64(math.MaxInt) > 0 {
		return 0, fmt.Errorf("%q exceeds the maximum of %d bytes", s, math.MaxInt)
	}
	return int(q.Value()), nil
}

// processor is an interface to enable mocking SessionProcessor in tests.
type processor interface {
	ProcessSession(ctx context.Context, info utils.ClusterInfo) (SessionStatus, *eventserver.SessionSnapshot, error)
	IsDead(ctx context.Context, info utils.ClusterInfo) (bool, error)
}

// A processor can opt into storage checks independently of RayCluster liveness.
type storageRefresher interface {
	refreshInterval() time.Duration
	readStorageSnapshot(context.Context, utils.ClusterInfo, *eventserver.SessionSnapshot, bool) (*eventserver.SessionSnapshot, error)
}

// cacheEntry holds the snapshot as JSON bytes plus a weak reference to its decoded form.
type cacheEntry struct {
	encoded []byte
	mu      sync.Mutex // one decode at a time per entry
	decoded weak.Pointer[eventserver.SessionSnapshot]

	// info is kept so Revalidate can reload the session in the background.
	info utils.ClusterInfo
	// livenessMu guards the state of background checks.
	livenessMu sync.Mutex
	refreshing bool
	// needsRevalidation marks a snapshot taken while the RayCluster CR still existed,
	// so the collector may upload more data. Revalidate reloads it once the cluster
	// is gone and then clears it via markFinal, which ends revalidation.
	needsRevalidation bool
	// lastLivenessCheck throttles Kubernetes or storage checks.
	lastLivenessCheck time.Time
	// seenDead is set after one NotFound; a second consecutive one triggers the reload.
	seenDead bool
}

// SessionLoader caches dead-session snapshots in a size-bounded LRU with optional
// TTL expiry and triggers session processing on cache miss. Concurrent callers
// for the same session are coalesced via singleflight.
type SessionLoader struct {
	processor processor
	cache     *expirable.LRU[string, *cacheEntry]
	maxBytes  int
	// mu guards the byte-budget read-modify-write and every Remove, so a
	// concurrent renewTTL cannot resurrect a removed entry.
	mu             sync.Mutex
	sf             singleflight.Group
	serverCtx      context.Context
	processTimeout time.Duration
	// wg tracks background liveness checks and reloads started by Revalidate.
	wg sync.WaitGroup
}

// NewSessionLoader wires a SessionLoader.
func NewSessionLoader(serverCtx context.Context, p processor, processTimeout time.Duration, cacheSize, cacheMaxBytes int, cacheTTL time.Duration) *SessionLoader {
	return &SessionLoader{
		processor:      p,
		cache:          expirable.NewLRU[string, *cacheEntry](cacheSize, nil, cacheTTL),
		maxBytes:       cacheMaxBytes,
		serverCtx:      serverCtx,
		processTimeout: processTimeout,
	}
}

// GetSnapshot returns the decoded snapshot. It is shared by concurrent callers
// and must be treated as read-only.
func (s *SessionLoader) GetSnapshot(clusterSessionKey string) (*eventserver.SessionSnapshot, bool) {
	snap, entry := s.getSnapshot(clusterSessionKey)
	return snap, entry != nil
}

// Return the entry that owns the decoded snapshot so a reload can check it
// is still current before publishing its result.
func (s *SessionLoader) getSnapshot(clusterSessionKey string) (*eventserver.SessionSnapshot, *cacheEntry) {
	entry, ok := s.cache.Get(clusterSessionKey)
	if !ok {
		return nil, nil
	}
	s.renewTTL(clusterSessionKey)
	snap, ok := s.decodeSnapshot(clusterSessionKey, entry)
	if !ok {
		return nil, nil
	}
	return snap, entry
}

func (s *SessionLoader) decodeSnapshot(clusterSessionKey string, entry *cacheEntry) (*eventserver.SessionSnapshot, bool) {
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if snap := entry.decoded.Value(); snap != nil {
		return snap, true
	}
	snap := new(eventserver.SessionSnapshot)
	if err := json.Unmarshal(entry.encoded, snap); err != nil {
		// A corrupt entry should be impossible since we encoded it ourselves.
		// If it ever happens, report a miss so it can be re-processed.
		logrus.Errorf("Dropping corrupt cache entry for session %q: %v", clusterSessionKey, err)
		s.mu.Lock()
		if current, ok := s.cache.Peek(clusterSessionKey); ok && current == entry {
			s.cache.Remove(clusterSessionKey)
		}
		s.mu.Unlock()
		return nil, false
	}
	// freed by GC once no request holds snap, the next caller decodes again
	entry.decoded = weak.Make(snap)
	return snap, true
}

// renewTTL extends ExpiresAt for a cache hit.
//
// Must not re-insert after a concurrent byte eviction.
func (s *SessionLoader) renewTTL(clusterSessionKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.cache.Peek(clusterSessionKey); ok {
		s.cache.Add(clusterSessionKey, v)
	}
}

// LoadSession blocks until a dead session is processed and cached or an
// unrecoverable error is observed. Concurrent LoadSession and Reload calls for
// the same session share one load.
func (s *SessionLoader) LoadSession(ctx context.Context, info utils.ClusterInfo) (live bool, err error) {
	return s.load(ctx, info, false)
}

// Reload is LoadSession that ignores any cached snapshot. The old snapshot keeps
// serving until the new one replaces it, so readers never see a miss. Concurrent
// LoadSession and Reload calls for the same session share one load, including
// any retry needed after a concurrent storage refresh.
func (s *SessionLoader) Reload(ctx context.Context, info utils.ClusterInfo) (live bool, err error) {
	return s.load(ctx, info, true)
}

// Revalidate is called on dashboard requests. Storage-only sessions check for
// new data while in use. Other sessions reload once after RayCluster deletion.
func (s *SessionLoader) Revalidate(clusterSessionKey string) {
	// Peek: a liveness check must not count as a use for LRU ordering.
	entry, ok := s.cache.Peek(clusterSessionKey)
	if !ok {
		return
	}
	if p, ok := s.processor.(storageRefresher); ok && p.refreshInterval() > 0 {
		s.refreshFromStorage(clusterSessionKey, entry, p)
		return
	}

	entry.livenessMu.Lock()
	due := entry.needsRevalidation && time.Since(entry.lastLivenessCheck) >= livenessCheckInterval
	if due {
		entry.lastLivenessCheck = time.Now()
	}
	entry.livenessMu.Unlock()
	if !due {
		return
	}

	s.wg.Go(func() {
		checkCtx, cancel := context.WithTimeout(s.serverCtx, livenessCheckTimeout)
		dead, err := s.processor.IsDead(checkCtx, entry.info)
		cancel()
		if err != nil {
			// Keep seenDead value so a transient failure does not restart the grace period.
			logrus.Warnf("Failed to check cluster state for session %q: %v", clusterSessionKey, err)
			return
		}

		// Reload only on the second consecutive NotFound.
		// By default, Kubernetes sends SIGKILL 30 seconds after a pod receives SIGTERM
		// (terminationGracePeriodSeconds). Waiting another livenessCheckInterval (30s)
		// lets the collector finish uploading to the object store (or be killed) before
		// we reload, so we are unlikely to load partial data.
		entry.livenessMu.Lock()
		secondSighting := dead && entry.seenDead
		entry.seenDead = dead
		entry.livenessMu.Unlock()
		if !secondSighting {
			return
		}

		// Reload is singleflight, so concurrent calls join a single in-flight call.
		// On failure the stale entry keeps seenDead set, so the next interval retries.
		if _, err := s.Reload(s.serverCtx, entry.info); err != nil {
			logrus.Warnf("Background reload of session %q failed, keeping stale snapshot: %v", clusterSessionKey, err)
			return
		}
		s.markFinal(clusterSessionKey)
		logrus.Infof("Reloaded session %q after its RayCluster was deleted", clusterSessionKey)
	})
}

// Refresh on demand, never on a timer per cached session. Keep serving the
// previous snapshot while storage is slow or unavailable. A manual reload must
// always read the files, even if a background check finds no changes.
func (s *SessionLoader) refreshFromStorage(key string, entry *cacheEntry, p storageRefresher) {
	entry.livenessMu.Lock()
	if entry.refreshing || time.Since(entry.lastLivenessCheck) < p.refreshInterval() || s.serverCtx.Err() != nil {
		entry.livenessMu.Unlock()
		return
	}
	entry.refreshing = true
	entry.livenessMu.Unlock()

	s.wg.Go(func() {
		defer func() {
			entry.livenessMu.Lock()
			entry.refreshing = false
			entry.lastLivenessCheck = time.Now()
			entry.livenessMu.Unlock()
		}()
		previous, ok := s.decodeSnapshot(key, entry)
		if !ok {
			return
		}
		ctx, cancel := context.WithTimeout(s.serverCtx, s.processTimeout)
		defer cancel()
		next, err := p.readStorageSnapshot(ctx, entry.info, previous, false)
		if err == nil && next != previous && ctx.Err() == nil {
			_, err = s.storeSnapshot(key, next, &cacheEntry{info: entry.info}, entry)
		}
		if err != nil && s.serverCtx.Err() == nil {
			logrus.Warnf("Storage refresh for %q failed, keeping previous snapshot: %v", key, err)
		}
	})
}

// markFinal ends revalidation for the entry. Revalidate calls it after reloading
// on the second NotFound sighting, when the collector can no longer be uploading.
func (s *SessionLoader) markFinal(clusterSessionKey string) {
	entry, ok := s.cache.Peek(clusterSessionKey)
	if !ok {
		return
	}
	entry.livenessMu.Lock()
	entry.needsRevalidation = false
	entry.livenessMu.Unlock()
}

// Wait blocks until background reloads finish. Call at shutdown after
// canceling serverCtx.
func (s *SessionLoader) Wait() {
	s.wg.Wait()
}

func (s *SessionLoader) load(ctx context.Context, info utils.ClusterInfo, force bool) (live bool, err error) {
	// Fast pre-flight: skip singleflight entirely if ctx is already dead.
	if err := ctx.Err(); err != nil {
		return false, err
	}

	clusterSessionKey := utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
	if !force {
		if _, ok := s.cache.Get(clusterSessionKey); ok {
			return false, nil
		}
	}

	// TODO(jiangjiawei1103): No graceful drain on shutdown. When the pod receives
	// SIGTERM, serverCtx is canceled immediately, causing any in-flight cold-load
	// requests to return ctx.Err() and clients to receive HTTP 500.
	ch := s.sf.DoChan(clusterSessionKey, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(s.serverCtx, s.processTimeout)
		defer cancel()
		return s.doLoadSession(loadCtx, info, clusterSessionKey, force)
	})

	select {
	case <-ctx.Done():
		// Release the caller; the singleflight winner keeps running and its
		// result will be cached for the next caller for this session.
		//
		// Do NOT sf.Forget(clusterSessionKey) here: a racing new call would kick off a second
		// processor execution in parallel with the still-running one.
		return false, ctx.Err()
	case result := <-ch:
		if result.Err != nil {
			return false, result.Err
		}
		live, _ := result.Val.(bool)
		return live, nil
	}
}

// doLoadSession is the singleflight body invoked by load.
// live is true when the cluster is still alive.
func (s *SessionLoader) doLoadSession(ctx context.Context, info utils.ClusterInfo, clusterSessionKey string, force bool) (live bool, err error) {
	if !force {
		if _, ok := s.cache.Get(clusterSessionKey); ok {
			return false, nil
		}
	}

	if p, ok := s.processor.(storageRefresher); force && ok && p.refreshInterval() > 0 {
		return false, s.reloadFromStorage(ctx, clusterSessionKey, info, p)
	}

	status, snap, err := s.processor.ProcessSession(ctx, info)
	if err != nil {
		return false, err
	}

	switch status {
	case SessionStatusProcessed, SessionStatusProcessedRunning:
		if snap == nil {
			return false, fmt.Errorf("unexpected nil snapshot for session status %v", status)
		}
		// A snapshot of a running cluster may still grow, so mark it for Revalidate on
		// later requests. A forced reload also keeps the old entry's flag: the CR may
		// be gone while the collector is still uploading, and only Revalidate knows
		// when enough time has passed to call the snapshot final.
		needsRevalidation := status == SessionStatusProcessedRunning
		seenDead := false
		if old, ok := s.cache.Peek(clusterSessionKey); ok && force {
			old.livenessMu.Lock()
			needsRevalidation = needsRevalidation || old.needsRevalidation
			old.livenessMu.Unlock()
			// ProcessSession just saw the CR gone, so this counts as the first
			// sighting and Revalidate reloads after one more interval instead of two.
			seenDead = needsRevalidation && status == SessionStatusProcessed
		}
		if err := s.putSnapshot(clusterSessionKey, snap, info, needsRevalidation, seenDead); err != nil {
			return false, err
		}
		return false, nil

	case SessionStatusLive:
		return true, nil

	default:
		// The zero-value guard prevents an uninitialized status from being silently
		// treated as Live or Processed.
		return false, fmt.Errorf("unexpected session status %v", status)
	}
}

func (s *SessionLoader) reloadFromStorage(ctx context.Context, key string, info utils.ClusterInfo, p storageRefresher) error {
	for {
		previous, entry := s.getSnapshot(key)
		next, err := p.readStorageSnapshot(ctx, info, previous, true)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		stored, err := s.storeSnapshot(key, next, &cacheEntry{info: info}, entry)
		if err != nil || stored {
			return err
		}
		// A background refresh won the race. Force a new read against its
		// file list so a partial listing cannot overwrite the newer snapshot.
		// If the entry was evicted, the retry loads it from scratch.
	}
}

// putSnapshot encodes a snapshot and caches the bytes.
//
// Use JSON, not gob since snapshots have map[string]any CustomFields and gob requires
// registering concrete types and fails to round-trip the arbitrary nested values reliably.
func (s *SessionLoader) putSnapshot(clusterSessionKey string, snap *eventserver.SessionSnapshot, info utils.ClusterInfo, needsRevalidation, seenDead bool) error {
	_, err := s.storeSnapshot(clusterSessionKey, snap, &cacheEntry{
		info:              info,
		needsRevalidation: needsRevalidation,
		seenDead:          seenDead,
	}, nil)
	return err
}

// If expected is set, return false without writing if it was replaced or evicted.
func (s *SessionLoader) storeSnapshot(clusterSessionKey string, snap *eventserver.SessionSnapshot, entry, expected *cacheEntry) (bool, error) {
	encoded, err := json.Marshal(snap)
	if err != nil {
		logrus.Errorf("Failed to encode snapshot for session %q: %v", clusterSessionKey, err)
		return false, fmt.Errorf("encode snapshot for session %q: %w", clusterSessionKey, err)
	}

	entry.encoded = encoded
	entry.decoded = weak.Make(snap)
	entry.lastLivenessCheck = time.Now()

	s.mu.Lock()
	defer s.mu.Unlock()
	if expected != nil {
		if current, ok := s.cache.Peek(clusterSessionKey); !ok || current != expected {
			return false, nil
		}
	}
	s.cache.Add(clusterSessionKey, entry)
	s.evictToByteBudget()
	return true, nil
}

// evictToByteBudget evicts LRU entries until the total cached bytes < maxBytes.
func (s *SessionLoader) evictToByteBudget() {
	if s.maxBytes <= 0 {
		return
	}
	// Recompute after each removal: RemoveOldest may drop TTL-expired entries that totalBytes skips.
	for s.totalBytes() > s.maxBytes && s.cache.Len() > 1 {
		if _, _, ok := s.cache.RemoveOldest(); !ok {
			logrus.Errorf("byte-budget eviction stalled: RemoveOldest failed with %d entries, %d bytes (budget %d)",
				s.cache.Len(), s.totalBytes(), s.maxBytes)
			break
		}
	}
	if total := s.totalBytes(); total > s.maxBytes {
		if s.cache.Len() == 1 {
			logrus.Warnf("single cached snapshot exceeds byte budget (%d > %d bytes); keeping it", total, s.maxBytes)
		} else {
			logrus.Errorf("cache still over byte budget after eviction (%d > %d bytes, %d entries)",
				total, s.maxBytes, s.cache.Len())
		}
	}
}

// totalBytes sums the encoded size of every cached entry.
func (s *SessionLoader) totalBytes() int {
	total := 0
	for _, entry := range s.cache.Values() {
		total += len(entry.encoded)
	}
	return total
}
