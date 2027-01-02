package historyserver

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

type refreshReader struct {
	mockStorageReader
	checks       atomic.Int32
	reads        atomic.Int32
	blockAt      int32
	blockReadAt  int32
	block        chan struct{}
	started      chan struct{}
	emptyThrough int32
	secondFile   bool
}

func (r *refreshReader) ListFiles(_ string, dir string) []string {
	switch dir {
	case testClusterInfo().SessionName:
		check := r.checks.Add(1)
		if check == r.blockAt {
			close(r.started)
			<-r.block
		}
		if check <= r.emptyThrough {
			return nil // An unavailable listing looks empty to StorageReader.
		}
		return []string{"node/"}
	case testClusterInfo().SessionName + "/node/node_events/":
		if r.secondFile {
			return []string{"node-2026-04-22-10-123.jsonl", "node-2026-04-22-10-456.jsonl"}
		}
		return []string{"node-2026-04-22-10-123.jsonl"}
	}
	return nil
}

func (r *refreshReader) GetContent(_, file string) io.Reader {
	if r.reads.Add(1) == r.blockReadAt {
		close(r.started)
		<-r.block
	}
	if strings.HasSuffix(file, "-456.jsonl") {
		return strings.NewReader(`{"eventType":"NODE_DEFINITION_EVENT","nodeDefinitionEvent":{"nodeId":"ZWZnaA=="}}`)
	}
	return strings.NewReader(`{"eventType":"NODE_DEFINITION_EVENT","nodeDefinitionEvent":{"nodeId":"YWJjZA=="}}`)
}

func TestDefaultLoadRetriesEmptySessionListing(t *testing.T) {
	for _, tc := range []struct {
		name         string
		emptyThrough int32
		wantNodes    int
	}{
		{"first listing fails", 1, 1},
		{"empty session", 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &refreshReader{emptyThrough: tc.emptyThrough}
			processor := NewSessionProcessor(reader, newFakeK8sClient(t, nil), false)
			loader := newTestLoader(t, processor, loaderTestConfig{})
			_, err := loader.LoadSession(t.Context(), testClusterInfo())
			require.NoError(t, err)
			snap, ok := loader.GetSnapshot(testClusterSessionKey())
			require.True(t, ok)
			require.Len(t, snap.Nodes, tc.wantNodes)
			require.EqualValues(t, 2, reader.checks.Load())
		})
	}
}

func TestStorageOnlyRefreshThrottlesAndRetries(t *testing.T) {
	reader := &refreshReader{}
	p := NewStorageOnlySessionProcessor(reader, time.Hour)
	loader := newTestLoader(t, p, loaderTestConfig{})
	info := testClusterInfo()
	key := utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
	live, err := loader.LoadSession(t.Context(), info)
	require.NoError(t, err)
	require.False(t, live)
	before, ok := loader.GetSnapshot(key)
	require.True(t, ok)
	require.Len(t, before.Nodes, 1)
	loader.Revalidate(key)
	loader.Wait()
	require.EqualValues(t, 1, reader.checks.Load())

	reader.emptyThrough = 3
	expireLivenessThrottle(t, loader)
	loader.Revalidate(key)
	loader.Wait()
	require.EqualValues(t, 3, reader.checks.Load())
	after, ok := loader.GetSnapshot(key)
	require.True(t, ok)
	require.Same(t, before, after)

	reader.blockAt = 4
	reader.started, reader.block = make(chan struct{}), make(chan struct{})
	expireLivenessThrottle(t, loader)
	loader.Revalidate(key)
	select {
	case <-reader.started:
	case <-time.After(3 * time.Second):
		close(reader.block)
		t.Fatal("background storage check did not start")
	}
	for range 10 {
		loader.Revalidate(key)
	}
	during, ok := loader.GetSnapshot(key)
	close(reader.block)
	loader.Wait()
	reader.block = nil
	require.True(t, ok)
	require.Same(t, before, during)
	require.EqualValues(t, 4, reader.checks.Load())
	require.EqualValues(t, 1, reader.reads.Load(), "unchanged rotations should not be downloaded again")

	_, err = loader.Reload(context.Background(), info)
	require.NoError(t, err)
	require.EqualValues(t, 2, reader.reads.Load(), "explicit reload bypasses the change check")
}

func TestStorageRefreshDiscardsOutdatedResult(t *testing.T) {
	for _, operation := range []string{"evict", "reload"} {
		t.Run(operation, func(t *testing.T) {
			reader := &refreshReader{blockAt: 1, started: make(chan struct{}), block: make(chan struct{})}
			loader := newTestLoader(t, NewStorageOnlySessionProcessor(reader, time.Minute), loaderTestConfig{cacheSize: 1})
			info := testClusterInfo()
			key := utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
			require.NoError(t, loader.putSnapshot(key, testSnapshot(key), info, false, false))
			expireLivenessThrottle(t, loader)
			loader.Revalidate(key)
			finish := sync.OnceFunc(func() {
				close(reader.block)
				loader.Wait()
			})
			t.Cleanup(finish)
			select {
			case <-reader.started:
			case <-time.After(3 * time.Second):
				t.Fatal("background storage check did not start")
			}

			if operation == "evict" {
				info.Name = "other"
				key = utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName)
				require.NoError(t, loader.putSnapshot(key, testSnapshot(key), info, false, false))
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				_, err := loader.Reload(ctx, info)
				require.NoError(t, err)
			}
			want, ok := loader.cache.Peek(key)
			require.True(t, ok)
			finish()
			got, ok := loader.cache.Peek(key)
			require.True(t, ok)
			require.Same(t, want, got)
		})
	}
}

func TestStorageReloadRetriesAfterBackgroundRefresh(t *testing.T) {
	for _, tc := range []string{"complete", "missing new file"} {
		t.Run(tc, func(t *testing.T) {
			reader := &refreshReader{blockReadAt: 2, started: make(chan struct{}), block: make(chan struct{})}
			loader := newTestLoader(t, NewStorageOnlySessionProcessor(reader, time.Minute), loaderTestConfig{})
			info, key := testClusterInfo(), testClusterSessionKey()
			_, err := loader.LoadSession(t.Context(), info)
			require.NoError(t, err)
			expireLivenessThrottle(t, loader)

			// Pause the forced read after it listed only the first file.
			resume := sync.OnceFunc(func() { close(reader.block) })
			t.Cleanup(resume)
			done := make(chan error, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			go func() {
				_, err := loader.Reload(ctx, info)
				done <- err
			}()
			select {
			case <-reader.started:
			case <-ctx.Done():
				t.Fatal("manual reload did not start")
			}
			reader.secondFile = true
			loader.Revalidate(key)
			loader.Wait()
			refreshed, ok := loader.GetSnapshot(key)
			require.True(t, ok)
			require.Len(t, refreshed.Nodes, 2)

			reads := reader.reads.Load()
			reader.secondFile = tc == "complete"
			resume()
			err = <-done
			got, ok := loader.GetSnapshot(key)
			require.True(t, ok)
			require.Len(t, got.Nodes, 2)
			if tc == "complete" {
				require.NoError(t, err)
				require.EqualValues(t, 2, reader.reads.Load()-reads, "the retry must force a reread of both files")
			} else {
				require.ErrorContains(t, err, "missing previously loaded")
				require.Same(t, refreshed, got)
			}
		})
	}
}

func TestStorageOnlyReloadKeepsSnapshotOnMissingFiles(t *testing.T) {
	reader := &refreshReader{}
	loader := newTestLoader(t, NewStorageOnlySessionProcessor(reader, time.Minute), loaderTestConfig{})
	_, err := loader.LoadSession(t.Context(), testClusterInfo())
	require.NoError(t, err)
	before, ok := loader.GetSnapshot(testClusterSessionKey())
	require.True(t, ok)
	reader.emptyThrough = 3
	_, err = loader.Reload(t.Context(), testClusterInfo())
	require.ErrorContains(t, err, "missing previously loaded")
	after, ok := loader.GetSnapshot(testClusterSessionKey())
	require.True(t, ok)
	require.Same(t, before, after)
}
