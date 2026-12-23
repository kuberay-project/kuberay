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
	checks  atomic.Int32
	reads   atomic.Int32
	blockAt int32
	block   chan struct{}
	started chan struct{}
	fail    bool
}

func (r *refreshReader) ListFiles(_ string, dir string) []string {
	switch dir {
	case testClusterInfo().SessionName:
		if r.checks.Add(1) == r.blockAt {
			close(r.started)
			<-r.block
		}
		if r.fail {
			return nil // An unavailable listing looks empty to StorageReader.
		}
		return []string{"node/"}
	case testClusterInfo().SessionName + "/node/node_events/":
		return []string{"node-2026-04-22-10-123.jsonl"}
	}
	return nil
}

func (r *refreshReader) GetContent(_, _ string) io.Reader {
	r.reads.Add(1)
	return strings.NewReader(`{"eventType":"NODE_DEFINITION_EVENT","nodeDefinitionEvent":{"nodeId":"YWJjZA=="}}`)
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

	reader.fail = true
	expireLivenessThrottle(t, loader)
	loader.Revalidate(key)
	loader.Wait()
	require.EqualValues(t, 2, reader.checks.Load())
	after, ok := loader.GetSnapshot(key)
	require.True(t, ok)
	require.Same(t, before, after)

	reader.fail = false
	reader.blockAt = 3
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
	require.EqualValues(t, 3, reader.checks.Load())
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

func TestStorageOnlyReloadKeepsSnapshotOnMissingFiles(t *testing.T) {
	reader := &refreshReader{}
	loader := newTestLoader(t, NewStorageOnlySessionProcessor(reader, time.Minute), loaderTestConfig{})
	_, err := loader.LoadSession(t.Context(), testClusterInfo())
	require.NoError(t, err)
	before, ok := loader.GetSnapshot(testClusterSessionKey())
	require.True(t, ok)
	reader.fail = true
	_, err = loader.Reload(t.Context(), testClusterInfo())
	require.ErrorContains(t, err, "missing previously loaded")
	after, ok := loader.GetSnapshot(testClusterSessionKey())
	require.True(t, ok)
	require.Same(t, before, after)
}
