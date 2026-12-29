package eventserver

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

func TestStorageSnapshotRefresh(t *testing.T) {
	const (
		root    = "session1/node1/"
		jobDir  = root + "job_events/01000000/"
		nodeDir = root + "node_events/"
		logDir  = root + "logs/events"
		chunks  = logDir + "/event_JOBS.log.chunks"
		first   = "node1-2026-12-08-18-100.jsonl"
		second  = "node1-2026-12-08-18-200.jsonl"
		legacy  = "node1-2026-12-08-18.jsonl"
		node    = `{"eventType":"NODE_DEFINITION_EVENT","nodeDefinitionEvent":{"nodeId":"YWJjZA=="}}`
	)
	info := utils.ClusterInfo{Name: "cluster", Namespace: "ns", SessionName: "session1"}
	reader := newLogEventMockReader()
	reader.addDir("session1", []string{"node1/"})
	reader.addDir(root+"job_events/", []string{"01000000/"})
	reader.addDir(jobDir, []string{first})
	reader.addFile(jobDir+first, `{"eventType":"DRIVER_JOB_DEFINITION_EVENT","driverJobDefinitionEvent":{"jobId":"AQAAAA=="}}`)
	reader.addDir(logDir, []string{"event_JOBS.log.chunks/"})
	reader.addDir(chunks, []string{"00000000000000000000"})
	reader.addFile(chunks+"/00000000000000000000", "")
	refresh := func(old *SessionSnapshot) (*SessionSnapshot, error) {
		return NewEventHandler(reader).ReadStorageSnapshot(t.Context(), info, old, false)
	}
	cold, err := refresh(nil)
	require.NoError(t, err)
	require.Len(t, cold.Jobs, 1)

	// A mutable zero-length chunk can be replaced even when no new key appears.
	reader.addFile(chunks+"/00000000000000000000", testJobEvent)
	logOnly, err := refresh(cold)
	require.NoError(t, err)
	require.Empty(t, cold.LogEventsByJobID)
	require.Len(t, logOnly.LogEventsByJobID["01000000"], 1)
	require.Equal(t, cold.Jobs, logOnly.Jobs)

	// Do not replace a usable snapshot when storage lists more than it can read.
	reader.addDir(nodeDir, []string{second})
	_, err = refresh(logOnly)
	require.ErrorContains(t, err, "read 1 of 2")
	reader.addFile(nodeDir+second, node)
	// The file count alone cannot detect a missing old key and a new key.
	reader.addDir(jobDir, nil)
	_, err = refresh(logOnly)
	require.ErrorContains(t, err, "missing previously loaded")
	reader.addDir(jobDir, []string{first})

	// A log upload failure should not stop independent node and job updates.
	reader.addDir(logDir, []string{"event_missing.log"})
	withNode, err := refresh(logOnly)
	require.NoError(t, err)
	require.Len(t, withNode.Nodes, 1)
	require.Equal(t, logOnly.LogEventsByJobID, withNode.LogEventsByJobID)
	require.Empty(t, logOnly.Nodes)
	reader.addDir(logDir, nil)
	incomplete, err := refresh(withNode)
	require.NoError(t, err)
	require.Same(t, withNode, incomplete)
	reader.addDir("session1", nil)
	_, err = refresh(withNode)
	require.Error(t, err)

	// Legacy collectors reuse hourly keys. The path alone cannot identify a version.
	reader.addDir("session1", []string{"node1/"})
	reader.addDir(nodeDir, []string{legacy})
	reader.addFile(nodeDir+legacy, node)
	old, err := refresh(nil)
	require.NoError(t, err)
	reader.addFile(nodeDir+legacy, strings.ReplaceAll(node, "YWJjZA==", "ZWZnaA=="))
	updated, err := refresh(old)
	require.NoError(t, err)
	require.NotEqual(t, old.Nodes, updated.Nodes)
}

func TestStorageRefreshRejectsTruncatedLegacyFile(t *testing.T) {
	const (
		dir  = "session1/node1/node_events/"
		file = "node1-2026-12-08-18"
		node = `{"eventType":"NODE_DEFINITION_EVENT","nodeDefinitionEvent":{"nodeId":"YWJjZA=="}}`
	)
	info := utils.ClusterInfo{Name: "cluster", Namespace: "ns", SessionName: "session1"}
	reader := newLogEventMockReader()
	reader.addDir("session1", []string{"node1/"})
	reader.addDir(dir, []string{file})
	reader.addFile(dir+file, "["+node+"]")
	before, err := NewEventHandler(reader).ReadStorageSnapshot(t.Context(), info, nil, false)
	require.NoError(t, err)
	require.Len(t, before.Nodes, 1)

	// A legacy hourly file can be overwritten under the same key.
	reader.addFile(dir+file, "["+node)
	for _, force := range []bool{false, true} {
		_, err = NewEventHandler(reader).ReadStorageSnapshot(t.Context(), info, before, force)
		require.ErrorContains(t, err, file)
	}
	// Without a cached snapshot, still serve any other readable files.
	const other = "node1-2026-12-08-19"
	reader.addDir(dir, []string{file, other})
	reader.addFile(dir+other, "["+node+"]")
	cold, err := NewEventHandler(reader).ReadStorageSnapshot(t.Context(), info, nil, false)
	require.NoError(t, err)
	require.Len(t, cold.Nodes, 1)
}

func TestStorageRefreshAcceptsLogRetention(t *testing.T) {
	const dir = "session1/node1/logs/events"
	info := utils.ClusterInfo{Name: "cluster", Namespace: "ns", SessionName: "session1"}
	reader := newLogEventMockReader()
	reader.addDir("session1", []string{"node1/"})
	reader.addDir(dir, []string{"event_JOBS.log"})
	var data strings.Builder
	appendEvent := func(i int) {
		fmt.Fprintf(&data, `{"event_id":"%08d","timestamp":"100","custom_fields":{"job_id":"01000000"}}`+"\n", i)
	}
	refresh := func(old *SessionSnapshot) *SessionSnapshot {
		t.Helper()
		reader.addFile(dir+"/event_JOBS.log", data.String())
		snap, err := NewEventHandler(reader).ReadStorageSnapshot(t.Context(), info, old, false)
		require.NoError(t, err)
		return snap
	}
	// The next upload makes JobEventMap trim the oldest events to its cap.
	limit := int(float64(types.MaxEventsPerJob) * 1.1)
	for i := range limit {
		appendEvent(i)
	}
	before := refresh(nil)
	require.Len(t, before.LogEventsByJobID["01000000"], limit)
	appendEvent(limit)
	after := refresh(before)
	events := after.LogEventsByJobID["01000000"]
	require.Len(t, events, types.MaxEventsPerJob)
	require.Equal(t, fmt.Sprintf("%08d", limit), events[len(events)-1].EventID)
	require.Same(t, after, refresh(after), "equal timestamps should not cause spurious refreshes")
}

func TestStorageRefreshMissingChunkWithSameEventCount(t *testing.T) {
	const (
		chunks   = "session1/node1/logs/events/event_JOBS.log.chunks"
		chunk    = chunks + "/00000000000000000000"
		nodeDir  = "session1/node2/node_events/"
		nodeFile = "node2-2026-12-08-18-200.jsonl"
	)
	info := utils.ClusterInfo{Name: "cluster", Namespace: "ns", SessionName: "session1"}
	reader := newLogEventMockReader()
	reader.addDir("session1", []string{"node1/"})
	reader.addDir("session1/node1/logs/events", []string{"event_JOBS.log.chunks/"})
	reader.addDir(chunks, []string{"00000000000000000000"})
	reader.addFile(chunk, testJobEvent)
	refresh := func(old *SessionSnapshot) *SessionSnapshot {
		t.Helper()
		snap, err := NewEventHandler(reader).ReadStorageSnapshot(t.Context(), info, old, false)
		require.NoError(t, err)
		return snap
	}
	before := refresh(nil)
	require.Len(t, before.LogEventsByJobID["01000000"], 1)

	// Another node adds one event for the same job while the old chunk is unreadable.
	delete(reader.files[mockClusterID], chunk)
	reader.addDir("session1", []string{"node1/", "node2/"})
	reader.addDir("session1/node2/logs/events", []string{"event_JOBS.log"})
	reader.addFile("session1/node2/logs/events/event_JOBS.log", `{"event_id":"new","timestamp":"1770635706","custom_fields":{"job_id":"01000000"}}`)
	reader.addDir(nodeDir, []string{nodeFile})
	reader.addFile(nodeDir+nodeFile, `{"eventType":"NODE_DEFINITION_EVENT","nodeDefinitionEvent":{"nodeId":"YWJjZA=="}}`)
	after := refresh(before)
	require.Len(t, after.Nodes, 1)
	require.Equal(t, before.LogEventsByJobID, after.LogEventsByJobID)

	reader.addFile(chunk, testJobEvent)
	require.Len(t, refresh(after).LogEventsByJobID["01000000"], 2)
}
