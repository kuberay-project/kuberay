package eventserver

import (
	"context"
	"fmt"
	"reflect"
	"regexp"
	"slices"

	"github.com/ray-project/kuberay/historyserver/pkg/eventserver/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

// SessionSnapshot is the in-memory representation of an archived session's processed
// event state. It is cached and shared across requests, so treat it as
// immutable and clone a field before modifying it.
type SessionSnapshot struct {
	SessionKey string `json:"sessionKey"`

	// Storage-only replay records the input paths. Keep them in the encoded
	// cache entry so they survive GC and count against the same memory budget.
	RayEventFiles []string `json:"rayEventFiles,omitempty"`

	Tasks            []types.Task                `json:"tasks"`
	Actors           map[string]types.Actor      `json:"actors"`
	Jobs             map[string]types.Job        `json:"jobs"`
	Nodes            map[string]types.Node       `json:"nodes"`
	LogEventsByJobID map[string][]types.LogEvent `json:"logEventsByJobId"`
}

// The collector publishes each rotation under a new timestamped key. Older
// collectors may replace an hourly file, so always reread those archives.
var rotatedEventFile = regexp.MustCompile(`-\d{4}-\d{2}-\d{2}-\d{2}-\d+\.jsonl(\.gz)?$`)

// ReadStorageSnapshot uses only StorageReader. A new handler is used on every
// pass so a failed read never mutates the snapshot being served. A forced
// reload rereads even immutable files but still checks for missing inputs.
func (h *EventHandler) ReadStorageSnapshot(ctx context.Context, info utils.ClusterInfo, previous *SessionSnapshot, force bool) (*SessionSnapshot, error) {
	files, logsComplete, err := h.listSessionEvents(ctx, info)
	if err != nil {
		return nil, err
	}
	// Compare sorted keys without changing the order of ingestion (jobs before nodes).
	keys := slices.Clone(files)
	slices.Sort(keys)
	logs := h.getLogEventsByJobID(utils.BuildClusterSessionKey(info.Name, info.Namespace, info.SessionName))
	if previous != nil {
		unchanged, err := unchangedRotations(previous.RayEventFiles, keys)
		if err != nil {
			return nil, err
		}
		if !logsComplete {
			logs = previous.LogEventsByJobID
		} else {
			// A listing may silently omit a file. Allow a normal trim to
			// MaxEventsPerJob and keep updating other jobs independently.
			for jobID, old := range previous.LogEventsByJobID {
				if len(logs[jobID]) < min(len(old), types.MaxEventsPerJob) {
					logs[jobID] = old
				}
			}
		}
		if unchanged && !force {
			if reflect.DeepEqual(logs, previous.LogEventsByJobID) {
				return previous, nil
			}
			// Only /events changed. Reuse the immutable task and actor maps.
			snap := *previous
			snap.LogEventsByJobID = logs
			return &snap, nil
		}
	}
	// A cold load can still serve readable files. Once cached, reject a
	// failed decode rather than replace good data with a partial snapshot.
	opts := eventReadOptions{requireAllReads: true, rejectDecodeErrors: previous != nil}
	if err := h.readRayEvents(ctx, info, files, opts); err != nil {
		return nil, err
	}
	snap := h.buildSnapshot(info, logs)
	snap.RayEventFiles = keys
	return snap, nil
}

// An append-only archive may gain files but should never lose an existing
// rotation. A partial listing can omit one node even while another adds files.
func unchangedRotations(previous, current []string) (bool, error) {
	unchanged := len(previous) == len(current)
	i := 0
	for _, file := range previous {
		for i < len(current) && current[i] < file {
			i++
		}
		if i == len(current) || current[i] != file {
			return false, fmt.Errorf("archive listing missing previously loaded event file %q", file)
		}
		if unchanged && !rotatedEventFile.MatchString(file) {
			unchanged = false
		}
		i++
	}
	return unchanged, nil
}

// BuildSnapshot builds a SessionSnapshot from the handler's per-session state.
func (h *EventHandler) BuildSnapshot(session utils.ClusterInfo) *SessionSnapshot {
	return h.buildSnapshot(session, h.getLogEventsByJobID(utils.BuildClusterSessionKey(session.Name, session.Namespace, session.SessionName)))
}

func (h *EventHandler) buildSnapshot(session utils.ClusterInfo, logs map[string][]types.LogEvent) *SessionSnapshot {
	clusterSessionKey := utils.BuildClusterSessionKey(session.Name, session.Namespace, session.SessionName)
	return &SessionSnapshot{
		SessionKey:       clusterSessionKey,
		Tasks:            h.getTasks(clusterSessionKey),
		Actors:           h.getActorsMap(clusterSessionKey),
		Jobs:             h.getJobsMap(clusterSessionKey),
		Nodes:            h.getNodeMap(clusterSessionKey),
		LogEventsByJobID: logs,
	}
}
