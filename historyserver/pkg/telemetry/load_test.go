package telemetry

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/storage"
)

func TestLoadSummary(t *testing.T) {
	var output bytes.Buffer
	oldOut, oldFormatter := logrus.StandardLogger().Out, logrus.StandardLogger().Formatter
	logrus.SetOutput(&output)
	logrus.SetFormatter(&logrus.JSONFormatter{})
	t.Cleanup(func() { logrus.SetOutput(oldOut); logrus.SetFormatter(oldFormatter) })
	before := testutil.ToFloat64(Events.WithLabelValues("unsupported"))
	l := New()
	l.Event("FUTURE_EVENT", false)
	l.Event("FUTURE_EVENT", false)
	l.Phase("list", time.Now().Add(-time.Second))
	l.SnapshotSize(123)
	l.Finish("example/session", "failure", false)
	lines := bytes.Split(bytes.TrimSpace(output.Bytes()), []byte("\n"))
	require.Len(t, lines, 2)
	var summary map[string]any
	require.NoError(t, json.Unmarshal(lines[1], &summary))
	assert.Equal(t, "failure", summary["outcome"])
	assert.InDelta(t, 2, summary["unsupported_by_type"].(map[string]any)["FUTURE_EVENT"], 0)
	assert.InDelta(t, 123, summary["snapshot_bytes"], 0)
	assert.GreaterOrEqual(t, summary["list_seconds"].(float64), 1.0)
	assert.InDelta(t, before+2, testutil.ToFloat64(Events.WithLabelValues("unsupported")), 0)
}

func TestFinishWithoutLoad(t *testing.T) {
	var l *Load
	assert.NotPanics(t, func() { l.Finish("example/session", "success", false) })
}

type testReader struct{ storage.StorageReader }

func (testReader) GetContent(string, string) io.Reader { return strings.NewReader("event bytes") }
func (testReader) ListFiles(string, string) []string   { return []string{"events.jsonl"} }

func TestReaderAccounting(t *testing.T) {
	l := New()
	r := Reader(testReader{}, l)
	assert.Equal(t, []string{"events.jsonl"}, r.ListFiles("", ""))
	data, err := io.ReadAll(r.GetContent("", "events.jsonl"))
	require.NoError(t, err)
	assert.Equal(t, "event bytes", string(data))
	assert.Equal(t, int64(11), l.bytes)
	assert.Equal(t, int64(1), l.objects)
	assert.Positive(t, l.phases["list"])
	assert.Positive(t, l.phases["fetch_read"])
}
