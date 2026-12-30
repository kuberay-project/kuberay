package rayjobsubmitter

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newLogServer sends each message to the client and then closes the connection with the given status.
func newLogServer(t *testing.T, messages []string, status websocket.StatusCode) *httptest.Server {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = c.CloseNow() }()
		for _, message := range messages {
			if err := c.Write(r.Context(), websocket.MessageText, []byte(message)); err != nil {
				return
			}
		}
		_ = c.Close(status, "")
	}))
	t.Cleanup(server.Close)
	return server
}

func TestTailJobLogs(t *testing.T) {
	tests := []struct {
		name     string
		messages []string
	}{
		{
			name:     "short lines",
			messages: []string{"hello\n", "world\n"},
		},
		{
			name:     "a line longer than the default read limit of the websocket library",
			messages: []string{"before\n", strings.Repeat("x", 40000) + "\n", "after\n"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server := newLogServer(t, tc.messages, websocket.StatusNormalClosure)

			var out bytes.Buffer
			require.NoError(t, TailJobLogs(server.URL, "test-job", "", &out))

			assert.Equal(t, strings.Join(tc.messages, "")+"SUCC -- Job 'test-job' succeeded\n", out.String())
		})
	}
}

func TestTailJobLogsUnexpectedClose(t *testing.T) {
	server := newLogServer(t, []string{"hello\n"}, websocket.StatusInternalError)

	var out bytes.Buffer
	err := TailJobLogs(server.URL, "test-job", "", &out)
	assert.Equal(t, websocket.StatusInternalError, websocket.CloseStatus(err))
	assert.Equal(t, "hello\n", out.String())
}
