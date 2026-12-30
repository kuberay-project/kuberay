package rayjobsubmitter

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/coder/websocket"
)

const (
	logTailingEndpoint    = "/logs/tail"
	jobSubmissionEndpoint = "/api/jobs/" // the tailing "/" is required.
)

func JobSubmissionURL(address string) string {
	if !strings.HasPrefix(address, "http://") {
		address = "http://" + address
	}
	return address
}

func logTailingURL(address, submissionId string) (string, error) {
	address = strings.Replace(address, "http", "ws", 1)
	address, err := url.JoinPath(address, jobSubmissionEndpoint, submissionId, logTailingEndpoint)
	if err != nil {
		return "", err
	}
	return address, nil
}

func TailJobLogs(address, submissionId string, authToken string, out io.Writer) error {
	wsAddr, err := logTailingURL(address, submissionId)
	if err != nil {
		return err
	}

	var dialOptions *websocket.DialOptions
	if authToken != "" {
		dialOptions = &websocket.DialOptions{
			HTTPHeader: map[string][]string{
				"X-Ray-Authorization": {fmt.Sprintf("Bearer %s", authToken)},
			},
		}
	}

	c, _, err := websocket.Dial(context.Background(), wsAddr, dialOptions)
	if err != nil {
		return err
	}
	defer func() { _ = c.CloseNow() }()
	// Ray does not split a log line, so a message can be as long as the longest line. With the
	// default limit of 32768 bytes the tailing would fail, and so would every retry, because it
	// starts from the first line again. Messages are streamed to out, not held in memory.
	c.SetReadLimit(-1)
	for {
		_, msg, err := c.Reader(context.Background())
		if err != nil {
			if websocket.CloseStatus(err) == websocket.StatusNormalClosure {
				fmt.Fprintf(out, "SUCC -- Job '%s' succeeded\n", submissionId)
				return nil
			}
			return err
		}
		if _, err = io.Copy(out, msg); err != nil {
			return err
		}
	}
}
