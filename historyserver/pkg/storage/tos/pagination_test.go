package tos

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/volcengine/ve-tos-golang-sdk/v2/tos"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func TestListingGivesEveryPageAFullRequestDeadline(t *testing.T) {
	// Catch an archive losing all sessions merely because several healthy pages
	// together consume one request's budget. Inspect the actual SDK HTTP boundary.
	client, err := tos.NewClientV2("https://tos-cn-beijing.ivolces.com", tos.WithRegion("cn-beijing"))
	require.NoError(t, err)
	defer client.Close()
	var deadlines []time.Time
	client.SetHTTPTransport(roundTripFunc(func(request *http.Request) (*http.Response, error) {
		deadline, ok := request.Context().Deadline()
		require.True(t, ok)
		deadlines = append(deadlines, deadline)
		body := `{"IsTruncated":true,"NextContinuationToken":"page-2"}`
		if len(deadlines) == 2 {
			body = `{"IsTruncated":false}`
		}
		return &http.Response{
			StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}},
			Body: io.NopCloser(strings.NewReader(body)), Request: request,
		}, nil
	}))
	r := &RayLogsHandler{client: client, bucket: "history-test", rootDir: "archive"}
	_, _, err = r.listObjects("archive/cluster-metadata/", "")
	require.NoError(t, err)
	require.Len(t, deadlines, 2)
	require.True(t, deadlines[1].After(deadlines[0]), "later pages must get a fresh request budget")
}
