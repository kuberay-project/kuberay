package s3

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type httpClientFunc func(*http.Request) (*http.Response, error)

func (f httpClientFunc) Do(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestClient(t *testing.T, c *config, do httpClientFunc) *s3.Client {
	t.Helper()
	c.AccessKeyID = "test"
	c.SecretAccessKey = "test"
	client, err := createS3Client(context.Background(), c)
	require.NoError(t, err)

	options := client.Options()
	options.HTTPClient = do
	return s3.New(options)
}

func response(req *http.Request, status int) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}
}

func TestCreateBucketLocationConstraint(t *testing.T) {
	tests := []struct {
		name       string
		region     string
		headStatus int
		want       string
	}{
		{name: "missing bucket outside us-east-1", region: "us-west-2", headStatus: http.StatusNotFound, want: "<LocationConstraint>us-west-2</LocationConstraint>"},
		{name: "head bucket forbidden outside us-east-1", region: "us-west-2", headStatus: http.StatusForbidden, want: "<LocationConstraint>us-west-2</LocationConstraint>"},
		{name: "missing bucket in us-east-1", region: "us-east-1", headStatus: http.StatusNotFound},
		{name: "head bucket forbidden in us-east-1", region: "us-east-1", headStatus: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body string
			created := false
			client := newTestClient(t, &config{S3Region: tt.region}, func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodHead {
					return response(req, tt.headStatus), nil
				}
				created = true
				if req.Body != nil {
					data, err := io.ReadAll(req.Body)
					if err != nil {
						return nil, err
					}
					body = string(data)
				}
				return response(req, http.StatusOK), nil
			})

			require.NoError(t, createBucketIfNotExists(client, "bucket"))
			assert.True(t, created)
			if tt.want == "" {
				assert.NotContains(t, body, "LocationConstraint")
			} else {
				assert.Contains(t, body, tt.want)
			}
		})
	}
}

func TestCreateS3ClientScheme(t *testing.T) {
	tests := []struct {
		name       string
		endpoint   string
		disableSSL *bool
		want       string
	}{
		{name: "AWS endpoint defaults to HTTPS", want: "https"},
		{name: "AWS endpoint with SSL disabled", disableSSL: new(true), want: "http"},
		{name: "bare endpoint defaults to HTTPS", endpoint: "minio:9000", want: "https"},
		{name: "bare endpoint with SSL disabled", endpoint: "minio:9000", disableSSL: new(true), want: "http"},
		{name: "explicit HTTPS wins over SSL disabled", endpoint: "https://minio:9000", disableSSL: new(true), want: "https"},
		{name: "explicit HTTP wins over SSL enabled", endpoint: "http://minio:9000", disableSSL: new(false), want: "http"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var scheme string
			client := newTestClient(t, &config{
				S3Region:         "us-west-2",
				S3Endpoint:       tt.endpoint,
				DisableSSL:       tt.disableSSL,
				S3ForcePathStyle: new(true),
			}, func(req *http.Request) (*http.Response, error) {
				scheme = req.URL.Scheme
				return response(req, http.StatusOK), nil
			})

			_, err := client.HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: new("bucket")})
			require.NoError(t, err)
			assert.Equal(t, tt.want, scheme)
		})
	}
}
