// Package s3 is
/*
Copyright 2024 by the kuberay authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package s3

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

func TestTrim(t *testing.T) {
	tmpRayRoot := utils.GetTmpRayRoot()
	absoluteLogPathName := fmt.Sprintf(" %s/test/LLogs/events/aa/a.txt  ", tmpRayRoot)
	logdir := fmt.Sprintf("%s/test/lLogs/", tmpRayRoot)

	absoluteLogPathName = strings.TrimSpace(absoluteLogPathName)
	absoluteLogPathName = filepath.Clean(absoluteLogPathName)

	logdir = strings.TrimSpace(logdir)
	logdir = filepath.Clean(logdir)

	relativePath := strings.TrimPrefix(absoluteLogPathName, logdir+"/")
	// relativePath := strings.TrimPrefix(absoluteLogPathName, logdir)
	// Split relative path into subdir and filename
	subdir, filename := filepath.Split(relativePath)
	testPathJoin := path.Join("aa./b/c/d", "e")
	t.Logf("file [%s] logdir [%s] subdir %s filename %s", absoluteLogPathName,
		logdir, subdir, filename)
	t.Logf("testPathJoin [%s]", testPathJoin)
}

func TestWalk(t *testing.T) {
	watchPath := fmt.Sprintf("%s/test/LLogs/", utils.GetTmpRayRoot())
	if err := filepath.Walk(watchPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			logrus.Errorf("Walk path error %v", err)
			return err // Return error
		}
		// Check if it's a file
		if !info.IsDir() {
			logrus.Infof("Find new file %s", path) // Log file path
		}
		return nil
	}); err != nil {
		t.Logf("Walk %s: %v", watchPath, err)
	}
}

type recordedS3Request struct {
	method        string
	path          string
	query         string
	expectedOwner string
	hasOwnerHdr   bool
}

type stubS3Server struct {
	server   *httptest.Server
	mu       sync.Mutex
	requests []recordedS3Request
	handler  func(http.ResponseWriter, *http.Request)
}

func newStubS3Server(t *testing.T, handler func(http.ResponseWriter, *http.Request)) *stubS3Server {
	t.Helper()
	stub := &stubS3Server{handler: handler}
	stub.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		vals, hasOwner := r.Header["X-Amz-Expected-Bucket-Owner"]
		owner := ""
		if len(vals) > 0 {
			owner = vals[0]
		}
		stub.mu.Lock()
		stub.requests = append(stub.requests, recordedS3Request{
			method:        r.Method,
			path:          r.URL.Path,
			query:         r.URL.RawQuery,
			expectedOwner: owner,
			hasOwnerHdr:   hasOwner,
		})
		stub.mu.Unlock()
		stub.handler(w, r)
	}))
	t.Cleanup(stub.server.Close)
	return stub
}

func (s *stubS3Server) recorded() []recordedS3Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]recordedS3Request, len(s.requests))
	copy(out, s.requests)
	return out
}

func (s *stubS3Server) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = nil
}

func writeS3Error(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<Error><Code>%s</Code><Message>%s</Message></Error>`, code, message)
}

func newTestConfig(endpoint, bucket, expectedOwner string) *config {
	return &config{
		S3ForcePathStyle:      new(true),
		DisableSSL:            new(true),
		S3Endpoint:            endpoint,
		S3Bucket:              bucket,
		S3Region:              "us-east-1",
		S3ExpectedBucketOwner: expectedOwner,
		AccessKeyID:           "test-access-key",
		SecretAccessKey:       "test-secret-key",
	}
}

func clearS3Env(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"AWS_ACCESS_KEY_ID",
		"AWS_SECRET_ACCESS_KEY",
		"AWS_SESSION_TOKEN",
		"S3_BUCKET",
		"S3_ENDPOINT",
		"S3_REGION",
		"S3FORCE_PATH_STYLE",
		"S3DISABLE_SSL",
		"S3_EXPECTED_BUCKET_OWNER",
	} {
		t.Setenv(key, "")
	}
}

func TestConfigPopulateFromEnvAndJSON(t *testing.T) {
	t.Run("reads env vars and trims bucket and owner", func(t *testing.T) {
		clearS3Env(t)
		t.Setenv("AWS_ACCESS_KEY_ID", "test-access-key")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret-key")
		t.Setenv("AWS_SESSION_TOKEN", "test-session")
		t.Setenv("S3_BUCKET", "  my-bucket  ")
		t.Setenv("S3_ENDPOINT", "http://127.0.0.1:9000")
		t.Setenv("S3_REGION", "us-west-2")
		t.Setenv("S3FORCE_PATH_STYLE", "true")
		t.Setenv("S3DISABLE_SSL", "true")
		t.Setenv("S3_EXPECTED_BUCKET_OWNER", "  111111111111  ")

		var cfg config
		cfg.complete(&types.RayCollectorConfig{RootDir: "root"}, nil)
		assert.Equal(t, "test-access-key", cfg.AccessKeyID)
		assert.Equal(t, "test-secret-key", cfg.SecretAccessKey)
		assert.Equal(t, "test-session", cfg.SessionToken)
		assert.Equal(t, "my-bucket", cfg.S3Bucket)
		assert.Equal(t, "http://127.0.0.1:9000", cfg.S3Endpoint)
		assert.Equal(t, "us-west-2", cfg.S3Region)
		require.NotNil(t, cfg.S3ForcePathStyle)
		assert.True(t, *cfg.S3ForcePathStyle)
		require.NotNil(t, cfg.DisableSSL)
		assert.True(t, *cfg.DisableSSL)
		assert.Equal(t, "111111111111", cfg.S3ExpectedBucketOwner)
	})

	t.Run("JSON overrides env vars and trims bucket and owner", func(t *testing.T) {
		clearS3Env(t)
		t.Setenv("S3_BUCKET", "env-bucket")
		t.Setenv("S3_EXPECTED_BUCKET_OWNER", "111111111111")

		var cfg config
		cfg.completeHSConfig(&types.RayHistoryServerConfig{RootDir: "hs-root"}, map[string]any{
			"s3Bucket":              "  json-bucket  ",
			"s3Endpoint":            "http://127.0.0.1:9001",
			"s3Region":              "eu-west-1",
			"s3ForcePathStyle":      "false",
			"s3DisableSSL":          "true",
			"s3ExpectedBucketOwner": "  222222222222  ",
		})
		assert.Equal(t, "hs-root", cfg.RootDir)
		assert.Equal(t, "json-bucket", cfg.S3Bucket)
		assert.Equal(t, "http://127.0.0.1:9001", cfg.S3Endpoint)
		assert.Equal(t, "eu-west-1", cfg.S3Region)
		require.NotNil(t, cfg.S3ForcePathStyle)
		assert.False(t, *cfg.S3ForcePathStyle)
		require.NotNil(t, cfg.DisableSSL)
		assert.True(t, *cfg.DisableSSL)
		assert.Equal(t, "222222222222", cfg.S3ExpectedBucketOwner)
	})

	t.Run("non-empty JSON without s3Bucket keeps env bucket", func(t *testing.T) {
		clearS3Env(t)
		t.Setenv("S3_BUCKET", "env-bucket")
		t.Setenv("S3_EXPECTED_BUCKET_OWNER", "111111111111")

		var cfg config
		cfg.complete(&types.RayCollectorConfig{}, map[string]any{
			"s3Region": "us-east-1",
		})
		assert.Equal(t, "env-bucket", cfg.S3Bucket)
		assert.Equal(t, "111111111111", cfg.S3ExpectedBucketOwner)
		assert.Equal(t, "us-east-1", cfg.S3Region)
	})

	t.Run("non-string JSON values do not panic", func(t *testing.T) {
		clearS3Env(t)
		t.Setenv("S3_BUCKET", "env-bucket")

		var cfg config
		require.NotPanics(t, func() {
			cfg.complete(&types.RayCollectorConfig{}, map[string]any{
				"s3Bucket":              123,
				"s3Endpoint":            true,
				"s3Region":              []string{"us-east-1"},
				"s3ForcePathStyle":      true,
				"s3DisableSSL":          false,
				"s3ExpectedBucketOwner": 111111111111,
			})
		})
		assert.Equal(t, "env-bucket", cfg.S3Bucket)
		assert.Empty(t, cfg.S3Endpoint)
		assert.Empty(t, cfg.S3Region)
		assert.Nil(t, cfg.S3ForcePathStyle)
		assert.Nil(t, cfg.DisableSSL)
		assert.Empty(t, cfg.S3ExpectedBucketOwner)
	})
}

func TestNewRequiresBucket(t *testing.T) {
	calls := 0
	stub := newStubS3Server(t, func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusOK)
	})

	for _, tc := range []struct {
		name   string
		envVal string
		json   map[string]any
	}{
		{name: "unset env"},
		{name: "whitespace env", envVal: "   \t  "},
		{name: "missing from JSON", json: map[string]any{"s3Endpoint": stub.server.URL, "s3Region": "us-east-1"}},
		{name: "empty in JSON", envVal: "ignored", json: map[string]any{"s3Bucket": "   ", "s3Endpoint": stub.server.URL, "s3Region": "us-east-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearS3Env(t)
			t.Setenv("S3_ENDPOINT", stub.server.URL)
			t.Setenv("S3_REGION", "us-east-1")
			if tc.envVal != "" {
				t.Setenv("S3_BUCKET", tc.envVal)
			}

			if tc.json == nil {
				_, err := New(newTestConfig(stub.server.URL, strings.TrimSpace(tc.envVal), ""))
				require.ErrorContains(t, err, "missing required S3 bucket")
			}

			_, err := NewReader(&types.RayHistoryServerConfig{}, tc.json)
			require.ErrorContains(t, err, "missing required S3 bucket")

			_, err = NewWriter(&types.RayCollectorConfig{}, tc.json)
			require.ErrorContains(t, err, "missing required S3 bucket")
		})
	}
	assert.Zero(t, calls)
}

func TestNewBucketChecksAndOwnership(t *testing.T) {
	t.Run("HeadBucket 200 succeeds without CreateBucket", func(t *testing.T) {
		stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && r.URL.Path == "/my-bucket" {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
		})

		h, err := New(newTestConfig(stub.server.URL, "my-bucket", ""))
		require.NoError(t, err)
		require.NotNil(t, h)

		reqs := stub.recorded()
		require.Len(t, reqs, 1)
		assert.Equal(t, http.MethodHead, reqs[0].method)
		assert.False(t, reqs[0].hasOwnerHdr)
	})

	for _, status := range []int{
		http.StatusForbidden,
		http.StatusMovedPermanently,
		http.StatusBadRequest,
		http.StatusInternalServerError,
	} {
		t.Run(fmt.Sprintf("HeadBucket %d fails without CreateBucket", status), func(t *testing.T) {
			stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead && r.URL.Path == "/my-bucket" {
					w.WriteHeader(status)
					return
				}
				t.Errorf("unexpected %s %s request after HeadBucket %d", r.Method, r.URL.Path, status)
				w.WriteHeader(http.StatusInternalServerError)
			})

			_, err := New(newTestConfig(stub.server.URL, "my-bucket", ""))
			require.ErrorContains(t, err, "failed to check bucket my-bucket")

			reqs := stub.recorded()
			require.NotEmpty(t, reqs)
			for _, req := range reqs {
				assert.Equal(t, http.MethodHead, req.method)
			}
		})
	}

	t.Run("HeadBucket 404 then CreateBucket 200 succeeds", func(t *testing.T) {
		stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		})

		h, err := New(newTestConfig(stub.server.URL, "my-bucket", ""))
		require.NoError(t, err)
		require.NotNil(t, h)

		reqs := stub.recorded()
		require.Len(t, reqs, 2)
		assert.Equal(t, http.MethodHead, reqs[0].method)
		assert.Equal(t, http.MethodPut, reqs[1].method)
		assert.False(t, reqs[0].hasOwnerHdr)
	})

	t.Run("HeadBucket 404 then CreateBucket BucketAlreadyOwnedByYou succeeds", func(t *testing.T) {
		stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				writeS3Error(w, http.StatusConflict, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it.")
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		})

		h, err := New(newTestConfig(stub.server.URL, "my-bucket", ""))
		require.NoError(t, err)
		require.NotNil(t, h)
	})

	t.Run("HeadBucket 404 then CreateBucket BucketAlreadyExists fails", func(t *testing.T) {
		stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				writeS3Error(w, http.StatusConflict, "BucketAlreadyExists", "The requested bucket name is not available.")
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		})

		_, err := New(newTestConfig(stub.server.URL, "my-bucket", ""))
		require.ErrorContains(t, err, "failed to create bucket my-bucket")
		require.ErrorContains(t, err, "BucketAlreadyExists")
	})

	t.Run("HeadBucket 404 then CreateBucket AccessDenied fails", func(t *testing.T) {
		stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				writeS3Error(w, http.StatusForbidden, "AccessDenied", "Access Denied")
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		})

		_, err := New(newTestConfig(stub.server.URL, "my-bucket", ""))
		require.ErrorContains(t, err, "failed to create bucket my-bucket")
		require.ErrorContains(t, err, "AccessDenied")
	})

	t.Run("ExpectedBucketOwner mismatch on initial HeadBucket fails without CreateBucket", func(t *testing.T) {
		stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && r.Header.Get("X-Amz-Expected-Bucket-Owner") != "666666666666" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			t.Errorf("unexpected %s %s request", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
		})

		_, err := New(newTestConfig(stub.server.URL, "my-bucket", "111111111111"))
		require.ErrorContains(t, err, "failed to check bucket my-bucket")

		reqs := stub.recorded()
		require.Len(t, reqs, 1)
		assert.Equal(t, http.MethodHead, reqs[0].method)
		assert.True(t, reqs[0].hasOwnerHdr)
		assert.Equal(t, "111111111111", reqs[0].expectedOwner)
	})

	for _, tc := range []struct {
		name              string
		createStatus      int
		createCode        string
		verifyHeadStatus  int
		expectedErrSubstr string
	}{
		{
			name:             "post-create verify succeeds after CreateBucket 200",
			createStatus:     http.StatusOK,
			verifyHeadStatus: http.StatusOK,
		},
		{
			name:             "post-create verify succeeds after BucketAlreadyOwnedByYou",
			createStatus:     http.StatusConflict,
			createCode:       "BucketAlreadyOwnedByYou",
			verifyHeadStatus: http.StatusOK,
		},
		{
			name:              "post-create verify fails on 403",
			createStatus:      http.StatusOK,
			verifyHeadStatus:  http.StatusForbidden,
			expectedErrSubstr: "failed to verify bucket my-bucket ownership",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headCount := 0
			stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodHead:
					headCount++
					if headCount == 1 {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.WriteHeader(tc.verifyHeadStatus)
				case http.MethodPut:
					if tc.createCode != "" {
						writeS3Error(w, tc.createStatus, tc.createCode, tc.createCode)
						return
					}
					w.WriteHeader(tc.createStatus)
				default:
					w.WriteHeader(http.StatusInternalServerError)
				}
			})

			h, err := New(newTestConfig(stub.server.URL, "my-bucket", "111111111111"))
			if tc.expectedErrSubstr != "" {
				require.ErrorContains(t, err, tc.expectedErrSubstr)
			} else {
				require.NoError(t, err)
				assert.Equal(t, "111111111111", h.S3ExpectedBucketOwner)
			}

			reqs := stub.recorded()
			require.Len(t, reqs, 3)
			assert.Equal(t, http.MethodHead, reqs[0].method)
			assert.Equal(t, "111111111111", reqs[0].expectedOwner)
			assert.Equal(t, http.MethodPut, reqs[1].method)
			assert.Equal(t, http.MethodHead, reqs[2].method)
			assert.Equal(t, "111111111111", reqs[2].expectedOwner)
		})
	}
}

func TestDataPlaneExpectedBucketOwner(t *testing.T) {
	const (
		bucket = "my-bucket"
		owner  = "111111111111"
		meta   = "root/cluster-metadata/raycluster/ns_cluster/session_2026-12-22_12-00-00_000000_1"
	)

	listXML := func(keys ...string) string {
		var b strings.Builder
		b.WriteString(`<ListBucketResult><IsTruncated>false</IsTruncated>`)
		for _, k := range keys {
			fmt.Fprintf(&b, `<Contents><Key>%s</Key></Contents>`, k)
		}
		b.WriteString(`</ListBucketResult>`)
		return b.String()
	}

	newHandler := func(t *testing.T, expectedOwner string, handler func(http.ResponseWriter, *http.Request)) (*RayLogsHandler, *stubS3Server) {
		t.Helper()
		stub := newStubS3Server(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead && r.URL.Path == "/"+bucket {
				w.WriteHeader(http.StatusOK)
				return
			}
			handler(w, r)
		})
		cfg := newTestConfig(stub.server.URL, bucket, expectedOwner)
		cfg.RootDir = "root"
		h, err := New(cfg)
		require.NoError(t, err)
		stub.reset()
		return h, stub
	}

	t.Run("sends header on all object and list operations", func(t *testing.T) {
		getAttempts := 0
		h, stub := newHandler(t, owner, func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/"+bucket+"/"):
				w.WriteHeader(http.StatusNotFound)
			case r.Method == http.MethodPut:
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodGet && r.URL.Path == "/"+bucket && strings.Contains(r.URL.RawQuery, "list-type=2"):
				w.Header().Set("Content-Type", "application/xml")
				if strings.Contains(r.URL.Query().Get("prefix"), "cluster-metadata") {
					_, _ = io.WriteString(w, listXML(meta))
					return
				}
				_, _ = io.WriteString(w, listXML("root/prefix/file.log"))
			case r.Method == http.MethodGet && r.URL.Path == "/"+bucket+"/root/prefix/file.log":
				getAttempts++
				if getAttempts == 1 {
					writeS3Error(w, http.StatusNotFound, "NoSuchKey", "not found")
					return
				}
				_, _ = io.WriteString(w, "recovered-data")
			default:
				t.Errorf("unexpected request: %s %s?%s", r.Method, r.URL.Path, r.URL.RawQuery)
				w.WriteHeader(http.StatusInternalServerError)
			}
		})

		require.NoError(t, h.CreateDirectory("root/dir"))
		require.NoError(t, h.WriteFile("root/dir/out.log", strings.NewReader("hello")))
		assert.Equal(t, []string{"file.log"}, h.ListFiles("prefix", ""))
		clusters := h.List()
		require.Len(t, clusters, 1)
		assert.Equal(t, "cluster", clusters[0].Name)

		reader := h.GetContent("prefix", "file.log")
		require.NotNil(t, reader)
		data, err := io.ReadAll(reader)
		require.NoError(t, err)
		assert.Equal(t, "recovered-data", string(data))
		assert.Equal(t, 2, getAttempts)

		reqs := stub.recorded()
		// HeadObject + PutObject (CreateDirectory), PutObject (WriteFile),
		// ListObjectsV2 (ListFiles), ListObjectsV2 (List),
		// GetObject + ListObjectsV2 + GetObject (GetContent retry).
		require.Len(t, reqs, 8)
		for _, req := range reqs {
			assert.True(t, req.hasOwnerHdr, "missing header on %s %s?%s", req.method, req.path, req.query)
			assert.Equal(t, owner, req.expectedOwner, "wrong header on %s %s?%s", req.method, req.path, req.query)
		}
	})

	t.Run("omits header when unconfigured", func(t *testing.T) {
		h, stub := newHandler(t, "", func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/"+bucket+"/"):
				w.WriteHeader(http.StatusNotFound)
			case r.Method == http.MethodPut:
				w.WriteHeader(http.StatusOK)
			case r.Method == http.MethodGet && r.URL.Path == "/"+bucket:
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, listXML(meta))
			case r.Method == http.MethodGet && r.URL.Path == "/"+bucket+"/root/prefix/file.log":
				_, _ = io.WriteString(w, "ok")
			default:
				w.WriteHeader(http.StatusInternalServerError)
			}
		})

		require.NoError(t, h.CreateDirectory("root/dir"))
		require.NoError(t, h.WriteFile("root/dir/out.log", strings.NewReader("hello")))
		_ = h.ListFiles("prefix", "")
		_ = h.List()
		reader := h.GetContent("prefix", "file.log")
		require.NotNil(t, reader)

		for _, req := range stub.recorded() {
			assert.False(t, req.hasOwnerHdr, "unexpected header on %s %s?%s", req.method, req.path, req.query)
		}
	})

	t.Run("fails cleanly on 403 owner mismatch", func(t *testing.T) {
		h, stub := newHandler(t, owner, func(w http.ResponseWriter, _ *http.Request) {
			writeS3Error(w, http.StatusForbidden, "AccessDenied", "Access Denied")
		})

		require.ErrorContains(t, h.CreateDirectory("root/dir"), "AccessDenied")
		require.ErrorContains(t, h.WriteFile("root/dir/out.log", strings.NewReader("hello")), "AccessDenied")
		assert.Empty(t, h.ListFiles("prefix", ""))
		assert.Empty(t, h.List())
		assert.Nil(t, h.GetContent("prefix", "file.log"))

		for _, req := range stub.recorded() {
			assert.Equal(t, owner, req.expectedOwner)
		}
	})
}
