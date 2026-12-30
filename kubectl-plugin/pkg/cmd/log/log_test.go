package log

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/cli-runtime/pkg/genericclioptions"
	"k8s.io/cli-runtime/pkg/genericiooptions"
	"k8s.io/cli-runtime/pkg/resource"
	k8s_fake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/rest/fake"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/client-go/tools/remotecommand"
	cmdtesting "k8s.io/kubectl/pkg/cmd/testing"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/kubectl/pkg/scheme"

	"github.com/ray-project/kuberay/kubectl-plugin/pkg/util"
	"github.com/ray-project/kuberay/kubectl-plugin/pkg/util/client"
)

// Mocked NewSPDYExecutor
var fakeNewSPDYExecutor = func(method string, url *url.URL, inputbuf *bytes.Buffer) (remotecommand.Executor, error) {
	return &fakeExecutor{method: method, url: url, buf: inputbuf}, nil
}

type fakeExecutor struct {
	url    *url.URL
	buf    *bytes.Buffer
	method string
}

// Stream is needed for implementing remotecommand.Execute
func (f *fakeExecutor) Stream(_ remotecommand.StreamOptions) error {
	return nil
}

// downloadRayLogFiles uses StreamWithContext so this is the real function that we are mocking
func (f *fakeExecutor) StreamWithContext(_ context.Context, options remotecommand.StreamOptions) error {
	_, err := io.Copy(options.Stdout, f.buf)
	return err
}

// createFakeTarFile creates the fake tar file that will be used for testing
func createFakeTarFile() (*bytes.Buffer, error) {
	// Create a buffer to hold the tar archive
	tarbuff := new(bytes.Buffer)

	// Create a tar writer
	tw := tar.NewWriter(tarbuff)

	// Define the files/directories to include
	files := []struct {
		ModTime time.Time
		Name    string
		Body    string
		IsDir   bool
		Mode    int64
	}{
		{time.Now(), "/", "", true, 0o755},
		{time.Now(), "file1.txt", "This is the content of file1.txt\n", false, 0o644},
		{time.Now(), "file2.txt", "Content of file2.txt inside subdir\n", false, 0o644},
	}

	// Add each file/directory to the tar archive
	for _, file := range files {
		hdr := &tar.Header{
			Name:    file.Name,
			Mode:    file.Mode,
			ModTime: file.ModTime,
			Size:    int64(len(file.Body)),
		}
		if file.IsDir {
			hdr.Typeflag = tar.TypeDir
		} else {
			hdr.Typeflag = tar.TypeReg
		}

		// Write the header
		if err := tw.WriteHeader(hdr); err != nil {
			return nil, err
		}

		// Write the file content (if not a directory)
		if !file.IsDir {
			if _, err := tw.Write([]byte(file.Body)); err != nil {
				return nil, err
			}
		}
	}

	// Close the tar writer
	if err := tw.Close(); err != nil {
		return nil, err
	}
	return tarbuff, nil
}

type FakeRemoteExecutor struct{}

func (dre *FakeRemoteExecutor) CreateExecutor(_ *rest.Config, url *url.URL) (remotecommand.Executor, error) {
	return fakeNewSPDYExecutor("GET", url, new(bytes.Buffer))
}

func TestRayClusterLogComplete(t *testing.T) {
	testStreams, _, _, _ := genericclioptions.NewTestIOStreams()
	cmdFactory := cmdutil.NewFactory(genericclioptions.NewConfigFlags(true))
	cmd := &cobra.Command{Use: "log"}
	cmd.Flags().StringP("namespace", "n", "", "")

	tests := []struct {
		name                 string
		nodeType             nodeTypeEnum
		expectedResourceType util.ResourceType
		expectedResourceName string
		args                 []string
		hasErr               bool
	}{
		{
			name:                 "valid request with RayCluster",
			expectedResourceType: util.RayCluster,
			expectedResourceName: "test-raycluster",
			args:                 []string{"test-raycluster"},
			hasErr:               false,
		},
		{
			name:                 "valid request with RayCluster",
			expectedResourceType: util.RayCluster,
			expectedResourceName: "test-raycluster",
			args:                 []string{"rayCluster/test-raycluster"},
			hasErr:               false,
		},
		{
			name:                 "valid request with RayService",
			expectedResourceType: util.RayService,
			expectedResourceName: "test-rayservice",
			args:                 []string{"rayservice/test-rayservice"},
			hasErr:               false,
		},
		{
			name:                 "valid request with RayJob",
			expectedResourceType: util.RayJob,
			expectedResourceName: "test-rayJob",
			args:                 []string{"rayJob/test-rayJob"},
			hasErr:               false,
		},
		{
			name:   "invalid args (no resource type)",
			args:   []string{"/test-resource"},
			hasErr: true,
		},
		{
			name:   "invalid args (no resource name)",
			args:   []string{"raycluster/"},
			hasErr: true,
		},
		{
			name:   "invalid args (invalid resource type)",
			args:   []string{"invalid-type/test-resource"},
			hasErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeClusterLogOptions := NewClusterLogOptions(cmdFactory, testStreams)
			fakeClusterLogOptions.nodeType = tc.nodeType
			err := fakeClusterLogOptions.Complete(cmd, tc.args)
			if tc.hasErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.expectedResourceType, fakeClusterLogOptions.ResourceType)
				assert.Equal(t, tc.expectedResourceName, fakeClusterLogOptions.ResourceName)
			}
		})
	}
}

func TestRayClusterLogValidate(t *testing.T) {
	testStreams, _, _, _ := genericclioptions.NewTestIOStreams()
	cmdFactory := cmdutil.NewFactory(genericclioptions.NewConfigFlags(true))

	tempDir := t.TempDir()
	tempFile, err := os.CreateTemp(tempDir, "temp-file")
	require.NoError(t, err)

	tests := []struct {
		name        string
		opts        *ClusterLogOptions
		expect      string
		expectError string
	}{
		{
			name: "Test validation when node type is `random-string`",
			opts: &ClusterLogOptions{
				cmdFactory:   cmdFactory,
				outputDir:    tempDir,
				ResourceName: "fake-cluster",
				nodeType:     "random-string",
				ioStreams:    &testStreams,
			},
			expectError: "unknown node type `random-string`",
		},
		{
			name: "Successful validation call",
			opts: &ClusterLogOptions{
				cmdFactory:   cmdFactory,
				outputDir:    tempDir,
				ResourceName: "fake-cluster",
				nodeType:     headNodeType,
				ioStreams:    &testStreams,
			},
			expectError: "",
		},
		{
			name: "Validate output directory when no out-dir is set.",
			opts: &ClusterLogOptions{
				cmdFactory:   cmdFactory,
				outputDir:    "",
				ResourceName: "fake-cluster",
				nodeType:     headNodeType,
				ioStreams:    &testStreams,
			},
			expectError: "",
		},
		{
			name: "Failed validation call with output directory not exist",
			opts: &ClusterLogOptions{
				cmdFactory:   cmdFactory,
				outputDir:    "randomPath-here",
				ResourceName: "fake-cluster",
				nodeType:     headNodeType,
				ioStreams:    &testStreams,
			},
			expectError: "Directory does not exist. Failed with: stat randomPath-here: no such file or directory",
		},
		{
			name: "Failed validation call with output directory is file",
			opts: &ClusterLogOptions{
				cmdFactory:   cmdFactory,
				outputDir:    tempFile.Name(),
				ResourceName: "fake-cluster",
				nodeType:     headNodeType,
				ioStreams:    &testStreams,
			},
			expectError: "Path is not a directory. Please input a directory and try again",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.opts.Validate()
			if tc.expectError != "" {
				require.EqualError(t, err, tc.expectError)
			} else {
				if tc.opts.outputDir == "" {
					assert.Equal(t, tc.opts.ResourceName, tc.opts.outputDir)
				}
				assert.NoError(t, err)
			}
		})
	}
}

func TestRayClusterLogRun(t *testing.T) {
	tf := cmdtesting.NewTestFactory().WithNamespace("test")
	defer tf.Cleanup()

	fakeDir, err := os.MkdirTemp("", "fake-directory")
	require.NoError(t, err)
	defer os.RemoveAll(fakeDir)

	testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
	cmdFactory := cmdutil.NewFactory(genericclioptions.NewConfigFlags(true))

	fakeClusterLogOptions := NewClusterLogOptions(cmdFactory, testStreams)
	// Uses the mocked executor
	fakeClusterLogOptions.Executor = &FakeRemoteExecutor{}
	fakeClusterLogOptions.ResourceName = "test-cluster"
	fakeClusterLogOptions.outputDir = fakeDir
	fakeClusterLogOptions.ResourceType = util.RayCluster
	fakeClusterLogOptions.nodeType = "all"

	// Create list of fake ray heads
	rayHeadsList := &v1.PodList{
		ListMeta: metav1.ListMeta{
			ResourceVersion: "15",
		},
		Items: []v1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cluster-kuberay-head-1",
					Namespace: "test",
					Labels: map[string]string{
						"ray.io/group":    "headgroup",
						"ray.io/clusters": "test-cluster",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "mycontainer",
							Image: "nginx:latest",
						},
					},
				},
				Status: v1.PodStatus{
					Phase: v1.PodRunning,
					PodIP: "10.0.0.1",
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-cluster-kuberay-head-2",
					Namespace: "test",
					Labels: map[string]string{
						"ray.io/group":    "headgroup",
						"ray.io/clusters": "test-cluster",
					},
				},
				Spec: v1.PodSpec{
					Containers: []v1.Container{
						{
							Name:  "anothercontainer",
							Image: "busybox:latest",
						},
					},
				},
				Status: v1.PodStatus{
					Phase: v1.PodPending,
				},
			},
		},
	}

	// create logs for multiple head pods and turn them into io streams so they can be returned with the fake client
	fakeLogs := []string{
		"This is some fake log data for first pod.\nStill first pod logs\n",
		"This is some fake log data for second pod.\nStill second pod logs\n",
	}
	logReader1 := io.NopCloser(bytes.NewReader([]byte(fakeLogs[0])))
	logReader2 := io.NopCloser(bytes.NewReader([]byte(fakeLogs[1])))

	// fakes the client and the REST calls.
	codec := scheme.Codecs.LegacyCodec(scheme.Scheme.PrioritizedVersionsAllGroups()...)
	tf.Client = &fake.RESTClient{
		GroupVersion:         v1.SchemeGroupVersion,
		NegotiatedSerializer: resource.UnstructuredPlusDefaultContentConfig().NegotiatedSerializer,
		Client: fake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/api/v1/pods":
				return &http.Response{StatusCode: http.StatusOK, Header: cmdtesting.DefaultHeader(), Body: cmdtesting.ObjBody(codec, rayHeadsList)}, nil
			case "/api/v1/namespaces/test/pods/test-cluster-kuberay-head-1/log":
				return &http.Response{StatusCode: http.StatusOK, Header: cmdtesting.DefaultHeader(), Body: logReader1}, nil
			case "/api/v1/namespaces/test/pods/test-cluster-kuberay-head-2/log":
				return &http.Response{StatusCode: http.StatusOK, Header: cmdtesting.DefaultHeader(), Body: logReader2}, nil
			default:
				t.Fatalf("request url: %#v,and request: %#v", req.URL, req)
				return nil, nil
			}
		}),
	}

	tf.ClientConfigVal = &rest.Config{
		ContentConfig: rest.ContentConfig{GroupVersion: &v1.SchemeGroupVersion},
	}

	err = fakeClusterLogOptions.Run(context.Background(), tf)
	require.NoError(t, err)

	// Check that the two directories are there
	entries, err := os.ReadDir(fakeDir)
	require.NoError(t, err)
	assert.Len(t, entries, 2)

	assert.Equal(t, "test-cluster-kuberay-head-1", entries[0].Name())
	assert.Equal(t, "test-cluster-kuberay-head-2", entries[1].Name())

	// Check the first directory for the logs
	for ind, entry := range entries {
		currPath := filepath.Join(fakeDir, entry.Name())
		currDir, err := os.ReadDir(currPath)
		require.NoError(t, err)
		assert.Len(t, currDir, 1)
		openfile, err := os.Open(filepath.Join(currPath, "stdout.log"))
		require.NoError(t, err)
		actualContent, err := io.ReadAll(openfile)
		require.NoError(t, err)
		assert.Equal(t, fakeLogs[ind], string(actualContent))
	}
}

func TestDownloadRayLogFiles(t *testing.T) {
	fakeDir, err := os.MkdirTemp("", "fake-directory")
	require.NoError(t, err)
	defer os.RemoveAll(fakeDir)

	testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
	cmdFactory := cmdutil.NewFactory(genericclioptions.NewConfigFlags(true))

	fakeClusterLogOptions := NewClusterLogOptions(cmdFactory, testStreams)
	fakeClusterLogOptions.ResourceName = "test-cluster"
	fakeClusterLogOptions.outputDir = fakeDir

	// create fake tar files to test
	fakeTar, err := createFakeTarFile()
	require.NoError(t, err)

	// Ray head needed for calling the downloadRayLogFiles command
	rayHead := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster-kuberay-head-1",
			Namespace: "test",
			Labels: map[string]string{
				"ray.io/group":    "headgroup",
				"ray.io/clusters": "test-cluster",
			},
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name:  "mycontainer",
					Image: "nginx:latest",
				},
			},
		},
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
			PodIP: "10.0.0.1",
		},
	}

	executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, fakeTar)

	err = fakeClusterLogOptions.downloadRayLogFiles(context.Background(), executor, rayHead)
	require.NoError(t, err)

	entries, err := os.ReadDir(fakeDir)
	require.NoError(t, err)
	assert.Len(t, entries, 1)

	// Assert the files
	assert.True(t, entries[0].IsDir())
	files, err := os.ReadDir(filepath.Join(fakeDir, entries[0].Name()))
	require.NoError(t, err)
	assert.Len(t, files, 2)

	expectedfileoutput := []struct {
		Name string
		Body string
	}{
		{"file1.txt", "This is the content of file1.txt\n"},
		{"file2.txt", "Content of file2.txt inside subdir\n"},
	}

	// Goes through and check the temp directory with the downloaded files
	for ind, file := range files {
		fileInfo, err := file.Info()
		require.NoError(t, err)
		curr := expectedfileoutput[ind]

		assert.Equal(t, curr.Name, fileInfo.Name())
		openfile, err := os.Open(filepath.Join(fakeDir, entries[0].Name(), file.Name()))
		require.NoError(t, err)
		actualContent, err := io.ReadAll(openfile)
		require.NoError(t, err)
		assert.Equal(t, curr.Body, string(actualContent))
	}
}

type tarEntry struct {
	name     string
	body     string
	linkname string
	typeflag byte
	mode     int64
}

func createTarBuffer(t *testing.T, entries []tarEntry) *bytes.Buffer {
	t.Helper()

	tarbuff := new(bytes.Buffer)
	tw := tar.NewWriter(tarbuff)

	for _, entry := range entries {
		hdr := &tar.Header{
			Name:     entry.name,
			Linkname: entry.linkname,
			Mode:     entry.mode,
			ModTime:  time.Now(),
			Size:     int64(len(entry.body)),
			Typeflag: entry.typeflag,
		}
		require.NoError(t, tw.WriteHeader(hdr))
		if entry.typeflag == tar.TypeReg {
			_, err := tw.Write([]byte(entry.body))
			require.NoError(t, err)
		}
	}

	require.NoError(t, tw.Close())
	return tarbuff
}

type funcExecutor struct {
	streamWithContext func(ctx context.Context, options remotecommand.StreamOptions) error
}

func (f *funcExecutor) Stream(_ remotecommand.StreamOptions) error {
	return nil
}

func (f *funcExecutor) StreamWithContext(ctx context.Context, options remotecommand.StreamOptions) error {
	return f.streamWithContext(ctx, options)
}

func TestDownloadRayLogFilesPathValidation(t *testing.T) {
	rayHead := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster-kuberay-head-1",
			Namespace: "test",
		},
	}

	tests := []struct {
		name    string
		entries []tarEntry
		wantErr bool
	}{
		{
			name:    "valid root directory",
			entries: []tarEntry{{name: "./", typeflag: tar.TypeDir, mode: 0o755}},
		},
		{
			name:    "valid nested directory",
			entries: []tarEntry{{name: "./subdir/", typeflag: tar.TypeDir, mode: 0o755}},
		},
		{
			name: "valid nested file",
			entries: []tarEntry{
				{name: "./subdir/", typeflag: tar.TypeDir, mode: 0o755},
				{name: "./subdir/raylet.out", body: "raylet log\n", typeflag: tar.TypeReg, mode: 0o644},
			},
		},
		{
			name:    "valid nested file without preceding directory entry",
			entries: []tarEntry{{name: "subdir/nested.log", body: "nested log\n", typeflag: tar.TypeReg, mode: 0o644}},
		},
		{
			name:    "valid dot-prefixed file",
			entries: []tarEntry{{name: "..valid.log", body: "dot log\n", typeflag: tar.TypeReg, mode: 0o644}},
		},
		{
			name:    "empty directory path",
			entries: []tarEntry{{name: "", typeflag: tar.TypeDir, mode: 0o755}},
			wantErr: true,
		},
		{
			name:    "empty regular file path",
			entries: []tarEntry{{name: "", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
		{
			name:    "absolute file path",
			entries: []tarEntry{{name: "/etc/passwd", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
		{
			name:    "absolute directory path",
			entries: []tarEntry{{name: "/tmp/outside", typeflag: tar.TypeDir, mode: 0o755}},
			wantErr: true,
		},
		{
			name:    "absolute parent traversal",
			entries: []tarEntry{{name: "/../outside.txt", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
		{
			name:    "deep relative traversal",
			entries: []tarEntry{{name: "../../../../../../tmp/outside.txt", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
		{
			name:    "parent relative file path",
			entries: []tarEntry{{name: "../outside.txt", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
		{
			name:    "nested parent relative file path",
			entries: []tarEntry{{name: "subdir/../../outside.txt", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
		{
			name:    "sibling directory with shared prefix",
			entries: []tarEntry{{name: "../test-cluster-kuberay-head-1-other/outside.txt", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
		{
			name:    "parent directory entry",
			entries: []tarEntry{{name: "..", typeflag: tar.TypeDir, mode: 0o755}},
			wantErr: true,
		},
		{
			name:    "root path as regular file",
			entries: []tarEntry{{name: ".", body: "log content\n", typeflag: tar.TypeReg, mode: 0o644}},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeDir := t.TempDir()
			nodeDir := filepath.Join(fakeDir, rayHead.Name)
			require.NoError(t, os.MkdirAll(nodeDir, 0o755))

			testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
			cmdFactory := cmdutil.NewFactory(genericclioptions.NewConfigFlags(true))

			opts := NewClusterLogOptions(cmdFactory, testStreams)
			opts.ResourceName = "test-cluster"
			opts.outputDir = fakeDir

			fakeTar := createTarBuffer(t, tc.entries)
			executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, fakeTar)

			err := opts.downloadRayLogFiles(context.Background(), executor, rayHead)
			if tc.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "invalid file path in tar archive")
				assert.NoFileExists(t, filepath.Join(fakeDir, "outside.txt"))
				assert.NoFileExists(t, filepath.Join(fakeDir, "test-cluster-kuberay-head-1-other", "outside.txt"))
				assert.NoFileExists(t, filepath.Join(nodeDir, "etc", "passwd"))
				return
			}

			require.NoError(t, err)
			for _, entry := range tc.entries {
				extractedPath := filepath.Join(nodeDir, filepath.FromSlash(entry.name))
				if entry.typeflag == tar.TypeDir {
					assert.DirExists(t, extractedPath)
					continue
				}
				content, err := os.ReadFile(extractedPath)
				require.NoError(t, err)
				assert.Equal(t, entry.body, string(content))

				info, err := os.Stat(extractedPath)
				require.NoError(t, err)
				assert.Zero(t, info.Mode().Perm()&0o111)
			}
		})
	}

	t.Run("root slash as regular file", func(t *testing.T) {
		_, err := resolveTarPath(t.TempDir(), &tar.Header{Name: "/", Typeflag: tar.TypeReg})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid file path in tar archive")
	})
}

func TestDownloadRayLogFilesPermissionsAndTruncation(t *testing.T) {
	rayHead := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster-kuberay-head-1",
			Namespace: "test",
		},
	}

	fakeDir := t.TempDir()
	nodeDir := filepath.Join(fakeDir, rayHead.Name)
	require.NoError(t, os.MkdirAll(nodeDir, 0o755))

	existingPath := filepath.Join(nodeDir, "existing.log")
	require.NoError(t, os.WriteFile(existingPath, []byte("much longer previous content\n"), 0o600))

	entries := []tarEntry{
		{name: "exec.log", body: "exec content\n", typeflag: tar.TypeReg, mode: 0o755},
		{name: "neg.log", body: "neg content\n", typeflag: tar.TypeReg, mode: -1},
		{name: "large.log", body: "large content\n", typeflag: tar.TypeReg, mode: math.MaxUint32 + 1},
		{name: "existing.log", body: "short\n", typeflag: tar.TypeReg, mode: 0o644},
	}

	testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
	opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
	opts.outputDir = fakeDir

	executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, createTarBuffer(t, entries))
	require.NoError(t, opts.downloadRayLogFiles(context.Background(), executor, rayHead))

	for _, entry := range entries {
		extractedPath := filepath.Join(nodeDir, entry.name)
		content, err := os.ReadFile(extractedPath)
		require.NoError(t, err)
		assert.Equal(t, entry.body, string(content))

		info, err := os.Stat(extractedPath)
		require.NoError(t, err)
		assert.Zero(t, info.Mode().Perm()&0o111)
	}
}

func TestDownloadRayLogFilesSymlinkContainment(t *testing.T) {
	rayHead := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster-kuberay-head-1",
			Namespace: "test",
		},
	}

	t.Run("rejects pre-existing symlink directory pointing outside node dir", func(t *testing.T) {
		fakeDir := t.TempDir()
		externalDir := t.TempDir()
		nodeDir := filepath.Join(fakeDir, rayHead.Name)
		require.NoError(t, os.MkdirAll(nodeDir, 0o755))
		require.NoError(t, os.Symlink(externalDir, filepath.Join(nodeDir, "linked-dir")))

		testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
		opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
		opts.outputDir = fakeDir

		fakeTar := createTarBuffer(t, []tarEntry{
			{name: "linked-dir/outside.log", body: "content\n", typeflag: tar.TypeReg, mode: 0o644},
		})
		executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, fakeTar)

		err := opts.downloadRayLogFiles(context.Background(), executor, rayHead)
		require.Error(t, err)
		assert.NoFileExists(t, filepath.Join(externalDir, "outside.log"))
	})

	t.Run("rejects pre-existing symlink file pointing outside node dir", func(t *testing.T) {
		fakeDir := t.TempDir()
		externalDir := t.TempDir()
		externalFile := filepath.Join(externalDir, "keep.txt")
		require.NoError(t, os.WriteFile(externalFile, []byte("original\n"), 0o600))

		nodeDir := filepath.Join(fakeDir, rayHead.Name)
		require.NoError(t, os.MkdirAll(nodeDir, 0o755))
		require.NoError(t, os.Symlink(externalFile, filepath.Join(nodeDir, "linked.log")))

		testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
		opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
		opts.outputDir = fakeDir

		fakeTar := createTarBuffer(t, []tarEntry{
			{name: "linked.log", body: "updated\n", typeflag: tar.TypeReg, mode: 0o644},
		})
		executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, fakeTar)

		err := opts.downloadRayLogFiles(context.Background(), executor, rayHead)
		require.Error(t, err)

		content, readErr := os.ReadFile(externalFile)
		require.NoError(t, readErr)
		assert.Equal(t, "original\n", string(content))
	})

	t.Run("skips symlink entries in archive and continues", func(t *testing.T) {
		fakeDir := t.TempDir()
		nodeDir := filepath.Join(fakeDir, rayHead.Name)
		require.NoError(t, os.MkdirAll(nodeDir, 0o755))

		testStreams, _, _, errOut := genericiooptions.NewTestIOStreams()
		opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
		opts.outputDir = fakeDir

		fakeTar := createTarBuffer(t, []tarEntry{
			{name: "link.log", linkname: "/etc/passwd", typeflag: tar.TypeSymlink, mode: 0o777},
			{name: "regular.log", body: "ok\n", typeflag: tar.TypeReg, mode: 0o644},
		})
		executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, fakeTar)

		require.NoError(t, opts.downloadRayLogFiles(context.Background(), executor, rayHead))
		assert.Contains(t, errOut.String(), "Ignoring unsupported file type")
		_, lstatErr := os.Lstat(filepath.Join(nodeDir, "link.log"))
		assert.True(t, os.IsNotExist(lstatErr))

		content, err := os.ReadFile(filepath.Join(nodeDir, "regular.log"))
		require.NoError(t, err)
		assert.Equal(t, "ok\n", string(content))
	})
}

func TestDownloadRayLogFilesInvalidNodeName(t *testing.T) {
	for _, nodeName := range []string{"", ".", "..", "../other", "a/b"} {
		t.Run(fmt.Sprintf("name_%q", nodeName), func(t *testing.T) {
			testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
			opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
			opts.outputDir = t.TempDir()

			executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, createTarBuffer(t, nil))
			err := opts.downloadRayLogFiles(context.Background(), executor, v1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: nodeName},
			})
			require.Error(t, err)
			assert.Contains(t, err.Error(), "invalid Ray node name")
		})
	}
}

func TestDownloadRayLogFilesStreamHandling(t *testing.T) {
	rayHead := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster-kuberay-head-1",
			Namespace: "test",
		},
	}

	t.Run("extracts many files", func(t *testing.T) {
		const fileCount = 256
		entries := make([]tarEntry, 0, fileCount)
		for i := range fileCount {
			entries = append(entries, tarEntry{
				name:     fmt.Sprintf("log-%03d.log", i),
				body:     fmt.Sprintf("line %d\n", i),
				typeflag: tar.TypeReg,
				mode:     0o644,
			})
		}

		fakeDir := t.TempDir()
		testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
		opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
		opts.outputDir = fakeDir

		executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, createTarBuffer(t, entries))
		require.NoError(t, opts.downloadRayLogFiles(context.Background(), executor, rayHead))

		files, err := os.ReadDir(filepath.Join(fakeDir, rayHead.Name))
		require.NoError(t, err)
		assert.Len(t, files, fileCount)
	})

	t.Run("drains trailing tar block padding without deadlock", func(t *testing.T) {
		fakeTar := createTarBuffer(t, []tarEntry{
			{name: "raylet.out", body: "raylet log\n", typeflag: tar.TypeReg, mode: 0o644},
		})
		fakeTar.Write(make([]byte, 8192))

		fakeDir := t.TempDir()
		testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
		opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
		opts.outputDir = fakeDir

		executor, _ := fakeNewSPDYExecutor("GET", &url.URL{}, fakeTar)
		require.NoError(t, opts.downloadRayLogFiles(context.Background(), executor, rayHead))

		content, err := os.ReadFile(filepath.Join(fakeDir, rayHead.Name, "raylet.out"))
		require.NoError(t, err)
		assert.Equal(t, "raylet log\n", string(content))
	})

	t.Run("propagates executor error", func(t *testing.T) {
		fakeDir := t.TempDir()
		testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
		opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
		opts.outputDir = fakeDir

		execErr := errors.New("remote command failed")
		executor := &funcExecutor{
			streamWithContext: func(_ context.Context, options remotecommand.StreamOptions) error {
				fakeTar := createTarBuffer(t, []tarEntry{
					{name: "raylet.out", body: "raylet log\n", typeflag: tar.TypeReg, mode: 0o644},
				})
				if _, err := io.Copy(options.Stdout, fakeTar); err != nil {
					return err
				}
				return execErr
			},
		}

		err := opts.downloadRayLogFiles(context.Background(), executor, rayHead)
		require.Error(t, err)
		assert.ErrorIs(t, err, execErr)
	})

	t.Run("unblocks streaming executor on early path error", func(t *testing.T) {
		fakeDir := t.TempDir()
		testStreams, _, _, _ := genericiooptions.NewTestIOStreams()
		opts := NewClusterLogOptions(cmdutil.NewFactory(genericclioptions.NewConfigFlags(true)), testStreams)
		opts.outputDir = fakeDir

		largePayload := bytes.Repeat([]byte("x"), 256*1024)
		done := make(chan struct{})
		executor := &funcExecutor{
			streamWithContext: func(ctx context.Context, options remotecommand.StreamOptions) error {
				defer close(done)
				tw := tar.NewWriter(options.Stdout)
				if err := tw.WriteHeader(&tar.Header{
					Name:     "../outside.txt",
					Mode:     0o644,
					Size:     int64(len(largePayload)),
					Typeflag: tar.TypeReg,
				}); err != nil {
					return err
				}
				if _, err := tw.Write(largePayload); err != nil {
					return err
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				default:
					return tw.Close()
				}
			},
		}

		err := opts.downloadRayLogFiles(context.Background(), executor, rayHead)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid file path in tar archive")

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("streaming executor did not exit after early extraction error")
		}
	})
}

// createTempKubeConfigFile creates a temporary kubeconfig file with the given current context.
func createTempKubeConfigFile(t *testing.T, currentContext string) (string, error) {
	tmpDir := t.TempDir()

	// Set up fake config for kubeconfig
	config := &clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			"test-cluster": {
				Server:                "https://fake-kubernetes-cluster.example.com",
				InsecureSkipTLSVerify: true, // For testing purposes
			},
		},
		Contexts: map[string]*clientcmdapi.Context{
			"gke_my-project_us-central1-a_my-cluster": {
				Cluster: "test-cluster",
			},
			"minikube": {
				Cluster: "test-cluster",
			},
		},
		CurrentContext: currentContext,
	}

	fakeFile := filepath.Join(tmpDir, ".kubeconfig")

	return fakeFile, clientcmd.WriteToFile(*config, fakeFile)
}

func TestGCPLogLink(t *testing.T) {
	tests := []struct {
		name            string
		currentContext  string
		headPods        *v1.PodList
		expectedGCPURL  string
		expectedWarning string
	}{
		{
			name:           "GKE context with fluentbit",
			currentContext: "gke_my-project_us-central1-a_my-cluster",
			headPods: &v1.PodList{
				Items: []v1.Pod{
					{
						ObjectMeta: metav1.ObjectMeta{
							Name: "head-pod",
							Labels: map[string]string{
								"ray.io/node-type": "head",
								"ray.io/cluster":   "test-cluster",
							},
						},
						Spec: v1.PodSpec{
							Containers: []v1.Container{
								{Name: "ray-head"},
								{Name: "fluentbit"},
							},
						},
					},
				},
			},
			expectedGCPURL:  "https://console.cloud.google.com/logs/query;query=resource.type%3D%22k8s_container%22%0Aresource.labels.namespace_name%3D%22default%22%0Alabels.%22k8s-pod%2Fray_io%2Fcluster%22%3D%22test-cluster%22%0Alabels.%22k8s-pod%2Fray_io%2Fis-ray-node%22%3D%22yes%22?project=my-project",
			expectedWarning: "",
		},
		{
			name:           "GKE context without fluentbit",
			currentContext: "gke_my-project_us-central1-a_my-cluster",
			headPods: &v1.PodList{
				Items: []v1.Pod{
					{
						ObjectMeta: metav1.ObjectMeta{
							Name: "head-pod",
							Labels: map[string]string{
								"ray.io/node-type": "head",
								"ray.io/cluster":   "test-cluster",
							},
						},
						Spec: v1.PodSpec{
							Containers: []v1.Container{
								{Name: "ray-head"},
							},
						},
					},
				},
			},
			expectedGCPURL:  "https://console.cloud.google.com/logs/query;query=resource.type%3D%22k8s_container%22%0Aresource.labels.namespace_name%3D%22default%22%0Alabels.%22k8s-pod%2Fray_io%2Fcluster%22%3D%22test-cluster%22%0Alabels.%22k8s-pod%2Fray_io%2Fis-ray-node%22%3D%22yes%22?project=my-project",
			expectedWarning: "Warning: The head pod does not have a 'fluentbit' container. Logs might not be exported to Google Cloud Logging.",
		},
		{
			name:            "Non-GKE context",
			currentContext:  "minikube",
			headPods:        &v1.PodList{},
			expectedGCPURL:  "https://console.cloud.google.com/logs/query;query=resource.type%3D%22k8s_container%22%0Aresource.labels.namespace_name%3D%22default%22%0Alabels.%22k8s-pod%2Fray_io%2Fcluster%22%3D%22test-cluster%22%0Alabels.%22k8s-pod%2Fray_io%2Fis-ray-node%22%3D%22yes%22",
			expectedWarning: "Warning: The current kubectl context does not appear to be a GKE cluster. The generated link may not work.",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			testStreams, _, _, errOut := genericclioptions.NewTestIOStreams()

			kubeConfig, err := createTempKubeConfigFile(t, tc.currentContext)
			require.NoError(t, err)

			tf := cmdutil.NewFactory(&genericclioptions.ConfigFlags{
				KubeConfig: &kubeConfig,
			})

			options := NewClusterLogOptions(tf, testStreams)
			options.namespace = "default"
			options.link = "gke"

			fakeKubeClient := k8s_fake.NewSimpleClientset()
			if tc.headPods != nil {
				for _, pod := range tc.headPods.Items {
					_, err := fakeKubeClient.CoreV1().Pods("default").Create(context.TODO(), &pod, metav1.CreateOptions{})
					require.NoError(t, err)
				}
			}

			clientSet := client.NewClientForTesting(fakeKubeClient, nil)

			err = options.gcpLink(context.Background(), clientSet, "test-cluster")
			require.NoError(t, err)

			assert.Contains(t, testStreams.Out.(*bytes.Buffer).String(), tc.expectedGCPURL)
			if tc.expectedWarning != "" {
				assert.Contains(t, errOut.String(), tc.expectedWarning)
			} else {
				assert.Empty(t, errOut.String())
			}
		})
	}
}
