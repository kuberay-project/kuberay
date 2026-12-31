package multiroot

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

// Each root contains the same session and object paths, but distinct content.
type archive struct {
	root string
}

const (
	clusterPrefix = "cluster-history/rayjob/default/train/train-abc"
	logDir        = "session_2026-12-08_10-00-00_000001_1/head/logs"
)

func (*archive) List() []utils.ClusterInfo {
	return []utils.ClusterInfo{{Namespace: "default", Name: "train-abc", OwnerKind: "rayjob", OwnerName: "train", SessionName: "session_2026-12-08_10-00-00_000001_1"}}
}

func (a *archive) ListFiles(prefix, directory string) []string {
	if prefix == clusterPrefix && directory == logDir+"/" {
		return []string{a.root + ".log"}
	}
	return nil
}

func (a *archive) GetContent(prefix, fileName string) io.Reader {
	if prefix == clusterPrefix && fileName == logDir+"/driver.log" {
		return strings.NewReader(a.root)
	}
	return nil
}

func TestReadSameSessionFromDifferentRoots(t *testing.T) {
	r, err := New("events", "team-a, team-b", func(root string) (storage.StorageReader, error) {
		return &archive{root: root}, nil
	})
	require.NoError(t, err)
	sessions := r.List()
	require.Len(t, sessions, 3)
	for i, source := range []string{"", "team-a", "team-b"} {
		require.Equal(t, source, sessions[i].Source)
		require.Equal(t, "train-abc", sessions[i].Name)
		root, prefix := "events", clusterPrefix
		if source != "" {
			root += "/" + source
			prefix = source + "/" + prefix
		}
		require.True(t, r.(*reader).HasSource(source))
		require.Equal(t, []string{root + ".log"}, r.ListFiles(prefix, logDir+"/"))
		file := r.GetContent(prefix, logDir+"/driver.log")
		require.NotNil(t, file)
		content, err := io.ReadAll(file)
		require.NoError(t, err)
		require.Equal(t, root, string(content))
	}
	for _, prefix := range []string{"unconfigured/" + clusterPrefix, "team-a/elsewhere", "team-b/../" + clusterPrefix} {
		require.Nil(t, r.ListFiles(prefix, logDir+"/"))
		require.Nil(t, r.GetContent(prefix, logDir+"/driver.log"))
	}
	require.False(t, r.(*reader).HasSource("unconfigured"))
}

func TestStorageSubdirConfiguration(t *testing.T) {
	open := func(dir string) (storage.StorageReader, error) { return &archive{root: dir}, nil }
	legacy, err := New("original/root/", "", open)
	require.NoError(t, err)
	require.Equal(t, &archive{root: "original/root/"}, legacy)

	for _, value := range []string{"team-a,team-a", "/team-a", "a/b", "team-a,,team-b", "..", "team-a, ", "cluster-history", "cluster-metadata"} {
		t.Run(value, func(t *testing.T) {
			_, err := New("", value, open)
			require.Error(t, err)
		})
	}

	wantErr := errors.New("backend unavailable")
	_, err = New("", "team-a", func(dir string) (storage.StorageReader, error) {
		if dir == "team-a" {
			return nil, wantErr
		}
		return open(dir)
	})
	require.ErrorIs(t, err, wantErr)
}
