// Package multiroot combines archives under one bucket and storage backend.
package multiroot

import (
	"fmt"
	"io"
	"io/fs"
	"path"
	"regexp"
	"strings"
	"sync"

	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/clusterlogs"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/clustermetadata"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

var sourceName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

type reader struct {
	sources []string
	readers map[string]storage.StorageReader
}

// New always includes the base archive. Each configured subdirectory is both
// a source identifier and the directory a collector appends to rootDir.
func New(rootDir, subdirs string, open func(string) (storage.StorageReader, error)) (storage.StorageReader, error) {
	if subdirs == "" {
		return open(rootDir)
	}

	r := &reader{sources: []string{""}, readers: make(map[string]storage.StorageReader)}
	for part := range strings.SplitSeq(subdirs, ",") {
		name := strings.TrimSpace(part)
		if !sourceName.MatchString(name) || name == clusterlogs.ClusterHistoryDir || name == clustermetadata.ClusterMetadataDir {
			return nil, fmt.Errorf("invalid storage subdirectory %q", name)
		}
		if _, exists := r.readers[name]; exists {
			return nil, fmt.Errorf("duplicate storage subdirectory %q", name)
		}
		r.readers[name] = nil
		r.sources = append(r.sources, name)
	}
	for _, name := range r.sources {
		dir := rootDir
		if name != "" {
			dir = path.Join(rootDir, name)
		}
		subreader, err := open(dir)
		if err != nil {
			return nil, fmt.Errorf("open storage root %q: %w", dir, err)
		}
		r.readers[name] = subreader
	}
	return r, nil
}

func (r *reader) HasSource(name string) bool {
	_, ok := r.readers[name]
	return ok
}

func (r *reader) List() []utils.ClusterInfo {
	// Bound the number of concurrent bucket listings per request.
	const maxParallelListings = 8
	slots := make(chan struct{}, maxParallelListings)
	batches := make([][]utils.ClusterInfo, len(r.sources))
	var wg sync.WaitGroup
	for i, source := range r.sources {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			batches[i] = r.readers[source].List()
		})
	}
	wg.Wait()
	var sessions []utils.ClusterInfo
	for i, batch := range batches {
		for _, session := range batch {
			session.Source = r.sources[i]
			sessions = append(sessions, session)
		}
	}
	return sessions
}

// route strips the configured source component before handing an unchanged
// archive-relative path to its backend. Old archives start with cluster-history/.
func (r *reader) route(prefix string) (storage.StorageReader, string) {
	if !fs.ValidPath(prefix) {
		return nil, ""
	}
	source, rest, _ := strings.Cut(prefix, "/")
	if source == clusterlogs.ClusterHistoryDir {
		return r.readers[""], prefix
	}
	archiveDir, _, _ := strings.Cut(rest, "/")
	if archiveDir != clusterlogs.ClusterHistoryDir {
		return nil, ""
	}
	return r.readers[source], rest
}

func (r *reader) GetContent(prefix, fileName string) io.Reader {
	target, relative := r.route(prefix)
	if target == nil || !fs.ValidPath(fileName) {
		return nil
	}
	return target.GetContent(relative, fileName)
}

func (r *reader) ListFiles(prefix, dir string) []string {
	target, relative := r.route(prefix)
	if target == nil || (dir != "" && !fs.ValidPath(strings.TrimSuffix(dir, "/"))) {
		return nil
	}
	return target.ListFiles(relative, dir)
}
