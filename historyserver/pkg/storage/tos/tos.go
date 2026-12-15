// Package tos implements native Volcengine TOS storage for Ray History.
package tos

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/volcengine/ve-tos-golang-sdk/v2/tos"
	"github.com/volcengine/ve-tos-golang-sdk/v2/tos/codes"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
	"github.com/ray-project/kuberay/historyserver/pkg/storage"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/clustermetadata"
	"github.com/ray-project/kuberay/historyserver/pkg/utils"
)

const operationTimeout = 30 * time.Second

type RayLogsHandler struct {
	client  *tos.ClientV2
	bucket  string
	rootDir string
}

var (
	_ storage.StorageWriter = (*RayLogsHandler)(nil)
	_ storage.StorageReader = (*RayLogsHandler)(nil)
)

func NewWriter(c *types.RayCollectorConfig, data map[string]any) (storage.StorageWriter, error) {
	return newHandler(c.RootDir, data)
}

func NewReader(c *types.RayHistoryServerConfig, data map[string]any) (storage.StorageReader, error) {
	return newHandler(c.RootDir, data)
}

func newHandler(rootDir string, data map[string]any) (*RayLogsHandler, error) {
	c, err := loadConfig(data)
	if err != nil {
		return nil, err
	}
	credentials := tos.NewStaticCredentials(c.AccessKey, c.SecretKey)
	credentials.WithSecurityToken(c.SecurityToken)
	client, err := tos.NewClientV2(c.Endpoint,
		tos.WithRegion(c.Region), tos.WithCredentials(credentials),
		tos.WithConnectionTimeout(5*time.Second), tos.WithRequestTimeout(operationTimeout),
		tos.WithSocketTimeout(operationTimeout, operationTimeout),
	)
	if err != nil {
		return nil, fmt.Errorf("create TOS client: %w", err)
	}
	// A backend only needs access to objects in an existing bucket. In particular,
	// readers must not create buckets or require bucket administration permissions.
	return &RayLogsHandler{client: client, bucket: c.Bucket, rootDir: rootDir}, nil
}

func (r *RayLogsHandler) CreateDirectory(dir string) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	key := strings.TrimRight(path.Clean(dir), "/") + "/"
	_, err := r.client.HeadObjectV2(ctx, &tos.HeadObjectV2Input{Bucket: r.bucket, Key: key})
	if err == nil {
		return nil
	}
	if tos.StatusCode(err) != http.StatusNotFound {
		return fmt.Errorf("check TOS directory %s: %w", key, err)
	}
	_, err = r.client.PutObjectV2(ctx, &tos.PutObjectV2Input{
		PutObjectBasicInput: tos.PutObjectBasicInput{Bucket: r.bucket, Key: key}, Content: strings.NewReader(""),
	})
	if err != nil {
		return fmt.Errorf("create TOS directory %s: %w", key, err)
	}
	return nil
}

func (r *RayLogsHandler) WriteFile(file string, reader io.ReadSeeker) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	_, err := r.client.PutObjectV2(ctx, &tos.PutObjectV2Input{
		PutObjectBasicInput: tos.PutObjectBasicInput{Bucket: r.bucket, Key: file}, Content: reader,
	})
	if err != nil {
		return fmt.Errorf("write TOS object %s: %w", file, err)
	}
	return nil
}

// Explicit pagination avoids both the SDK's default result limit and partial
// successful listings when a later page fails.
func (r *RayLogsHandler) listObjects(prefix, delimiter string) ([]tos.ListedObjectV2, []tos.ListedCommonPrefix, error) {
	input := &tos.ListObjectsType2Input{Bucket: r.bucket, Prefix: prefix, Delimiter: delimiter, MaxKeys: 1000, ListOnlyOnce: true}
	var objects []tos.ListedObjectV2
	var prefixes []tos.ListedCommonPrefix
	seenTokens := make(map[string]bool)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
		page, err := r.client.ListObjectsType2(ctx, input)
		cancel()
		if err != nil {
			return nil, nil, fmt.Errorf("list TOS prefix %s: %w", prefix, err)
		}
		objects = append(objects, page.Contents...)
		prefixes = append(prefixes, page.CommonPrefixes...)
		if !page.IsTruncated {
			return objects, prefixes, nil
		}
		token := page.NextContinuationToken
		if token == "" || seenTokens[token] {
			return nil, nil, fmt.Errorf("list TOS prefix %s: truncated response without an advancing continuation token", prefix)
		}
		seenTokens[token] = true
		input.ContinuationToken = token
	}
}

func (r *RayLogsHandler) List() []utils.ClusterInfo {
	objects, _, err := r.listObjects(clustermetadata.Prefix(r.rootDir), "")
	if err != nil {
		logrus.Error(err)
		return []utils.ClusterInfo{}
	}
	clusters := make(utils.ClusterInfoList, 0, len(objects))
	for _, object := range objects {
		if strings.HasSuffix(object.Key, "/") {
			continue
		}
		cluster, err := clustermetadata.DecodePath(object.Key, r.rootDir)
		if err != nil {
			logrus.Warnf("Skip invalid TOS session metadata %s: %v", object.Key, err)
			continue
		}
		clusters = append(clusters, cluster)
	}
	sort.Sort(clusters)
	return clusters
}

func (r *RayLogsHandler) ListFiles(clusterID, dir string) []string {
	prefix := strings.TrimRight(path.Join(r.rootDir, clusterID, dir), "/") + "/"
	objects, prefixes, err := r.listObjects(prefix, "/")
	if err != nil {
		logrus.Error(err)
		return []string{}
	}
	files := make([]string, 0, len(objects)+len(prefixes))
	for _, object := range objects {
		if !strings.HasSuffix(object.Key, "/") {
			files = append(files, path.Base(object.Key))
		}
	}
	for _, commonPrefix := range prefixes {
		files = append(files, path.Base(strings.TrimSuffix(commonPrefix.Prefix, "/"))+"/")
	}
	return files
}

func (r *RayLogsHandler) GetContent(clusterID, fileName string) io.Reader {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	key := path.Join(r.rootDir, clusterID, fileName)
	object, err := r.client.GetObjectV2(ctx, &tos.GetObjectV2Input{Bucket: r.bucket, Key: key})
	if err != nil {
		if tos.StatusCode(err) == http.StatusNotFound && tos.Code(err) == codes.NoSuchKey {
			logrus.Debugf("TOS object %s not found", key)
		} else {
			logrus.Errorf("Get TOS object %s: %v", key, err)
		}
		return nil
	}
	if object == nil || object.Content == nil {
		logrus.Errorf("Get TOS object %s: missing response body", key)
		return nil
	}
	defer object.Content.Close()
	data, err := io.ReadAll(object.Content)
	if err != nil {
		logrus.Errorf("Read TOS object %s: %v", key, err)
		return nil
	}
	return bytes.NewReader(data)
}
