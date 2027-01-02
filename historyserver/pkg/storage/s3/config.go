package s3

import (
	"os"
	"strings"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

type config struct {
	S3ForcePathStyle      *bool
	DisableSSL            *bool
	S3Endpoint            string
	S3Bucket              string
	S3Region              string
	S3ExpectedBucketOwner string
	AccessKeyID           string
	SecretAccessKey       string
	SessionToken          string
	types.RayCollectorConfig
}

func (c *config) populateFromEnvAndJSON(jd map[string]any) {
	c.AccessKeyID = os.Getenv("AWS_ACCESS_KEY_ID")
	c.SecretAccessKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
	c.SessionToken = os.Getenv("AWS_SESSION_TOKEN")
	c.S3Bucket = strings.TrimSpace(os.Getenv("S3_BUCKET"))
	c.S3ExpectedBucketOwner = strings.TrimSpace(os.Getenv("S3_EXPECTED_BUCKET_OWNER"))
	if len(jd) == 0 {
		c.S3Endpoint = os.Getenv("S3_ENDPOINT")
		c.S3Region = os.Getenv("S3_REGION")
		if os.Getenv("S3FORCE_PATH_STYLE") != "" {
			c.S3ForcePathStyle = new(os.Getenv("S3FORCE_PATH_STYLE") == "true")
		}
		if os.Getenv("S3DISABLE_SSL") != "" {
			c.DisableSSL = new(os.Getenv("S3DISABLE_SSL") == "true")
		}
		return
	}
	if bucket, ok := jd["s3Bucket"].(string); ok {
		c.S3Bucket = strings.TrimSpace(bucket)
	}
	if endpoint, ok := jd["s3Endpoint"].(string); ok {
		c.S3Endpoint = endpoint
	}
	if region, ok := jd["s3Region"].(string); ok {
		c.S3Region = region
	}
	if forcePathStyle, ok := jd["s3ForcePathStyle"].(string); ok {
		c.S3ForcePathStyle = new(forcePathStyle == "true")
	}
	if s3disableSSL, ok := jd["s3DisableSSL"].(string); ok {
		c.DisableSSL = new(s3disableSSL == "true")
	}
	if expectedOwner, ok := jd["s3ExpectedBucketOwner"].(string); ok {
		c.S3ExpectedBucketOwner = strings.TrimSpace(expectedOwner)
	}
}

func (c *config) complete(rcc *types.RayCollectorConfig, jd map[string]any) {
	c.RayCollectorConfig = *rcc
	c.populateFromEnvAndJSON(jd)
}

func (c *config) completeHSConfig(rcc *types.RayHistoryServerConfig, jd map[string]any) {
	c.RayCollectorConfig = types.RayCollectorConfig{
		RootDir: rcc.RootDir,
	}
	c.populateFromEnvAndJSON(jd)
}
