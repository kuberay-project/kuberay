# S3 Storage Collector

This module is the collector and history server storage backend for S3-compatible storage.

Set `--storage-backend=s3` (or `STORAGE_BACKEND=s3`) to enable this module.

Configuration can be provided via environment variables or a JSON file passed with
`--storage-backend-config-path` (for example `/var/collector-config/data`). When a JSON file is
provided, its keys override the corresponding environment variables.

| Environment Variable | JSON Key | Required | Description |
| --- | --- | --- | --- |
| `S3_BUCKET` | `s3Bucket` | Yes | Bucket name. There is no default; use a globally unique name on AWS S3. |
| `S3_REGION` | `s3Region` | Yes | Region for the S3 service. |
| `S3_ENDPOINT` | `s3Endpoint` | No | Custom endpoint for S3-compatible services. |
| `S3FORCE_PATH_STYLE` | `s3ForcePathStyle` | No | Set to `"true"` to use path-style addressing. |
| `S3DISABLE_SSL` | `s3DisableSSL` | No | Set to `"true"` to disable TLS. |
| `S3_EXPECTED_BUCKET_OWNER` | `s3ExpectedBucketOwner` | No | Expected AWS account ID sent as `x-amz-expected-bucket-owner` on bucket and object requests. |

This module can be used with any S3-compatible storage service.
