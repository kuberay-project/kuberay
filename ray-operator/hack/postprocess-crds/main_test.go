package main

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"
)

func TestWalkSchema(t *testing.T) {
	rawCRD := `---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.ray.io
spec:
  versions:
  - name: v1
    schema:
      openAPIV3Schema:
        type: object
        properties:
          int32Unbounded:
            type: integer
            format: int32
          int32TighterMin:
            type: integer
            format: int32
            minimum: 1
          int64Unbounded:
            type: integer
            format: int64
          int64TighterMin:
            type: integer
            format: int64
            minimum: 0
          floatUnformatted:
            type: number
          floatPrebounded:
            type: number
            format: float
            minimum: 0
          doubleField:
            type: number
            format: double
          port:
            anyOf:
            - type: integer
            - type: string
            x-kubernetes-int-or-string: true
          quantity:
            anyOf:
            - type: integer
            - type: string
            pattern: ` + controllerGenQuantityPattern + `
            x-kubernetes-int-or-string: true
          timestamp:
            type: string
            format: date-time
          nested:
            type: array
            items:
              type: object
              additionalProperties:
                type: integer
                format: int32
  - name: v1alpha1
    schema:
      openAPIV3Schema:
        type: object
        properties:
          legacyFloat:
            type: number
          legacyPort:
            anyOf:
            - type: integer
            - type: string
            x-kubernetes-int-or-string: true
`
	var doc map[string]any
	require.NoError(t, yaml.Unmarshal([]byte(rawCRD), &doc))
	require.NoError(t, processCRD(doc))

	versions := doc["spec"].(map[string]any)["versions"].([]any)
	v1Props := versions[0].(map[string]any)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)["properties"].(map[string]any)
	v1a1Props := versions[1].(map[string]any)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)["properties"].(map[string]any)

	assert.InEpsilon(t, float64(minInt32), v1Props["int32Unbounded"].(map[string]any)["minimum"], 0)
	assert.InEpsilon(t, float64(maxInt32), v1Props["int32Unbounded"].(map[string]any)["maximum"], 0)

	assert.InEpsilon(t, float64(1), v1Props["int32TighterMin"].(map[string]any)["minimum"], 0)
	assert.InEpsilon(t, float64(maxInt32), v1Props["int32TighterMin"].(map[string]any)["maximum"], 0)

	assert.InEpsilon(t, float64(minInt64FloatSafe), v1Props["int64Unbounded"].(map[string]any)["minimum"], 0)
	assert.InEpsilon(t, float64(maxInt64FloatSafe), v1Props["int64Unbounded"].(map[string]any)["maximum"], 0)

	assert.InDelta(t, float64(0), v1Props["int64TighterMin"].(map[string]any)["minimum"], 0)
	assert.InEpsilon(t, float64(maxInt64FloatSafe), v1Props["int64TighterMin"].(map[string]any)["maximum"], 0)

	assert.Equal(t, "float", v1Props["floatUnformatted"].(map[string]any)["format"])
	assert.InEpsilon(t, minFloat32, v1Props["floatUnformatted"].(map[string]any)["minimum"], 0)
	assert.InEpsilon(t, maxFloat32, v1Props["floatUnformatted"].(map[string]any)["maximum"], 0)

	assert.Equal(t, "float", v1Props["floatPrebounded"].(map[string]any)["format"])
	assert.InDelta(t, float64(0), v1Props["floatPrebounded"].(map[string]any)["minimum"], 0)
	assert.InEpsilon(t, maxFloat32, v1Props["floatPrebounded"].(map[string]any)["maximum"], 0)

	_, hasMin := v1Props["doubleField"].(map[string]any)["minimum"]
	assert.False(t, hasMin, "double fields should not get float32 bounds")

	port := v1Props["port"].(map[string]any)
	assert.InEpsilon(t, float64(minInt32), port["minimum"], 0)
	assert.InEpsilon(t, float64(maxInt32), port["maximum"], 0)
	assert.Equal(t, []any{map[string]any{"type": "integer"}, map[string]any{"type": "string"}}, port["anyOf"])

	qty := v1Props["quantity"].(map[string]any)
	assert.Equal(t, strictQuantityPattern, qty["pattern"])
	assert.InEpsilon(t, float64(minInt64FloatSafe), qty["minimum"], 0)
	assert.InEpsilon(t, float64(maxInt64FloatSafe), qty["maximum"], 0)
	assert.Equal(t, []any{map[string]any{"type": "integer"}, map[string]any{"type": "string"}}, qty["anyOf"])

	assert.Equal(t, rfc3339DateTimePattern, v1Props["timestamp"].(map[string]any)["pattern"])

	nestedAddProps := v1Props["nested"].(map[string]any)["items"].(map[string]any)["additionalProperties"].(map[string]any)
	assert.InEpsilon(t, float64(minInt32), nestedAddProps["minimum"], 0)
	assert.InEpsilon(t, float64(maxInt32), nestedAddProps["maximum"], 0)

	assert.Equal(t, "float", v1a1Props["legacyFloat"].(map[string]any)["format"])
	assert.InEpsilon(t, float64(maxInt32), v1a1Props["legacyPort"].(map[string]any)["maximum"], 0)
}

func TestProcessDirIdempotent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.yaml")
	content := `---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.ray.io
spec:
  versions:
  - name: v1
    schema:
      openAPIV3Schema:
        type: object
        properties:
          replicas:
            type: integer
            format: int32
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	require.NoError(t, processDir(dir))
	first, err := os.ReadFile(path)
	require.NoError(t, err)

	require.NoError(t, processDir(dir))
	second, err := os.ReadFile(path)
	require.NoError(t, err)

	assert.Equal(t, string(first), string(second))
}

func TestPatterns(t *testing.T) {
	qtyRe := regexp.MustCompile(strictQuantityPattern)
	for _, valid := range []string{"0", "1", "-1", "+1", "100m", "1.5Gi", ".5", "1.", "1e3", "1E-3", "1e+12", "107374182400"} {
		assert.True(t, qtyRe.MatchString(valid), "expected quantity %q to match", valid)
	}
	for _, invalid := range []string{"1e2.5", "1e9999", "1e99999999999999999999", "1e-9999", "abc"} {
		assert.False(t, qtyRe.MatchString(invalid), "expected quantity %q not to match", invalid)
	}

	dtRe := regexp.MustCompile(rfc3339DateTimePattern)
	for _, valid := range []string{
		"2026-01-01T00:00:00Z",
		"2026-01-01T12:34:56.123456789Z",
		"2026-01-01T12:34:56+05:30",
		"2026-01-01T12:34:56-08:00",
	} {
		assert.True(t, dtRe.MatchString(valid), "expected timestamp %q to match", valid)
	}
	for _, invalid := range []string{
		"2026-01-01t00:00:00z",
		"2026-01-01T00:00:00z",
		"2026-01-01T00:00:00X0Z",
		"2026-01-01T00:00:00+99:99",
		"2026-01-01T00:00:00+24:00",
		"2026-01-01T00:00:00+00:60",
		"2026-01-01T24:00:00Z",
	} {
		assert.False(t, dtRe.MatchString(invalid), "expected timestamp %q not to match", invalid)
	}
}
