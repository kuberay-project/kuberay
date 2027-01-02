package managercache

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	apiextensionsvalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/yaml"
)

func loadCRD(t *testing.T, filename string) *apiextensions.CustomResourceDefinition {
	t.Helper()
	path := filepath.Join("..", "..", "config", "crd", "bases", filename)
	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	var v1CRD apiextensionsv1.CustomResourceDefinition
	require.NoError(t, yaml.Unmarshal(raw, &v1CRD))

	var internalCRD apiextensions.CustomResourceDefinition
	require.NoError(t, apiextensionsv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(&v1CRD, &internalCRD, nil))
	return &internalCRD
}

func schemaForVersion(t *testing.T, crd *apiextensions.CustomResourceDefinition, verName string) *apiextensions.JSONSchemaProps {
	t.Helper()
	for _, v := range crd.Spec.Versions {
		if v.Name == verName {
			if v.Schema != nil && v.Schema.OpenAPIV3Schema != nil {
				return v.Schema.OpenAPIV3Schema
			}
			// Single-version CRDs have their schema hoisted to Spec.Validation during v1-to-internal conversion.
			if crd.Spec.Validation != nil && crd.Spec.Validation.OpenAPIV3Schema != nil {
				return crd.Spec.Validation.OpenAPIV3Schema
			}
			t.Fatalf("schema not found for version %s in CRD %s", verName, crd.Name)
		}
	}
	t.Fatalf("version %s not found in CRD %s", verName, crd.Name)
	return nil
}

func TestCRDSchemas_StructuralAndValidation(t *testing.T) {
	crdFiles := []string{
		"ray.io_rayclusters.yaml",
		"ray.io_rayjobs.yaml",
		"ray.io_rayservices.yaml",
		"ray.io_raycronjobs.yaml",
	}

	compatVersions := []*version.Version{
		version.MajorMinor(1, 35),
		version.MajorMinor(1, 37),
	}

	type testCase struct {
		name      string
		crdFile   string
		version   string
		obj       map[string]any
		expectErr bool
	}

	cases := []testCase{
		// RayCluster v1
		{
			name:    "RayCluster v1 valid",
			crdFile: "ray.io_rayclusters.yaml",
			version: "v1",
			obj: map[string]any{
				"apiVersion": "ray.io/v1",
				"kind":       "RayCluster",
				"metadata":   map[string]any{"name": "ok"},
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"rayStartParams": map[string]any{},
						"template": map[string]any{
							"spec": map[string]any{
								"terminationGracePeriodSeconds": int64(30),
								"containers": []any{
									map[string]any{
										"name":  "ray-head",
										"image": "rayproject/ray:2.52.0",
										"resources": map[string]any{
											"limits": map[string]any{
												"cpu":    "1e3",
												"memory": int64(107374182400),
											},
											"requests": map[string]any{
												"memory": "1.5Gi",
											},
										},
										"readinessProbe": map[string]any{
											"tcpSocket": map[string]any{"port": "http"},
										},
										"livenessProbe": map[string]any{
											"tcpSocket": map[string]any{"port": int64(8080)},
										},
									},
								},
							},
						},
						"headService": map[string]any{
							"status": map[string]any{
								"conditions": []any{
									map[string]any{
										"type":               "Ready",
										"status":             "True",
										"reason":             "Ready",
										"message":            "ok",
										"lastTransitionTime": "2026-01-01T00:00:00Z",
									},
								},
							},
						},
					},
					"workerGroupSpecs": []any{
						map[string]any{
							"groupName":      "workers",
							"replicas":       int64(1),
							"minReplicas":    int64(0),
							"maxReplicas":    int64(2147483647),
							"rayStartParams": map[string]any{},
							"template":       map[string]any{"spec": map[string]any{"containers": []any{}}},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 IntOrString port overflow",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"rayStartParams": map[string]any{},
						"template": map[string]any{
							"spec": map[string]any{
								"containers": []any{
									map[string]any{
										"name":           "ray-head",
										"readinessProbe": map[string]any{"tcpSocket": map[string]any{"port": int64(3000000000)}},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1alpha1 IntOrString port overflow",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1alpha1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"rayStartParams": map[string]any{},
						"template": map[string]any{
							"spec": map[string]any{
								"containers": []any{
									map[string]any{
										"name":           "ray-head",
										"readinessProbe": map[string]any{"tcpSocket": map[string]any{"port": int64(3000000000)}},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 int32 replicas overflow",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"workerGroupSpecs": []any{
						map[string]any{
							"groupName": "w",
							"replicas":  int64(3000000000),
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 int64 terminationGracePeriodSeconds overflow",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"template": map[string]any{
							"spec": map[string]any{
								"terminationGracePeriodSeconds": float64(1e20),
							},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 quantity decimal exponent",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"template": map[string]any{
							"spec": map[string]any{
								"containers": []any{
									map[string]any{
										"name":      "ray-head",
										"resources": map[string]any{"limits": map[string]any{"cpu": "1e2.5"}},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 quantity overflowing exponent",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"template": map[string]any{
							"spec": map[string]any{
								"containers": []any{
									map[string]any{
										"name":      "ray-head",
										"resources": map[string]any{"limits": map[string]any{"cpu": "1e99999999999999999999"}},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 date-time lowercase t/z",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"headService": map[string]any{
							"status": map[string]any{
								"conditions": []any{
									map[string]any{"lastTransitionTime": "2026-01-01t00:00:00z"},
								},
							},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 date-time non-dot fractional separator",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"headService": map[string]any{
							"status": map[string]any{
								"conditions": []any{
									map[string]any{"lastTransitionTime": "2026-01-01T00:00:00X0Z"},
								},
							},
						},
					},
				},
			},
		},
		{
			name:      "RayCluster v1 date-time out-of-range offset",
			crdFile:   "ray.io_rayclusters.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"headGroupSpec": map[string]any{
						"headService": map[string]any{
							"status": map[string]any{
								"conditions": []any{
									map[string]any{"lastTransitionTime": "2026-01-01T00:00:00+99:99"},
								},
							},
						},
					},
				},
			},
		},
		// RayJob v1 and v1alpha1
		{
			name:    "RayJob v1 valid entrypointNumCpus",
			crdFile: "ray.io_rayjobs.yaml",
			version: "v1",
			obj: map[string]any{
				"spec": map[string]any{"entrypointNumCpus": 1.5, "entrypointNumGpus": 0.5},
			},
		},
		{
			name:      "RayJob v1 entrypointNumCpus overflow",
			crdFile:   "ray.io_rayjobs.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{"entrypointNumCpus": float64(1e39)},
			},
		},
		{
			name:      "RayJob v1 entrypointNumGpus overflow",
			crdFile:   "ray.io_rayjobs.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{"entrypointNumGpus": float64(1e39)},
			},
		},
		{
			name:      "RayJob v1alpha1 entrypointNumCpus overflow",
			crdFile:   "ray.io_rayjobs.yaml",
			version:   "v1alpha1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{"entrypointNumCpus": float64(1e39)},
			},
		},
		// RayService v1 and v1alpha1
		{
			name:      "RayService v1 targetPort overflow",
			crdFile:   "ray.io_rayservices.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"serveService": map[string]any{
						"spec": map[string]any{
							"ports": []any{map[string]any{"port": int64(8000), "targetPort": int64(3000000000)}},
						},
					},
				},
			},
		},
		{
			name:      "RayService v1alpha1 targetPort overflow",
			crdFile:   "ray.io_rayservices.yaml",
			version:   "v1alpha1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"serveService": map[string]any{
						"spec": map[string]any{
							"ports": []any{map[string]any{"port": int64(8000), "targetPort": int64(3000000000)}},
						},
					},
				},
			},
		},
		// RayCronJob v1
		{
			name:      "RayCronJob v1 entrypointNumCpus overflow",
			crdFile:   "ray.io_raycronjobs.yaml",
			version:   "v1",
			expectErr: true,
			obj: map[string]any{
				"spec": map[string]any{
					"jobTemplate": map[string]any{
						"spec": map[string]any{"entrypointNumCpus": float64(1e39)},
					},
				},
			},
		},
	}

	validators := map[string]map[string]map[string]apiextensionsvalidation.SchemaValidator{}
	for _, f := range crdFiles {
		crd := loadCRD(t, f)
		validators[f] = map[string]map[string]apiextensionsvalidation.SchemaValidator{}
		for _, v := range crd.Spec.Versions {
			s := schemaForVersion(t, crd, v.Name)
			structural, err := apiextensionsschema.NewStructural(s)
			require.NoError(t, err, "NewStructural failed for %s/%s", f, v.Name)
			errs := apiextensionsschema.ValidateStructural(nil, structural)
			assert.Empty(t, errs, "ValidateStructural failed for %s/%s: %v", f, v.Name, errs)

			validators[f][v.Name] = map[string]apiextensionsvalidation.SchemaValidator{}
			for _, cv := range compatVersions {
				val, _, err := apiextensionsvalidation.NewSchemaValidatorForVersion(s, cv)
				require.NoError(t, err, "NewSchemaValidatorForVersion failed for %s/%s @ %s", f, v.Name, cv)
				validators[f][v.Name][cv.String()] = val
			}
		}
	}

	for _, tc := range cases {
		for _, cv := range compatVersions {
			t.Run(tc.name+"@k8s-"+cv.String(), func(t *testing.T) {
				val := validators[tc.crdFile][tc.version][cv.String()]
				errs := apiextensionsvalidation.ValidateCustomResource(nil, tc.obj, val)
				if tc.expectErr {
					assert.NotEmpty(t, errs, "expected validation error")
				} else {
					assert.Empty(t, errs, "unexpected validation errors: %v", errs)
				}
			})
		}
	}
}
