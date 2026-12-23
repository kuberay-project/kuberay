package v1

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/rand"
)

var _ = Describe("Service externalIPs CRD validation", func() {
	// Use unstructured objects so encoding/json does not strip empty externalIPs slices
	// or synthesize an empty spec object on the wire.
	newHeadGroup := func(headService map[string]any) map[string]any {
		headGroup := map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{
						map[string]any{"name": "ray-head"},
					},
				},
			},
		}
		if headService != nil {
			headGroup["headService"] = runtime.DeepCopyJSON(headService)
		}
		return headGroup
	}

	newObject := func(kind, prefix string, spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "ray.io/v1",
				"kind":       kind,
				"metadata": map[string]any{
					"name":      fmt.Sprintf("%s-%s", prefix, rand.String(6)),
					"namespace": "default",
				},
				"spec": spec,
			},
		}
	}

	validServices := []struct {
		svc  map[string]any
		name string
	}{
		{name: "omitted", svc: nil},
		{name: "empty object", svc: map[string]any{}},
		{name: "empty spec", svc: map[string]any{"spec": map[string]any{}}},
		{name: "empty externalIPs", svc: map[string]any{"spec": map[string]any{"externalIPs": []any{}}}},
	}

	invalidService := map[string]any{
		"spec": map[string]any{
			"externalIPs": []any{"203.0.113.10"},
		},
	}

	It("rejects non-empty externalIPs and accepts empty variants on RayCluster", func() {
		for _, tc := range validServices {
			By("accepting " + tc.name)
			obj := newObject("RayCluster", "extip-rc", map[string]any{
				"headGroupSpec": newHeadGroup(tc.svc),
			})
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, obj)
		}

		rejected := newObject("RayCluster", "extip-rc", map[string]any{
			"headGroupSpec": newHeadGroup(invalidService),
		})
		Expect(k8sClient.Create(ctx, rejected)).To(MatchError(ContainSubstring("headService.spec.externalIPs should not be set")))

		updated := newObject("RayCluster", "extip-rc", map[string]any{
			"headGroupSpec": newHeadGroup(map[string]any{}),
		})
		Expect(k8sClient.Create(ctx, updated)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, updated)
		Expect(unstructured.SetNestedField(updated.Object, runtime.DeepCopyJSON(invalidService), "spec", "headGroupSpec", "headService")).To(Succeed())
		Expect(k8sClient.Update(ctx, updated)).To(MatchError(ContainSubstring("headService.spec.externalIPs should not be set")))
	})

	It("rejects non-empty externalIPs and accepts empty variants on RayJob", func() {
		for _, tc := range validServices {
			By("accepting " + tc.name)
			obj := newObject("RayJob", "extip-rj", map[string]any{
				"entrypoint": "echo ok",
				"rayClusterSpec": map[string]any{
					"headGroupSpec": newHeadGroup(tc.svc),
				},
			})
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, obj)
		}

		rejected := newObject("RayJob", "extip-rj", map[string]any{
			"entrypoint": "echo ok",
			"rayClusterSpec": map[string]any{
				"headGroupSpec": newHeadGroup(invalidService),
			},
		})
		Expect(k8sClient.Create(ctx, rejected)).To(MatchError(ContainSubstring("headService.spec.externalIPs should not be set")))
	})

	It("rejects non-empty externalIPs and accepts empty variants on RayService", func() {
		for _, tc := range validServices {
			By("accepting " + tc.name)
			spec := map[string]any{
				"rayClusterConfig": map[string]any{
					"headGroupSpec": newHeadGroup(tc.svc),
				},
			}
			if tc.svc != nil {
				spec["serveService"] = runtime.DeepCopyJSON(tc.svc)
			}
			obj := newObject("RayService", "extip-rs", spec)
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, obj)
		}

		rejectedHead := newObject("RayService", "extip-rs", map[string]any{
			"rayClusterConfig": map[string]any{
				"headGroupSpec": newHeadGroup(invalidService),
			},
		})
		Expect(k8sClient.Create(ctx, rejectedHead)).To(MatchError(ContainSubstring("headService.spec.externalIPs should not be set")))

		rejectedServe := newObject("RayService", "extip-rs", map[string]any{
			"rayClusterConfig": map[string]any{
				"headGroupSpec": newHeadGroup(nil),
			},
			"serveService": runtime.DeepCopyJSON(invalidService),
		})
		Expect(k8sClient.Create(ctx, rejectedServe)).To(MatchError(ContainSubstring("serveService.spec.externalIPs should not be set")))

		updated := newObject("RayService", "extip-rs", map[string]any{
			"rayClusterConfig": map[string]any{
				"headGroupSpec": newHeadGroup(nil),
			},
			"serveService": map[string]any{},
		})
		Expect(k8sClient.Create(ctx, updated)).To(Succeed())
		DeferCleanup(k8sClient.Delete, ctx, updated)
		Expect(unstructured.SetNestedField(updated.Object, runtime.DeepCopyJSON(invalidService), "spec", "serveService")).To(Succeed())
		Expect(k8sClient.Update(ctx, updated)).To(MatchError(ContainSubstring("serveService.spec.externalIPs should not be set")))
	})

	It("rejects non-empty externalIPs and accepts empty variants on RayCronJob", func() {
		for _, tc := range validServices {
			By("accepting " + tc.name)
			obj := newObject("RayCronJob", "extip-rcj", map[string]any{
				"schedule": "*/5 * * * *",
				"jobTemplate": map[string]any{
					"spec": map[string]any{
						"entrypoint": "echo ok",
						"rayClusterSpec": map[string]any{
							"headGroupSpec": newHeadGroup(tc.svc),
						},
					},
				},
			})
			Expect(k8sClient.Create(ctx, obj)).To(Succeed())
			DeferCleanup(k8sClient.Delete, ctx, obj)
		}

		rejected := newObject("RayCronJob", "extip-rcj", map[string]any{
			"schedule": "*/5 * * * *",
			"jobTemplate": map[string]any{
				"spec": map[string]any{
					"entrypoint": "echo ok",
					"rayClusterSpec": map[string]any{
						"headGroupSpec": newHeadGroup(invalidService),
					},
				},
			},
		})
		Expect(k8sClient.Create(ctx, rejected)).To(MatchError(ContainSubstring("headService.spec.externalIPs should not be set")))
	})
})
