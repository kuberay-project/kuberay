package v1

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

func TestWebhookServiceValidation(t *testing.T) {
	ctx := context.Background()

	newRayCluster := func(name string, headSvc *corev1.Service, svcType corev1.ServiceType) *rayv1.RayCluster {
		return &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					HeadService: headSvc,
					ServiceType: svcType,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head"}}},
					},
				},
			},
		}
	}

	t.Run("RayCluster webhook rejects ExternalName and externalName", func(t *testing.T) {
		w := &RayClusterWebhook{}
		_, err := w.ValidateCreate(ctx, newRayCluster("rc-type", &corev1.Service{
			Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeExternalName},
		}, ""))
		require.ErrorContains(t, err, "ExternalName")

		_, err = w.ValidateCreate(ctx, newRayCluster("rc-ext", &corev1.Service{
			Spec: corev1.ServiceSpec{ExternalName: "other-svc.other-ns.svc.cluster.local"},
		}, ""))
		require.ErrorContains(t, err, "externalName")

		_, err = w.ValidateCreate(ctx, newRayCluster("rc-svctype", nil, corev1.ServiceTypeExternalName))
		require.ErrorContains(t, err, "ExternalName")
	})

	t.Run("RayCluster webhook enforces immutable headService.metadata.name", func(t *testing.T) {
		w := &RayClusterWebhook{}
		oldUnset := newRayCluster("rc-imm", nil, "")
		newWithName := newRayCluster("rc-imm", &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "custom-head-svc"},
		}, "")
		_, err := w.ValidateUpdate(ctx, oldUnset, newWithName)
		require.ErrorContains(t, err, "headService.metadata.name is immutable")

		oldWithName := newRayCluster("rc-imm", &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "head-a"},
		}, "")
		newChanged := newRayCluster("rc-imm", &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "head-b"},
		}, "")
		_, err = w.ValidateUpdate(ctx, oldWithName, newChanged)
		require.ErrorContains(t, err, "headService.metadata.name is immutable")

		newSameNameNewAnnotations := newRayCluster("rc-imm", &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "head-a",
				Annotations: map[string]string{"k": "v"},
			},
		}, "")
		_, err = w.ValidateUpdate(ctx, oldWithName, newSameNameNewAnnotations)
		require.NoError(t, err)
	})

	t.Run("RayJob webhook validates headService and immutability", func(t *testing.T) {
		w := &RayJobWebhook{}
		oldJob := &rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{Name: "rj-imm", Namespace: "default"},
			Spec: rayv1.RayJobSpec{
				RayClusterSpec: &newRayCluster("rc", nil, "").Spec,
			},
		}
		badTypeJob := oldJob.DeepCopy()
		badTypeJob.Spec.RayClusterSpec.HeadGroupSpec.HeadService = &corev1.Service{
			Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeExternalName},
		}
		_, err := w.ValidateCreate(ctx, badTypeJob)
		require.ErrorContains(t, err, "ExternalName")

		renamedJob := oldJob.DeepCopy()
		renamedJob.Spec.RayClusterSpec.HeadGroupSpec.HeadService = &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "other-head-svc"},
		}
		_, err = w.ValidateUpdate(ctx, oldJob, renamedJob)
		require.ErrorContains(t, err, "headService.metadata.name is immutable")
	})

	t.Run("RayService webhook validates headService, serveService, and immutability", func(t *testing.T) {
		w := &RayServiceWebhook{}
		oldSvc := &rayv1.RayService{
			ObjectMeta: metav1.ObjectMeta{Name: "rs-imm", Namespace: "default"},
			Spec: rayv1.RayServiceSpec{
				RayClusterSpec: newRayCluster("rc", nil, "").Spec,
			},
		}
		badServeType := oldSvc.DeepCopy()
		badServeType.Spec.ServeService = &corev1.Service{
			Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeExternalName},
		}
		_, err := w.ValidateCreate(ctx, badServeType)
		require.ErrorContains(t, err, "ExternalName")

		badServeExternalName := oldSvc.DeepCopy()
		badServeExternalName.Spec.ServeService = &corev1.Service{
			Spec: corev1.ServiceSpec{ExternalName: "other-svc.other-ns.svc.cluster.local"},
		}
		_, err = w.ValidateCreate(ctx, badServeExternalName)
		require.ErrorContains(t, err, "externalName")

		badHeadType := oldSvc.DeepCopy()
		badHeadType.Spec.RayClusterSpec.HeadGroupSpec.HeadService = &corev1.Service{
			Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeExternalName},
		}
		_, err = w.ValidateCreate(ctx, badHeadType)
		require.ErrorContains(t, err, "ExternalName")

		renamedHead := oldSvc.DeepCopy()
		renamedHead.Spec.RayClusterSpec.HeadGroupSpec.HeadService = &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: "other-head-svc"},
		}
		_, err = w.ValidateUpdate(ctx, oldSvc, renamedHead)
		require.ErrorContains(t, err, "headService.metadata.name is immutable")
	})
}
