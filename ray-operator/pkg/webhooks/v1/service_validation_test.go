package v1

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

func serviceWithExternalIPs(ips []string) *corev1.Service {
	return &corev1.Service{
		Spec: corev1.ServiceSpec{ExternalIPs: ips},
	}
}

func TestWebhooksServiceExternalIPs(t *testing.T) {
	ctx := t.Context()

	createCases := []struct {
		svc       *corev1.Service
		name      string
		expectErr bool
	}{
		{name: "nil service"},
		{name: "empty service", svc: &corev1.Service{}},
		{name: "empty externalIPs", svc: serviceWithExternalIPs([]string{})},
		{name: "empty string entry", svc: serviceWithExternalIPs([]string{""}), expectErr: true},
		{name: "non-empty externalIPs", svc: serviceWithExternalIPs([]string{"203.0.113.10"}), expectErr: true},
	}

	updateCases := []struct {
		oldSvc    *corev1.Service
		newSvc    *corev1.Service
		name      string
		expectErr bool
	}{
		{name: "nil to nil"},
		{name: "empty to empty", oldSvc: serviceWithExternalIPs([]string{}), newSvc: serviceWithExternalIPs([]string{})},
		{name: "added from nil service", newSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), expectErr: true},
		{name: "added from empty service", oldSvc: &corev1.Service{}, newSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), expectErr: true},
		{name: "added from empty slice", oldSvc: serviceWithExternalIPs([]string{}), newSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), expectErr: true},
		{name: "changed value", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), newSvc: serviceWithExternalIPs([]string{"198.51.100.10"}), expectErr: true},
		{name: "appended value", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), newSvc: serviceWithExternalIPs([]string{"203.0.113.10", "198.51.100.10"}), expectErr: true},
		{name: "shrunk to non-empty", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10", "198.51.100.10"}), newSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), expectErr: true},
		{name: "reordered values", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10", "198.51.100.10"}), newSvc: serviceWithExternalIPs([]string{"198.51.100.10", "203.0.113.10"}), expectErr: true},
		{name: "unchanged single value allowed", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), newSvc: serviceWithExternalIPs([]string{"203.0.113.10"})},
		{name: "cleared to nil slice", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), newSvc: &corev1.Service{}},
		{name: "cleared to empty slice", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), newSvc: serviceWithExternalIPs([]string{})},
		{name: "cleared to nil service", oldSvc: serviceWithExternalIPs([]string{"203.0.113.10"}), newSvc: nil},
	}

	assertErr := func(t *testing.T, err error, expectErr bool, wantField string) {
		t.Helper()
		if !expectErr {
			require.NoError(t, err)
			return
		}
		require.Error(t, err)
		require.True(t, apierrors.IsInvalid(err), "expected Invalid error, got: %v", err)
		require.ErrorContains(t, err, wantField)
		require.ErrorContains(t, err, "should not be set")
	}

	cloneSvc := func(svc *corev1.Service) *corev1.Service {
		if svc == nil {
			return nil
		}
		return svc.DeepCopy()
	}

	t.Run("RayCluster", func(t *testing.T) {
		w := &RayClusterWebhook{}
		const fieldPath = "spec.headGroupSpec.headService.spec.externalIPs"
		newCluster := func(svc *corev1.Service) *rayv1.RayCluster {
			return &rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{HeadService: cloneSvc(svc)},
				},
			}
		}

		for _, tc := range createCases {
			t.Run("create/"+tc.name, func(t *testing.T) {
				_, err := w.ValidateCreate(ctx, newCluster(tc.svc))
				assertErr(t, err, tc.expectErr, fieldPath)
			})
		}
		for _, tc := range updateCases {
			t.Run("update/"+tc.name, func(t *testing.T) {
				oldObj := newCluster(tc.oldSvc)
				oldObj.Finalizers = []string{"example.com/cleanup"}
				newObj := newCluster(tc.newSvc)
				_, err := w.ValidateUpdate(ctx, oldObj, newObj)
				assertErr(t, err, tc.expectErr, fieldPath)
			})
		}
	})

	t.Run("RayJob", func(t *testing.T) {
		w := &RayJobWebhook{}
		const fieldPath = "spec.rayClusterSpec.headGroupSpec.headService.spec.externalIPs"
		newJob := func(svc *corev1.Service) *rayv1.RayJob {
			return &rayv1.RayJob{
				ObjectMeta: metav1.ObjectMeta{Name: "test-job", Namespace: "default"},
				Spec: rayv1.RayJobSpec{
					RayClusterSpec: &rayv1.RayClusterSpec{
						HeadGroupSpec: rayv1.HeadGroupSpec{HeadService: cloneSvc(svc)},
					},
				},
			}
		}

		for _, tc := range createCases {
			t.Run("create/"+tc.name, func(t *testing.T) {
				_, err := w.ValidateCreate(ctx, newJob(tc.svc))
				assertErr(t, err, tc.expectErr, fieldPath)
			})
		}
		for _, tc := range updateCases {
			t.Run("update/"+tc.name, func(t *testing.T) {
				oldObj := newJob(tc.oldSvc)
				oldObj.Finalizers = []string{"example.com/cleanup"}
				newObj := newJob(tc.newSvc)
				_, err := w.ValidateUpdate(ctx, oldObj, newObj)
				assertErr(t, err, tc.expectErr, fieldPath)
			})
		}

		selectorJob := func() *rayv1.RayJob {
			return &rayv1.RayJob{
				ObjectMeta: metav1.ObjectMeta{Name: "test-job", Namespace: "default"},
				Spec: rayv1.RayJobSpec{
					ClusterSelector: map[string]string{"ray.io/cluster": "existing"},
				},
			}
		}
		t.Run("create/clusterSelector nil RayClusterSpec", func(t *testing.T) {
			_, err := w.ValidateCreate(ctx, selectorJob())
			require.NoError(t, err)
		})
		t.Run("update/nil to nil RayClusterSpec", func(t *testing.T) {
			_, err := w.ValidateUpdate(ctx, selectorJob(), selectorJob())
			require.NoError(t, err)
		})
		t.Run("update/nil RayClusterSpec to externalIPs rejected", func(t *testing.T) {
			_, err := w.ValidateUpdate(ctx, selectorJob(), newJob(serviceWithExternalIPs([]string{"203.0.113.10"})))
			assertErr(t, err, true, fieldPath)
		})
		t.Run("update/externalIPs to nil RayClusterSpec allowed", func(t *testing.T) {
			_, err := w.ValidateUpdate(ctx, newJob(serviceWithExternalIPs([]string{"203.0.113.10"})), selectorJob())
			require.NoError(t, err)
		})
	})

	t.Run("RayService", func(t *testing.T) {
		w := &RayServiceWebhook{}
		const headFieldPath = "spec.rayClusterConfig.headGroupSpec.headService.spec.externalIPs"
		const serveFieldPath = "spec.serveService.spec.externalIPs"
		newService := func(headSvc, serveSvc *corev1.Service) *rayv1.RayService {
			return &rayv1.RayService{
				ObjectMeta: metav1.ObjectMeta{Name: "test-service", Namespace: "default"},
				Spec: rayv1.RayServiceSpec{
					RayClusterSpec: rayv1.RayClusterSpec{
						HeadGroupSpec: rayv1.HeadGroupSpec{HeadService: cloneSvc(headSvc)},
					},
					ServeService: cloneSvc(serveSvc),
				},
			}
		}

		for _, tc := range createCases {
			t.Run("create/headService/"+tc.name, func(t *testing.T) {
				_, err := w.ValidateCreate(ctx, newService(tc.svc, nil))
				assertErr(t, err, tc.expectErr, headFieldPath)
			})
			t.Run("create/serveService/"+tc.name, func(t *testing.T) {
				_, err := w.ValidateCreate(ctx, newService(nil, tc.svc))
				assertErr(t, err, tc.expectErr, serveFieldPath)
			})
		}
		for _, tc := range updateCases {
			t.Run("update/headService/"+tc.name, func(t *testing.T) {
				oldObj := newService(tc.oldSvc, nil)
				oldObj.Finalizers = []string{"example.com/cleanup"}
				newObj := newService(tc.newSvc, nil)
				_, err := w.ValidateUpdate(ctx, oldObj, newObj)
				assertErr(t, err, tc.expectErr, headFieldPath)
			})
			t.Run("update/serveService/"+tc.name, func(t *testing.T) {
				oldObj := newService(nil, tc.oldSvc)
				oldObj.Finalizers = []string{"example.com/cleanup"}
				newObj := newService(nil, tc.newSvc)
				_, err := w.ValidateUpdate(ctx, oldObj, newObj)
				assertErr(t, err, tc.expectErr, serveFieldPath)
			})
		}
		t.Run("create/both headService and serveService rejected", func(t *testing.T) {
			svc := serviceWithExternalIPs([]string{"203.0.113.10"})
			_, err := w.ValidateCreate(ctx, newService(svc, svc))
			assertErr(t, err, true, headFieldPath)
			assertErr(t, err, true, serveFieldPath)
		})
	})
}
