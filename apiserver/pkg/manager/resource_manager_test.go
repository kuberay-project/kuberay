package manager

import (
	"context"
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	corev1 "k8s.io/api/core/v1"
	k8errors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/ray-project/kuberay/apiserver/pkg/client"
	"github.com/ray-project/kuberay/apiserver/pkg/util"
	api "github.com/ray-project/kuberay/proto/go_client"
)

func TestPopulateComputeTemplate(t *testing.T) {
	ctx := context.Background()
	namespace := "test-namespace"
	headConfigMapName := "head"
	workerConfigMapName := "worker"

	headConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      headConfigMapName,
			Namespace: namespace,
		},
		Data: map[string]string{
			"name":      headConfigMapName,
			"namespace": namespace,
			"cpu":       "2",
			"memory":    "4",
		},
	}
	workerConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      workerConfigMapName,
			Namespace: namespace,
		},
		Data: map[string]string{
			"name":      workerConfigMapName,
			"namespace": namespace,
			"cpu":       "2",
			"memory":    "4",
		},
	}

	clusterSpec := &api.ClusterSpec{
		HeadGroupSpec: &api.HeadGroupSpec{
			ComputeTemplate: headConfigMapName,
		},
		WorkerGroupSpec: []*api.WorkerGroupSpec{
			{
				ComputeTemplate: workerConfigMapName,
			},
		},
	}

	// mock controller
	ctrl := gomock.NewController(t)

	// mock client manager
	mockClientManager := NewMockClientManagerInterface(ctrl)
	mockKubeClient := client.NewMockKubernetesClientInterface(ctrl)
	mockClientManager.EXPECT().KubernetesClient().Return(mockKubeClient).Times(2)

	// mock config map client
	fakeClientset := kubernetesfake.NewClientset(headConfigMap, workerConfigMap)
	configMapClient := fakeClientset.CoreV1().ConfigMaps(namespace)
	mockKubeClient.EXPECT().ConfigMapClient(namespace).Return(configMapClient).Times(2)

	// Run
	resourceManager := NewResourceManager(mockClientManager)
	computeTemplates, err := resourceManager.PopulateComputeTemplate(ctx, clusterSpec, namespace)

	// Assert
	require.NoError(t, err)
	assert.Len(t, computeTemplates, 2)
	assert.Contains(t, computeTemplates, headConfigMapName)
	assert.Contains(t, computeTemplates, workerConfigMapName)
}

func TestComputeTemplateAuthErrors(t *testing.T) {
	gr := schema.GroupResource{Resource: "configmaps"}
	tests := []struct {
		name     string
		k8sErr   error
		wantCode codes.Code
	}{
		{
			name:     "unauthorized maps to Unauthenticated",
			k8sErr:   k8errors.NewUnauthorized("invalid"),
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "forbidden maps to PermissionDenied",
			k8sErr:   k8errors.NewForbidden(gr, "ct", errors.New("denied")),
			wantCode: codes.PermissionDenied,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockClientManager := NewMockClientManagerInterface(ctrl)
			mockKubeClient := client.NewMockKubernetesClientInterface(ctrl)
			mockClientManager.EXPECT().KubernetesClient().Return(mockKubeClient).Times(2)

			fakeClientset := kubernetesfake.NewClientset()
			fakeClientset.PrependReactor("create", "configmaps", func(_ k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.k8sErr
			})
			fakeClientset.PrependReactor("get", "configmaps", func(_ k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.k8sErr
			})
			mockKubeClient.EXPECT().ConfigMapClient("team-b").Return(fakeClientset.CoreV1().ConfigMaps("team-b")).Times(2)

			resourceManager := NewResourceManager(mockClientManager)
			_, err := resourceManager.CreateComputeTemplate(t.Context(), &api.ComputeTemplate{
				Name:      "ct",
				Namespace: "team-b",
				Cpu:       1,
				Memory:    1,
			})
			require.Error(t, err)
			assert.True(t, util.IsUserErrorCodeMatch(err, tc.wantCode), "got err=%v", err)
		})
	}
}
