/*

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package ray

import (
	"context"
	"encoding/base64"
	"errors"
	"math"
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	certmanagerv1 "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	. "github.com/onsi/ginkgo/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/batchscheduler"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/common"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/expectations"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/metrics/mocks"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	"github.com/ray-project/kuberay/ray-operator/pkg/client/clientset/versioned/scheme"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
	"github.com/ray-project/kuberay/ray-operator/test/support"
)

var (
	namespaceStr            string
	instanceName            string
	enableInTreeAutoscaling bool
	headGroupNameStr        string
	groupNameStr            string
	expectReplicaNum        int32
	expectNumOfHostNum      int32
	testPods                []runtime.Object
	testPodsNoHeadIP        []runtime.Object
	testRayCluster          *rayv1.RayCluster
	headSelector            labels.Selector
	headNodeIP              string
	headNodeName            string
	testServices            []runtime.Object
	workerSelector          labels.Selector
	workersToDelete         []string
)

const (
	// MultiKueueController represents the vaue of the MultiKueue controller
	MultiKueueController = "kueue.x-k8s.io/multikueue"
)

func setupTest(t *testing.T) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	namespaceStr = "default"
	instanceName = "raycluster-sample"
	enableInTreeAutoscaling = true
	headGroupNameStr = "head-group"
	groupNameStr = "small-group"
	expectReplicaNum = 3
	expectNumOfHostNum = 1
	workersToDelete = []string{"pod1", "pod2"}
	headNodeIP = "1.2.3.4"
	headNodeName = "headNode"
	testPods = []runtime.Object{
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      headNodeName,
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeTypeLabelKey:  string(rayv1.HeadNode),
					utils.RayNodeGroupLabelKey: headGroupNameStr,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "ray-head",
						Image:   "rayproject/autoscaler",
						Command: []string{"python"},
						Args:    []string{"/opt/code.py"},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: headNodeIP,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:  "ray-head",
						State: corev1.ContainerState{},
					},
				},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod1",
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeGroupLabelKey: groupNameStr,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "ray-worker",
						Image:   "rayproject/autoscaler",
						Command: []string{"echo"},
						Args:    []string{"Hello Ray"},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:  "ray-worker",
						State: corev1.ContainerState{},
					},
				},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod2",
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeGroupLabelKey: groupNameStr,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "ray-worker",
						Image:   "rayproject/autoscaler",
						Command: []string{"echo"},
						Args:    []string{"Hello Ray"},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:  "ray-worker",
						State: corev1.ContainerState{},
					},
				},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod3",
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeGroupLabelKey: groupNameStr,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "ray-worker",
						Image:   "rayproject/autoscaler",
						Command: []string{"echo"},
						Args:    []string{"Hello Ray"},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:  "ray-worker",
						State: corev1.ContainerState{},
					},
				},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod4",
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeGroupLabelKey: groupNameStr,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "ray-worker",
						Image:   support.GetRayImage(),
						Command: []string{"echo"},
						Args:    []string{"Hello Ray"},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:  "ray-worker",
						State: corev1.ContainerState{},
					},
				},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod5",
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeGroupLabelKey: groupNameStr,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "ray-worker",
						Image:   support.GetRayImage(),
						Command: []string{"echo"},
						Args:    []string{"Hello Ray"},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:  "ray-worker",
						State: corev1.ContainerState{},
					},
				},
			},
		},
	}
	testPodsNoHeadIP = []runtime.Object{
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      headNodeName,
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeTypeLabelKey:  string(rayv1.HeadNode),
					utils.RayNodeGroupLabelKey: headGroupNameStr,
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				PodIP: "",
			},
		},
	}
	testRayCluster = &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      instanceName,
			Namespace: namespaceStr,
		},
		Spec: rayv1.RayClusterSpec{
			EnableInTreeAutoscaling: &enableInTreeAutoscaling,
			HeadGroupSpec: rayv1.HeadGroupSpec{
				RayStartParams: map[string]string{
					"port":                "6379",
					"object-manager-port": "12345",
					"node-manager-port":   "12346",
					"object-store-memory": "100000000",
					"num-cpus":            "1",
				},
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{
								Name:    "ray-head",
								Image:   support.GetRayImage(),
								Command: []string{"python"},
								Args:    []string{"/opt/code.py"},
								Env: []corev1.EnvVar{
									{
										Name: "MY_POD_IP",
										ValueFrom: &corev1.EnvVarSource{
											FieldRef: &corev1.ObjectFieldSelector{
												FieldPath: "status.podIP",
											},
										},
									},
								},
							},
						},
					},
				},
			},
			WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
				{
					Replicas:    new(expectReplicaNum),
					MinReplicas: ptr.To[int32](0),
					MaxReplicas: ptr.To[int32](10000),
					NumOfHosts:  expectNumOfHostNum,
					GroupName:   groupNameStr,
					RayStartParams: map[string]string{
						"port":     "6379",
						"num-cpus": "1",
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:    "ray-worker",
									Image:   support.GetRayImage(),
									Command: []string{"echo"},
									Args:    []string{"Hello Ray"},
									Env: []corev1.EnvVar{
										{
											Name: "MY_POD_IP",
											ValueFrom: &corev1.EnvVarSource{
												FieldRef: &corev1.ObjectFieldSelector{
													FieldPath: "status.podIP",
												},
											},
										},
									},
								},
							},
						},
					},
					ScaleStrategy: rayv1.ScaleStrategy{
						WorkersToDelete: workersToDelete,
					},
				},
			},
		},
	}

	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	if err != nil {
		t.Errorf("failed to build head service: %v", err)
	}
	// K8s automatically sets TargetPort to the same value as Port. So we mimic that behavior here.
	for i, port := range headService.Spec.Ports {
		headService.Spec.Ports[i].TargetPort = intstr.IntOrString{IntVal: port.Port}
	}
	testServices = []runtime.Object{
		headService,
	}

	instanceReqValue := []string{instanceName}
	instanceReq, err := labels.NewRequirement(
		utils.RayClusterLabelKey,
		selection.Equals,
		instanceReqValue)
	require.NoError(t, err, "Fail to create requirement")
	groupNameReqValue := []string{groupNameStr}
	groupNameReq, err := labels.NewRequirement(
		utils.RayNodeGroupLabelKey,
		selection.Equals,
		groupNameReqValue)
	require.NoError(t, err, "Fail to create requirement")
	headNameReqValue := []string{headGroupNameStr}
	headNameReq, err := labels.NewRequirement(
		utils.RayNodeGroupLabelKey,
		selection.Equals,
		headNameReqValue)
	require.NoError(t, err, "Fail to create requirement")
	headSelector = labels.NewSelector().Add(*headNameReq)
	workerSelector = labels.NewSelector().Add(*instanceReq).Add(*groupNameReq)
}

func TestReconcile_RemoveWorkersToDelete_RandomDelete(t *testing.T) {
	setupTest(t)

	// TODO (kevin85421): The tests in this file are not independent. As a workaround,
	// I added the assertion to prevent the test logic from being affected by other changes.
	// However, we should refactor the tests in the future.

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup (2) The goal state of the workerGroup is 3 replicas. (3) ENABLE_RANDOM_POD_DELETE is set to true.
	defer os.Unsetenv(utils.ENABLE_RANDOM_POD_DELETE)

	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
	expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
	assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")

	// Pod random deletion is enabled in the following two cases:
	// Case 1: If Autoscaler is disabled, we will always enable random Pod deletion no matter the value of the feature flag.
	// Case 2: If Autoscaler is enabled, we will respect the value of the feature flag. If the feature flag environment variable
	// 		   is not set, we will disable random Pod deletion by default.
	// Here, we enable the Autoscaler and set the feature flag `ENABLE_RANDOM_POD_DELETE` to true to enable random Pod deletion.
	os.Setenv(utils.ENABLE_RANDOM_POD_DELETE, "true")
	enableInTreeAutoscaling := true

	tests := []struct {
		name            string
		workersToDelete []string
		numRandomDelete int
	}{
		// The random Pod deletion (diff < 0) will delete Pod based on the index of the Pod list.
		// That is, it will firstly delete Pod1, then Pod2, then Pod3, then Pod4, then Pod5. Hence,
		// we need to test the different cases of the workersToDelete to make sure both Pod deletion
		// works as expected.
		{
			name: "Set WorkersToDelete to pod1 and pod2.",
			// The pod1 and pod2 will be deleted.
			workersToDelete: []string{"pod1", "pod2"},
			numRandomDelete: 0,
		},
		{
			name: "Set WorkersToDelete to pod3 and pod4",
			// The pod3 and pod4 will be deleted. If the random Pod deletion is triggered, it will firstly delete pod1 and make the test fail.
			workersToDelete: []string{"pod3", "pod4"},
			numRandomDelete: 0,
		},
		{
			name: "Set WorkersToDelete to pod1 and pod5",
			// The pod1 and pod5 will be deleted.
			workersToDelete: []string{"pod1", "pod5"},
			numRandomDelete: 0,
		},
		{
			name: "Set WorkersToDelete to pod2 and NonExistentPod",
			// The pod2 will be deleted, and 1 pod will be deleted randomly to meet `expectedNumWorkerPods`.
			workersToDelete: []string{"pod2", "NonExistentPod"},
			numRandomDelete: 1,
		},
		{
			name: "Set WorkersToDelete to NonExistentPod1 and NonExistentPod1",
			// Two Pods will be deleted randomly to meet `expectedNumWorkerPods`.
			workersToDelete: []string{"NonExistentPod1", "NonExistentPod2"},
			numRandomDelete: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Initialize a fake client with newScheme and runtimeObjects.
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
			ctx := context.Background()
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get pod list")
			numAllPods := len(podList.Items)
			numWorkerPods := numAllPods - 1 // -1 for the head pod
			assert.Equal(t, len(testPods), numAllPods, "Init pod list len is wrong")

			// Sanity check
			testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = tc.workersToDelete
			testRayCluster.Spec.EnableInTreeAutoscaling = &enableInTreeAutoscaling
			expectedNumWorkersToDelete := numWorkerPods - expectedNumWorkerPods
			nonExistentPodSet := make(map[string]struct{})
			for _, podName := range testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete {
				exist := false
				for _, pod := range podList.Items {
					if pod.Name == podName {
						exist = true
						break
					}
				}
				if !exist {
					nonExistentPodSet[podName] = struct{}{}
				}
			}

			// Simulate the Ray Autoscaler attempting to scale down.
			assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete, expectedNumWorkersToDelete)
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
			require.NoError(t, err, "Fail to reconcile Pods")
			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: workerSelector,
				Namespace:     namespaceStr,
			})
			require.NoError(t, err, "Fail to get pod list after reconcile")
			assert.Len(t, podList.Items, expectedNumWorkerPods,
				"Replica number is wrong after reconcile expect %d actual %d", expectReplicaNum, len(podList.Items))

			// Check if the workersToDelete are deleted.
			for _, pod := range podList.Items {
				assert.NotContainsf(t, tc.workersToDelete, pod.Name, "WorkersToDelete is not actually deleted, %s", pod.Name)
			}
			numRandomDelete := expectedNumWorkersToDelete - (len(tc.workersToDelete) - len(nonExistentPodSet))
			assert.Equal(t, tc.numRandomDelete, numRandomDelete)
		})
	}
}

func TestReconcile_RemoveWorkersToDelete_NoRandomDelete(t *testing.T) {
	setupTest(t)

	// TODO (kevin85421): The tests in this file are not independent. As a workaround,
	// I added the assertion to prevent the test logic from being affected by other changes.
	// However, we should refactor the tests in the future.

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup (2) The goal state of the workerGroup is 3 replicas. (3) Disable random Pod deletion.
	defer os.Unsetenv(utils.ENABLE_RANDOM_POD_DELETE)

	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
	expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
	assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")

	// If Autoscaler is enabled, we will respect the value of the feature flag. If the feature flag environment variable
	// is not set, we will disable random Pod deletion by default. Hence, this test will disable random Pod deletion.
	// In this case, the cluster won't achieve the target state (i.e., `expectedNumWorkerPods` worker Pods) in one reconciliation.
	// Instead, the Ray Autoscaler will gradually scale down the cluster in subsequent reconciliations until it reaches the target state.
	os.Unsetenv(utils.ENABLE_RANDOM_POD_DELETE)
	enableInTreeAutoscaling := true

	tests := []struct {
		name            string
		workersToDelete []string
		numNonExistPods int
	}{
		{
			name: "Set WorkersToDelete to pod2 and pod3.",
			// The pod2 and pod3 will be deleted. The number of remaining Pods will be 3.
			workersToDelete: []string{"pod2", "pod3"},
			numNonExistPods: 0,
		},
		{
			name: "Set WorkersToDelete to pod2 and NonExistentPod",
			// Only pod2 will be deleted. The number of remaining Pods will be 4.
			workersToDelete: []string{"pod2", "NonExistentPod"},
			numNonExistPods: 1,
		},
		{
			name: "Set WorkersToDelete to NonExistentPod1 and NonExistentPod1",
			// No Pod will be deleted. The number of remaining Pods will be 5.
			workersToDelete: []string{"NonExistentPod1", "NonExistentPod2"},
			numNonExistPods: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Initialize a fake client with newScheme and runtimeObjects.
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
			ctx := context.Background()
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get pod list")
			numAllPods := len(podList.Items)
			numWorkerPods := numAllPods - 1 // -1 for the head pod
			assert.Equal(t, len(testPods), numAllPods, "Init pod list len is wrong")

			// Sanity check
			testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = tc.workersToDelete
			testRayCluster.Spec.EnableInTreeAutoscaling = &enableInTreeAutoscaling

			// Because we disable random Pod deletion, only the Pods in the `workersToDelete` will be deleted.
			expectedNumWorkersToDelete := numWorkerPods - expectedNumWorkerPods - tc.numNonExistPods

			// Simulate the Ray Autoscaler attempting to scale down.
			assert.Equal(t, expectedNumWorkersToDelete, len(testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete)-tc.numNonExistPods)

			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
			require.NoError(t, err, "Fail to reconcile Pods")
			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: workerSelector,
				Namespace:     namespaceStr,
			})
			require.NoError(t, err, "Fail to get pod list after reconcile")
			assert.Equal(t, expectedNumWorkersToDelete, numWorkerPods-len(podList.Items))

			// Check if the workersToDelete are deleted.
			for _, pod := range podList.Items {
				assert.NotContainsf(t, tc.workersToDelete, pod.Name, "WorkersToDelete is not actually deleted, %s", pod.Name)
			}
		})
	}
}

func TestReconcile_RandomDelete_OK(t *testing.T) {
	setupTest(t)

	// Pod random deletion is enabled in the following two cases:
	// Case 1: If Autoscaler is disabled, we will always enable random Pod deletion no matter the value of the feature flag.
	// Case 2: If Autoscaler is enabled, we will respect the value of the feature flag. If the feature flag environment variable
	// 		   is not set, we will disable random Pod deletion by default.
	// Here, we disable the Autoscaler to enable random Pod deletion.
	testRayCluster.Spec.EnableInTreeAutoscaling = nil

	var localExpectReplicaNum int32 = 2
	testRayCluster.Spec.WorkerGroupSpecs[0].Replicas = &localExpectReplicaNum

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()

	podList := corev1.PodList{}
	err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))

	require.NoError(t, err, "Fail to get pod list")

	assert.Len(t, podList.Items, len(testPods), "Init pod list len is wrong")
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile Pods")

	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})

	require.NoError(t, err, "Fail to get pod list after reconcile")

	assert.Len(t, podList.Items, int(localExpectReplicaNum),
		"Replica number is wrong after reconcile expect %d actual %d", expectReplicaNum, len(podList.Items))

	for _, pod := range podList.Items {
		assert.NotContainsf(t, workersToDelete, pod.Name, "WorkersToDelete is not actually deleted, %s", pod.Name)
	}
}

func TestReconcile_PodDeleted_Diff0_OK(t *testing.T) {
	setupTest(t)

	// TODO (kevin85421): The tests in this file are not independent. As a workaround,
	// I added the assertion to prevent the test logic from being affected by other changes.
	// However, we should refactor the tests in the future.

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup (2) The goal state of the workerGroup is 3 replicas. (3) Set the workersToDelete to empty.
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{}
	expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
	assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")

	// This test makes some assumptions about the testPods object.
	// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
	assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
	numHeadPods := 1
	oldNumWorkerPods := len(testPods) - numHeadPods

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()

	// Get the pod list from the fake client.
	podList := corev1.PodList{}
	err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

	// Simulate the deletion of 2 worker Pods. After the deletion, the number of worker Pods should be 3.
	err = fakeClient.Delete(ctx, &podList.Items[3])
	require.NoError(t, err, "Fail to delete pod")
	err = fakeClient.Delete(ctx, &podList.Items[4])
	require.NoError(t, err, "Fail to delete pod")

	// Initialize a new RayClusterReconciler.
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Since the desired state of the workerGroup is 3 replicas,
	// the controller will not create or delete any worker Pods.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile Pods")

	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get pod list after reconcile")
	assert.Len(t, podList.Items, expectedNumWorkerPods,
		"Replica number is wrong after reconcile expect %d actual %d", expectedNumWorkerPods, len(podList.Items))
}

func TestReconcile_PodDeleted_DiffLess0_OK(t *testing.T) {
	setupTest(t)

	// TODO (kevin85421): The tests in this file are not independent. As a workaround,
	// I added the assertion to prevent the test logic from being affected by other changes.
	// However, we should refactor the tests in the future.

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup (2) The goal state of the workerGroup is 3 replicas. (3) Set the workersToDelete to empty.
	// (4) Disable Autoscaler.
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{}
	expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
	assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")
	testRayCluster.Spec.EnableInTreeAutoscaling = nil

	// This test makes some assumptions about the testPods object.
	// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
	assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
	numHeadPods := 1
	oldNumWorkerPods := len(testPods) - numHeadPods

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()

	// Get the pod list from the fake client.
	podList := corev1.PodList{}
	ctx := context.Background()
	err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

	// Simulate the deletion of 1 worker Pod. After the deletion, the number of worker Pods should be 4.
	err = fakeClient.Delete(ctx, &podList.Items[3])
	require.NoError(t, err, "Fail to delete pod")

	// Initialize a new RayClusterReconciler.
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Since the desired state of the workerGroup is 3 replicas, the controller
	// will delete a worker Pod randomly to reach the goal state.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile Pods")

	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get pod list after reconcile")

	// The number of worker Pods should be 3.
	assert.Len(t, podList.Items, expectedNumWorkerPods,
		"Replica number is wrong after reconcile expect %d actual %d", expectReplicaNum, len(podList.Items))
}

func TestReconcile_Diff0_WorkersToDelete_OK(t *testing.T) {
	setupTest(t)

	// TODO (kevin85421): The tests in this file are not independent. As a workaround,
	// I added the assertion to prevent the test logic from being affected by other changes.
	// However, we should refactor the tests in the future.

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup
	// (2) The goal state of the workerGroup is 3 replicas.
	// (3) The workersToDelete has 2 worker Pods (pod3 and pod4). => Simulate the autoscaler scale-down.
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
	expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
	assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{"pod3", "pod4"}

	// This test makes some assumptions about the testPods object.
	// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
	assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
	numHeadPods := 1
	oldNumWorkerPods := len(testPods) - numHeadPods

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()

	// Get the pod list from the fake client.
	podList := corev1.PodList{}
	err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

	// Initialize a new RayClusterReconciler.
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Pod3 and Pod4 should be deleted because of the workersToDelete.
	// Hence, no failed Pods should exist in `podList`.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile Pods")

	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get pod list after reconcile")

	assert.Len(t, podList.Items, expectedNumWorkerPods)
	assert.Equal(t, expectedNumWorkerPods, getNotFailedPodItemNum(podList),
		"Replica number is wrong after reconcile expect %d actual %d", expectReplicaNum, getNotFailedPodItemNum(podList))
}

func TestReconcile_CreateFailureDoesNotBlockOtherWorkerGroups(t *testing.T) {
	tests := []struct {
		name              string
		multiHostIndexing bool
		groupANumOfHosts  int32
	}{
		{
			name:              "single-host group with RayMultiHostIndexing enabled",
			multiHostIndexing: true,
			groupANumOfHosts:  1,
		},
		{
			name:              "single-host group with RayMultiHostIndexing disabled",
			multiHostIndexing: false,
			groupANumOfHosts:  1,
		},
		{
			// Group A is reconciled by reconcileMultiHostWorkerGroup.
			name:              "multi-host group with RayMultiHostIndexing enabled",
			multiHostIndexing: true,
			groupANumOfHosts:  2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setupTest(t)
			features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, tc.multiHostIndexing)

			// This test makes some assumptions about the testRayCluster object.
			// (1) 1 workerGroup (small-group)
			// (2) The goal state of the workerGroup is 3 replicas.
			assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
			assert.Equal(t, 3, int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas), "This test assumes the expected number of worker pods is 3.")
			// `testPods` contains 6 pods, including 1 head pod and 5 worker pods in small-group.
			assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")

			// Group B (small-group) has 5 Pods, and the autoscaler asks to delete pod3 and pod4.
			groupB := testRayCluster.Spec.WorkerGroupSpecs[0]
			groupB.ScaleStrategy.WorkersToDelete = []string{"pod3", "pod4"}

			// Group A comes first and has no Pods, so the controller will try to create Pods for it.
			groupA := *groupB.DeepCopy()
			groupA.GroupName = "group-a"
			groupA.Replicas = ptr.To[int32](2)
			groupA.NumOfHosts = tc.groupANumOfHosts
			groupA.ScaleStrategy.WorkersToDelete = nil
			testRayCluster.Spec.WorkerGroupSpecs = []rayv1.WorkerGroupSpec{groupA, groupB}

			// Initialize a fake client with testPods. The interceptor makes every Create() fail,
			// simulating the namespace ResourceQuota rejecting Pod creation.
			fakeClient := clientFake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
					return errors.New("exceeded quota")
				},
			}).WithRuntimeObjects(testPods...).Build()
			ctx := context.Background()

			// Initialize a new RayClusterReconciler.
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			err := testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
			// The creation failure in group A should still be surfaced so that the ReplicaFailure condition is set.
			require.ErrorIs(t, err, utils.ErrFailedCreateWorkerPod)

			// Group B's WorkersToDelete should be deleted despite group A's failure.
			// workerSelector selects small-group, which is group B.
			podList := corev1.PodList{}
			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: workerSelector,
				Namespace:     namespaceStr,
			})
			require.NoError(t, err)
			podNames := make([]string, 0, len(podList.Items))
			for _, pod := range podList.Items {
				podNames = append(podNames, pod.Name)
			}
			assert.ElementsMatch(t, []string{"pod1", "pod2", "pod5"}, podNames, "WorkersToDelete of group B should be deleted even though group A failed to create Pods")
		})
	}
}

func TestReconcile_PodCrash_DiffLess0_OK(t *testing.T) {
	setupTest(t)

	defer os.Unsetenv(utils.ENABLE_RANDOM_POD_DELETE)
	// TODO (kevin85421): The tests in this file are not independent. As a workaround,
	// I added the assertion to prevent the test logic from being affected by other changes.
	// However, we should refactor the tests in the future.

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup
	// (2) The goal state of the workerGroup is 3 replicas.
	// (3) The workersToDelete has 1 worker Pod (pod3). => Simulate the autoscaler scale-down.
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
	expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
	assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{"pod3"}
	enableInTreeAutoscaling := true
	testRayCluster.Spec.EnableInTreeAutoscaling = &enableInTreeAutoscaling

	// This test makes some assumptions about the testPods object.
	// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
	assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
	numHeadPods := 1
	oldNumWorkerPods := len(testPods) - numHeadPods

	tests := []struct {
		name                  string
		enableRandomPodDelete bool
	}{
		// When Autoscaler is enabled, the random Pod deletion is controleld by the feature flag `enableRandomPodDelete`.
		{
			name:                  "Enable random Pod deletion",
			enableRandomPodDelete: true,
		},
		{
			name:                  "Disable random Pod deletion",
			enableRandomPodDelete: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Initialize a fake client with newScheme and runtimeObjects.
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
			ctx := context.Background()

			// Get the pod list from the fake client.
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get pod list")
			assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

			// Initialize a new RayClusterReconciler.
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			if tc.enableRandomPodDelete {
				os.Setenv(utils.ENABLE_RANDOM_POD_DELETE, "true")
			} else {
				os.Setenv(utils.ENABLE_RANDOM_POD_DELETE, "false")
			}
			cluster := testRayCluster.DeepCopy()
			// Case 1: enableRandomPodDelete is true.
			// 	Since the desired state of the workerGroup is 3 replicas, the controller will delete a worker Pod randomly.
			//  After the deletion, the number of worker Pods should be 3.
			// Case 2: enableRandomPodDelete is false.
			//  Only the Pod in the `workersToDelete` will be deleted. After the deletion, the number of worker Pods should be 4.
			err = testRayClusterReconciler.reconcilePods(ctx, cluster)
			require.NoError(t, err, "Fail to reconcile Pods")

			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: workerSelector,
				Namespace:     namespaceStr,
			})
			require.NoError(t, err, "Fail to get pod list after reconcile")

			if tc.enableRandomPodDelete {
				// Case 1: enableRandomPodDelete is true.
				assert.Len(t, podList.Items, expectedNumWorkerPods)
				assert.Equal(t, expectedNumWorkerPods, getNotFailedPodItemNum(podList),
					"Replica number is wrong after reconcile expect %d actual %d", expectReplicaNum, getNotFailedPodItemNum(podList))
			} else {
				// Case 2: enableRandomPodDelete is false.
				assert.Len(t, podList.Items, expectedNumWorkerPods+1)
				assert.Equal(t, expectedNumWorkerPods+1, getNotFailedPodItemNum(podList),
					"Replica number is wrong after reconcile expect %d actual %d", expectReplicaNum, getNotFailedPodItemNum(podList))
			}
		})
	}
}

func TestReconcile_PodEvicted_DiffLess0_OK(t *testing.T) {
	setupTest(t)

	tests := []struct {
		name          string
		restartPolicy corev1.RestartPolicy
	}{
		{
			name:          "Pod with RestartPolicyAlways",
			restartPolicy: corev1.RestartPolicyAlways,
		},
		{
			name:          "Pod with RestartPolicyOnFailure",
			restartPolicy: corev1.RestartPolicyOnFailure,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient := clientFake.NewClientBuilder().
				WithRuntimeObjects(testPods...).
				Build()
			ctx := context.Background()
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))

			require.NoError(t, err, "Fail to get pod list")
			assert.Len(t, podList.Items, len(testPods), "Init pod list len is wrong")

			// Simulate head pod get evicted.
			podList.Items[0].Spec.RestartPolicy = tc.restartPolicy
			err = fakeClient.Update(ctx, &podList.Items[0])
			require.NoError(t, err, "Fail to update head Pod restart policy")
			podList.Items[0].Status.Phase = corev1.PodFailed
			err = fakeClient.Status().Update(ctx, &podList.Items[0])
			require.NoError(t, err, "Fail to update head Pod status")

			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
			// The head Pod with the status `Failed` will be deleted, and the function will return an
			// error to requeue the request with a short delay. If the function returns nil, the controller
			// will requeue the request after RAYCLUSTER_DEFAULT_REQUEUE_SECONDS_ENV (default: 300) seconds.
			require.Error(t, err)

			// Filter head pod
			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: headSelector,
				Namespace:     namespaceStr,
			})

			require.NoError(t, err, "Fail to get pod list after reconcile")
			assert.Empty(t, podList.Items,
				"Evicted head should be deleted after reconcile. Actual number of items: %d", len(podList.Items))
		})
	}
}

func TestReconcileHeadService(t *testing.T) {
	setupTest(t)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Mock data
	cluster := testRayCluster.DeepCopy()
	headService1 := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "head-svc-1",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey:  cluster.Name,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
				utils.RayIDLabelKey:       utils.CheckLabel(utils.GenerateIdentifier(cluster.Name, rayv1.HeadNode)),
			},
		},
	}
	headService2 := headService1.DeepCopy()
	headService2.Name = "head-svc-2"

	// Initialize a fake client with newScheme and runtimeObjects.
	runtimeObjects := []runtime.Object{cluster}
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.TODO()
	headServiceSelector := labels.SelectorFromSet(map[string]string{
		utils.RayClusterLabelKey:  cluster.Name,
		utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
		utils.RayIDLabelKey:       utils.CheckLabel(utils.GenerateIdentifier(cluster.Name, rayv1.HeadNode)),
	})

	// Initialize RayCluster reconciler.
	r := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Case 1: Head service does not exist.
	err := r.reconcileHeadService(ctx, cluster)
	require.NoError(t, err, "Fail to reconcile head service")

	// One head service should be created.
	serviceList := corev1.ServiceList{}
	err = fakeClient.List(ctx, &serviceList, &client.ListOptions{
		LabelSelector: headServiceSelector,
		Namespace:     cluster.Namespace,
	})
	require.NoError(t, err, "Fail to get service list")
	assert.Len(t, serviceList.Items, 1, "Service list len is wrong")

	// Case 2: One head service exists.
	err = r.reconcileHeadService(ctx, cluster)
	require.NoError(t, err, "Fail to reconcile head service")

	// The namespace should still have only one head service.
	serviceList = corev1.ServiceList{}
	err = fakeClient.List(ctx, &serviceList, &client.ListOptions{
		LabelSelector: headServiceSelector,
		Namespace:     cluster.Namespace,
	})
	require.NoError(t, err, "Fail to get service list")
	assert.Len(t, serviceList.Items, 1, "Service list len is wrong")

	// Case 3: Two head services exist. This case only happens when users manually create a head service.
	runtimeObjects = []runtime.Object{headService1, headService2}
	fakeClient = clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	serviceList = corev1.ServiceList{}
	err = fakeClient.List(ctx, &serviceList, &client.ListOptions{
		LabelSelector: headServiceSelector,
		Namespace:     cluster.Namespace,
	})
	require.NoError(t, err, "Fail to get service list")
	assert.Len(t, serviceList.Items, 2, "Service list len is wrong")
	r.Client = fakeClient

	// When there are two head services, the reconciler should report an error.
	err = r.reconcileHeadService(ctx, cluster)
	require.Error(t, err, "Reconciler should report an error when there are two head services")
}

func TestReconcileHeadlessService(t *testing.T) {
	setupTest(t)

	// Specify a multi-host worker group
	testRayCluster.Spec.WorkerGroupSpecs[0].NumOfHosts = 4

	// Mock data
	cluster := testRayCluster.DeepCopy()

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Initialize a fake client with newScheme and runtimeObjects.
	runtimeObjects := []runtime.Object{cluster}
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.TODO()

	// Initialize RayCluster reconciler.
	r := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	headlessServiceSelector := labels.SelectorFromSet(map[string]string{
		utils.RayClusterHeadlessServiceLabelKey: cluster.Name,
	})

	// Case 1: Headless service does not exist.
	err := r.reconcileHeadlessService(ctx, cluster)
	require.NoError(t, err, "Fail to reconcile head service")

	// One headless service should be created.
	serviceList := corev1.ServiceList{}
	err = fakeClient.List(ctx, &serviceList, &client.ListOptions{
		LabelSelector: headlessServiceSelector,
		Namespace:     cluster.Namespace,
	})
	expectedName := cluster.Name + utils.DashSymbol + utils.HeadlessServiceSuffix
	require.NoError(t, err, "Fail to get service list")
	assert.Len(t, serviceList.Items, 1, "Service list len is wrong")
	assert.Equal(t, expectedName, serviceList.Items[0].ObjectMeta.Name, "Headless Service name is wrong, expected %s actual %s", expectedName, serviceList.Items[0].ObjectMeta.Name)
	assert.Equal(t, "None", serviceList.Items[0].Spec.ClusterIP, "Created service is not a headless service, ClusterIP is not None")

	// Case 2: Headless service already exists, nothing should be done
	err = r.reconcileHeadlessService(ctx, cluster)
	require.NoError(t, err, "Fail to reconcile head service")

	// The namespace should still have only one headless service.
	serviceList = corev1.ServiceList{}
	err = fakeClient.List(ctx, &serviceList, &client.ListOptions{
		LabelSelector: headlessServiceSelector,
		Namespace:     cluster.Namespace,
	})
	require.NoError(t, err, "Fail to get service list")
	assert.Len(t, serviceList.Items, 1, "Service list len is wrong")
}

func getNotFailedPodItemNum(podList corev1.PodList) int {
	count := 0
	for _, aPod := range podList.Items {
		if aPod.Status.Phase != corev1.PodFailed {
			count++
		}
	}

	return count
}

func TestReconcile_AutoscalerServiceAccount(t *testing.T) {
	setupTest(t)

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()
	saNamespacedName := types.NamespacedName{
		Name:      utils.GetHeadGroupServiceAccountName(testRayCluster),
		Namespace: namespaceStr,
	}
	sa := corev1.ServiceAccount{}
	err := fakeClient.Get(ctx, saNamespacedName, &sa)

	assert.True(t, k8serrors.IsNotFound(err), "Head group service account should not exist yet")

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err = testRayClusterReconciler.reconcileAutoscalerServiceAccount(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile autoscaler ServiceAccount")

	err = fakeClient.Get(ctx, saNamespacedName, &sa)

	require.NoError(t, err, "Fail to get head group ServiceAccount after reconciliation")
}

func TestReconcile_Autoscaler_ServiceAccountName(t *testing.T) {
	setupTest(t)

	// Specify a ServiceAccountName for the head Pod
	myServiceAccount := corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-sa",
			Namespace: namespaceStr,
		},
	}
	cluster := testRayCluster.DeepCopy()
	cluster.Spec.HeadGroupSpec.Template.Spec.ServiceAccountName = myServiceAccount.Name

	// Case 1: There is no ServiceAccount "my-sa" in the Kubernetes cluster
	runtimeObjects := []runtime.Object{}
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()

	// Initialize the reconciler
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// If users specify ServiceAccountName for the head Pod, they need to create a ServiceAccount themselves.
	// However, if KubeRay creates a ServiceAccount for users, the autoscaler may encounter permission issues during
	// zero-downtime rolling updates when RayService is performed. See https://github.com/ray-project/kuberay/pull/1128
	// for more details.
	err := testRayClusterReconciler.reconcileAutoscalerServiceAccount(ctx, cluster)
	require.Error(t, err,
		"When users specify ServiceAccountName for the head Pod, they need to create a ServiceAccount themselves. "+
			"If the ServiceAccount does not exist, the reconciler should return an error. However, err is nil.")

	// Case 2: There is a ServiceAccount "my-sa" in the Kubernetes cluster
	runtimeObjects = []runtime.Object{&myServiceAccount}
	fakeClient = clientFake.NewClientBuilder().WithRuntimeObjects(runtimeObjects...).Build()

	// Initialize the reconciler
	testRayClusterReconciler = &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	err = testRayClusterReconciler.reconcileAutoscalerServiceAccount(ctx, cluster)
	require.NoError(t, err)
}

func TestReconcile_AutoscalerRoleBinding(t *testing.T) {
	setupTest(t)

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()

	rbNamespacedName := types.NamespacedName{
		Name:      instanceName,
		Namespace: namespaceStr,
	}
	rb := rbacv1.RoleBinding{}
	err := fakeClient.Get(ctx, rbNamespacedName, &rb)

	assert.True(t, k8serrors.IsNotFound(err), "autoscaler RoleBinding should not exist yet")

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err = testRayClusterReconciler.reconcileAutoscalerRoleBinding(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile autoscaler RoleBinding")

	err = fakeClient.Get(ctx, rbNamespacedName, &rb)

	require.NoError(t, err, "Fail to get autoscaler RoleBinding after reconciliation")
}

func TestReconcile_UpdateClusterReason(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithObjects(testRayCluster).
		WithStatusSubresource(testRayCluster).
		Build()
	ctx := context.Background()

	namespacedName := types.NamespacedName{
		Name:      instanceName,
		Namespace: namespaceStr,
	}
	cluster := rayv1.RayCluster{}
	err := fakeClient.Get(ctx, namespacedName, &cluster)
	require.NoError(t, err, "Fail to get RayCluster")
	assert.Empty(t, cluster.Status.Reason, "Cluster reason should be empty")

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}
	reason := "test reason"

	newTestRayCluster := testRayCluster.DeepCopy()
	newTestRayCluster.Status.Reason = reason
	inconsistent, err := testRayClusterReconciler.updateRayClusterStatus(ctx, testRayCluster, newTestRayCluster)
	require.NoError(t, err, "Fail to update cluster reason")
	assert.True(t, inconsistent)

	err = fakeClient.Get(ctx, namespacedName, &cluster)
	require.NoError(t, err, "Fail to get RayCluster after updating reason")
	assert.Equal(t, cluster.Status.Reason, reason, "Cluster reason should be updated")
}

func TestUpdateEndpoints(t *testing.T) {
	setupTest(t)

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testServices...).Build()
	ctx := context.Background()
	testRayClusterReconciler := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	if err := testRayClusterReconciler.updateEndpoints(ctx, testRayCluster); err != nil {
		t.Errorf("updateEndpoints failed: %v", err)
	}

	expected := map[string]string{
		utils.ClientPortName:    strconv.Itoa(utils.DefaultClientPort),
		utils.DashboardPortName: strconv.Itoa(utils.DefaultDashboardPort),
		utils.MetricsPortName:   strconv.Itoa(utils.DefaultMetricsPort),
		utils.GcsServerPortName: strconv.Itoa(utils.DefaultGcsServerPort),
		utils.ServingPortName:   strconv.Itoa(utils.DefaultServingPort),
	}
	assert.Equal(t, expected, testRayCluster.Status.Endpoints, "RayCluster status endpoints not updated")
}

func TestGetHeadPodIPAndNameFromGetRayClusterHeadPod(t *testing.T) {
	setupTest(t)

	extraHeadPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unexpectedExtraHeadNode",
			Namespace: namespaceStr,
			Labels: map[string]string{
				utils.RayClusterLabelKey:   instanceName,
				utils.RayNodeTypeLabelKey:  string(rayv1.HeadNode),
				utils.RayNodeGroupLabelKey: headGroupNameStr,
			},
		},
	}

	tests := []struct {
		name         string
		expectedIP   string
		expectedName string
		pods         []runtime.Object
		returnsError bool
	}{
		{
			name:         "get expected Pod IP if there's one head node",
			pods:         testPods,
			expectedIP:   headNodeIP,
			expectedName: headNodeName,
			returnsError: false,
		},
		{
			name:         "no error if there's no head node",
			pods:         []runtime.Object{},
			expectedIP:   "",
			returnsError: false,
		},
		{
			name:         "no error if there's more than one head node",
			pods:         append(testPods, extraHeadPod),
			expectedIP:   "",
			returnsError: true,
		},
		{
			name:         "no error if head pod ip is not yet set",
			pods:         testPodsNoHeadIP,
			expectedIP:   "",
			expectedName: headNodeName,
			returnsError: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(tc.pods...).Build()

			ip, name := "", ""
			headPod, err := common.GetRayClusterHeadPod(context.TODO(), fakeClient, testRayCluster)
			if headPod != nil {
				ip = headPod.Status.PodIP
				name = headPod.Name
			}

			if tc.returnsError {
				require.Error(t, err, "GetRayClusterHeadPod should return error")
			} else {
				require.NoError(t, err, "GetRayClusterHeadPod should not return error")
			}

			assert.Equal(t, tc.expectedIP, ip, "GetRayClusterHeadPod returned unexpected IP")
			assert.Equal(t, tc.expectedName, name, "GetRayClusterHeadPod returned unexpected name")
		})
	}
}

func TestGetHeadServiceIPAndName(t *testing.T) {
	setupTest(t)

	headServiceIP := "1.2.3.4"
	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	if err != nil {
		t.Errorf("failed to build head service: %v", err)
	}
	headService.Spec.ClusterIP = headServiceIP
	testServices = []runtime.Object{
		headService,
	}

	extraHeadService := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unexpectedExtraHeadService",
			Namespace: namespaceStr,
			Labels:    common.HeadServiceLabels(*testRayCluster),
		},
	}

	tests := []struct {
		name         string
		expectedIP   string
		expectedName string
		services     []runtime.Object
		returnsError bool
	}{
		{
			name:         "get expected Service IP if there's one head Service",
			services:     testServices,
			expectedIP:   headServiceIP,
			expectedName: headService.Name,
			returnsError: false,
		},
		{
			name:         "get error if there's no head Service",
			services:     []runtime.Object{},
			expectedIP:   "",
			expectedName: "",
			returnsError: true,
		},
		{
			name:         "get error if there's more than one head Service",
			services:     append(testServices, extraHeadService),
			expectedIP:   "",
			expectedName: "",
			returnsError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(tc.services...).Build()
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			ip, name, err := testRayClusterReconciler.getHeadServiceIPAndName(context.TODO(), testRayCluster)
			if tc.returnsError {
				require.Error(t, err, "getHeadServiceIPAndName should return error")
			} else {
				require.NoError(t, err, "getHeadServiceIPAndName should not return error")
			}

			assert.Equal(t, tc.expectedIP, ip, "getHeadServiceIPAndName returned unexpected IP")
			assert.Equal(t, tc.expectedName, name, "getHeadServiceIPAndName returned unexpected name")
		})
	}
}

func TestGetHeadServiceIPAndNameOnHeadlessService(t *testing.T) {
	setupTest(t)

	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	if err != nil {
		t.Errorf("failed to build head service: %v", err)
	}
	assert.Equal(t, corev1.ClusterIPNone, headService.Spec.ClusterIP, "BuildServiceForHeadPod returned unexpected ClusterIP")

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(headService).WithRuntimeObjects(testPods...).Build()

	testRayClusterReconciler := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	ip, name, err := testRayClusterReconciler.getHeadServiceIPAndName(context.TODO(), testRayCluster)

	require.NoError(t, err)
	assert.Equal(t, headNodeIP, ip, "getHeadServiceIPAndName returned unexpected IP")
	assert.Equal(t, headService.Name, name, "getHeadServiceIPAndName returned unexpected name")
}

func TestUpdateStatusObservedGeneration(t *testing.T) {
	setupTest(t)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// To update the status of RayCluster with `r.Status().Update()`,
	// initialize the runtimeObjects with appropriate context. In KubeRay, the `ClusterIP`
	// and `TargetPort` fields are typically set by the cluster's control plane.
	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	require.NoError(t, err, "Failed to build head service.")
	headService.Spec.ClusterIP = headNodeIP
	for i, port := range headService.Spec.Ports {
		headService.Spec.Ports[i].TargetPort = intstr.IntOrString{IntVal: port.Port}
	}
	runtimeObjects := append(testPods, headService, testRayCluster)

	// To facilitate testing, we set an impossible value for ObservedGeneration.
	// Note that ObjectMeta's `Generation` and `ResourceVersion` don't behave properly in the fake client.
	// [Ref] https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.14.5/pkg/client/fake
	testRayCluster.Status.ObservedGeneration = -1

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()

	// Verify the initial values of `Generation` and `ObservedGeneration`.
	namespacedName := types.NamespacedName{
		Name:      instanceName,
		Namespace: namespaceStr,
	}
	cluster := rayv1.RayCluster{}
	err = fakeClient.Get(ctx, namespacedName, &cluster)
	require.NoError(t, err, "Fail to get RayCluster")
	assert.Equal(t, int64(-1), cluster.Status.ObservedGeneration)
	assert.Equal(t, int64(0), cluster.ObjectMeta.Generation)

	// Initialize RayCluster reconciler.
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Compare the values of `Generation` and `ObservedGeneration` to check if they match.
	newInstance, err := testRayClusterReconciler.calculateStatus(ctx, testRayCluster, nil)
	require.NoError(t, err)
	err = fakeClient.Get(ctx, namespacedName, &cluster)
	require.NoError(t, err)
	assert.Equal(t, cluster.ObjectMeta.Generation, newInstance.Status.ObservedGeneration)
}

func TestReconcile_UpdateClusterState(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithObjects(testRayCluster).
		WithStatusSubresource(testRayCluster).
		Build()
	ctx := context.Background()

	namespacedName := types.NamespacedName{
		Name:      instanceName,
		Namespace: namespaceStr,
	}
	cluster := rayv1.RayCluster{}
	err := fakeClient.Get(ctx, namespacedName, &cluster)
	require.NoError(t, err, "Fail to get RayCluster")
	assert.Empty(t, cluster.Status.State, "Cluster state should be empty")

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	state := rayv1.Ready
	newTestRayCluster := testRayCluster.DeepCopy()
	newTestRayCluster.Status.State = state
	inconsistent, err := testRayClusterReconciler.updateRayClusterStatus(ctx, testRayCluster, newTestRayCluster)
	require.NoError(t, err, "Fail to update cluster state")
	assert.True(t, inconsistent)

	err = fakeClient.Get(ctx, namespacedName, &cluster)
	require.NoError(t, err, "Fail to get RayCluster after updating state")
	assert.Equal(t, cluster.Status.State, state, "Cluster state should be updated")
}

func TestCalculateStatus(t *testing.T) {
	setupTest(t)
	assert.True(t, features.Enabled(features.RayClusterStatusConditions))

	// disable feature gate for the following tests
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, false)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Mock data
	headServiceIP := "aaa.bbb.ccc.ddd"
	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	require.NoError(t, err, "Failed to build head service.")
	headService.Spec.ClusterIP = headServiceIP
	podReadyStatus := corev1.PodStatus{
		PodIP: headNodeIP,
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{
			{
				Type:   corev1.PodReady,
				Status: corev1.ConditionTrue,
			},
		},
	}
	headLabel := map[string]string{
		utils.RayClusterLabelKey:  instanceName,
		utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
	}
	workerLabel := map[string]string{
		utils.RayClusterLabelKey:  instanceName,
		utils.RayNodeTypeLabelKey: string(rayv1.WorkerNode),
	}
	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "headNode",
			Namespace: namespaceStr,
			Labels:    headLabel,
		},
		Status: podReadyStatus,
	}
	runtimeObjects := []runtime.Object{headPod, headService}
	for i := int32(0); i < expectReplicaNum; i++ {
		runtimeObjects = append(runtimeObjects, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "workerNode-" + strconv.Itoa(int(i)),
				Namespace: namespaceStr,
				Labels:    workerLabel,
			},
			Status: podReadyStatus,
		})
	}

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()

	// Initialize a RayCluster reconciler.
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	// Test head information
	newInstance, err := r.calculateStatus(ctx, testRayCluster, nil)
	require.NoError(t, err)
	assert.Equal(t, headNodeIP, newInstance.Status.Head.PodIP)
	assert.Equal(t, headServiceIP, newInstance.Status.Head.ServiceIP)
	assert.Equal(t, headService.Name, newInstance.Status.Head.ServiceName)
	assert.NotNil(t, newInstance.Status.StateTransitionTimes, "Cluster state transition timestamp should be created")
	assert.Equal(t, newInstance.Status.LastUpdateTime, newInstance.Status.StateTransitionTimes[rayv1.Ready])

	// Test reconcilePodsErr with the feature gate disabled
	newInstance, err = r.calculateStatus(ctx, testRayCluster, errors.Join(utils.ErrFailedCreateHeadPod, errors.New("invalid")))
	require.NoError(t, err)
	assert.Empty(t, newInstance.Status.Conditions)

	// enable feature gate for the following tests
	features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, true)

	// Test CheckRayHeadRunningAndReady with head pod running and ready
	newInstance, _ = r.calculateStatus(ctx, testRayCluster, nil)
	assert.True(t, meta.IsStatusConditionPresentAndEqual(newInstance.Status.Conditions, string(rayv1.HeadPodReady), metav1.ConditionTrue))

	// Test CheckRayHeadRunningAndReady with head pod not ready
	headPod.Status.Conditions = []corev1.PodCondition{
		{
			Type:   corev1.PodReady,
			Status: corev1.ConditionFalse,
		},
	}
	runtimeObjects = []runtime.Object{headPod, headService}
	fakeClient = clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	r.Client = fakeClient
	newInstance, _ = r.calculateStatus(ctx, testRayCluster, nil)
	assert.True(t, meta.IsStatusConditionPresentAndEqual(newInstance.Status.Conditions, string(rayv1.HeadPodReady), metav1.ConditionFalse))

	// Test CheckRayHeadRunningAndReady with head pod not running
	headPod.Status.Phase = corev1.PodFailed
	runtimeObjects = []runtime.Object{headPod, headService}
	fakeClient = clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	r.Client = fakeClient
	newInstance, _ = r.calculateStatus(ctx, testRayCluster, nil)
	assert.True(t, meta.IsStatusConditionPresentAndEqual(newInstance.Status.Conditions, string(rayv1.HeadPodReady), metav1.ConditionFalse))

	// Test reconcilePodsErr with the feature gate enabled
	newInstance, err = r.calculateStatus(ctx, testRayCluster, errors.Join(utils.ErrFailedCreateHeadPod, errors.New("invalid")))
	require.NoError(t, err)
	assert.True(t, meta.IsStatusConditionPresentAndEqual(newInstance.Status.Conditions, string(rayv1.RayClusterReplicaFailure), metav1.ConditionTrue))
}

// TestCalculateStatusWithoutDesiredReplicas tests that the cluster CR should not be marked as Ready if
// DesiredWorkerReplicas > 0 and DesiredWorkerReplicas != ReadyWorkerReplicas
func TestCalculateStatusWithoutDesiredReplicas(t *testing.T) {
	setupTest(t)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Mock data
	headServiceIP := "aaa.bbb.ccc.ddd"
	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	require.NoError(t, err, "Failed to build head service.")
	headService.Spec.ClusterIP = headServiceIP
	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "headNode",
			Namespace: namespaceStr,
			Labels: map[string]string{
				utils.RayClusterLabelKey:  instanceName,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
			},
		},
		Status: corev1.PodStatus{
			PodIP: headNodeIP,
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: corev1.ConditionTrue,
				},
			},
		},
	}
	runtimeObjects := []runtime.Object{headPod, headService}

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()

	// Initialize a RayCluster reconciler.
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	newInstance, err := r.calculateStatus(ctx, testRayCluster, nil)
	require.NoError(t, err)
	assert.NotEmpty(t, newInstance.Status.DesiredWorkerReplicas)
	assert.NotEqual(t, newInstance.Status.DesiredWorkerReplicas, newInstance.Status.ReadyWorkerReplicas)
	assert.Equal(t, newInstance.Status.State, rayv1.ClusterState(""))
	assert.Empty(t, newInstance.Status.Reason)
	assert.Nil(t, newInstance.Status.StateTransitionTimes)
}

// TestCalculateStatusWithSuspendedWorkerGroups tests that the cluster CR should be marked as Ready without workers
// and all desired resources are not counted with suspended workers
func TestCalculateStatusWithSuspendedWorkerGroups(t *testing.T) {
	setupTest(t)

	testRayCluster.Spec.WorkerGroupSpecs[0].Suspend = new(true)
	testRayCluster.Spec.WorkerGroupSpecs[0].MinReplicas = ptr.To[int32](100)
	testRayCluster.Spec.WorkerGroupSpecs[0].MaxReplicas = ptr.To[int32](100)
	testRayCluster.Spec.WorkerGroupSpecs[0].Template.Spec.Containers[0].Resources.Requests = corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("100m"),
		corev1.ResourceMemory: resource.MustParse("100Mi"),
	}

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Mock data
	headServiceIP := "aaa.bbb.ccc.ddd"
	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	require.NoError(t, err, "Failed to build head service.")
	headService.Spec.ClusterIP = headServiceIP
	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "headNode",
			Namespace: namespaceStr,
			Labels: map[string]string{
				utils.RayClusterLabelKey:  instanceName,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
			},
		},
		Status: corev1.PodStatus{
			PodIP: headNodeIP,
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: corev1.ConditionTrue,
				},
			},
		},
	}
	runtimeObjects := []runtime.Object{headPod, headService}

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()

	// Initialize a RayCluster reconciler.
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	newInstance, err := r.calculateStatus(ctx, testRayCluster, nil)
	require.NoError(t, err)
	assert.Zero(t, newInstance.Status.DesiredWorkerReplicas)
	assert.Zero(t, newInstance.Status.MinWorkerReplicas)
	assert.Zero(t, newInstance.Status.MaxWorkerReplicas)
	assert.Zero(t, newInstance.Status.DesiredCPU)
	assert.Zero(t, newInstance.Status.DesiredMemory)
	assert.Equal(t, rayv1.Ready, newInstance.Status.State)
	assert.NotNil(t, newInstance.Status.StateTransitionTimes)
}

// TestCalculateStatusWithReconcileErrorBackAndForth tests that the cluster CR should not be marked as Ready if reconcileErr != nil
// and the Ready state should not be removed after being Ready even if reconcileErr != nil
func TestCalculateStatusWithReconcileErrorBackAndForth(t *testing.T) {
	setupTest(t)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Mock data
	headServiceIP := "aaa.bbb.ccc.ddd"
	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	require.NoError(t, err, "Failed to build head service.")
	headService.Spec.ClusterIP = headServiceIP
	podReadyStatus := corev1.PodStatus{
		PodIP: headNodeIP,
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{
			{
				Type:   corev1.PodReady,
				Status: corev1.ConditionTrue,
			},
		},
	}
	headLabel := map[string]string{
		utils.RayClusterLabelKey:  instanceName,
		utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
	}
	workerLabel := map[string]string{
		utils.RayClusterLabelKey:  instanceName,
		utils.RayNodeTypeLabelKey: string(rayv1.WorkerNode),
	}
	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "headNode",
			Namespace: namespaceStr,
			Labels:    headLabel,
		},
		Status: podReadyStatus,
	}
	runtimeObjects := []runtime.Object{headPod, headService}
	for i := int32(0); i < expectReplicaNum; i++ {
		runtimeObjects = append(runtimeObjects, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "workerNode-" + strconv.Itoa(int(i)),
				Namespace: namespaceStr,
				Labels:    workerLabel,
			},
			Status: podReadyStatus,
		})
	}

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()

	// Initialize a RayCluster reconciler.
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	// Test head information with a reconcile error
	newInstance, err := r.calculateStatus(ctx, testRayCluster, errors.New("invalid"))
	require.NoError(t, err)
	assert.NotZero(t, newInstance.Status.DesiredWorkerReplicas)
	// Note that even if there are DesiredWorkerReplicas ready, we don't mark CR to be Ready state due to the reconcile error.
	assert.Equal(t, newInstance.Status.DesiredWorkerReplicas, newInstance.Status.ReadyWorkerReplicas)
	assert.Equal(t, rayv1.ClusterState(""), newInstance.Status.State)
	assert.Empty(t, newInstance.Status.Reason)
	assert.Nil(t, newInstance.Status.StateTransitionTimes)

	// Test head information without a reconcile error
	newInstance, err = r.calculateStatus(ctx, newInstance, nil)
	require.NoError(t, err)
	assert.NotZero(t, newInstance.Status.DesiredWorkerReplicas)
	assert.Equal(t, newInstance.Status.DesiredWorkerReplicas, newInstance.Status.ReadyWorkerReplicas)
	assert.Equal(t, rayv1.Ready, newInstance.Status.State)
	assert.Empty(t, newInstance.Status.Reason)
	assert.NotNil(t, newInstance.Status.StateTransitionTimes)
	assert.NotNil(t, newInstance.Status.StateTransitionTimes[rayv1.Ready])
	t1 := newInstance.Status.StateTransitionTimes[rayv1.Ready]

	// Test head information with a reconcile error again
	newInstance, err = r.calculateStatus(ctx, newInstance, errors.New("invalid2"))
	require.NoError(t, err)
	assert.NotZero(t, newInstance.Status.DesiredWorkerReplicas)
	assert.Equal(t, newInstance.Status.DesiredWorkerReplicas, newInstance.Status.ReadyWorkerReplicas)
	assert.Equal(t, rayv1.Ready, newInstance.Status.State)
	assert.Empty(t, newInstance.Status.Reason)
	assert.NotNil(t, newInstance.Status.StateTransitionTimes)
	assert.NotNil(t, newInstance.Status.StateTransitionTimes[rayv1.Ready])
	assert.Equal(t, t1, newInstance.Status.StateTransitionTimes[rayv1.Ready]) // no change to StateTransitionTimes
}

func TestRayClusterProvisionedCondition(t *testing.T) {
	setupTest(t)
	assert.True(t, features.Enabled(features.RayClusterStatusConditions))

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	ReadyStatus := corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{
			{
				Type:   corev1.PodReady,
				Status: corev1.ConditionTrue,
			},
		},
	}

	UnReadyStatus := corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{
			{
				Type:   corev1.PodReady,
				Status: corev1.ConditionFalse,
			},
		},
	}

	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "headNode",
			Namespace: namespaceStr,
			Labels: map[string]string{
				utils.RayClusterLabelKey:  instanceName,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
			},
		},
	}

	workerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workerNode",
			Namespace: namespaceStr,
			Labels: map[string]string{
				utils.RayClusterLabelKey:   instanceName,
				utils.RayNodeTypeLabelKey:  string(rayv1.WorkerNode),
				utils.RayNodeGroupLabelKey: groupNameStr,
			},
		},
	}

	runtimeObjects := append([]runtime.Object{headPod, workerPod}, testServices...)
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	// Initially, neither head Pod nor worker Pod are ready. The RayClusterProvisioned condition should not be present.
	headPod.Status = UnReadyStatus
	workerPod.Status = UnReadyStatus
	_ = fakeClient.Status().Update(ctx, headPod)
	_ = fakeClient.Status().Update(ctx, workerPod)
	testRayCluster, _ = r.calculateStatus(ctx, testRayCluster, nil)
	rayClusterProvisionedCondition := meta.FindStatusCondition(testRayCluster.Status.Conditions, string(rayv1.RayClusterProvisioned))
	assert.Equal(t, metav1.ConditionFalse, rayClusterProvisionedCondition.Status)
	assert.Equal(t, rayv1.RayClusterPodsProvisioning, rayClusterProvisionedCondition.Reason)

	// After a while, all Ray Pods are ready for the first time, RayClusterProvisioned condition should be added and set to True.
	headPod.Status = ReadyStatus
	workerPod.Status = ReadyStatus
	_ = fakeClient.Status().Update(ctx, headPod)
	_ = fakeClient.Status().Update(ctx, workerPod)
	testRayCluster, _ = r.calculateStatus(ctx, testRayCluster, nil)
	rayClusterProvisionedCondition = meta.FindStatusCondition(testRayCluster.Status.Conditions, string(rayv1.RayClusterProvisioned))
	assert.Equal(t, metav1.ConditionTrue, rayClusterProvisionedCondition.Status)
	assert.Equal(t, rayv1.AllPodRunningAndReadyFirstTime, rayClusterProvisionedCondition.Reason)

	// After a while, worker Pod fails readiness, but since RayClusterProvisioned focuses solely on whether all Ray Pods are ready for the first time,
	// RayClusterProvisioned condition should still be True.
	workerPod.Status = UnReadyStatus
	_ = fakeClient.Status().Update(ctx, workerPod)
	testRayCluster, _ = r.calculateStatus(ctx, testRayCluster, nil)
	rayClusterProvisionedCondition = meta.FindStatusCondition(testRayCluster.Status.Conditions, string(rayv1.RayClusterProvisioned))
	assert.Equal(t, metav1.ConditionTrue, rayClusterProvisionedCondition.Status)
	assert.Equal(t, rayv1.AllPodRunningAndReadyFirstTime, rayClusterProvisionedCondition.Reason)

	// After a while, head Pod also fails readiness, RayClusterProvisioned condition should still be true.
	headPod.Status = UnReadyStatus
	_ = fakeClient.Status().Update(ctx, headPod)
	testRayCluster, _ = r.calculateStatus(ctx, testRayCluster, nil)
	rayClusterProvisionedCondition = meta.FindStatusCondition(testRayCluster.Status.Conditions, string(rayv1.RayClusterProvisioned))
	assert.Equal(t, metav1.ConditionTrue, rayClusterProvisionedCondition.Status)
	assert.Equal(t, rayv1.AllPodRunningAndReadyFirstTime, rayClusterProvisionedCondition.Reason)
}

func TestStateTransitionTimes_NoStateChange(t *testing.T) {
	setupTest(t)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Mock data
	headServiceIP := "aaa.bbb.ccc.ddd"
	headService, err := common.BuildServiceForHeadPod(context.Background(), *testRayCluster, nil, nil)
	require.NoError(t, err, "Failed to build head service.")
	headService.Spec.ClusterIP = headServiceIP
	// headService.Spec.cont
	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "headNode",
			Namespace: namespaceStr,
			Labels: map[string]string{
				utils.RayClusterLabelKey:  instanceName,
				utils.RayNodeTypeLabelKey: string(rayv1.HeadNode),
			},
		},
		Status: corev1.PodStatus{
			PodIP: headNodeIP,
			Phase: corev1.PodRunning,
		},
	}
	runtimeObjects := []runtime.Object{headPod, headService}

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.Background()

	// Initialize a RayCluster reconciler.
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   scheme.Scheme,
	}

	preUpdateTime := metav1.Now()
	testRayCluster.Status.State = rayv1.Ready
	testRayCluster.Status.StateTransitionTimes = map[rayv1.ClusterState]*metav1.Time{rayv1.Ready: &preUpdateTime}
	newInstance, err := r.calculateStatus(ctx, testRayCluster, nil)
	require.NoError(t, err)
	assert.Equal(t, preUpdateTime, *newInstance.Status.StateTransitionTimes[rayv1.Ready], "Cluster state transition timestamp should not be updated")
}

func Test_TerminatedWorkers_NoAutoscaler(t *testing.T) {
	setupTest(t)

	// TODO (kevin85421): The tests in this file are not independent. As a workaround,
	// I added the assertion to prevent the test logic from being affected by other changes.
	// However, we should refactor the tests in the future.

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup
	// (2) The goal state of the workerGroup is 3 replicas.
	// (3) Set the `WorkersToDelete` field to an empty slice.
	// (4) Disable autoscaling.
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
	expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
	assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{}
	testRayCluster.Spec.EnableInTreeAutoscaling = nil

	// This test makes some assumptions about the testPods object.
	// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
	assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
	numHeadPods := 1
	oldNumWorkerPods := len(testPods) - numHeadPods

	// Initialize a fake client with newScheme and runtimeObjects.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()

	// Get the pod list from the fake client.
	podList := corev1.PodList{}
	err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

	// Make sure all worker Pods are running.
	for _, pod := range podList.Items {
		pod.Status.Phase = corev1.PodRunning
		err = fakeClient.Status().Update(ctx, &pod)
		require.NoError(t, err, "Fail to update pod status")
	}

	// Initialize a new RayClusterReconciler.
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Since the desired state of the workerGroup is 3 replicas, the controller
	// will delete 2 worker Pods.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile Pods")

	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get Pod list after reconcile")
	assert.Len(t, podList.Items, expectedNumWorkerPods)

	// Update 1 worker Pod to Failed (a terminate state) state.
	podList.Items[0].Status.Phase = corev1.PodFailed
	err = fakeClient.Status().Update(ctx, &podList.Items[0])
	require.NoError(t, err, "Fail to update Pod status")

	// Reconcile again, and the Failed worker Pod should be deleted even if the goal state of the workerGroup specifies 3 replicas.
	// The function will return an error to requeue the request after a brief delay. Moreover, if there are unhealthy worker
	// Pods to be deleted, the controller won't create new worker Pods during the same reconcile loop. As a result, the number of worker
	// Pods will be (expectedNumWorkerPods - 1) after the reconcile loop.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.Error(t, err)
	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get Pod list after reconcile")
	assert.Len(t, podList.Items, expectedNumWorkerPods-1)

	// Reconcile again, and the controller will create a new worker Pod to reach the goal state of the workerGroup.
	// Note that the status of new worker Pod created by the fake client is empty, so we need to set all worker
	// Pods to running state manually to avoid the new Pod being deleted in the next `reconcilePods` call.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err)
	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get Pod list after reconcile")
	assert.Len(t, podList.Items, expectedNumWorkerPods)
	for _, pod := range podList.Items {
		pod.Status.Phase = corev1.PodRunning
		err = fakeClient.Status().Update(ctx, &pod)
		require.NoError(t, err, "Fail to update pod status")
	}

	// Update 1 worker Pod to Succeeded (a terminate state) state.
	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get Pod list after reconcile")
	podList.Items[0].Status.Phase = corev1.PodSucceeded
	err = fakeClient.Status().Update(ctx, &podList.Items[0])
	require.NoError(t, err, "Fail to update Pod status")

	// Reconcile again, and the Succeeded worker Pod should be deleted even if the goal state of the workerGroup specifies 3 replicas.
	// The function will return an error to requeue the request after a brief delay. Moreover, if there are unhealthy worker
	// Pods to be deleted, the controller won't create new worker Pods during the same reconcile loop. As a result, the number of worker
	// Pods will be (expectedNumWorkerPods - 1) after the reconcile loop.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.Error(t, err)
	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get Pod list after reconcile")
	assert.Len(t, podList.Items, expectedNumWorkerPods-1)

	// Reconcile again, and the controller will create a new worker Pod to reach the goal state of the workerGroup.
	err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err)
	err = fakeClient.List(ctx, &podList, &client.ListOptions{
		LabelSelector: workerSelector,
		Namespace:     namespaceStr,
	})
	require.NoError(t, err, "Fail to get Pod list after reconcile")
	assert.Len(t, podList.Items, expectedNumWorkerPods)
}

func Test_TerminatedHead_RestartPolicy(t *testing.T) {
	setupTest(t)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Only one head Pod and no worker Pods in the RayCluster.
	runtimeObjects := testPods[0:1]
	cluster := testRayCluster.DeepCopy()
	cluster.Spec.WorkerGroupSpecs = nil
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithRuntimeObjects(runtimeObjects...).
		Build()
	ctx := context.Background()

	// Get the pod list from the fake client.
	podList := corev1.PodList{}
	err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, 1)
	assert.Equal(t, "headNode", podList.Items[0].Name)

	// Make sure the head Pod's restart policy is `Always` and status is `Failed`.
	// I have not observed this combination in practice, but no Kubernetes documentation
	// explicitly forbids it.
	podList.Items[0].Spec.RestartPolicy = corev1.RestartPolicyAlways
	err = fakeClient.Update(ctx, &podList.Items[0])
	require.NoError(t, err)
	podList.Items[0].Status.Phase = corev1.PodFailed
	err = fakeClient.Status().Update(ctx, &podList.Items[0])
	require.NoError(t, err)

	// Initialize a new RayClusterReconciler.
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// The head Pod will be deleted regardless restart policy.
	err = testRayClusterReconciler.reconcilePods(ctx, cluster)
	require.Error(t, err)
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Empty(t, podList.Items)

	// The new head Pod will be created in this reconcile loop.
	err = testRayClusterReconciler.reconcilePods(ctx, cluster)
	require.NoError(t, err)
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, 1)

	// Make sure the head Pod's restart policy is `Never` and status is `Running`.
	podList.Items[0].Spec.RestartPolicy = corev1.RestartPolicyNever
	err = fakeClient.Update(ctx, &podList.Items[0])
	require.NoError(t, err)
	podList.Items[0].Status.Phase = corev1.PodRunning
	podList.Items[0].Status.ContainerStatuses = append(podList.Items[0].Status.ContainerStatuses,
		corev1.ContainerStatus{
			Name: podList.Items[0].Spec.Containers[utils.RayContainerIndex].Name,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{},
			},
		})
	err = fakeClient.Status().Update(ctx, &podList.Items[0])
	require.NoError(t, err)

	// The head Pod will be deleted and the controller will return an error
	// instead of creating a new head Pod in the same reconcile loop.
	err = testRayClusterReconciler.reconcilePods(ctx, cluster)
	require.Error(t, err)
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Empty(t, podList.Items)

	// The new head Pod will be created in this reconcile loop.
	err = testRayClusterReconciler.reconcilePods(ctx, cluster)
	require.NoError(t, err)
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, 1)
}

func Test_RunningPods_RayContainerTerminated(t *testing.T) {
	setupTest(t)

	// Create a new scheme with CRDs, Pod, Service schemes.
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// Only one head Pod and no worker Pods in the RayCluster.
	runtimeObjects := testPods[0:1]
	cluster := testRayCluster.DeepCopy()
	cluster.Spec.WorkerGroupSpecs = nil
	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithRuntimeObjects(runtimeObjects...).
		WithStatusSubresource(cluster).
		Build()
	ctx := context.Background()

	// Get the pod list from the fake client.
	podList := corev1.PodList{}
	err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, 1)
	assert.Equal(t, "headNode", podList.Items[0].Name)

	// Make sure the head Pod's restart policy is `Never`, the Pod status is `Running`,
	// and the Ray container has terminated. The next `reconcilePods` call will delete
	// the head Pod and will not create a new one in the same reconciliation loop.
	podList.Items[0].Spec.RestartPolicy = corev1.RestartPolicyNever
	err = fakeClient.Update(ctx, &podList.Items[0])
	require.NoError(t, err)

	podList.Items[0].Status.Phase = corev1.PodRunning
	podList.Items[0].Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name: podList.Items[0].Spec.Containers[utils.RayContainerIndex].Name,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{},
			},
		},
	}
	err = fakeClient.Status().Update(ctx, &podList.Items[0])
	require.NoError(t, err)

	// Initialize a new RayClusterReconciler.
	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// The head Pod will be deleted and the controller will return an error
	// instead of creating a new head Pod in the same reconcile loop.
	err = testRayClusterReconciler.reconcilePods(ctx, cluster)
	require.Error(t, err)
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Empty(t, podList.Items)

	// The new head Pod will be created in this reconcile loop.
	err = testRayClusterReconciler.reconcilePods(ctx, cluster)
	require.NoError(t, err)
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.Len(t, podList.Items, 1)
}

func Test_ShouldDeletePod(t *testing.T) {
	pod := corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "ray-head",
				},
			},
		},
	}
	tests := []struct {
		name            string
		restartPolicy   corev1.RestartPolicy
		phase           corev1.PodPhase
		containerStatus []corev1.ContainerStatus
		shouldDelete    bool
	}{
		{
			// The restart policy is `Always` and the Pod is in a terminate state.
			// The expected behavior is that the controller will delete the Pod regardless of the restart policy.
			name:          "restartPolicy=Always, phase=PodFailed, shouldDelete=true",
			restartPolicy: corev1.RestartPolicyAlways,
			phase:         corev1.PodFailed,
			shouldDelete:  true,
		},
		{
			// The restart policy is `Always`, the Pod is not in a terminate state,
			// and the Ray container has not terminated. The expected behavior is that the
			// controller will not delete the Pod.
			name:          "restartPolicy=Always, phase=PodRunning, ray-head=running, shouldDelete=false",
			restartPolicy: corev1.RestartPolicyAlways,
			phase:         corev1.PodRunning,
			containerStatus: []corev1.ContainerStatus{
				{
					Name: "ray-head",
					State: corev1.ContainerState{
						Running: &corev1.ContainerStateRunning{},
					},
				},
			},
			shouldDelete: false,
		},
		{
			// The restart policy is `Always`, the Pod is not in a terminate state,
			// and the Ray container has terminated. The expected behavior is that the controller
			// will not delete the Pod because the restart policy is `Always`.
			name:          "restartPolicy=Always, phase=PodRunning, ray-head=terminated, shouldDelete=false",
			restartPolicy: corev1.RestartPolicyAlways,
			phase:         corev1.PodRunning,
			containerStatus: []corev1.ContainerStatus{
				{
					Name: "ray-head",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{},
					},
				},
			},
			shouldDelete: false,
		},
		{
			// The restart policy is `Never` and the Pod is in a terminate state.
			// The expected behavior is that the controller will delete the Pod.
			name:          "restartPolicy=Never, phase=PodFailed, shouldDelete=true",
			restartPolicy: corev1.RestartPolicyNever,
			phase:         corev1.PodFailed,
			shouldDelete:  true,
		},
		{
			// The restart policy is `Never` and the Pod terminated successfully.
			// The expected behavior is that the controller will delete the Pod.
			name:          "restartPolicy=Never, phase=PodSucceeded, shouldDelete=true",
			restartPolicy: corev1.RestartPolicyNever,
			phase:         corev1.PodSucceeded,
			shouldDelete:  true,
		},
		{
			// The restart policy is set to `Never`, the Pod is not in a terminated state, and
			// the Ray container has not terminated. The expected behavior is that the controller will not
			// delete the Pod.
			name:          "restartPolicy=Never, phase=PodRunning, ray-head=running, shouldDelete=false",
			restartPolicy: corev1.RestartPolicyNever,
			phase:         corev1.PodRunning,
			containerStatus: []corev1.ContainerStatus{
				{
					Name: "ray-head",
					State: corev1.ContainerState{
						Running: &corev1.ContainerStateRunning{},
					},
				},
			},
			shouldDelete: false,
		},
		{
			// The restart policy is set to `Never`, the Pod is not in a terminated state, and
			// the Ray container has terminated. The expected behavior is that the controller will delete
			// the Pod.
			name:          "restartPolicy=Never, phase=PodRunning, ray-head=terminated, shouldDelete=true",
			restartPolicy: corev1.RestartPolicyNever,
			phase:         corev1.PodRunning,
			containerStatus: []corev1.ContainerStatus{
				{
					Name: "ray-head",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{},
					},
				},
			},
			shouldDelete: true,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			pod.Spec.RestartPolicy = testCase.restartPolicy
			pod.Status.Phase = testCase.phase
			pod.Status.ContainerStatuses = testCase.containerStatus

			shouldDelete, _ := shouldDeletePod(pod, rayv1.HeadNode)
			assert.Equal(
				t, shouldDelete, testCase.shouldDelete,
				"unexpected value of shouldDelete",
			)
		})
	}
}

func Test_RedisCleanupFeatureFlag(t *testing.T) {
	setupTest(t)

	defer os.Unsetenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)
	_ = certmanagerv1.AddToScheme(newScheme)

	// Prepare a RayCluster with the GCS FT enabled and Autoscaling disabled.
	gcsFTEnabledCluster := testRayCluster.DeepCopy()
	if gcsFTEnabledCluster.Annotations == nil {
		gcsFTEnabledCluster.Annotations = make(map[string]string)
	}
	gcsFTEnabledCluster.Annotations[utils.RayFTEnabledAnnotationKey] = "true"
	gcsFTEnabledCluster.Spec.EnableInTreeAutoscaling = nil
	ctx := context.Background()

	// The KubeRay operator environment variable `ENABLE_GCS_FT_REDIS_CLEANUP` is used to enable/disable
	// the GCS FT Redis cleanup feature. If the feature flag is not set, the GCS FT Redis cleanup feature
	// is enabled by default.
	tests := []struct {
		name                    string
		enableGCSFTRedisCleanup string
		expectedNumFinalizers   int
	}{
		{
			name:                    "Enable GCS FT Redis cleanup",
			enableGCSFTRedisCleanup: "true",
			expectedNumFinalizers:   1,
		},
		{
			name:                    "Disable GCS FT Redis cleanup",
			enableGCSFTRedisCleanup: "false",
			expectedNumFinalizers:   0,
		},
		{
			name:                    "Feature flag is not set",
			enableGCSFTRedisCleanup: "unset",
			expectedNumFinalizers:   1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.enableGCSFTRedisCleanup == "unset" {
				os.Unsetenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP)
			} else {
				os.Setenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP, tc.enableGCSFTRedisCleanup)
			}

			cluster := gcsFTEnabledCluster.DeepCopy()
			fakeClient := clientFake.NewClientBuilder().
				WithScheme(newScheme).
				WithObjects(cluster).
				WithStatusSubresource(cluster).
				Build()

			// Initialize the reconciler
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     newScheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			rayClusterList := rayv1.RayClusterList{}
			err := fakeClient.List(ctx, &rayClusterList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get RayCluster list")
			assert.Len(t, rayClusterList.Items, 1)
			assert.Empty(t, rayClusterList.Items[0].Finalizers)

			_, err = testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
			if tc.enableGCSFTRedisCleanup == "false" {
				require.NoError(t, err)
				podList := corev1.PodList{}
				err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
				require.NoError(t, err)
				assert.NotEmpty(t, podList.Items)
			} else {
				// Add the GCS FT Redis cleanup finalizer to the RayCluster.
				require.NoError(t, err)
			}

			// Check the RayCluster's finalizer
			rayClusterList = rayv1.RayClusterList{}
			err = fakeClient.List(ctx, &rayClusterList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get RayCluster list")
			assert.Len(t, rayClusterList.Items, 1)
			assert.Len(t, rayClusterList.Items[0].Finalizers, tc.expectedNumFinalizers)
			if tc.expectedNumFinalizers > 0 {
				assert.True(t, controllerutil.ContainsFinalizer(&rayClusterList.Items[0], utils.GCSFaultToleranceRedisCleanupFinalizer))

				// No Pod should be created before adding the GCS FT Redis cleanup finalizer.
				podList := corev1.PodList{}
				err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
				require.NoError(t, err, "Fail to get Pod list")
				assert.Empty(t, podList.Items)

				// Reconcile the RayCluster again. The controller should create Pods.
				_, err = testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
				require.NoError(t, err)

				err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
				require.NoError(t, err, "Fail to get Pod list")
				assert.NotEmpty(t, podList.Items)
			}
		})
	}
}

func Test_RedisCleanupSkippedForEmbeddedBackend(t *testing.T) {
	setupTest(t)
	defer os.Unsetenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP)
	features.SetFeatureGateDuringTest(t, features.GCSFaultToleranceEmbeddedStorage, true)
	// Redis cleanup is enabled by default; the embedded RocksDB backend must still
	// not receive the Redis cleanup finalizer (there is no Redis to clean up, so
	// the finalizer/Job would stall deletion).
	os.Unsetenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	cluster := testRayCluster.DeepCopy()
	cluster.Spec.EnableInTreeAutoscaling = nil
	cluster.Spec.GcsFaultToleranceOptions = &rayv1.GcsFaultToleranceOptions{
		Backend: rayv1.GcsFTBackendRocksDB,
	}
	ctx := context.Background()

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithObjects(cluster).
		WithStatusSubresource(cluster).
		Build()

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	_, err := testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
	require.NoError(t, err)

	rayClusterList := rayv1.RayClusterList{}
	require.NoError(t, fakeClient.List(ctx, &rayClusterList, client.InNamespace(namespaceStr)))
	require.Len(t, rayClusterList.Items, 1)
	assert.False(t, controllerutil.ContainsFinalizer(&rayClusterList.Items[0], utils.GCSFaultToleranceRedisCleanupFinalizer),
		"embedded RocksDB backend must not receive the Redis cleanup finalizer")
}

func Test_StaleRedisCleanupFinalizerRemovedForEmbeddedBackend(t *testing.T) {
	setupTest(t)
	defer os.Unsetenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP)
	os.Unsetenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP)
	features.SetFeatureGateDuringTest(t, features.GCSFaultToleranceEmbeddedStorage, true)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	// A cluster that previously used the Redis backend (so it carries the Redis
	// cleanup finalizer) and was later switched to the embedded RocksDB backend,
	// now being deleted.
	cluster := testRayCluster.DeepCopy()
	cluster.Spec.EnableInTreeAutoscaling = nil
	cluster.Spec.GcsFaultToleranceOptions = &rayv1.GcsFaultToleranceOptions{
		Backend: rayv1.GcsFTBackendRocksDB,
	}
	controllerutil.AddFinalizer(cluster, utils.GCSFaultToleranceRedisCleanupFinalizer)
	now := metav1.Now()
	cluster.DeletionTimestamp = &now
	ctx := context.Background()

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithObjects(cluster).
		WithStatusSubresource(cluster).
		Build()

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	_, err := testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
	require.NoError(t, err)

	// With the stale finalizer removed and a deletion timestamp set, the CR is no
	// longer blocked: the fake client garbage-collects it. Either outcome (object
	// gone, or present without the finalizer) proves it is not stuck Terminating.
	rayClusterList := rayv1.RayClusterList{}
	require.NoError(t, fakeClient.List(ctx, &rayClusterList, client.InNamespace(namespaceStr)))
	if len(rayClusterList.Items) == 1 {
		assert.False(t, controllerutil.ContainsFinalizer(&rayClusterList.Items[0], utils.GCSFaultToleranceRedisCleanupFinalizer),
			"stale Redis cleanup finalizer must be removed for an embedded-backend RayCluster being deleted")
	} else {
		assert.Empty(t, rayClusterList.Items, "RayCluster should be deleted once the stale finalizer is removed")
	}
}

func TestEvents_RedisCleanup(t *testing.T) {
	setupTest(t)
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)
	_ = batchv1.AddToScheme(newScheme)

	// Prepare a RayCluster with the GCS FT enabled and Autoscaling disabled.
	gcsFTEnabledCluster := testRayCluster.DeepCopy()
	if gcsFTEnabledCluster.Annotations == nil {
		gcsFTEnabledCluster.Annotations = make(map[string]string)
	}
	gcsFTEnabledCluster.Annotations[utils.RayFTEnabledAnnotationKey] = "true"
	gcsFTEnabledCluster.Spec.EnableInTreeAutoscaling = nil

	// Add the Redis cleanup finalizer to the RayCluster and modify the RayCluster's DeleteTimestamp to trigger the Redis cleanup.
	controllerutil.AddFinalizer(gcsFTEnabledCluster, utils.GCSFaultToleranceRedisCleanupFinalizer)
	now := metav1.Now()
	gcsFTEnabledCluster.DeletionTimestamp = &now
	errInjected := errors.New("random error")

	tests := []struct {
		fakeClientFn func(client.Object) client.Client
		errInjected  error
		message      string
	}{
		{
			fakeClientFn: func(obj client.Object) client.Client {
				return clientFake.NewClientBuilder().
					WithScheme(newScheme).
					WithRuntimeObjects([]runtime.Object{obj}...).
					Build()
			},
			errInjected: nil,
			message:     "Created Redis cleanup Job",
		},
		{
			fakeClientFn: func(obj client.Object) client.Client {
				return clientFake.NewClientBuilder().
					WithScheme(newScheme).
					WithRuntimeObjects([]runtime.Object{obj}...).
					WithInterceptorFuncs(interceptor.Funcs{
						Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
							return errInjected
						},
					}).
					Build()
			},
			errInjected: errInjected,
			message:     "Failed to create Redis cleanup Job",
		},
	}

	for _, tc := range tests {
		t.Run(tc.message, func(t *testing.T) {
			cluster := gcsFTEnabledCluster.DeepCopy()
			ctx := context.Background()

			fakeClient := tc.fakeClientFn(cluster)

			// Buffer length of 100 is arbitrary here. We should have only 1 event generated, but we keep 100
			// if that isn't the case in the future. If this test starts timing out because of a full
			// channel, this is probably the reason, and we should change our approach or increase buffer length.
			recorder := events.NewFakeRecorder(100)

			testRayClusterReconciler := &RayClusterReconciler{
				Client:   fakeClient,
				Recorder: recorder,
				Scheme:   newScheme,
			}

			_, err := testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
			require.ErrorIs(t, err, tc.errInjected)

			var foundEvent bool
			var events []string
			for len(recorder.Events) > 0 {
				event := <-recorder.Events
				if strings.Contains(event, tc.message) {
					foundEvent = true
					break
				}
				events = append(events, event)
			}
			assert.Truef(t, foundEvent, "Expected event to be generated for redis cleanup job creation, got events: %s", strings.Join(events, "\n"))
		})
	}
}

func Test_BuildRedisCleanupJob_PodAntiAffinity(t *testing.T) {
	setupTest(t)
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = batchv1.AddToScheme(newScheme)

	// Keeps the head Pod on a node pool that can reach Redis. The cleanup Job needs this too.
	nodeAffinity := &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key:      "pool",
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"redis-access"},
				}},
			}},
		},
	}
	// One head Pod per node. GKE Autopilot rejects Pods with pod anti-affinity that
	// request less than 500m CPU, and the cleanup Job requests 200m (#4721).
	podAntiAffinity := &corev1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
			LabelSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{utils.RayNodeTypeLabelKey: string(rayv1.HeadNode)},
			},
			TopologyKey: "kubernetes.io/hostname",
		}},
	}

	tests := []struct {
		headAffinity *corev1.Affinity
		name         string
	}{
		{
			name:         "No affinity",
			headAffinity: nil,
		},
		{
			name:         "Pod anti-affinity only",
			headAffinity: &corev1.Affinity{PodAntiAffinity: podAntiAffinity},
		},
		{
			name:         "Node affinity and pod anti-affinity",
			headAffinity: &corev1.Affinity{NodeAffinity: nodeAffinity, PodAntiAffinity: podAntiAffinity},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testRayCluster.DeepCopy()
			cluster.Spec.HeadGroupSpec.Template.Spec.Affinity = tc.headAffinity.DeepCopy()
			original := cluster.DeepCopy()

			r := &RayClusterReconciler{Scheme: newScheme}
			job := r.buildRedisCleanupJob(context.Background(), *cluster)

			jobAffinity := job.Spec.Template.Spec.Affinity
			if tc.headAffinity == nil {
				assert.Nil(t, jobAffinity)
			} else {
				require.NotNil(t, jobAffinity)
				assert.Nil(t, jobAffinity.PodAntiAffinity, "the Redis cleanup Job must not inherit the head Pod's pod anti-affinity")
				assert.Equal(t, tc.headAffinity.NodeAffinity, jobAffinity.NodeAffinity, "the Redis cleanup Job must keep the head Pod's node affinity")
			}

			// The Job is built from a copy of the head template; building it must not modify the RayCluster.
			assert.Equal(t, original.Spec.HeadGroupSpec.Template.Spec.Affinity, cluster.Spec.HeadGroupSpec.Template.Spec.Affinity)
		})
	}
}

func Test_RedisCleanup(t *testing.T) {
	setupTest(t)
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)
	_ = batchv1.AddToScheme(newScheme)

	// Prepare a RayCluster with the GCS FT enabled and Autoscaling disabled.
	gcsFTEnabledCluster := testRayCluster.DeepCopy()
	if gcsFTEnabledCluster.Annotations == nil {
		gcsFTEnabledCluster.Annotations = make(map[string]string)
	}
	gcsFTEnabledCluster.Annotations[utils.RayFTEnabledAnnotationKey] = "true"
	gcsFTEnabledCluster.Spec.EnableInTreeAutoscaling = nil

	// Add the Redis cleanup finalizer to the RayCluster and modify the RayCluster's DeleteTimestamp to trigger the Redis cleanup.
	controllerutil.AddFinalizer(gcsFTEnabledCluster, utils.GCSFaultToleranceRedisCleanupFinalizer)
	now := metav1.Now()
	gcsFTEnabledCluster.DeletionTimestamp = &now

	// TODO (kevin85421): Create a constant variable in constant.go for the head group name.
	const headGroupName = utils.RayNodeHeadGroupLabelValue

	headPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "headNode",
			Namespace: gcsFTEnabledCluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey:   gcsFTEnabledCluster.Name,
				utils.RayNodeTypeLabelKey:  string(rayv1.HeadNode),
				utils.RayNodeGroupLabelKey: headGroupName,
			},
		},
	}
	workerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "workerNode",
			Namespace: gcsFTEnabledCluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey:   gcsFTEnabledCluster.Name,
				utils.RayNodeTypeLabelKey:  string(rayv1.WorkerNode),
				utils.RayNodeGroupLabelKey: gcsFTEnabledCluster.Spec.WorkerGroupSpecs[0].GroupName,
			},
		},
	}

	tests := []struct {
		name            string
		hasHeadPod      bool
		hasWorkerPod    bool
		expectedNumJobs int
	}{
		{
			name:            "Both head and worker Pods are not terminated",
			hasHeadPod:      true,
			hasWorkerPod:    true,
			expectedNumJobs: 0,
		},
		{
			name:            "Only head Pod is terminated",
			hasHeadPod:      false,
			hasWorkerPod:    true,
			expectedNumJobs: 1,
		},
		{
			name:            "Only worker Pod is terminated",
			hasHeadPod:      true,
			hasWorkerPod:    false,
			expectedNumJobs: 0,
		},
		{
			name:            "Both head and worker Pods are terminated",
			hasHeadPod:      false,
			hasWorkerPod:    false,
			expectedNumJobs: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := gcsFTEnabledCluster.DeepCopy()
			runtimeObjects := []runtime.Object{cluster}
			if tc.hasHeadPod {
				runtimeObjects = append(runtimeObjects, headPod.DeepCopy())
			}
			if tc.hasWorkerPod {
				runtimeObjects = append(runtimeObjects, workerPod.DeepCopy())
			}
			ctx := context.Background()

			fakeClient := clientFake.NewClientBuilder().
				WithScheme(newScheme).
				WithRuntimeObjects(runtimeObjects...).
				WithStatusSubresource(cluster).
				Build()
			if tc.hasHeadPod {
				headPods := corev1.PodList{}
				err := fakeClient.List(ctx, &headPods, client.InNamespace(namespaceStr),
					client.MatchingLabels{
						utils.RayClusterLabelKey:   cluster.Name,
						utils.RayNodeGroupLabelKey: headGroupName,
						utils.RayNodeTypeLabelKey:  string(rayv1.HeadNode),
					})
				require.NoError(t, err)
				assert.Len(t, headPods.Items, 1)
			}
			if tc.hasWorkerPod {
				workerPods := corev1.PodList{}
				err := fakeClient.List(ctx, &workerPods, client.InNamespace(namespaceStr),
					client.MatchingLabels{
						utils.RayClusterLabelKey:   cluster.Name,
						utils.RayNodeGroupLabelKey: cluster.Spec.WorkerGroupSpecs[0].GroupName,
						utils.RayNodeTypeLabelKey:  string(rayv1.WorkerNode),
					})
				require.NoError(t, err)
				assert.Len(t, workerPods.Items, 1)
			}

			testRayClusterReconciler := &RayClusterReconciler{
				Client:   fakeClient,
				Recorder: &events.FakeRecorder{},
				Scheme:   newScheme,
			}

			// Check Job
			jobList := batchv1.JobList{}
			err := fakeClient.List(ctx, &jobList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get Job list")
			assert.Empty(t, jobList.Items)

			_, err = testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
			require.NoError(t, err)

			// Check Job
			jobList = batchv1.JobList{}
			err = fakeClient.List(ctx, &jobList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get Job list")
			assert.Len(t, jobList.Items, tc.expectedNumJobs)

			if tc.expectedNumJobs > 0 {
				// Check RayCluster's finalizer
				rayClusterList := rayv1.RayClusterList{}
				err = fakeClient.List(ctx, &rayClusterList, client.InNamespace(namespaceStr))
				require.NoError(t, err, "Fail to get RayCluster list")
				assert.Len(t, rayClusterList.Items, 1)
				assert.True(t, controllerutil.ContainsFinalizer(&rayClusterList.Items[0], utils.GCSFaultToleranceRedisCleanupFinalizer))
				assert.Equal(t, int64(300), *jobList.Items[0].Spec.ActiveDeadlineSeconds)
				assert.Equal(t, []string{"/bin/bash", "-c", "--"}, jobList.Items[0].Spec.Template.Spec.Containers[utils.RayContainerIndex].Command)

				// Simulate the Job succeeded.
				job := jobList.Items[0]
				job.Status.Succeeded = 1
				job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue}, {Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
				err = fakeClient.Status().Update(ctx, &job)
				require.NoError(t, err, "Fail to update Job status")

				// Reconcile the RayCluster again. The controller should remove the finalizer and the RayCluster will be deleted.
				// See https://github.com/kubernetes-sigs/controller-runtime/blob/release-0.11/pkg/client/fake/client.go#L308-L310 for more details.
				_, err = testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
				require.NoError(t, err, "Fail to reconcile RayCluster")
				err = fakeClient.List(ctx, &rayClusterList, client.InNamespace(namespaceStr))
				require.NoError(t, err, "Fail to get RayCluster list")
				assert.Empty(t, rayClusterList.Items)
			}
		})
	}
}

func TestReconcile_Replicas_Optional(t *testing.T) {
	setupTest(t)

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup (2) disable autoscaling
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")

	// Disable autoscaling so that the random Pod deletion is enabled.
	testRayCluster.Spec.EnableInTreeAutoscaling = new(false)
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{}

	tests := []struct {
		replicas        *int32
		minReplicas     *int32
		maxReplicas     *int32
		name            string
		desiredReplicas int
	}{
		{
			// If `Replicas` is nil, the controller will set the desired state of the workerGroup to `MinReplicas` Pods.
			// [Note]: It is not possible for `Replicas` to be nil in practice because it has a default value in the CRD.
			replicas:        nil,
			minReplicas:     ptr.To[int32](1),
			maxReplicas:     ptr.To[int32](10000),
			name:            "Replicas is nil",
			desiredReplicas: 1,
		},
		{
			// If `Replicas` is smaller than `MinReplicas`, the controller will set the desired state of the workerGroup to `MinReplicas` Pods.
			replicas:        ptr.To[int32](0),
			minReplicas:     ptr.To[int32](1),
			maxReplicas:     ptr.To[int32](10000),
			name:            "Replicas is smaller than MinReplicas",
			desiredReplicas: 1,
		},
		{
			// If `Replicas` is larger than `MaxReplicas`, the controller will set the desired state of the workerGroup to `MaxReplicas` Pods.
			replicas:        ptr.To[int32](4),
			minReplicas:     ptr.To[int32](1),
			maxReplicas:     ptr.To[int32](3),
			name:            "Replicas is larger than MaxReplicas",
			desiredReplicas: 3,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testRayCluster.DeepCopy()
			cluster.Spec.WorkerGroupSpecs[0].Replicas = tc.replicas
			cluster.Spec.WorkerGroupSpecs[0].MinReplicas = tc.minReplicas
			cluster.Spec.WorkerGroupSpecs[0].MaxReplicas = tc.maxReplicas

			// This test makes some assumptions about the testPods object.
			// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
			assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
			numHeadPods := 1
			oldNumWorkerPods := len(testPods) - numHeadPods

			// Initialize a fake client with newScheme and runtimeObjects.
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
			ctx := context.Background()

			// Get the pod list from the fake client.
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get pod list")
			assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

			// Initialize a new RayClusterReconciler.
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			// Since the desired state of the workerGroup is 1 replica,
			// the controller will delete 4 worker Pods.
			err = testRayClusterReconciler.reconcilePods(ctx, cluster)
			require.NoError(t, err, "Fail to reconcile Pods")

			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: workerSelector,
				Namespace:     namespaceStr,
			})
			require.NoError(t, err, "Fail to get pod list after reconcile")
			assert.Len(t, podList.Items, tc.desiredReplicas,
				"Replica number is wrong after reconcile expect %d actual %d", tc.desiredReplicas, len(podList.Items))
		})
	}
}

func TestReconcile_Multihost_Replicas(t *testing.T) {
	setupTest(t)

	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, false)

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup (2) disable autoscaling
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")

	// Disable autoscaling so that the random Pod deletion is enabled.
	// Set `NumOfHosts` to 4 to specify multi-host group
	testRayCluster.Spec.EnableInTreeAutoscaling = new(false)
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{}
	testRayCluster.Spec.WorkerGroupSpecs[0].NumOfHosts = 4

	tests := []struct {
		replicas        *int32
		minReplicas     *int32
		maxReplicas     *int32
		name            string
		desiredReplicas int
		numOfHosts      int
	}{
		{
			// If `Replicas` is nil, the controller will set the desired state of the workerGroup to `MinReplicas`*`NumOfHosts` Pods.
			replicas:        nil,
			minReplicas:     ptr.To[int32](1),
			maxReplicas:     ptr.To[int32](10000),
			name:            "Replicas is nil",
			desiredReplicas: 1,
			numOfHosts:      4,
		},
		{
			// If `Replicas` is smaller than `MinReplicas`, the controller will set the desired state of the workerGroup to `MinReplicas`*`NumOfHosts` Pods.
			replicas:        ptr.To[int32](0),
			minReplicas:     ptr.To[int32](1),
			maxReplicas:     ptr.To[int32](10000),
			name:            "Replicas is smaller than MinReplicas",
			desiredReplicas: 1,
			numOfHosts:      4,
		},
		{
			// If `Replicas` is larger than `MaxReplicas`, the controller will set the desired state of the workerGroup to `MaxReplicas`*`NumOfHosts` Pods.
			replicas:        ptr.To[int32](4),
			minReplicas:     ptr.To[int32](1),
			maxReplicas:     ptr.To[int32](3),
			name:            "Replicas is larger than MaxReplicas",
			desiredReplicas: 3,
			numOfHosts:      4,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testRayCluster.DeepCopy()
			cluster.Spec.WorkerGroupSpecs[0].Replicas = tc.replicas
			cluster.Spec.WorkerGroupSpecs[0].MinReplicas = tc.minReplicas
			cluster.Spec.WorkerGroupSpecs[0].MaxReplicas = tc.maxReplicas

			// This test makes some assumptions about the testPods object.
			// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
			assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
			numHeadPods := 1
			oldNumWorkerPods := len(testPods) - numHeadPods

			// Initialize a fake client with newScheme and runtimeObjects.
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
			ctx := context.Background()

			// Get the pod list from the fake client.
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get pod list")
			assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

			// Initialize a new RayClusterReconciler.
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			// Since the desired state of the workerGroup is 1 replica,
			// the controller will delete 4 worker Pods.
			err = testRayClusterReconciler.reconcilePods(ctx, cluster)
			require.NoError(t, err, "Fail to reconcile Pods")

			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: workerSelector,
				Namespace:     namespaceStr,
			})
			require.NoError(t, err, "Fail to get pod list after reconcile")
			assert.Len(t, podList.Items, tc.desiredReplicas*tc.numOfHosts,
				"Pod list is wrong after reconcile expect %d actual %d", tc.desiredReplicas*tc.numOfHosts, len(podList.Items))
		})
	}
}

func TestReconcile_NumOfHosts(t *testing.T) {
	setupTest(t)

	// This test makes some assumptions about the testRayCluster object.
	// (1) 1 workerGroup (2) disable autoscaling
	assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")

	// Disable autoscaling so that the random Pod deletion is enabled.
	// Set `Replicas` to 1 and clear `WorkersToDelete`
	testRayCluster.Spec.EnableInTreeAutoscaling = new(false)
	testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{}
	testRayCluster.Spec.WorkerGroupSpecs[0].Replicas = ptr.To[int32](1)

	tests := []struct {
		replicas   *int32
		name       string
		numOfHosts int32
	}{
		{
			// If `NumOfHosts` is 1, the controller will set the desired state of the workerGroup to `Replicas` Pods.
			replicas:   ptr.To[int32](1),
			name:       "NumOfHosts is 1",
			numOfHosts: 1,
		},
		{
			// If `NumOfHosts` is larger than 1, the controller will set the desired state of the workerGroup to `NumOfHosts` Pods.
			replicas:   ptr.To[int32](1),
			name:       "NumOfHosts is larger than 1",
			numOfHosts: 4,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testRayCluster.DeepCopy()
			cluster.Spec.WorkerGroupSpecs[0].NumOfHosts = tc.numOfHosts

			// Initialize a fake client with newScheme and runtimeObjects.
			// The fake client will start with 1 head pod and 0 worker pods.
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods[0]).Build()
			ctx := context.Background()

			// Get the pod list from the fake client.
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get pod list")
			assert.Len(t, podList.Items, 1, "Init pod list len is wrong")

			// Initialize a new RayClusterReconciler.
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			err = testRayClusterReconciler.reconcilePods(ctx, cluster)
			require.NoError(t, err, "Fail to reconcile Pods")

			err = fakeClient.List(ctx, &podList, &client.ListOptions{
				LabelSelector: workerSelector,
				Namespace:     namespaceStr,
			})
			require.NoError(t, err, "Fail to get pod list after reconcile")
			if tc.numOfHosts > 1 {
				assert.Len(t, podList.Items, int(tc.numOfHosts),
					"Number of worker pods is wrong after reconcile expect %d actual %d", int(tc.numOfHosts), len(podList.Items)-1)
			} else {
				assert.Len(t, podList.Items, int(*tc.replicas),
					"Replica number is wrong after reconcile expect %d actual %d", int(*tc.replicas), len(podList.Items))
			}
		})
	}
}

func TestSumGPUs(t *testing.T) {
	nvidiaGPUResourceName := corev1.ResourceName("nvidia.com/gpu")
	nvidiaMIG1g10gbResourceName := corev1.ResourceName("nvidia.com/mig-1g.10gb")
	nvidiaMIG2g20gbResourceName := corev1.ResourceName("nvidia.com/mig-2g.20gb")
	nvidiaMIG3g40gbResourceName := corev1.ResourceName("nvidia.com/mig-3g.40gb")
	googleTPUResourceName := corev1.ResourceName("google.com/tpu")

	tests := []struct {
		name     string
		input    map[corev1.ResourceName]resource.Quantity
		expected resource.Quantity
	}{
		{
			name: "no GPUs specified",
			input: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU: resource.MustParse("1"),
			},
			expected: resource.MustParse("0"),
		},
		{
			name: "one GPU type specified",
			input: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:    resource.MustParse("1"),
				nvidiaGPUResourceName: resource.MustParse("1"),
				googleTPUResourceName: resource.MustParse("1"),
			},
			expected: resource.MustParse("1"),
		},
		{
			name: "multiple GPUs specified",
			input: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:                 resource.MustParse("1"),
				nvidiaGPUResourceName:              resource.MustParse("3"),
				nvidiaMIG1g10gbResourceName:        resource.MustParse("2"),
				corev1.ResourceName("foo.bar/gpu"): resource.MustParse("2"),
				googleTPUResourceName:              resource.MustParse("1"),
			},
			expected: resource.MustParse("7"),
		},
		{
			name: "multiple MIG types specified",
			input: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:          resource.MustParse("1"),
				nvidiaGPUResourceName:       resource.MustParse("1"),
				nvidiaMIG1g10gbResourceName: resource.MustParse("2"),
				nvidiaMIG2g20gbResourceName: resource.MustParse("3"),
				nvidiaMIG3g40gbResourceName: resource.MustParse("4"),
				googleTPUResourceName:       resource.MustParse("1"),
			},
			expected: resource.MustParse("10"),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := sumGPUs(tc.input)
			assert.True(t, tc.expected.Equal(result), "GPU number is wrong")
		})
	}
}

func TestDeleteAllPods(t *testing.T) {
	newScheme := runtime.NewScheme()
	_ = corev1.AddToScheme(newScheme)
	ns := "tmp-ns"
	ts := metav1.Now()
	filter := map[string]string{"app": "tmp"}

	p1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "alive",
			Namespace: ns,
			Labels:    filter,
		},
	}
	p2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "deleted",
			Namespace:         ns,
			Labels:            filter,
			DeletionTimestamp: &ts,
			Finalizers:        []string{"tmp"},
		},
	}
	p3 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "other",
			Namespace: ns,
			Labels:    map[string]string{"app": "other"},
		},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithRuntimeObjects(p1, p2, p3).
		Build()

	testRayClusterReconciler := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   newScheme,
	}
	ctx := context.Background()
	// The first `deleteAllPods` function call should delete the "alive" Pod.
	pods, err := testRayClusterReconciler.deleteAllPods(ctx, common.AssociationOptions{client.InNamespace(ns), client.MatchingLabels(filter)})
	require.NoError(t, err)
	assert.Len(t, pods.Items, 2)
	assert.Subset(t, []string{"alive", "deleted"}, []string{pods.Items[0].Name, pods.Items[1].Name})
	// The second `deleteAllPods` function call should delete no Pods because none are active.
	pods, err = testRayClusterReconciler.deleteAllPods(ctx, common.AssociationOptions{client.InNamespace(ns), client.MatchingLabels(filter)})
	require.NoError(t, err)
	assert.Len(t, pods.Items, 1)
	assert.Equal(t, "deleted", pods.Items[0].Name)
	// Make sure that the above `deleteAllPods` calls didn't remove other Pods.
	pods = corev1.PodList{}
	err = fakeClient.List(ctx, &pods, client.InNamespace(ns))
	require.NoError(t, err)
	assert.Len(t, pods.Items, 2)
	assert.Subset(t, []string{"deleted", "other"}, []string{pods.Items[0].Name, pods.Items[1].Name})
}

func TestEvents_FailedPodCreation(t *testing.T) {
	tests := []struct {
		errInject error
		// simulate is responsible for simulating pod deletions in different scenarios.
		simulate   func(ctx context.Context, t *testing.T, podList corev1.PodList, client client.WithWatch)
		name       string
		failureMsg string
		podType    string
	}{
		{
			errInject: utils.ErrFailedCreateWorkerPod,
			simulate: func(ctx context.Context, t *testing.T, podList corev1.PodList, client client.WithWatch) {
				// Simulate the deletion of 3 worker Pods. After the deletion, the number of worker Pods should be 3.
				err := client.Delete(ctx, &podList.Items[2])
				require.NoError(t, err, "Fail to delete pod")
				err = client.Delete(ctx, &podList.Items[3])
				require.NoError(t, err, "Fail to delete pod")
				err = client.Delete(ctx, &podList.Items[4])
				require.NoError(t, err, "Fail to delete pod")
			},
			name:       "failure event for failed worker pod creation",
			failureMsg: "Failed to create worker Pod",
			podType:    "worker",
		},
		{
			errInject: utils.ErrFailedCreateHeadPod,
			simulate: func(ctx context.Context, t *testing.T, podList corev1.PodList, client client.WithWatch) {
				// Simulate the deletion of head pod
				err := client.Delete(ctx, &podList.Items[0])
				require.NoError(t, err, "Fail to delete pod")
			},
			name:       "failure event for failed head pod creation",
			failureMsg: "Failed to create head Pod",
			podType:    "head",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			setupTest(t)

			// TODO (kevin85421): The tests in this file are not independent. As a workaround,
			// I added the assertion to prevent the test logic from being affected by other changes.
			// However, we should refactor the tests in the future.

			// This test makes some assumptions about the testRayCluster object.
			// (1) 1 workerGroup (2) The goal state of the workerGroup is 3 replicas. (3) Set the workersToDelete to empty.
			assert.Len(t, testRayCluster.Spec.WorkerGroupSpecs, 1, "This test assumes only one worker group.")
			testRayCluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = []string{}
			expectedNumWorkerPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas)
			assert.Equal(t, 3, expectedNumWorkerPods, "This test assumes the expected number of worker pods is 3.")

			// This test makes some assumptions about the testPods object.
			// `testPods` contains 6 pods, including 1 head pod and 5 worker pods.
			assert.Len(t, testPods, 6, "This test assumes the testPods object contains 6 pods.")
			numHeadPods := 1
			oldNumWorkerPods := len(testPods) - numHeadPods

			// Initialize a fake client with newScheme and runtimeObjects.
			// We create a fake client with an interceptor for Create() in order to simulate a failure for pod creation.
			// We return utils.ErrFailedCreateWorkerPod here because we deleted a worker pod in the previous step, so
			// an attempt to reconcile that will take place.
			fakeClient := clientFake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
					return test.errInject
				},
			}).WithRuntimeObjects(testPods...).Build()
			ctx := context.Background()

			// Get the pod list from the fake client.
			podList := corev1.PodList{}
			err := fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
			require.NoError(t, err, "Fail to get pod list")
			assert.Len(t, podList.Items, oldNumWorkerPods+numHeadPods, "Init pod list len is wrong")

			test.simulate(ctx, t, podList, fakeClient)

			// Buffer length of 100 is arbitrary here. We should have only 1 event genereated, but we keep 100
			// if that isn't the case in the future. If this test starts timining out because of a full
			// channel, this is probably the reason and we should change our approach or increase buffer length.
			recorder := events.NewFakeRecorder(100)

			// Initialize a new RayClusterReconciler.
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   recorder,
				Scheme:                     scheme.Scheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			// Since the desired state of the workerGroup is 3 replicas,
			// the controller will try to create one worker pod.
			err = testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
			// We should get an error here because of simulating a pod creation failure.
			require.Error(t, err, "unexpected error")

			var foundFailureEvent bool
			events := []string{}
			for len(recorder.Events) > 0 {
				event := <-recorder.Events
				if strings.Contains(event, test.failureMsg) {
					foundFailureEvent = true
					break
				}
				events = append(events, event)
			}

			assert.Truef(t, foundFailureEvent, "Expected event to be generated for %s pod creation failure, got events: %s", test.podType, strings.Join(events, "\n"))
		})
	}
}

func Test_ReconcileManagedBy(t *testing.T) {
	setupTest(t)
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)
	_ = batchv1.AddToScheme(newScheme)

	tests := []struct {
		managedBy       *string
		name            string
		shouldReconcile bool
	}{
		{
			managedBy:       nil,
			name:            "ManagedBy field not set",
			shouldReconcile: true,
		},
		{
			managedBy:       ptr.To(utils.KubeRayController),
			name:            "ManagedBy field to RayOperator",
			shouldReconcile: true,
		},
		{
			managedBy: new(""),
			name:      "ManagedBy field empty",
		},
		{
			managedBy: new(MultiKueueController),
			name:      "ManagedBy field to external allowed controller",
		},
		{
			managedBy: new("controller.com/invalid"),
			name:      "ManagedBy field to external not allowed controller",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cluster := testRayCluster.DeepCopy()
			cluster.Spec.EnableInTreeAutoscaling = new(false)
			cluster.Status = rayv1.RayClusterStatus{}
			cluster.Spec.ManagedBy = tc.managedBy
			runtimeObjects := []runtime.Object{cluster}
			fakeClient := clientFake.NewClientBuilder().
				WithScheme(newScheme).
				WithRuntimeObjects(runtimeObjects...).
				WithStatusSubresource(cluster).
				Build()
			testRayClusterReconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   &events.FakeRecorder{},
				Scheme:                     newScheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			result, err := testRayClusterReconciler.rayClusterReconcile(ctx, cluster)
			require.NoError(t, err)
			if tc.shouldReconcile {
				// finish with requeue due to detected incosistency
				assert.InDelta(t, result.RequeueAfter.Seconds(), DefaultRequeueDuration.Seconds(), 1e-6)
			} else {
				// skip reconciliation
				assert.InDelta(t, result.RequeueAfter.Seconds(), time.Duration(0).Seconds(), 1e-6)
			}
		})
	}
}

func Test_ReconcileIdleTerminationOptionsSuspendPolicy(t *testing.T) {
	setupTest(t)
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)
	_ = batchv1.AddToScheme(newScheme)
	_ = rbacv1.AddToScheme(newScheme)

	enableIdleSuspendPolicy := func(c *rayv1.RayCluster) {
		c.Spec.EnableInTreeAutoscaling = new(true)
		c.Spec.RayVersion = "2.60.0"
		c.Spec.AutoscalerOptions = &rayv1.AutoscalerOptions{
			Version: ptr.To(rayv1.AutoscalerVersionV2),
		}
		c.Spec.IdleTerminationOptions = &rayv1.IdleTerminationOptions{
			TimeoutSeconds: ptr.To[int32](60),                          // 1 min
			Policy:         ptr.To(rayv1.IdleTerminationPolicySuspend), // the default policy is Suspend, we explicitly set it for clarity
		}
		// Simulates the Ray autoscaler flipped spec.idleSuspend to true.
		c.Spec.IdleSuspend = new(true)
	}

	ctx := context.Background()
	cluster := testRayCluster.DeepCopy()
	cluster.Status = rayv1.RayClusterStatus{}
	enableIdleSuspendPolicy(cluster)

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithObjects(cluster).
		WithStatusSubresource(cluster).
		Build()
	recorder := events.NewFakeRecorder(10)
	reconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   recorder,
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// Transitions RayClusterSuspending to True
	_, err := reconciler.rayClusterReconcile(ctx, cluster)
	require.NoError(t, err)

	got := &rayv1.RayCluster{}
	require.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, got))

	// Transition to RayClusterSuspended.
	_, err = reconciler.rayClusterReconcile(ctx, got)
	require.NoError(t, err)
	require.NoError(t, fakeClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, got))

	cond := meta.FindStatusCondition(got.Status.Conditions, string(rayv1.RayClusterSuspended))
	if assert.NotNil(t, cond) {
		assert.Equal(t, metav1.ConditionTrue, cond.Status)
		assert.Equal(t, string(rayv1.RayClusterIdleSuspended), cond.Reason)
	}
}

func Test_ReconcileIdleTerminationOptionsDeletePolicy(t *testing.T) {
	setupTest(t)
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)
	_ = batchv1.AddToScheme(newScheme)
	_ = rbacv1.AddToScheme(newScheme)

	enableIdleDeletePolicy := func(c *rayv1.RayCluster) {
		c.Spec.EnableInTreeAutoscaling = new(true)
		c.Spec.RayVersion = "2.60.0"
		c.Spec.AutoscalerOptions = &rayv1.AutoscalerOptions{
			Version: ptr.To(rayv1.AutoscalerVersionV2),
		}
		c.Spec.IdleTerminationOptions = &rayv1.IdleTerminationOptions{
			TimeoutSeconds: ptr.To[int32](60), // 1 min
			Policy:         ptr.To(rayv1.IdleTerminationPolicyDelete),
		}
	}
	setDeletionTimestamp := func(c *rayv1.RayCluster) {
		now := metav1.Now()
		c.DeletionTimestamp = &now
	}

	tests := []struct {
		mutate        func(*rayv1.RayCluster)
		name          string
		expectDeleted bool
	}{
		{
			name: "finalizer present, deletionTimestamp set, feature enabled: finalizer is removed and deletion proceeds",
			mutate: func(c *rayv1.RayCluster) {
				enableIdleDeletePolicy(c)
				controllerutil.AddFinalizer(c, utils.IdleTerminationCleanupFinalizer)
				setDeletionTimestamp(c)
			},
			expectDeleted: true,
		},
		{
			name: "deletionTimestamp set but a different finalizer is blocking deletion: idle-termination finalizer logic is a no-op",
			mutate: func(c *rayv1.RayCluster) {
				enableIdleDeletePolicy(c)
				controllerutil.AddFinalizer(c, "example.com/other-finalizer")
				setDeletionTimestamp(c)
			},
			expectDeleted: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cluster := testRayCluster.DeepCopy()
			cluster.Status = rayv1.RayClusterStatus{}
			tc.mutate(cluster)

			fakeClient := clientFake.NewClientBuilder().
				WithScheme(newScheme).
				WithObjects(cluster).
				WithStatusSubresource(cluster).
				Build()
			recorder := events.NewFakeRecorder(10)
			reconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   recorder,
				Scheme:                     newScheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
			}

			_, err := reconciler.rayClusterReconcile(ctx, cluster)
			require.NoError(t, err)

			got := &rayv1.RayCluster{}
			err = fakeClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, got)
			if tc.expectDeleted {
				assert.True(t, k8serrors.IsNotFound(err))
				if err == nil {
					assert.False(t, controllerutil.ContainsFinalizer(got, utils.IdleTerminationCleanupFinalizer))
				}
				event := <-recorder.Events
				assert.Contains(t, event, string(utils.DeletedIdleRayCluster))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func Test_ReconcileIdleTerminationOptionsDeletePolicy_WithGCSFaultTolerance(t *testing.T) {
	setupTest(t)
	defer os.Unsetenv(utils.ENABLE_GCS_FT_REDIS_CLEANUP)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)
	_ = batchv1.AddToScheme(newScheme)
	_ = rbacv1.AddToScheme(newScheme)

	enableIdleDeletePolicy := func(c *rayv1.RayCluster) {
		c.Spec.EnableInTreeAutoscaling = new(true)
		c.Spec.RayVersion = "2.60.0"
		c.Spec.AutoscalerOptions = &rayv1.AutoscalerOptions{
			Version: ptr.To(rayv1.AutoscalerVersionV2),
		}
		c.Spec.IdleTerminationOptions = &rayv1.IdleTerminationOptions{
			TimeoutSeconds: ptr.To[int32](60), // 1 min
			Policy:         ptr.To(rayv1.IdleTerminationPolicyDelete),
		}
	}
	ctx := context.Background()
	cluster := testRayCluster.DeepCopy()
	cluster.Status = rayv1.RayClusterStatus{}
	enableIdleDeletePolicy(cluster)
	controllerutil.AddFinalizer(cluster, utils.IdleTerminationCleanupFinalizer)
	cluster.Spec.GcsFaultToleranceOptions = &rayv1.GcsFaultToleranceOptions{
		RedisAddress: "redis://redis:6379",
	}
	controllerutil.AddFinalizer(cluster, utils.GCSFaultToleranceRedisCleanupFinalizer)
	now := metav1.Now()
	cluster.DeletionTimestamp = &now

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithObjects(cluster).
		WithStatusSubresource(cluster).
		Build()
	recorder := events.NewFakeRecorder(10)
	reconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   recorder,
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	// In the first reconcile,
	// check the idle-termination finalizer must be removed,
	// and the GCS FT block must already have created the Redis cleanup Job.
	_, err := reconciler.rayClusterReconcile(ctx, cluster)
	require.NoError(t, err)

	assert.NotContains(t, cluster.ObjectMeta.Finalizers, utils.IdleTerminationCleanupFinalizer)
	assert.Contains(t, cluster.ObjectMeta.Finalizers, utils.GCSFaultToleranceRedisCleanupFinalizer)

	jobList := batchv1.JobList{}
	require.NoError(t, fakeClient.List(ctx, &jobList, client.InNamespace(namespaceStr)), "Fail to get Job list")
	require.Len(t, jobList.Items, 1, "Redis cleanup Job should be created in the same reconcile pass as the idle finalizer removal")

	// Simulate the Job succeeds.
	job := jobList.Items[0]
	job.Status.Succeeded = 1
	job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobSuccessCriteriaMet, Status: corev1.ConditionTrue}, {Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
	require.NoError(t, fakeClient.Status().Update(ctx, &job), "Fail to update Job status")

	// In the second reconcile,
	// check the Job is now finished, the GCS FT finalizer is removed,
	// and the RayCluster is deleted.
	_, err = reconciler.rayClusterReconcile(ctx, cluster)
	require.NoError(t, err)

	got := &rayv1.RayCluster{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace}, got)
	assert.True(t, k8serrors.IsNotFound(err))
	if err == nil {
		assert.False(t, controllerutil.ContainsFinalizer(got, utils.GCSFaultToleranceRedisCleanupFinalizer))
	}
}

func TestEmitRayClusterProvisionedDuration(t *testing.T) {
	clusterName := "test-ray-cluster"
	clusterNamespace := "default"
	clusterUID := types.UID("test-cluster-uid")

	// Creation time 5 minutes ago to simulate cluster runtime
	creationTime := time.Now().Add(-5 * time.Minute)

	testCases := []struct {
		name             string
		oldStatus        rayv1.RayClusterStatus
		newStatus        rayv1.RayClusterStatus
		expectMetric     bool
		expectedDuration float64
	}{
		{
			name: "transition from unprovisioned to provisioned (should emit metrics)",
			oldStatus: rayv1.RayClusterStatus{
				Conditions: []metav1.Condition{
					{
						Type:   string(rayv1.RayClusterProvisioned),
						Status: metav1.ConditionFalse,
					},
				},
			},
			newStatus: rayv1.RayClusterStatus{
				Conditions: []metav1.Condition{
					{
						Type:   string(rayv1.RayClusterProvisioned),
						Status: metav1.ConditionTrue,
					},
				},
			},
			expectMetric:     true,
			expectedDuration: time.Since(creationTime).Seconds(),
		},
		{
			name: "already provisioned (should not emit metrics)",
			oldStatus: rayv1.RayClusterStatus{
				Conditions: []metav1.Condition{
					{
						Type:   string(rayv1.RayClusterProvisioned),
						Status: metav1.ConditionTrue,
					},
				},
			},
			newStatus: rayv1.RayClusterStatus{
				Conditions: []metav1.Condition{
					{
						Type:   string(rayv1.RayClusterProvisioned),
						Status: metav1.ConditionTrue,
					},
				},
			},
			expectMetric:     false,
			expectedDuration: time.Since(creationTime).Seconds(),
		},
		{
			name:      "transition from unset to provisioned (should emit metrics)",
			oldStatus: rayv1.RayClusterStatus{},
			newStatus: rayv1.RayClusterStatus{
				Conditions: []metav1.Condition{
					{
						Type:   string(rayv1.RayClusterProvisioned),
						Status: metav1.ConditionTrue,
					},
				},
			},
			expectMetric:     true,
			expectedDuration: time.Since(creationTime).Seconds(),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockCollector := mocks.NewMockRayClusterMetricsObserver(ctrl)
			if tc.expectMetric {
				mockCollector.EXPECT().
					ObserveRayClusterProvisionedDuration(
						clusterName,
						clusterNamespace,
						clusterUID,
						mock.MatchedBy(func(d float64) bool {
							// Allow some wiggle room in timing
							return math.Abs(d-tc.expectedDuration) < 1.0
						}),
					).Times(1)
			}

			emitRayClusterProvisionedDuration(
				mockCollector,
				clusterName,
				clusterNamespace,
				clusterUID,
				tc.oldStatus,
				tc.newStatus,
				creationTime,
			)
		})
	}
}

func TestSetDefaults(t *testing.T) {
	setupTest(t)
	cluster := testRayCluster.DeepCopy()
	cluster.Spec.HeadGroupSpec.RayStartParams = nil
	cluster.Spec.WorkerGroupSpecs[0].RayStartParams = nil

	setDefaults(cluster)

	assert.Equal(t, map[string]string{}, cluster.Spec.HeadGroupSpec.RayStartParams)
	for i := range cluster.Spec.WorkerGroupSpecs {
		assert.Equal(t, map[string]string{}, cluster.Spec.WorkerGroupSpecs[i].RayStartParams)
	}
}

func TestReconcile_AuthSecret(t *testing.T) {
	setupTest(t)

	testRayCluster.Spec.AuthOptions = &rayv1.AuthOptions{Mode: rayv1.AuthModeToken}

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()

	secretNamespacedName := types.NamespacedName{
		Name:      instanceName,
		Namespace: namespaceStr,
	}

	secret := corev1.Secret{}
	err := fakeClient.Get(ctx, secretNamespacedName, &secret)
	assert.True(t, k8serrors.IsNotFound(err), "Secret should not exist yet")

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err = testRayClusterReconciler.reconcileAuthSecret(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile auth token secret")

	err = fakeClient.Get(ctx, secretNamespacedName, &secret)
	require.NoError(t, err, "Fail to get auth Secret after reconciliation")

	decodedBytes, err := base64.StdEncoding.DecodeString(secret.StringData["auth_token"])
	require.NoError(t, err)

	assert.Len(t, decodedBytes, 32)
}

func TestReconcile_AuthSecret_SkipWhenK8sTokenAuthEnabled(t *testing.T) {
	setupTest(t)

	testRayCluster.Spec.AuthOptions = &rayv1.AuthOptions{
		Mode:               rayv1.AuthModeToken,
		EnableK8sTokenAuth: new(true),
	}

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(testPods...).Build()
	ctx := context.Background()

	secretNamespacedName := types.NamespacedName{
		Name:      instanceName,
		Namespace: namespaceStr,
	}

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err := testRayClusterReconciler.reconcileAuthSecret(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile auth secret")

	secret := corev1.Secret{}
	err = fakeClient.Get(ctx, secretNamespacedName, &secret)
	assert.True(t, k8serrors.IsNotFound(err), "Secret should not be created when K8s token auth is enabled")
}

func TestReconcile_PodsWithAuthToken(t *testing.T) {
	setupTest(t)

	testRayCluster.Spec.AuthOptions = &rayv1.AuthOptions{Mode: rayv1.AuthModeToken}

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
	ctx := context.Background()

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err := testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile Pods")

	podList := corev1.PodList{}
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	numAllPods := len(podList.Items)
	expectedNumPods := int(*testRayCluster.Spec.WorkerGroupSpecs[0].Replicas) + 1
	assert.Equal(t, expectedNumPods, numAllPods, "unexpected number of pods")

	// Assert that all Pods have RAY_AUTH_MODE and RAY_AUTH_TOKEN environment variables
	for _, pod := range podList.Items {
		authTokenEnvFound := false
		authModeEnvFound := false
		for _, env := range pod.Spec.Containers[utils.RayContainerIndex].Env {
			if reflect.DeepEqual(corev1.EnvVar{Name: utils.RAY_AUTH_MODE_ENV_VAR, Value: string(rayv1.AuthModeToken)}, env) {
				authModeEnvFound = true
				continue
			}

			expectedSecretValue := corev1.EnvVar{
				Name: utils.RAY_AUTH_TOKEN_ENV_VAR,
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: testRayCluster.Name},
						Key:                  utils.RAY_AUTH_TOKEN_SECRET_KEY,
					},
				},
			}
			if reflect.DeepEqual(expectedSecretValue, env) {
				authTokenEnvFound = true
				continue
			}
		}

		assert.True(t, authTokenEnvFound, "Auth token env vars not found")
		assert.True(t, authModeEnvFound, "Auth mode env vars not found")
	}
}

func TestShouldRecreatePodsForUpgrade(t *testing.T) {
	setupTest(t)
	ctx := context.Background()

	RayClusterHash, err := utils.GenerateHashWithoutReplicasAndWorkersToDelete(testRayCluster.Spec)
	require.NoError(t, err, "Failed to generate RayCluster spec hash")

	createPodWithHash := func(name string, nodeType rayv1.RayNodeType, groupName string, templateHash string, kuberayVersion string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: namespaceStr,
				Labels: map[string]string{
					utils.RayNodeLabelKey:      "yes",
					utils.RayClusterLabelKey:   instanceName,
					utils.RayNodeTypeLabelKey:  string(nodeType),
					utils.RayNodeGroupLabelKey: groupName,
				},
				Annotations: map[string]string{
					utils.UpgradeStrategyRecreateHashKey: templateHash,
					utils.KubeRayVersion:                 kuberayVersion,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "ray-head", Image: "rayproject/ray:latest"},
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	tests := []struct {
		name             string
		upgradeStrategy  *rayv1.RayClusterUpgradeStrategy
		pods             []runtime.Object
		expectedRecreate bool
	}{
		{
			name:             "No upgrade strategy",
			upgradeStrategy:  nil,
			pods:             testPods,
			expectedRecreate: false,
		},
		{
			name:             "Upgrade strategy type is nil",
			upgradeStrategy:  &rayv1.RayClusterUpgradeStrategy{Type: nil},
			pods:             testPods,
			expectedRecreate: false,
		},
		{
			name: "Upgrade strategy type is None",
			upgradeStrategy: &rayv1.RayClusterUpgradeStrategy{
				Type: ptr.To(rayv1.RayClusterUpgradeNone),
			},
			pods:             testPods,
			expectedRecreate: false,
		},
		{
			name: "Recreate strategy but no pods exist",
			upgradeStrategy: &rayv1.RayClusterUpgradeStrategy{
				Type: ptr.To(rayv1.RayClusterRecreate),
			},
			pods:             []runtime.Object{},
			expectedRecreate: false,
		},
		{
			name: "Recreate strategy with matching RayClusterHash",
			upgradeStrategy: &rayv1.RayClusterUpgradeStrategy{
				Type: ptr.To(rayv1.RayClusterRecreate),
			},
			pods: []runtime.Object{
				createPodWithHash("head-pod", rayv1.HeadNode, headGroupNameStr, RayClusterHash, utils.KUBERAY_VERSION),
			},
			expectedRecreate: false,
		},
		{
			name: "Recreate strategy with mismatched RayClusterHash",
			upgradeStrategy: &rayv1.RayClusterUpgradeStrategy{
				Type: ptr.To(rayv1.RayClusterRecreate),
			},
			pods: []runtime.Object{
				createPodWithHash("head-pod", rayv1.HeadNode, headGroupNameStr, "old-head-hash", utils.KUBERAY_VERSION),
			},
			expectedRecreate: true,
		},
		{
			name: "Recreate strategy with different KubeRay version",
			upgradeStrategy: &rayv1.RayClusterUpgradeStrategy{
				Type: ptr.To(rayv1.RayClusterRecreate),
			},
			pods: []runtime.Object{
				createPodWithHash("head-pod", rayv1.HeadNode, headGroupNameStr, "old-hash", "v1.0.0"),
			},
			expectedRecreate: false,
		},
		{
			name: "Recreate strategy with same KubeRay version but different hash",
			upgradeStrategy: &rayv1.RayClusterUpgradeStrategy{
				Type: ptr.To(rayv1.RayClusterRecreate),
			},
			pods: []runtime.Object{
				createPodWithHash("head-pod", rayv1.HeadNode, headGroupNameStr, "old-hash", utils.KUBERAY_VERSION),
			},
			expectedRecreate: true,
		},
		{
			name: "Recreate strategy with same KubeRay version and same hash",
			upgradeStrategy: &rayv1.RayClusterUpgradeStrategy{
				Type: ptr.To(rayv1.RayClusterRecreate),
			},
			pods: []runtime.Object{
				createPodWithHash("head-pod", rayv1.HeadNode, headGroupNameStr, RayClusterHash, utils.KUBERAY_VERSION),
			},
			expectedRecreate: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := testRayCluster.DeepCopy()
			cluster.Spec.UpgradeStrategy = tc.upgradeStrategy

			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects(tc.pods...).Build()
			testRayClusterReconciler := &RayClusterReconciler{
				Client:   fakeClient,
				Scheme:   scheme.Scheme,
				Recorder: &events.FakeRecorder{},
			}

			result := testRayClusterReconciler.shouldRecreatePodsForUpgrade(ctx, cluster)
			assert.Equal(t, tc.expectedRecreate, result)
		})
	}
}

func TestReconcileAuthSecret_WithSecretName(t *testing.T) {
	setupTest(t)

	providedSecretName := "provided-secret"
	testRayCluster.Spec.AuthOptions = &rayv1.AuthOptions{
		Mode:       rayv1.AuthModeToken,
		SecretName: &providedSecretName,
	}

	fakeClient := clientFake.NewClientBuilder().Build()
	ctx := context.Background()

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err := testRayClusterReconciler.reconcileAuthSecret(ctx, testRayCluster)
	require.NoError(t, err)

	// Verify no secret is created.
	secretList := corev1.SecretList{}
	err = fakeClient.List(ctx, &secretList)
	require.NoError(t, err)
	assert.Empty(t, secretList.Items, "No secret should be created when SecretName is provided")
}

func TestReconcilePodsWithAuthTokenSecretName(t *testing.T) {
	setupTest(t)

	providedSecretName := "provided-secret"
	testRayCluster.Spec.AuthOptions = &rayv1.AuthOptions{
		Mode:       rayv1.AuthModeToken,
		SecretName: &providedSecretName,
	}

	fakeClient := clientFake.NewClientBuilder().Build()
	ctx := context.Background()

	testRayClusterReconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err := testRayClusterReconciler.reconcilePods(ctx, testRayCluster)
	require.NoError(t, err, "Fail to reconcile Pods")

	podList := corev1.PodList{}
	err = fakeClient.List(ctx, &podList, client.InNamespace(namespaceStr))
	require.NoError(t, err, "Fail to get pod list")
	assert.NotEmpty(t, podList.Items, "expected pods to be created")

	// Assert that all Pods have RAY_AUTH_TOKEN environment variable referencing providedSecretName
	for _, pod := range podList.Items {
		authTokenEnvFound := false
		for _, env := range pod.Spec.Containers[utils.RayContainerIndex].Env {
			expectedSecretValue := corev1.EnvVar{
				Name: utils.RAY_AUTH_TOKEN_ENV_VAR,
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: providedSecretName},
						Key:                  utils.RAY_AUTH_TOKEN_SECRET_KEY,
					},
				},
			}
			if reflect.DeepEqual(expectedSecretValue, env) {
				authTokenEnvFound = true
				break
			}
		}
		assert.True(t, authTokenEnvFound, "Auth token env var with provided secret name not found")
	}
}

func TestHasGCSFTFinalizer(t *testing.T) {
	tests := []struct {
		name       string
		finalizers []string
		want       bool
	}{
		{name: "no finalizers", finalizers: nil, want: false},
		{name: "GCS FT finalizer present", finalizers: []string{utils.GCSFaultToleranceRedisCleanupFinalizer}, want: true},
		{name: "other finalizer only", finalizers: []string{"some-other-finalizer"}, want: false},
		{name: "GCS FT among multiple finalizers", finalizers: []string{"other", utils.GCSFaultToleranceRedisCleanupFinalizer}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &rayv1.RayCluster{}
			cluster.Finalizers = tt.finalizers
			assert.Equal(t, tt.want, hasGCSFTFinalizer(cluster))
		})
	}
}

func TestGetGCSFTDeletionTimeout(t *testing.T) {
	defaultTimeout := time.Duration(utils.RAYCLUSTER_GCS_FT_DELETION_TIMEOUT_DEFAULT) * time.Second

	tests := []struct {
		name        string
		annotations map[string]string
		want        time.Duration
	}{
		{name: "no annotation returns default", annotations: nil, want: defaultTimeout},
		{name: "valid annotation", annotations: map[string]string{
			utils.RayClusterGCSFTDeletionTimeoutAnnotation: "120",
		}, want: 120 * time.Second},
		{name: "non-numeric annotation falls back to default", annotations: map[string]string{
			utils.RayClusterGCSFTDeletionTimeoutAnnotation: "not-a-number",
		}, want: defaultTimeout},
		{name: "zero annotation falls back to default", annotations: map[string]string{
			utils.RayClusterGCSFTDeletionTimeoutAnnotation: "0",
		}, want: defaultTimeout},
		{name: "negative annotation falls back to default", annotations: map[string]string{
			utils.RayClusterGCSFTDeletionTimeoutAnnotation: "-5",
		}, want: defaultTimeout},
		{name: "1-second annotation (minimum valid)", annotations: map[string]string{
			utils.RayClusterGCSFTDeletionTimeoutAnnotation: "1",
		}, want: 1 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &rayv1.RayCluster{}
			cluster.Annotations = tt.annotations
			assert.Equal(t, tt.want, getGCSFTDeletionTimeout(cluster))
		})
	}
}

func TestBuildPodsInjectDefaultPodMetadata(t *testing.T) {
	cluster := rayClusterTemplate("raycluster-default-pod-metadata", "default")
	cluster.Spec.HeadGroupSpec.RayStartParams = map[string]string{}
	cluster.Spec.HeadGroupSpec.Template.Annotations = map[string]string{
		"shared-annotation": "head",
		"user-annotation":   "head-only",
	}
	cluster.Spec.HeadGroupSpec.Template.Labels = map[string]string{
		"shared-label": "head",
		"user-label":   "head-only",
	}

	worker := &cluster.Spec.WorkerGroupSpecs[0]
	worker.RayStartParams = map[string]string{}
	worker.Template.Annotations = map[string]string{
		"shared-annotation": "worker",
		"user-annotation":   "worker-only",
	}
	worker.Template.Labels = map[string]string{
		"shared-label": "worker",
		"user-label":   "worker-only",
	}

	reconciler := &RayClusterReconciler{
		Client: clientFake.NewClientBuilder().Build(),
		Scheme: scheme.Scheme,
		options: RayClusterReconcilerOptions{
			DefaultPodAnnotations: map[string]string{
				"monitoring.example.com/scrape": "true",
				"shared-annotation":             "default",
			},
			DefaultPodLabels: map[string]string{
				"fleet":        "managed",
				"shared-label": "default",
			},
		},
	}

	headPod := reconciler.buildHeadPod(context.Background(), *cluster)
	assert.Equal(t, "true", headPod.Annotations["monitoring.example.com/scrape"])
	assert.Equal(t, "head", headPod.Annotations["shared-annotation"])
	assert.Equal(t, "head-only", headPod.Annotations["user-annotation"])
	assert.Equal(t, "managed", headPod.Labels["fleet"])
	assert.Equal(t, "head", headPod.Labels["shared-label"])
	assert.Equal(t, "head-only", headPod.Labels["user-label"])

	workerPod := reconciler.buildWorkerPod(context.Background(), *cluster, cluster.Spec.WorkerGroupSpecs[0], "", 0, 0)
	assert.Equal(t, "true", workerPod.Annotations["monitoring.example.com/scrape"])
	assert.Equal(t, "worker", workerPod.Annotations["shared-annotation"])
	assert.Equal(t, "worker-only", workerPod.Annotations["user-annotation"])
	assert.Equal(t, "managed", workerPod.Labels["fleet"])
	assert.Equal(t, "worker", workerPod.Labels["shared-label"])
	assert.Equal(t, "worker-only", workerPod.Labels["user-label"])
}

func TestBuildPodsWithoutDefaultPodMetadata(t *testing.T) {
	cluster := rayClusterTemplate("raycluster-no-default-pod-metadata", "default")
	cluster.Spec.HeadGroupSpec.RayStartParams = map[string]string{}
	cluster.Spec.HeadGroupSpec.Template.Annotations = map[string]string{
		"user-annotation": "head-only",
	}
	cluster.Spec.HeadGroupSpec.Template.Labels = map[string]string{
		"user-label": "head-only",
	}

	worker := &cluster.Spec.WorkerGroupSpecs[0]
	worker.RayStartParams = map[string]string{}
	worker.Template.Annotations = map[string]string{
		"user-annotation": "worker-only",
	}
	worker.Template.Labels = map[string]string{
		"user-label": "worker-only",
	}

	reconciler := &RayClusterReconciler{
		Client:  clientFake.NewClientBuilder().Build(),
		Scheme:  scheme.Scheme,
		options: RayClusterReconcilerOptions{},
	}

	headPod := reconciler.buildHeadPod(context.Background(), *cluster)
	assert.Equal(t, "head-only", headPod.Annotations["user-annotation"])
	assert.Equal(t, "head-only", headPod.Labels["user-label"])
	assert.NotContains(t, headPod.Annotations, "monitoring.example.com/scrape")
	assert.NotContains(t, headPod.Labels, "fleet")

	workerPod := reconciler.buildWorkerPod(context.Background(), *cluster, cluster.Spec.WorkerGroupSpecs[0], "", 0, 0)
	assert.Equal(t, "worker-only", workerPod.Annotations["user-annotation"])
	assert.Equal(t, "worker-only", workerPod.Labels["user-label"])
	assert.NotContains(t, workerPod.Annotations, "monitoring.example.com/scrape")
	assert.NotContains(t, workerPod.Labels, "fleet")
}

func TestBuildPodsCollectorImage(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayClusterHistoryServer, true)

	const operatorCollectorImage = "my-registry.io/kuberay/collector:v1.7.0"

	tests := []struct {
		clusterCollectorImage *string
		name                  string
		expectedImage         string
	}{
		{
			name:                  "collector image falls back to the operator configuration",
			clusterCollectorImage: nil,
			expectedImage:         operatorCollectorImage,
		},
		{
			name:                  "collector image in the RayCluster takes precedence",
			clusterCollectorImage: new("quay.io/kuberay/collector:nightly"),
			expectedImage:         "quay.io/kuberay/collector:nightly",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := rayClusterTemplate("raycluster-collector-image", "default")
			cluster.Spec.HeadGroupSpec.RayStartParams = map[string]string{}
			cluster.Spec.WorkerGroupSpecs[0].RayStartParams = map[string]string{}
			cluster.Spec.HistoryServerOptions = &rayv1.HistoryServerOptions{
				CollectorOptions: &rayv1.CollectorOptions{
					Image: tc.clusterCollectorImage,
				},
			}

			reconciler := &RayClusterReconciler{
				Client:  clientFake.NewClientBuilder().Build(),
				Scheme:  scheme.Scheme,
				options: RayClusterReconcilerOptions{CollectorImage: operatorCollectorImage},
			}

			headPod := reconciler.buildHeadPod(context.Background(), *cluster)
			assert.Equal(t, tc.expectedImage, collectorContainerImage(t, headPod))

			workerPod := reconciler.buildWorkerPod(context.Background(), *cluster, cluster.Spec.WorkerGroupSpecs[0], "", 0, 0)
			assert.Equal(t, tc.expectedImage, collectorContainerImage(t, workerPod))
		})
	}
}

func collectorContainerImage(t *testing.T, pod corev1.Pod) string {
	t.Helper()
	for _, container := range pod.Spec.Containers {
		if container.Name == utils.CollectorContainerName {
			return container.Image
		}
	}
	t.Fatalf("collector container %q not found in Pod %s", utils.CollectorContainerName, pod.Name)
	return ""
}

func TestReconcileIngressKubernetesSkipsUnownedIngress(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = networkingv1.AddToScheme(newScheme)

	cluster := testRayCluster.DeepCopy()
	cluster.UID = "raycluster-uid"

	// An Ingress that carries the ray.io/cluster label (so it matches the
	// operator's label selector) but is NOT owned by this RayCluster, e.g. one a
	// user created by hand. The operator must leave it untouched.
	userIngress := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "user-owned-ingress",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey: cluster.Name,
			},
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{
				{Host: "user-defined-host.example.com"},
			},
		},
	}

	runtimeObjects := []runtime.Object{cluster, userIngress}
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.TODO()

	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   newScheme,
	}

	err := r.reconcileIngressKubernetes(ctx, cluster)
	require.NoError(t, err)

	// The user-owned Ingress must be left untouched (not clobbered).
	updated := &networkingv1.Ingress{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: userIngress.Name, Namespace: userIngress.Namespace}, updated)
	require.NoError(t, err)
	assert.Equal(t, userIngress.Spec, updated.Spec, "operator must not modify an Ingress it does not own")

	// Since no owned Ingress existed, the operator should create its own instead
	// of adopting the user's Ingress.
	allIngresses := &networkingv1.IngressList{}
	err = fakeClient.List(ctx, allIngresses, client.InNamespace(cluster.Namespace))
	require.NoError(t, err)
	var ownedCount int
	for i := range allIngresses.Items {
		if metav1.IsControlledBy(&allIngresses.Items[i], cluster) {
			ownedCount++
		}
	}
	assert.Equal(t, 1, ownedCount, "operator should create exactly one Ingress it owns when none existed yet")
}

func TestReconcileIngressKubernetesUpdatesOwnedIngressAmongUnowned(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = networkingv1.AddToScheme(newScheme)

	cluster := testRayCluster.DeepCopy()
	cluster.UID = "raycluster-uid"

	// The owned dashboard Ingress, with a stale spec.
	ownedIngress, err := common.BuildIngressForHeadService(context.TODO(), *cluster)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(cluster, ownedIngress, newScheme))
	ownedIngress.Spec.Rules[0].Host = "stale-host.example.com"

	// A second, user-created Ingress that shares the ray.io/cluster label.
	userIngress := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "user-owned-ingress",
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				utils.RayClusterLabelKey: cluster.Name,
			},
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{
				{Host: "user-defined-host.example.com"},
			},
		},
	}

	runtimeObjects := []runtime.Object{cluster, ownedIngress, userIngress}
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.TODO()

	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   newScheme,
	}

	err = r.reconcileIngressKubernetes(ctx, cluster)
	require.NoError(t, err)

	desired, err := common.BuildIngressForHeadService(ctx, *cluster)
	require.NoError(t, err)

	// The owned Ingress must be reconciled even though another labeled Ingress exists.
	updatedOwned := &networkingv1.Ingress{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: ownedIngress.Name, Namespace: ownedIngress.Namespace}, updatedOwned)
	require.NoError(t, err)
	assert.Equal(t, desired.Spec.Rules, updatedOwned.Spec.Rules, "owned Ingress must be reconciled even when other labeled Ingresses exist")

	// The user's Ingress must remain untouched.
	updatedUser := &networkingv1.Ingress{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: userIngress.Name, Namespace: userIngress.Namespace}, updatedUser)
	require.NoError(t, err)
	assert.Equal(t, userIngress.Spec, updatedUser.Spec, "operator must not modify an Ingress it does not own")
}

func TestReconcileIngressKubernetesUpdatesOwnedIngress(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = networkingv1.AddToScheme(newScheme)

	cluster := testRayCluster.DeepCopy()
	cluster.UID = "raycluster-uid"

	// Seed an Ingress that IS owned by this RayCluster but has a stale spec; the
	// operator should reconcile it back to the desired dashboard configuration.
	ownedIngress, err := common.BuildIngressForHeadService(context.TODO(), *cluster)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(cluster, ownedIngress, newScheme))
	ownedIngress.Spec.Rules[0].Host = "stale-host.example.com"

	runtimeObjects := []runtime.Object{cluster, ownedIngress}
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.TODO()

	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   newScheme,
	}

	err = r.reconcileIngressKubernetes(ctx, cluster)
	require.NoError(t, err)

	desired, err := common.BuildIngressForHeadService(ctx, *cluster)
	require.NoError(t, err)

	updated := &networkingv1.Ingress{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: ownedIngress.Name, Namespace: ownedIngress.Namespace}, updated)
	require.NoError(t, err)
	assert.Equal(t, desired.Spec.Rules, updated.Spec.Rules, "operator must reconcile an Ingress it owns back to the desired spec")
}

func TestReconcileIngressKubernetesFindsOwnedIngressByNameWhenLabelsDrift(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = networkingv1.AddToScheme(newScheme)

	cluster := testRayCluster.DeepCopy()
	cluster.UID = "raycluster-uid"

	// An owned Ingress whose ray.io/cluster label has drifted (removed), so the
	// label selector won't return it. The operator should still find it by its
	// deterministic name and reconcile it instead of creating a duplicate.
	ownedIngress, err := common.BuildIngressForHeadService(context.TODO(), *cluster)
	require.NoError(t, err)
	require.NoError(t, controllerutil.SetControllerReference(cluster, ownedIngress, newScheme))
	delete(ownedIngress.Labels, utils.RayClusterLabelKey)
	ownedIngress.Spec.Rules[0].Host = "stale-host.example.com"

	runtimeObjects := []runtime.Object{cluster, ownedIngress}
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.TODO()

	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   newScheme,
	}

	err = r.reconcileIngressKubernetes(ctx, cluster)
	require.NoError(t, err)

	// No duplicate Ingress should have been created.
	allIngresses := &networkingv1.IngressList{}
	require.NoError(t, fakeClient.List(ctx, allIngresses, client.InNamespace(cluster.Namespace)))
	assert.Len(t, allIngresses.Items, 1, "operator must not create a duplicate when the owned Ingress is found by name")

	// The existing owned Ingress should have been reconciled to the desired spec.
	desired, err := common.BuildIngressForHeadService(ctx, *cluster)
	require.NoError(t, err)
	updated := &networkingv1.Ingress{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: ownedIngress.Name, Namespace: ownedIngress.Namespace}, updated)
	require.NoError(t, err)
	assert.Equal(t, desired.Spec.Rules, updated.Spec.Rules, "owned Ingress found by name must be reconciled to the desired spec")
}

func TestReconcileIngressKubernetesFindsOwnedIngressWhenNameIsShortened(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = networkingv1.AddToScheme(newScheme)

	// A cluster name long enough that utils.CheckName shortens the generated
	// ingress name, so the Get and Create must agree on the shortened name.
	cluster := testRayCluster.DeepCopy()
	cluster.Name = "this-is-a-very-long-raycluster-name-that-exceeds-limits"
	cluster.UID = "raycluster-uid"
	cluster.Spec.HeadGroupSpec.IngressOptions = &rayv1.IngressOptions{Host: new("a.example.com")}

	require.NotEqual(t,
		utils.GenerateIngressName(cluster.Name),
		utils.CheckName(utils.GenerateIngressName(cluster.Name)),
		"test requires a cluster name whose ingress name gets shortened",
	)

	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(cluster).Build()
	ctx := context.TODO()
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: &events.FakeRecorder{},
		Scheme:   newScheme,
	}

	require.NoError(t, r.reconcileIngressKubernetes(ctx, cluster))

	ingresses := &networkingv1.IngressList{}
	require.NoError(t, fakeClient.List(ctx, ingresses, client.InNamespace(cluster.Namespace)))
	require.Len(t, ingresses.Items, 1, "first reconcile should create exactly one ingress")
	assert.Equal(t, utils.CheckName(utils.GenerateIngressName(cluster.Name)), ingresses.Items[0].Name)

	cluster.Spec.HeadGroupSpec.IngressOptions.Host = new("b.example.com")
	require.NoError(t, r.reconcileIngressKubernetes(ctx, cluster))

	ingresses = &networkingv1.IngressList{}
	require.NoError(t, fakeClient.List(ctx, ingresses, client.InNamespace(cluster.Namespace)))
	require.Len(t, ingresses.Items, 1, "second reconcile must not create a duplicate ingress")
	assert.Equal(t, "b.example.com", ingresses.Items[0].Spec.Rules[0].Host,
		"operator must find and update its own ingress under the shortened name")
}

func TestReconcileIngressKubernetesSkipsUnownedIngressWithGeneratedName(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = networkingv1.AddToScheme(newScheme)

	cluster := testRayCluster.DeepCopy()
	cluster.UID = "raycluster-uid"

	// A user-created Ingress that happens to use the operator's generated name but
	// is not owned by the RayCluster and does not carry the label. The operator
	// must not adopt or modify it, and must surface the collision via an event
	// rather than silently swallowing an AlreadyExists error on create.
	userIngress := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      utils.GenerateIngressName(cluster.Name),
			Namespace: cluster.Namespace,
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{{Host: "user-defined-host.example.com"}},
		},
	}

	runtimeObjects := []runtime.Object{cluster, userIngress}
	fakeClient := clientFake.NewClientBuilder().WithScheme(newScheme).WithRuntimeObjects(runtimeObjects...).Build()
	ctx := context.TODO()

	recorder := events.NewFakeRecorder(10)
	r := &RayClusterReconciler{
		Client:   fakeClient,
		Recorder: recorder,
		Scheme:   newScheme,
	}

	err := r.reconcileIngressKubernetes(ctx, cluster)
	require.NoError(t, err)

	updated := &networkingv1.Ingress{}
	err = fakeClient.Get(ctx, types.NamespacedName{Name: userIngress.Name, Namespace: userIngress.Namespace}, updated)
	require.NoError(t, err)
	assert.Equal(t, userIngress.Spec, updated.Spec, "operator must not modify an unowned Ingress that shares its generated name")

	// The collision must be surfaced via a warning event, not silently ignored.
	select {
	case event := <-recorder.Events:
		assert.Contains(t, event, string(utils.FailedToCreateIngress))
		assert.Contains(t, event, "not owned by this RayCluster")
	default:
		t.Fatal("expected a warning event for the ingress name collision, but none was recorded")
	}
}

func TestIngressNeedsUpdateAppliesDesiredFields(t *testing.T) {
	exact := networkingv1.PathTypeExact
	prefix := networkingv1.PathTypePrefix

	existing := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sample-head-ingress",
			Namespace: "default",
			Labels: map[string]string{
				"ray.io/cluster": "sample",
			},
			Annotations: map[string]string{
				"nginx.ingress.kubernetes.io/rewrite-target": "/$1",
			},
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{
				{
					Host: "old.example.com",
					IngressRuleValue: networkingv1.IngressRuleValue{
						HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{Path: "/sample/(.*)", PathType: &exact}}},
					},
				},
			},
		},
	}

	desired := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sample-head-ingress",
			Namespace: "default",
			Labels: map[string]string{
				"ray.io/cluster": "sample",
				"extra":          "label",
			},
			Annotations: map[string]string{
				"nginx.ingress.kubernetes.io/ssl-redirect": "true",
			},
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{
				{
					Host: "new.example.com",
					IngressRuleValue: networkingv1.IngressRuleValue{
						HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{Path: "/dashboard", PathType: &prefix}}},
					},
				},
			},
			TLS: []networkingv1.IngressTLS{{Hosts: []string{"new.example.com"}, SecretName: "ray-tls"}},
		},
	}

	updated := ingressNeedsUpdate(existing, desired)

	assert.True(t, updated)
	assert.Equal(t, desired.Labels, existing.Labels)
	assert.Equal(t, desired.Annotations, existing.Annotations)
	assert.Equal(t, desired.Spec, existing.Spec)
}

func TestIngressNeedsUpdateNoopWhenEqual(t *testing.T) {
	prefix := networkingv1.PathTypePrefix
	existing := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sample-head-ingress",
			Namespace: "default",
			Labels: map[string]string{
				"ray.io/cluster": "sample",
			},
			Annotations: map[string]string{
				"nginx.ingress.kubernetes.io/ssl-redirect": "true",
			},
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{
				{
					Host: "new.example.com",
					IngressRuleValue: networkingv1.IngressRuleValue{
						HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{Path: "/dashboard", PathType: &prefix}}},
					},
				},
			},
			TLS: []networkingv1.IngressTLS{{Hosts: []string{"new.example.com"}, SecretName: "ray-tls"}},
		},
	}

	desired := existing.DeepCopy()

	updated := ingressNeedsUpdate(existing, desired)

	assert.False(t, updated)
}

func TestIngressNeedsUpdatePreservesDefaultedIngressClassName(t *testing.T) {
	prefix := networkingv1.PathTypePrefix
	rules := []networkingv1.IngressRule{
		{
			Host: "ray.example.com",
			IngressRuleValue: networkingv1.IngressRuleValue{
				HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{Path: "/", PathType: &prefix}}},
			},
		},
	}

	// The live Ingress has spec.ingressClassName set by the DefaultIngressClass
	// admission plugin, while the desired object (the RayCluster did not request a
	// class) leaves it nil.
	existing := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-head-ingress", Namespace: "default"},
		Spec: networkingv1.IngressSpec{
			IngressClassName: new("nginx"),
			Rules:            rules,
		},
	}
	desired := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-head-ingress", Namespace: "default"},
		Spec: networkingv1.IngressSpec{
			Rules: rules,
		},
	}

	updated := ingressNeedsUpdate(existing, desired)

	assert.False(t, updated, "should not update when the only difference is an admission-defaulted ingress class")
	require.NotNil(t, existing.Spec.IngressClassName)
	assert.Equal(t, "nginx", *existing.Spec.IngressClassName, "the defaulted ingress class must be preserved")
}

func TestIngressNeedsUpdateOverridesIngressClassNameWhenRequested(t *testing.T) {
	prefix := networkingv1.PathTypePrefix
	rules := []networkingv1.IngressRule{
		{
			Host: "ray.example.com",
			IngressRuleValue: networkingv1.IngressRuleValue{
				HTTP: &networkingv1.HTTPIngressRuleValue{Paths: []networkingv1.HTTPIngressPath{{Path: "/", PathType: &prefix}}},
			},
		},
	}

	// When the RayCluster does request a class, it must win over the live value.
	existing := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-head-ingress", Namespace: "default"},
		Spec: networkingv1.IngressSpec{
			IngressClassName: new("nginx"),
			Rules:            rules,
		},
	}
	desired := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-head-ingress", Namespace: "default"},
		Spec: networkingv1.IngressSpec{
			IngressClassName: new("traefik"),
			Rules:            rules,
		},
	}

	updated := ingressNeedsUpdate(existing, desired)

	assert.True(t, updated)
	require.NotNil(t, existing.Spec.IngressClassName)
	assert.Equal(t, "traefik", *existing.Spec.IngressClassName, "an explicitly requested ingress class must override the live value")
}

func TestReconcile_TLSAutoGenerate_RejectsWithoutCertManager(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.RayClusterMTLS, true)

	cluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tls-cluster",
			Namespace: "default",
		},
		Spec: rayv1.RayClusterSpec{
			TLSOptions: &rayv1.TLSOptions{Enabled: new(true)},
			HeadGroupSpec: rayv1.HeadGroupSpec{
				RayStartParams: map[string]string{"dashboard-host": "0.0.0.0"},
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "ray-head", Image: "rayproject/ray:latest"}},
					},
				},
			},
		},
	}

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(scheme.Scheme).
		WithRuntimeObjects(cluster).
		WithStatusSubresource(cluster).
		Build()

	recorder := events.NewFakeRecorder(10)
	r := &RayClusterReconciler{
		Client:                     fakeClient,
		Scheme:                     scheme.Scheme,
		Recorder:                   recorder,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		options:                    RayClusterReconcilerOptions{CertManagerAvailable: false},
	}

	result, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: cluster.Name, Namespace: cluster.Namespace},
	})

	require.NoError(t, err, "should not return an error (no requeue)")
	assert.Equal(t, ctrl.Result{}, result, "should not requeue")

	var foundEvent bool
	for len(recorder.Events) > 0 {
		event := <-recorder.Events
		if strings.Contains(event, "cert-manager") && strings.Contains(event, "Warning") {
			foundEvent = true
			break
		}
	}
	assert.True(t, foundEvent, "expected a warning event about cert-manager")
}

func TestShouldDeleteWorkerPod_MissingNodeLabelsSelfHealing(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.NodeLabelDelivery, true)
	ctx := context.Background()

	cluster := testRayCluster.DeepCopy()
	workerSpec := &cluster.Spec.WorkerGroupSpecs[0]
	workerSpec.LabelRefs = []rayv1.LabelRef{{
		Name: "tpu-coords",
		ValueFrom: rayv1.LabelRefSource{
			NodeRef: rayv1.NodeFieldRef{FieldPath: "metadata.labels['cloud.google.com/gke-tpu-node-slice-coordinates']"},
		},
	}}

	readyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "tpu-node-ready",
			Labels: map[string]string{"cloud.google.com/gke-tpu-node-slice-coordinates": "0,0,0"},
		},
	}
	unlabeledNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "tpu-node-unlabeled",
			Labels: map[string]string{},
		},
	}

	require.NoError(t, corev1.AddToScheme(scheme.Scheme))
	fakeClient := clientFake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(readyNode, unlabeledNode).Build()
	r := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   events.NewFakeRecorder(10),
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		options: RayClusterReconcilerOptions{
			AllowedNodeLabels: []string{"cloud.google.com/gke-tpu-node-slice-coordinates"},
		},
	}

	pod := r.buildWorkerPod(ctx, *cluster, *workerSpec, "", 0, 0)
	pod.Spec.Containers[utils.RayContainerIndex].Env = append(pod.Spec.Containers[utils.RayContainerIndex].Env, corev1.EnvVar{
		Name: utils.RAY_NODE_LABELS_JSON,
		ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{
				FieldPath: "metadata.annotations['" + utils.RayNodeLabelsAnnotationKey + "']",
			},
		},
	})
	pod.Name = "worker-0"
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: pod.Spec.Containers[utils.RayContainerIndex].Name,
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
		RestartCount: 1,
	}}

	// Case 1: Bound node lacks the requested label (or is not yet found in cache) -> do not delete the pod yet.
	pod.Spec.NodeName = unlabeledNode.Name
	shouldDel, reason := r.shouldDeleteWorkerPod(ctx, pod, workerSpec)
	assert.False(t, shouldDel)
	assert.Contains(t, reason, "node lacks label")

	pod.Spec.NodeName = "missing-node"
	shouldDel, reason = r.shouldDeleteWorkerPod(ctx, pod, workerSpec)
	assert.False(t, shouldDel)
	assert.Contains(t, reason, "could not be read")

	// Case 2: Bound node carries all requested and allowed labels -> self-heal by deleting the pod so it can be recreated.
	pod.Spec.NodeName = readyNode.Name
	shouldDel, reason = r.shouldDeleteWorkerPod(ctx, pod, workerSpec)
	assert.True(t, shouldDel)
	assert.Contains(t, reason, utils.RayNodeLabelsAnnotationKey)

	// Case 3: Label is not in AllowedNodeLabels ([]string{} or nil) -> do not delete the pod (avoid infinite delete/recreate loop).
	r.options.AllowedNodeLabels = []string{}
	shouldDel, reason = r.shouldDeleteWorkerPod(ctx, pod, workerSpec)
	assert.False(t, shouldDel)
	assert.Contains(t, reason, "not in the operator's allowedNodeLabels")
	r.options.AllowedNodeLabels = nil
	shouldDel, reason = r.shouldDeleteWorkerPod(ctx, pod, workerSpec)
	assert.False(t, shouldDel)
	assert.Contains(t, reason, "not in the operator's allowedNodeLabels")
	r.options.AllowedNodeLabels = []string{"cloud.google.com/gke-tpu-node-slice-coordinates"}

	// Case 4: Pod already carries ray.io/node-labels -> preserve standard RestartPolicy: Always behavior.
	annotatedPod := pod.DeepCopy()
	annotatedPod.Annotations = map[string]string{utils.RayNodeLabelsAnnotationKey: `{"tpu-coords":"0,0,0"}`}
	shouldDel, _ = r.shouldDeleteWorkerPod(ctx, *annotatedPod, workerSpec)
	assert.False(t, shouldDel)

	// Case 5: Ray container has not terminated yet (even if a sidecar at ContainerStatuses[0] terminated) -> do not delete.
	startingPod := pod.DeepCopy()
	startingPod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name:  "sidecar",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		},
		{
			Name:  pod.Spec.Containers[utils.RayContainerIndex].Name,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		},
	}
	shouldDel, _ = r.shouldDeleteWorkerPod(ctx, *startingPod, workerSpec)
	assert.False(t, shouldDel)

	// Case 6: RestartPolicy: Never / PodFailed (or PodRunning with a live sidecar and terminated Ray container)
	// always preserves existing shouldDeletePod deletion behavior, even if the bound node lacks the label or the
	// label is not in AllowedNodeLabels.
	neverPod := pod.DeepCopy()
	neverPod.Spec.RestartPolicy = corev1.RestartPolicyNever
	neverPod.Status.Phase = corev1.PodFailed
	neverPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  pod.Spec.Containers[utils.RayContainerIndex].Name,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
	}}
	neverPod.Spec.NodeName = unlabeledNode.Name
	shouldDel, _ = r.shouldDeleteWorkerPod(ctx, *neverPod, workerSpec)
	assert.True(t, shouldDel)

	neverRunningWithSidecar := neverPod.DeepCopy()
	neverRunningWithSidecar.Status.Phase = corev1.PodRunning
	neverRunningWithSidecar.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name:  pod.Spec.Containers[utils.RayContainerIndex].Name,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		},
		{
			Name:  "sidecar",
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		},
	}
	shouldDel, _ = r.shouldDeleteWorkerPod(ctx, *neverRunningWithSidecar, workerSpec)
	assert.True(t, shouldDel)

	r.options.AllowedNodeLabels = nil
	neverPod.Spec.NodeName = readyNode.Name
	shouldDel, _ = r.shouldDeleteWorkerPod(ctx, *neverPod, workerSpec)
	assert.True(t, shouldDel)
	r.options.AllowedNodeLabels = []string{"cloud.google.com/gke-tpu-node-slice-coordinates"}

	neverPod.Spec.NodeName = "deleted-node"
	shouldDel, _ = r.shouldDeleteWorkerPod(ctx, *neverPod, workerSpec)
	assert.True(t, shouldDel)

	// Case 7: Worker group with static template.spec.nodeName skips self-healing (since pods/binding does not run).
	pinnedWorkerSpec := workerSpec.DeepCopy()
	pinnedWorkerSpec.Template.Spec.NodeName = readyNode.Name
	shouldDel, _ = r.shouldDeleteWorkerPod(ctx, pod, pinnedWorkerSpec)
	assert.False(t, shouldDel)
}

// TestReconcilePodsCleansUpBatchSchedulerOnSuspend is a regression test for
// https://github.com/ray-project/kuberay/issues/5183: every suspend early-return in reconcilePods
// must release the batch scheduler reservation.
func TestReconcilePodsCleansUpBatchSchedulerOnSuspend(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	trueCondition := func(condType rayv1.RayClusterConditionType) []metav1.Condition {
		return []metav1.Condition{{
			Type:               string(condType),
			Status:             metav1.ConditionTrue,
			Reason:             string(condType),
			LastTransitionTime: metav1.Now(),
		}}
	}

	tests := []struct {
		name                string
		cleanupErr          error
		conditions          []metav1.Condition
		pods                []runtime.Object
		statusConditions    bool
		suspend             bool
		expectCleanupCalled bool
		expectErr           bool
	}{
		{
			name:                "suspending releases the reserved capacity",
			statusConditions:    true,
			suspend:             true,
			conditions:          trueCondition(rayv1.RayClusterSuspending),
			expectCleanupCalled: true,
		},
		{
			// Terminating Pods still hold node capacity; releasing now would over-admit the queue.
			name:                "suspending keeps the reservation while Pods are still around",
			statusConditions:    true,
			suspend:             true,
			conditions:          trueCondition(rayv1.RayClusterSuspending),
			pods:                testPods,
			expectCleanupCalled: false,
		},
		{
			// A cluster suspended before this operator started never goes through the Suspending branch.
			name:                "already suspended releases the reserved capacity",
			statusConditions:    true,
			suspend:             true,
			conditions:          trueCondition(rayv1.RayClusterSuspended),
			expectCleanupCalled: true,
		},
		{
			name:                "suspended with the status condition gate disabled",
			statusConditions:    false,
			suspend:             true,
			expectCleanupCalled: true,
		},
		{
			name:                "a failure is surfaced so the reconcile is requeued",
			statusConditions:    true,
			suspend:             true,
			conditions:          trueCondition(rayv1.RayClusterSuspended),
			cleanupErr:          errors.New("failed to update PodGroup"),
			expectCleanupCalled: true,
			expectErr:           true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.RayClusterStatusConditions, tc.statusConditions)

			cluster := testRayCluster.DeepCopy()
			cluster.Spec.Suspend = new(tc.suspend)
			cluster.Status.Conditions = tc.conditions

			runtimeObjects := []runtime.Object{cluster}
			for _, pod := range tc.pods {
				runtimeObjects = append(runtimeObjects, pod.DeepCopyObject())
			}
			fakeClient := clientFake.NewClientBuilder().
				WithScheme(newScheme).
				WithRuntimeObjects(runtimeObjects...).
				Build()

			fakeScheduler := &fakeBatchScheduler{cleanupDidUpdate: true, cleanupErr: tc.cleanupErr}
			reconciler := &RayClusterReconciler{
				Client:                     fakeClient,
				Recorder:                   events.NewFakeRecorder(100),
				Scheme:                     newScheme,
				rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
				options: RayClusterReconcilerOptions{
					BatchSchedulerManager: batchscheduler.NewSchedulerManagerForTest(fakeScheduler),
				},
			}

			err := reconciler.reconcilePods(context.Background(), cluster)
			if tc.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tc.expectCleanupCalled, fakeScheduler.cleanupCalled)
			if tc.expectCleanupCalled {
				require.NotNil(t, fakeScheduler.cleanupObject)
				assert.Equal(t, cluster.Name, fakeScheduler.cleanupObject.GetName())
				assert.Equal(t, cluster.Namespace, fakeScheduler.cleanupObject.GetNamespace())
			}
		})
	}
}

// TestReconcilePodsKeepsBatchSchedulerReservationWhenRunning checks that a running RayCluster keeps
// its batch scheduler reservation.
func TestReconcilePodsKeepsBatchSchedulerReservationWhenRunning(t *testing.T) {
	setupTest(t)

	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)
	_ = corev1.AddToScheme(newScheme)

	cluster := testRayCluster.DeepCopy()
	cluster.Spec.Suspend = new(false)

	fakeClient := clientFake.NewClientBuilder().
		WithScheme(newScheme).
		WithRuntimeObjects(cluster).
		Build()

	fakeScheduler := &fakeBatchScheduler{cleanupDidUpdate: true}
	reconciler := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   events.NewFakeRecorder(100),
		Scheme:                     newScheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
		options: RayClusterReconcilerOptions{
			BatchSchedulerManager: batchscheduler.NewSchedulerManagerForTest(fakeScheduler),
		},
	}

	require.NoError(t, reconciler.reconcilePods(context.Background(), cluster))
	assert.False(t, fakeScheduler.cleanupCalled, "a running RayCluster must keep its reserved capacity")
}

func TestReconcileMultiHostWorkerGroup_BackfillDeleteAndScaleDown(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)

	ctx := context.Background()
	cluster := testRayCluster.DeepCopy()
	cluster.Spec.EnableInTreeAutoscaling = new(false)
	cluster.Spec.WorkerGroupSpecs[0].Replicas = ptr.To[int32](1)
	cluster.Spec.WorkerGroupSpecs[0].MinReplicas = ptr.To[int32](0)
	cluster.Spec.WorkerGroupSpecs[0].MaxReplicas = ptr.To[int32](10)
	cluster.Spec.WorkerGroupSpecs[0].NumOfHosts = 4
	cluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = nil
	workerSpec := &cluster.Spec.WorkerGroupSpecs[0]

	// 1. Simulate a transient API error on the 3rd pod (hostIndex=2) during initial slice creation.
	createCalls := 0
	failOnThirdCreate := true
	fakeClient := clientFake.NewClientBuilder().
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					createCalls++
					if failOnThirdCreate && createCalls == 3 {
						return errors.New("simulated webhook timeout on hostIndex=2")
					}
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()

	r := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}

	err := r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil)
	require.ErrorContains(t, err, "simulated webhook timeout on hostIndex=2")

	// Only 2 pods (hostIndex 0 and 1) should exist in etcd, belonging to an in-progress replica group.
	podList := corev1.PodList{}
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 2)
	initialReplicaName := podList.Items[0].Labels[utils.RayWorkerReplicaNameKey]
	require.NotEmpty(t, initialReplicaName)

	// 2. Clear the transient error and reconcile again: the controller must backfill hostIndex 2 and 3
	// into the SAME replica group without deleting hostIndex 0 and 1.
	failOnThirdCreate = false
	err = r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, podList.Items)
	require.NoError(t, err)

	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 4)
	hostIndices := make(map[string]bool)
	for _, p := range podList.Items {
		assert.Equal(t, initialReplicaName, p.Labels[utils.RayWorkerReplicaNameKey], "backfill should preserve the in-progress replica group")
		assert.Equal(t, "0", p.Labels[utils.RayWorkerReplicaIndexKey])
		hostIndices[p.Labels[utils.RayHostIndexKey]] = true
		assert.True(t, strings.HasSuffix(p.Name, "-"+p.Labels[utils.RayHostIndexKey]), "deterministic pod name %s should end with -%s", p.Name, p.Labels[utils.RayHostIndexKey])
	}
	assert.Equal(t, map[string]bool{"0": true, "1": true, "2": true, "3": true}, hostIndices)

	// 3. Scale up from 1 to 3 replicas, then scale down to 1 replica: highest replica indices (2 and 1)
	// must be deleted first, preserving replica index 0.
	workerSpec.Replicas = ptr.To[int32](3)
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, podList.Items))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 12)

	workerSpec.Replicas = ptr.To[int32](1)
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, podList.Items))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 4)
	for _, p := range podList.Items {
		assert.Equal(t, "0", p.Labels[utils.RayWorkerReplicaIndexKey], "descending scale-down must preserve replicaIndex 0")
		assert.Equal(t, initialReplicaName, p.Labels[utils.RayWorkerReplicaNameKey])
	}

	// 4. Delete 1 pod from the completed slice: Step 2 must atomically delete the remaining 3 pods and return nil.
	require.NoError(t, fakeClient.Delete(ctx, &podList.Items[0]))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 3)

	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, podList.Items))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	assert.Empty(t, podList.Items, "all remaining pods of the broken slice must be deleted")

	// 5. Recreate the 4-host slice, then mark 1 pod as terminating (DeletionTimestamp != nil via finalizer):
	// Step 3 must atomically delete the 3 other pods of the group and return nil without creating a replacement in the same reconcile.
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 4)

	terminatingPod := podList.Items[0].DeepCopy()
	terminatingPod.Finalizers = []string{"test.ray.io/keep-terminating"}
	require.NoError(t, fakeClient.Update(ctx, terminatingPod))
	require.NoError(t, fakeClient.Delete(ctx, terminatingPod))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 4)
	assert.False(t, podList.Items[0].DeletionTimestamp.IsZero())

	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, podList.Items))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	// Only the 1 pod with the finalizer remains (still terminating); the other 3 were deleted and no replacement was created yet.
	assert.Len(t, podList.Items, 1)
	assert.Equal(t, terminatingPod.Name, podList.Items[0].Name)

	// 6. While the remaining pod is still terminating in etcd, the replica slot stays occupied so no
	// replacement group is created on top of terminating pods. Once the finalizer is cleared and the pod is removed
	// from etcd, the next reconcile creates the replacement group with replicaIndex 0.
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, podList.Items))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 1, "terminating group must hold its replica slot until all pods leave etcd")

	unfinalized := podList.Items[0].DeepCopy()
	unfinalized.Finalizers = nil
	require.NoError(t, fakeClient.Update(ctx, unfinalized))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Empty(t, podList.Items)

	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
	require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace)))
	require.Len(t, podList.Items, 4)
	for _, p := range podList.Items {
		assert.True(t, p.DeletionTimestamp.IsZero())
		assert.Equal(t, "0", p.Labels[utils.RayWorkerReplicaIndexKey])
		assert.NotEqual(t, terminatingPod.Labels[utils.RayWorkerReplicaNameKey], p.Labels[utils.RayWorkerReplicaNameKey], "the replacement group must get a new replica name")
	}
}

// newMultiHostTestCluster returns a RayCluster with a single 4-host worker group of 1 replica and no autoscaling.
func newMultiHostTestCluster() (*rayv1.RayCluster, *rayv1.WorkerGroupSpec) {
	cluster := testRayCluster.DeepCopy()
	cluster.Spec.EnableInTreeAutoscaling = new(false)
	cluster.Spec.WorkerGroupSpecs[0].Replicas = ptr.To[int32](1)
	cluster.Spec.WorkerGroupSpecs[0].MinReplicas = ptr.To[int32](0)
	cluster.Spec.WorkerGroupSpecs[0].MaxReplicas = ptr.To[int32](10)
	cluster.Spec.WorkerGroupSpecs[0].NumOfHosts = 4
	cluster.Spec.WorkerGroupSpecs[0].ScaleStrategy.WorkersToDelete = nil
	return cluster, &cluster.Spec.WorkerGroupSpecs[0]
}

// newMultiHostTestReconciler returns a reconciler over a fake client whose pod Create calls can be intercepted.
func newMultiHostTestReconciler(createFunc func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error) (*RayClusterReconciler, client.WithWatch) {
	fakeClient := clientFake.NewClientBuilder().
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if pod, ok := obj.(*corev1.Pod); ok && createFunc != nil {
					return createFunc(ctx, c, pod, opts...)
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()
	return &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}, fakeClient
}

func listMultiHostTestPods(ctx context.Context, t *testing.T, c client.Client, namespace string) []corev1.Pod {
	podList := corev1.PodList{}
	require.NoError(t, c.List(ctx, &podList, client.InNamespace(namespace)))
	return podList.Items
}

// terminateMultiHostTestPods marks the pods as terminating without removing them, like a stuck finalizer does.
func terminateMultiHostTestPods(ctx context.Context, t *testing.T, c client.Client, pods []corev1.Pod) {
	for i := range pods {
		pod := &corev1.Pod{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&pods[i]), pod))
		pod.Finalizers = []string{"test.ray.io/keep-terminating"}
		require.NoError(t, c.Update(ctx, pod))
		require.NoError(t, c.Delete(ctx, pod))
	}
}

func TestReconcileMultiHostWorkerGroup_RestartWipesPartialGroupOnce(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()
	cluster, workerSpec := newMultiHostTestCluster()

	createCalls := 0
	r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
		createCalls++
		if createCalls == 3 {
			return errors.New("simulated API error on hostIndex=2")
		}
		return c.Create(ctx, pod, opts...)
	})
	require.Error(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
	require.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 2)

	// A restarted operator does not remember the in-progress group: it is wiped once, then recreated in full.
	restarted := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}
	require.NoError(t, restarted.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
	require.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))

	require.NoError(t, restarted.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
	assert.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 4)
}

func TestReconcileMultiHostWorkerGroup_AlreadyExistsOnRetry(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()
	cluster, workerSpec := newMultiHostTestCluster()

	// The 3rd Create persists the pod but reports a failure, as a timed-out API call does.
	createCalls := 0
	r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
		createCalls++
		if err := c.Create(ctx, pod, opts...); err != nil {
			return err
		}
		if createCalls == 3 {
			return errors.New("simulated timeout after the pod was persisted")
		}
		return nil
	})
	require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated timeout")
	allPods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
	require.Len(t, allPods, 3)

	// Simulate a stale informer cache that has not observed hostIndex=2 yet so backfill retries it,
	// hits AlreadyExists for our own pod, adopts it, and continues with hostIndex=3.
	var stalePods []corev1.Pod
	for _, p := range allPods {
		if p.Labels[utils.RayHostIndexKey] != "2" {
			stalePods = append(stalePods, p)
		}
	}
	require.Len(t, stalePods, 2)
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, stalePods))
	assert.Equal(t, 5, createCalls, "retry must attempt hostIndex=2 (AlreadyExists) and hostIndex=3")
	pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
	require.Len(t, pods, 4)
	for _, p := range pods {
		assert.Equal(t, pods[0].Labels[utils.RayWorkerReplicaNameKey], p.Labels[utils.RayWorkerReplicaNameKey])
	}
}

func TestCreateWorkerPodWithIndex_AlreadyExistsOwnership(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()
	cluster, workerSpec := newMultiHostTestCluster()
	r, fakeClient := newMultiHostTestReconciler(nil)

	replicaName := utils.GenerateRayWorkerReplicaGroupName(workerSpec.GroupName)
	require.NoError(t, r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1))
	pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
	require.Len(t, pods, 1)
	podName := pods[0].Name
	setLabel := func(t *testing.T, key, value string) {
		pod := &corev1.Pod{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: podName}, pod))
		pod.Labels[key] = value
		require.NoError(t, fakeClient.Update(ctx, pod))
	}

	t.Run("our own live pod is accepted", func(t *testing.T) {
		require.NoError(t, r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1))
		assert.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 1)
	})

	t.Run("a pod of another replica group with the same name is an error", func(t *testing.T) {
		setLabel(t, utils.RayWorkerReplicaNameKey, workerSpec.GroupName+"-other")
		err := r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1)
		require.ErrorContains(t, err, podName+" exists but is terminating, not yet in cache, or belongs to another replica group")
		assert.True(t, k8serrors.IsAlreadyExists(err), "the API error must stay unwrappable")
		setLabel(t, utils.RayWorkerReplicaNameKey, replicaName)
	})

	t.Run("a pod of another cluster with the same truncated prefix and replica suffix is an error", func(t *testing.T) {
		setLabel(t, utils.RayClusterLabelKey, cluster.Name+"-other")
		require.ErrorContains(t, r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1), "belongs to another replica group")
		setLabel(t, utils.RayClusterLabelKey, cluster.Name)
	})

	t.Run("a pod controlled by another RayCluster UID is an error", func(t *testing.T) {
		clusterWithUID := cluster.DeepCopy()
		clusterWithUID.UID = "new-cluster-uid"
		require.ErrorContains(t, r.createWorkerPodWithIndex(ctx, *clusterWithUID, *workerSpec.DeepCopy(), replicaName, 0, 1), "belongs to another replica group")
	})

	t.Run("a pod in another host slot with the same name is an error", func(t *testing.T) {
		setLabel(t, utils.RayHostIndexKey, "3")
		require.ErrorContains(t, r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1), "belongs to another replica group")
		setLabel(t, utils.RayHostIndexKey, "1")
	})

	t.Run("a pod with a mismatched replica index is an error", func(t *testing.T) {
		setLabel(t, utils.RayWorkerReplicaIndexKey, "7")
		require.ErrorContains(t, r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1), "belongs to another replica group")
		setLabel(t, utils.RayWorkerReplicaIndexKey, "0")
	})

	t.Run("a failed pod with the same name is an error", func(t *testing.T) {
		pod := &corev1.Pod{}
		require.NoError(t, fakeClient.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: podName}, pod))
		pod.Status.Phase = corev1.PodFailed
		require.NoError(t, fakeClient.Status().Update(ctx, pod))
		require.ErrorContains(t, r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1), "belongs to another replica group")
		pod.Status.Phase = corev1.PodRunning
		require.NoError(t, fakeClient.Status().Update(ctx, pod))
	})

	t.Run("a terminating pod with the same name is an error", func(t *testing.T) {
		terminateMultiHostTestPods(ctx, t, fakeClient, pods)
		require.ErrorContains(t, r.createWorkerPodWithIndex(ctx, *cluster, *workerSpec.DeepCopy(), replicaName, 0, 1), "is terminating")
	})
}

func clearMultiHostTestPodFinalizers(ctx context.Context, t *testing.T, c client.Client, pods []corev1.Pod) {
	for i := range pods {
		pod := &corev1.Pod{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(&pods[i]), pod); err != nil {
			continue
		}
		pod.Finalizers = nil
		require.NoError(t, c.Update(ctx, pod))
	}
}

func TestReconcileMultiHostWorkerGroup_TerminatingGroupIsReplaced(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()

	t.Run("all pods terminating holds slot until finalizers clear", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		r, fakeClient := newMultiHostTestReconciler(nil)
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		oldReplicaName := pods[0].Labels[utils.RayWorkerReplicaNameKey]
		terminateMultiHostTestPods(ctx, t, fakeClient, pods)

		// While pods are terminating in etcd, no new Delete is issued and the replica slot stays occupied.
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)

		clearMultiHostTestPodFinalizers(ctx, t, fakeClient, pods)
		require.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))

		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		for _, p := range pods {
			assert.True(t, p.DeletionTimestamp.IsZero())
			assert.Equal(t, "0", p.Labels[utils.RayWorkerReplicaIndexKey])
			assert.NotEqual(t, oldReplicaName, p.Labels[utils.RayWorkerReplicaNameKey])
		}
	})

	t.Run("partly gone group with the rest terminating holds slot until finalizers clear", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		r, fakeClient := newMultiHostTestReconciler(nil)
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		oldReplicaName := pods[0].Labels[utils.RayWorkerReplicaNameKey]
		require.NoError(t, fakeClient.Delete(ctx, &pods[0]))
		require.NoError(t, fakeClient.Delete(ctx, &pods[1]))
		terminateMultiHostTestPods(ctx, t, fakeClient, pods[2:])
		require.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 2)

		// Step 2 sees an incomplete group whose remaining pods are terminating: slot remains occupied until they leave etcd.
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
		require.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 2)

		clearMultiHostTestPodFinalizers(ctx, t, fakeClient, pods[2:])
		require.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))

		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		for _, p := range pods {
			assert.True(t, p.DeletionTimestamp.IsZero())
			assert.Equal(t, "0", p.Labels[utils.RayWorkerReplicaIndexKey])
			assert.NotEqual(t, oldReplicaName, p.Labels[utils.RayWorkerReplicaNameKey])
		}
	})

	t.Run("autoscaler WorkersToDelete naming a pod with finalizers", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		r, fakeClient := newMultiHostTestReconciler(nil)
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		for i := range pods {
			pods[i].Finalizers = []string{"test.ray.io/keep-terminating"}
			require.NoError(t, fakeClient.Update(ctx, &pods[i]))
		}
		workerSpec.ScaleStrategy.WorkersToDelete = []string{pods[0].Name}

		// The first pass deletes the whole group on behalf of the autoscaler; the finalizers keep the pods terminating.
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		for _, p := range pods {
			require.False(t, p.DeletionTimestamp.IsZero())
		}

		// While terminating pods remain in etcd, later passes do not re-delete or create a duplicate slice on top of them.
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
		require.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 4)

		clearMultiHostTestPodFinalizers(ctx, t, fakeClient, pods)
		workerSpec.ScaleStrategy.WorkersToDelete = nil
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		for _, p := range pods {
			assert.True(t, p.DeletionTimestamp.IsZero())
		}
	})
}

func TestReconcileMultiHostWorkerGroup_SurplusInProgressGroupWithAutoscaling(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()
	cluster, workerSpec := newMultiHostTestCluster()

	createCalls, failOn := 0, 0
	r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
		createCalls++
		if createCalls == failOn {
			return errors.New("simulated API error")
		}
		return c.Create(ctx, pod, opts...)
	})
	// Replica group A is complete, replica group B fails after 2 of 4 pods.
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
	workerSpec.Replicas = ptr.To[int32](2)
	failOn = createCalls + 3
	require.Error(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
	require.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 6)

	// The autoscaler lowers the desired replicas again: the in-progress group is deleted even though random pod
	// deletion is disabled with in-tree autoscaling, since the autoscaler never asked for it.
	cluster.Spec.EnableInTreeAutoscaling = new(true)
	workerSpec.Replicas = ptr.To[int32](1)
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
	pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
	require.Len(t, pods, 4)
	for _, p := range pods {
		assert.Equal(t, pods[0].Labels[utils.RayWorkerReplicaNameKey], p.Labels[utils.RayWorkerReplicaNameKey], "the complete group must be kept")
	}
}

func TestReconcileMultiHostWorkerGroup_InProgressExternalLossAndParallelMultiSliceProgress(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()

	t.Run("external deletion of a created pod during backfill triggers atomic teardown instead of backfill", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		createCalls := 0
		failThird := true
		r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
			createCalls++
			if failThird && createCalls == 3 {
				return errors.New("simulated quota error on hostIndex=2")
			}
			return c.Create(ctx, pod, opts...)
		})

		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated quota error")
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 2)
		oldReplicaName := pods[0].Labels[utils.RayWorkerReplicaNameKey]

		// Externally delete hostIndex=0 while the slice is paused at 2/4 waiting on quota.
		for i := range pods {
			if pods[i].Labels[utils.RayHostIndexKey] == "0" {
				require.NoError(t, fakeClient.Delete(ctx, &pods[i]))
				break
			}
		}
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 1)

		// Step 2 must detect that a previously created host (hostIndex=0) vanished externally and tear down
		// the surviving sibling (hostIndex=1) instead of backfilling a new hostIndex=0 alongside it.
		failThird = false
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods))
		assert.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))

		// Next reconcile recreates a clean 4-host group under a new replica name.
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)
		assert.NotEqual(t, oldReplicaName, pods[0].Labels[utils.RayWorkerReplicaNameKey])
	})

	t.Run("simultaneous incomplete group in Step 2 and unhealthy group in Step 3 are torn down in one pass", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		workerSpec.Replicas = ptr.To[int32](2)
		r, fakeClient := newMultiHostTestReconciler(nil)

		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 8)

		var group0Pod, group1Pod *corev1.Pod
		for i := range pods {
			if pods[i].Labels[utils.RayWorkerReplicaIndexKey] == "0" && group0Pod == nil {
				group0Pod = &pods[i]
			}
			if pods[i].Labels[utils.RayWorkerReplicaIndexKey] == "1" && group1Pod == nil {
				group1Pod = &pods[i]
			}
		}
		require.NotNil(t, group0Pod)
		require.NotNil(t, group1Pod)

		// Group 0 loses a pod externally (incomplete -> Step 2), while Group 1 has a PodFailed (unhealthy -> Step 3).
		require.NoError(t, fakeClient.Delete(ctx, group0Pod))
		group1Pod.Status.Phase = corev1.PodFailed
		require.NoError(t, fakeClient.Status().Update(ctx, group1Pod))

		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 7)

		// A single reconcile must tear down both Group 0 (Step 2) and Group 1 (Step 3).
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods))
		assert.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))
	})

	t.Run("multi-slice scale-up continues across slices on transient mid-slice error and converges in 2 reconciles", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		workerSpec.Replicas = ptr.To[int32](4)

		failedSlices := make(map[string]bool)
		r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
			rep := pod.Labels[utils.RayWorkerReplicaNameKey]
			if pod.Labels[utils.RayHostIndexKey] == "2" && !failedSlices[rep] {
				failedSlices[rep] = true
				return errors.New("simulated transient timeout on hostIndex=2 of " + rep)
			}
			return c.Create(ctx, pod, opts...)
		})

		// Reconcile 1 creates hostIndex 0 and 1 across all 4 slices (8 pods total).
		require.Error(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 8)

		// Reconcile 2 backfills hostIndex 2 and 3 across all 4 slices (16 pods total).
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		assert.Len(t, pods, 16)
	})

	t.Run("duplicate hostIndex label in a 4-pod group is detected and torn down in Step 2", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		r, fakeClient := newMultiHostTestReconciler(nil)

		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 4)

		// Corrupt one pod's hostIndex to duplicate "0".
		for i := range pods {
			if pods[i].Labels[utils.RayHostIndexKey] == "3" {
				pods[i].Labels[utils.RayHostIndexKey] = "0"
				require.NoError(t, fakeClient.Update(ctx, &pods[i]))
				break
			}
		}
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods))
		assert.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))
	})

	t.Run("timed-out create persisted in etcd and later deleted externally during backfill triggers teardown", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		createCalls := 0
		r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
			createCalls++
			switch createCalls {
			case 3:
				// Persist hostIndex=2 in etcd, then return a simulated client timeout.
				if err := c.Create(ctx, pod, opts...); err != nil {
					return err
				}
				return errors.New("simulated client timeout after persisting hostIndex=2")
			case 4:
				// Fail hostIndex=3 on the next reconcile so the group remains in backfill.
				return errors.New("simulated quota error on hostIndex=3")
			default:
				return c.Create(ctx, pod, opts...)
			}
		})

		// Reconcile 1 creates hostIndex 0, 1, and persists hostIndex 2 before timing out.
		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated client timeout")
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 3)

		// Reconcile 2 sees hostIndex 0, 1, 2 in the cache (recording hostIndex=2 in createdHosts) and fails on hostIndex 3.
		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods), "simulated quota error on hostIndex=3")

		// Externally delete hostIndex=2 before Reconcile 3 runs.
		for i := range pods {
			if pods[i].Labels[utils.RayHostIndexKey] == "2" {
				require.NoError(t, fakeClient.Delete(ctx, &pods[i]))
				break
			}
		}
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 2)

		// Reconcile 3 must detect that hostIndex=2 was externally deleted and tear down the remaining pods.
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods))
		assert.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))
	})

	t.Run("worker pod missing RayWorkerReplicaNameKey is cleaned up in Step 2", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		r, fakeClient := newMultiHostTestReconciler(nil)

		orphan := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "orphan-worker-without-replica-name",
				Namespace: cluster.Namespace,
				Labels: map[string]string{
					utils.RayClusterLabelKey:   cluster.Name,
					utils.RayNodeGroupLabelKey: workerSpec.GroupName,
					utils.RayNodeTypeLabelKey:  string(rayv1.WorkerNode),
				},
			},
		}
		require.NoError(t, fakeClient.Create(ctx, orphan))
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 1)

		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods))
		assert.Empty(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))
	})

	t.Run("reconcilePods prunes tracked slices when worker group is removed or resized to single-host", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		createCalls := 0
		r, _ := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
			createCalls++
			if createCalls == 3 {
				return errors.New("simulated error on hostIndex=2")
			}
			return c.Create(ctx, pod, opts...)
		})

		require.Error(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		require.Len(t, r.incompleteMultiHostReplicas, 1)

		// Resizing NumOfHosts to 1 prunes the multi-host backfill entry.
		workerSpec.NumOfHosts = 1
		workerSpec.Replicas = ptr.To[int32](0)
		require.NoError(t, r.reconcilePods(ctx, cluster))
		assert.Empty(t, r.incompleteMultiHostReplicas)

		// Removing the worker group also prunes any tracked multi-host entry.
		workerSpec.NumOfHosts = 4
		workerSpec.Replicas = ptr.To[int32](1)
		createCalls = 0
		require.Error(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil))
		require.Len(t, r.incompleteMultiHostReplicas, 1)

		cluster.Spec.WorkerGroupSpecs = nil
		require.NoError(t, r.reconcilePods(ctx, cluster))
		assert.Empty(t, r.incompleteMultiHostReplicas)
	})

	t.Run("failed backfill holds replica slot and index until completed without starting surplus slices", func(t *testing.T) {
		cluster, workerSpec := newMultiHostTestCluster()
		workerSpec.Replicas = ptr.To[int32](2)

		failHost3Once := true
		failFirstSliceHost2Once := true
		r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
			if pod.Labels[utils.RayWorkerReplicaIndexKey] == "0" && pod.Labels[utils.RayHostIndexKey] == "2" && failFirstSliceHost2Once {
				failFirstSliceHost2Once = false
				return errors.New("simulated transient error on slice 0 hostIndex=2")
			}
			if pod.Labels[utils.RayWorkerReplicaIndexKey] == "0" && pod.Labels[utils.RayHostIndexKey] == "3" && failHost3Once {
				failHost3Once = false
				return errors.New("simulated transient error during backfill on slice 0 hostIndex=3")
			}
			return c.Create(ctx, pod, opts...)
		})

		// Reconcile 1: slice 0 creates hosts 0..1 then fails on host 2; slice 1 creates hosts 0..3 cleanly.
		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "hostIndex=2")
		pods := listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 6)

		// Reconcile 2: slice 0 backfills host 2, then fails on host 3; its slot stays occupied (no 3rd slice created) and it remains tracked.
		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods), "hostIndex=3")
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 7)
		require.Len(t, r.incompleteMultiHostReplicas, 1)

		// Reconcile 3: slice 0 backfills host 3 and completes both slices (8 pods total, indices 0 and 1).
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, pods))
		pods = listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)
		require.Len(t, pods, 8)
		assert.Empty(t, r.incompleteMultiHostReplicas)
	})
}

// newMultiHostTestReconcilerWithInterceptors returns a reconciler over a fake client with the given interceptors.
func newMultiHostTestReconcilerWithInterceptors(funcs interceptor.Funcs) (*RayClusterReconciler, client.WithWatch) {
	fakeClient := clientFake.NewClientBuilder().WithInterceptorFuncs(funcs).Build()
	return &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}, fakeClient
}

// requireCompleteMultiHostReplicaGroups requires pods to be exactly numGroups complete replica groups that use the
// replica indices 0 to numGroups-1 once each.
func requireCompleteMultiHostReplicaGroups(t *testing.T, pods []corev1.Pod, numOfHosts, numGroups int) {
	t.Helper()
	hostsByReplica := make(map[string]map[string]bool)
	replicaByIndex := make(map[string]string)
	for _, p := range pods {
		replica, index := p.Labels[utils.RayWorkerReplicaNameKey], p.Labels[utils.RayWorkerReplicaIndexKey]
		if other, ok := replicaByIndex[index]; ok {
			require.Equal(t, other, replica, "replica index %s is used by 2 replica groups", index)
		}
		replicaByIndex[index] = replica
		if hostsByReplica[replica] == nil {
			hostsByReplica[replica] = make(map[string]bool)
		}
		hostsByReplica[replica][p.Labels[utils.RayHostIndexKey]] = true
	}
	require.Len(t, pods, numGroups*numOfHosts)
	require.Len(t, hostsByReplica, numGroups)
	require.Len(t, replicaByIndex, numGroups)
	for i := range numGroups {
		replica, ok := replicaByIndex[strconv.Itoa(i)]
		require.True(t, ok, "no replica group has replica index %d", i)
		require.Len(t, hostsByReplica[replica], numOfHosts)
	}
}

func TestReconcileMultiHostWorkerGroup_UnconfirmedFirstHostCreate(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()

	// The 5th pod Create is hostIndex=0 of the second replica group (replica index 1) of a 4-host worker group.
	const firstHostOfSecondGroup = 5
	// firstHostFailure configures how that Create fails.
	type firstHostFailure struct {
		// mutate changes the pod that persist creates.
		mutate func(pod *corev1.Pod)
		// attempted collects the names of all pods the reconciler tried to create.
		attempted []string
		// persist creates the pod before the Create reports its error, as a timed-out API call does.
		persist bool
		// hidePods makes cached pod reads return NotFound, as an informer cache does that has not seen a pod yet.
		hidePods bool
	}
	setup := func(f *firstHostFailure) (*RayClusterReconciler, client.WithWatch, *rayv1.RayCluster, *rayv1.WorkerGroupSpec) {
		cluster, workerSpec := newMultiHostTestCluster()
		workerSpec.Replicas = ptr.To[int32](2)
		createCalls := 0
		r, fakeClient := newMultiHostTestReconcilerWithInterceptors(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				pod, ok := obj.(*corev1.Pod)
				if !ok {
					return c.Create(ctx, obj, opts...)
				}
				createCalls++
				f.attempted = append(f.attempted, pod.Name)
				if createCalls != firstHostOfSecondGroup {
					return c.Create(ctx, pod, opts...)
				}
				if f.persist {
					persisted := pod.DeepCopy()
					if f.mutate != nil {
						f.mutate(persisted)
					}
					if err := c.Create(ctx, persisted, opts...); err != nil {
						return err
					}
				}
				return errors.New("simulated timeout on the first host")
			},
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Pod); ok && f.hidePods {
					return k8serrors.NewNotFound(corev1.Resource("pods"), key.Name)
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		return r, fakeClient, cluster, workerSpec
	}
	// ownPods returns the pods of the cluster, and only those of replica index 0 if firstGroupOnly is set: the pod
	// list of a reconcile that does not show the second replica group yet.
	ownPods := func(t *testing.T, c client.Client, cluster *rayv1.RayCluster, firstGroupOnly bool) []corev1.Pod {
		t.Helper()
		var pods []corev1.Pod
		for _, p := range listMultiHostTestPods(ctx, t, c, cluster.Namespace) {
			if p.Labels[utils.RayClusterLabelKey] == cluster.Name && (!firstGroupOnly || p.Labels[utils.RayWorkerReplicaIndexKey] == "0") {
				pods = append(pods, p)
			}
		}
		return pods
	}

	t.Run("a duplicate reconcile with a stale pod list adopts the persisted first host", func(t *testing.T) {
		f := &firstHostFailure{persist: true}
		r, fakeClient, cluster, workerSpec := setup(f)

		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated timeout")
		require.Len(t, ownPods(t, fakeClient, cluster, false), 5)

		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, ownPods(t, fakeClient, cluster, true)))
		requireCompleteMultiHostReplicaGroups(t, ownPods(t, fakeClient, cluster, false), 4, 2)
		assert.Empty(t, r.incompleteMultiHostReplicas)
	})

	t.Run("a persisted first host that is not in the cache yet holds its slot and replica index", func(t *testing.T) {
		f := &firstHostFailure{persist: true, hidePods: true}
		r, fakeClient, cluster, workerSpec := setup(f)

		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated timeout")

		// Neither the pod list nor the cached read shows hostIndex=0 of replica index 1: no other replica group may
		// be started next to it.
		err := r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, ownPods(t, fakeClient, cluster, true))
		require.ErrorIs(t, err, utils.ErrFailedCreateWorkerPod)
		require.ErrorContains(t, err, "not yet in cache")
		require.Len(t, ownPods(t, fakeClient, cluster, false), 5)

		// Once the cache shows the pod, the remaining hosts are backfilled into the same replica group.
		f.hidePods = false
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, ownPods(t, fakeClient, cluster, false)))
		requireCompleteMultiHostReplicaGroups(t, ownPods(t, fakeClient, cluster, false), 4, 2)
		assert.Empty(t, r.incompleteMultiHostReplicas)
	})

	t.Run("a first host that was not created is retried under the same replica name", func(t *testing.T) {
		f := &firstHostFailure{}
		r, fakeClient, cluster, workerSpec := setup(f)

		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated timeout")
		require.Len(t, ownPods(t, fakeClient, cluster, false), 4)

		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, ownPods(t, fakeClient, cluster, true)))
		requireCompleteMultiHostReplicaGroups(t, ownPods(t, fakeClient, cluster, false), 4, 2)
		require.Len(t, f.attempted, 9)
		assert.Equal(t, f.attempted[4], f.attempted[5], "the retry must reuse the pod name of the failed attempt")
		assert.Empty(t, r.incompleteMultiHostReplicas)
	})

	t.Run("an unconfirmed replica group that is not needed anymore is forgotten", func(t *testing.T) {
		f := &firstHostFailure{}
		r, fakeClient, cluster, workerSpec := setup(f)

		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated timeout")
		require.Len(t, r.incompleteMultiHostReplicas, 1)

		workerSpec.Replicas = ptr.To[int32](1)
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, ownPods(t, fakeClient, cluster, true)))
		requireCompleteMultiHostReplicaGroups(t, ownPods(t, fakeClient, cluster, false), 4, 1)
		assert.Empty(t, r.incompleteMultiHostReplicas)
		assert.Len(t, f.attempted, 5, "a replica group that is not needed anymore must not be retried")
	})

	t.Run("a pod name taken by a pod that cannot be adopted is given up", func(t *testing.T) {
		// The persisted pod carries the name of hostIndex=0 but belongs to another RayCluster.
		f := &firstHostFailure{persist: true}
		r, fakeClient, cluster, workerSpec := setup(f)
		f.mutate = func(pod *corev1.Pod) {
			pod.Labels[utils.RayClusterLabelKey] = cluster.Name + "-other"
		}

		require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated timeout")
		err := r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, ownPods(t, fakeClient, cluster, true))
		require.ErrorContains(t, err, "belongs to another replica group")
		assert.Empty(t, r.incompleteMultiHostReplicas, "a pod name that can never be adopted must not be retried forever")

		// The next reconcile starts the replica group over under a new replica name.
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, ownPods(t, fakeClient, cluster, true)))
		requireCompleteMultiHostReplicaGroups(t, ownPods(t, fakeClient, cluster, false), 4, 2)
		require.Len(t, f.attempted, 10)
		assert.Equal(t, f.attempted[4], f.attempted[5])
		assert.NotContains(t, f.attempted[6:], f.attempted[4])
	})
}

func TestReconcileMultiHostWorkerGroup_SurplusDeleteFailure(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()

	type fixture struct {
		r          *RayClusterReconciler
		client     client.WithWatch
		cluster    *rayv1.RayCluster
		workerSpec *rayv1.WorkerGroupSpec
		// inProgress is the replica name of the group that has hostIndex 0 and 1 only.
		inProgress string
		// failDeleteFrom makes every pod Delete fail from that call on; 0 disables the failure.
		failDeleteFrom int
	}
	pods := func(f *fixture) []corev1.Pod {
		return listMultiHostTestPods(ctx, t, f.client, f.cluster.Namespace)
	}
	reconcile := func(f *fixture) error {
		return f.r.reconcileMultiHostWorkerGroup(ctx, f.cluster, f.workerSpec, pods(f))
	}
	// podsPerReplica counts the pods of every replica group.
	podsPerReplica := func(f *fixture) map[string]int {
		counts := make(map[string]int)
		for _, p := range pods(f) {
			counts[p.Labels[utils.RayWorkerReplicaNameKey]]++
		}
		return counts
	}
	// setup returns a complete replica group (replica index 0) and an in-progress replica group (replica index 1).
	setup := func(t *testing.T, failDeleteFrom int) *fixture {
		t.Helper()
		f := &fixture{failDeleteFrom: failDeleteFrom}
		f.cluster, f.workerSpec = newMultiHostTestCluster()
		createCalls, failCreate, deleteCalls := 0, 0, 0
		f.r, f.client = newMultiHostTestReconcilerWithInterceptors(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					if createCalls++; createCalls == failCreate {
						return errors.New("simulated API error on hostIndex=2")
					}
				}
				return c.Create(ctx, obj, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					if deleteCalls++; f.failDeleteFrom > 0 && deleteCalls >= f.failDeleteFrom {
						return errors.New("simulated API error on delete")
					}
				}
				return c.Delete(ctx, obj, opts...)
			},
		})
		require.NoError(t, reconcile(f))
		f.workerSpec.Replicas = ptr.To[int32](2)
		failCreate = createCalls + 3
		require.ErrorContains(t, reconcile(f), "simulated API error on hostIndex=2")
		for _, p := range pods(f) {
			if p.Labels[utils.RayWorkerReplicaIndexKey] == "1" {
				f.inProgress = p.Labels[utils.RayWorkerReplicaNameKey]
			}
		}
		require.Equal(t, 2, podsPerReplica(f)[f.inProgress])
		require.Len(t, pods(f), 6)
		return f
	}

	t.Run("a surplus group whose Delete failed is backfilled when it is needed again", func(t *testing.T) {
		f := setup(t, 1)

		// The in-progress group becomes surplus, but none of its pods can be deleted.
		f.workerSpec.Replicas = ptr.To[int32](1)
		require.ErrorIs(t, reconcile(f), utils.ErrFailedDeleteWorkerPod)
		require.Len(t, pods(f), 6)

		// The group is needed again before the deletion is retried: its 2 pods are kept and hostIndex 2 and 3 are added.
		f.failDeleteFrom = 0
		f.workerSpec.Replicas = ptr.To[int32](2)
		require.NoError(t, reconcile(f))
		requireCompleteMultiHostReplicaGroups(t, pods(f), 4, 2)
		assert.Equal(t, 4, podsPerReplica(f)[f.inProgress], "the in-progress group must be backfilled instead of being wiped")
		assert.Empty(t, f.r.incompleteMultiHostReplicas)
	})

	t.Run("a surplus group whose Delete failed is deleted on the retry", func(t *testing.T) {
		f := setup(t, 1)

		f.workerSpec.Replicas = ptr.To[int32](1)
		require.ErrorIs(t, reconcile(f), utils.ErrFailedDeleteWorkerPod)

		f.failDeleteFrom = 0
		require.NoError(t, reconcile(f))
		requireCompleteMultiHostReplicaGroups(t, pods(f), 4, 1)
		assert.NotContains(t, podsPerReplica(f), f.inProgress)
		assert.Empty(t, f.r.incompleteMultiHostReplicas)
	})

	t.Run("a surplus group that lost a pod before Delete failed is torn down instead of being backfilled", func(t *testing.T) {
		f := setup(t, 2)

		// The first pod of the surplus group is deleted, the second Delete fails.
		f.workerSpec.Replicas = ptr.To[int32](1)
		require.ErrorIs(t, reconcile(f), utils.ErrFailedDeleteWorkerPod)
		require.Equal(t, 1, podsPerReplica(f)[f.inProgress])

		// The group is needed again, but it lost a pod: the rest of it is deleted and a new group is created.
		f.failDeleteFrom = 0
		f.workerSpec.Replicas = ptr.To[int32](2)
		require.NoError(t, reconcile(f))
		require.NotContains(t, podsPerReplica(f), f.inProgress)
		require.NoError(t, reconcile(f))
		requireCompleteMultiHostReplicaGroups(t, pods(f), 4, 2)
		assert.NotContains(t, podsPerReplica(f), f.inProgress)
		assert.Empty(t, f.r.incompleteMultiHostReplicas)
	})
}

func TestReconcileMultiHostWorkerGroup_BackfillsLowestReplicaIndexFirst(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()
	cluster, workerSpec := newMultiHostTestCluster()
	workerSpec.Replicas = ptr.To[int32](2)

	// Both replica groups stop after hostIndex 0 and 1.
	failHostIndex2 := true
	r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
		if failHostIndex2 && pod.Labels[utils.RayHostIndexKey] == "2" {
			return errors.New("simulated API error on hostIndex=2")
		}
		return c.Create(ctx, pod, opts...)
	})
	require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated API error on hostIndex=2")
	require.Len(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 4)

	// Only 1 of the 2 in-progress groups is still needed: replica index 0 is completed and replica index 1 is deleted.
	failHostIndex2 = false
	workerSpec.Replicas = ptr.To[int32](1)
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
	requireCompleteMultiHostReplicaGroups(t, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace), 4, 1)
	assert.Empty(t, r.incompleteMultiHostReplicas)
}

func TestReconcileMultiHostWorkerGroup_TerminatingInProgressGroupIsNotBackfilled(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()
	cluster, workerSpec := newMultiHostTestCluster()
	workerSpec.Replicas = ptr.To[int32](2)

	// Both replica groups stop after hostIndex 0 and 1.
	failHostIndex2 := true
	podDeletes := 0
	r, fakeClient := newMultiHostTestReconcilerWithInterceptors(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok && failHostIndex2 && pod.Labels[utils.RayHostIndexKey] == "2" {
				return errors.New("simulated API error on hostIndex=2")
			}
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				podDeletes++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	require.ErrorContains(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, nil), "simulated API error on hostIndex=2")

	// The 2 pods of replica index 0 start terminating before the group is complete.
	var terminating []corev1.Pod
	for _, p := range listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace) {
		if p.Labels[utils.RayWorkerReplicaIndexKey] == "0" {
			terminating = append(terminating, p)
		}
	}
	require.Len(t, terminating, 2)
	terminateMultiHostTestPods(ctx, t, fakeClient, terminating)

	failHostIndex2 = false
	podDeletes = 0
	require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
	assert.Zero(t, podDeletes, "Delete must not be sent again to pods that are terminating already")
	podsPerReplicaIndex := make(map[string]int)
	for _, p := range listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace) {
		podsPerReplicaIndex[p.Labels[utils.RayWorkerReplicaIndexKey]]++
		assert.Equal(t, p.Labels[utils.RayWorkerReplicaIndexKey] == "0", !p.DeletionTimestamp.IsZero(), p.Name)
	}
	assert.Equal(t, map[string]int{"0": 2, "1": 4}, podsPerReplicaIndex, "only the group without terminating pods may be backfilled")
}

func TestReconcileMultiHostWorkerGroup_InProgressGroupPausesWhileScaledDownGroupTerminates(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()

	setupScenario := func(t *testing.T) (*RayClusterReconciler, client.WithWatch, *rayv1.RayCluster, *rayv1.WorkerGroupSpec, []corev1.Pod, []corev1.Pod) {
		t.Helper()
		cluster, workerSpec := newMultiHostTestCluster()
		cluster.Spec.EnableInTreeAutoscaling = new(true)
		workerSpec.Replicas = ptr.To[int32](2)

		createCalls, failOn := 0, 0
		r, fakeClient := newMultiHostTestReconciler(func(ctx context.Context, c client.WithWatch, pod *corev1.Pod, opts ...client.CreateOption) error {
			createCalls++
			if createCalls == failOn {
				return errors.New("simulated API error on hostIndex=2")
			}
			return c.Create(ctx, pod, opts...)
		})
		reconcile := func() error {
			return r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))
		}
		podsByIndex := func() map[string][]corev1.Pod {
			byIndex := make(map[string][]corev1.Pod)
			for _, p := range listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace) {
				idx := p.Labels[utils.RayWorkerReplicaIndexKey]
				byIndex[idx] = append(byIndex[idx], p)
			}
			return byIndex
		}

		// Replica index 0 and 1 are complete; replica index 2 stops after hostIndex 0 and 1.
		require.NoError(t, reconcile())
		workerSpec.Replicas = ptr.To[int32](3)
		failOn = createCalls + 3
		require.ErrorContains(t, reconcile(), "simulated API error on hostIndex=2")
		failOn = 0
		byIndex := podsByIndex()
		require.Len(t, byIndex["2"], 2)

		// Replica index 1 is terminating with finalizers while scaled down in workersToDelete.
		scaledDown := byIndex["1"]
		terminateMultiHostTestPods(ctx, t, fakeClient, scaledDown)
		for _, p := range scaledDown {
			workerSpec.ScaleStrategy.WorkersToDelete = append(workerSpec.ScaleStrategy.WorkersToDelete, p.Name)
		}
		return r, fakeClient, cluster, workerSpec, scaledDown, byIndex["2"]
	}

	t.Run("wanted in-progress group is kept paused while terminating slot clears then backfilled", func(t *testing.T) {
		r, fakeClient, cluster, workerSpec, scaledDown, inProgress := setupScenario(t)
		reconcile := func() error {
			return r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace))
		}
		podsByIndex := func() map[string][]corev1.Pod {
			byIndex := make(map[string][]corev1.Pod)
			for _, p := range listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace) {
				idx := p.Labels[utils.RayWorkerReplicaIndexKey]
				byIndex[idx] = append(byIndex[idx], p)
			}
			return byIndex
		}

		// Replicas drops from 3 to 2: replica index 0 and 2 are wanted while index 1 still terminates.
		// Index 2 must not be deleted as surplus and must not create new pods until index 1 leaves etcd.
		workerSpec.Replicas = ptr.To[int32](2)
		require.NoError(t, reconcile())
		pausedPods := podsByIndex()["2"]
		require.Len(t, pausedPods, 2, "wanted in-progress group must stay paused without adding or deleting pods while terminating group holds the slot")
		for _, p := range pausedPods {
			assert.True(t, p.DeletionTimestamp.IsZero(), "pod %s of wanted in-progress group must not be deleted", p.Name)
		}

		// Once the terminating group leaves etcd, the paused group is backfilled under its original replica name.
		clearMultiHostTestPodFinalizers(ctx, t, fakeClient, scaledDown)
		workerSpec.ScaleStrategy.WorkersToDelete = nil
		require.NoError(t, reconcile())
		byIndex := podsByIndex()
		require.Len(t, byIndex, 2)
		require.Len(t, byIndex["0"], 4)
		require.Len(t, byIndex["2"], 4)
		for _, p := range byIndex["2"] {
			assert.Equal(t, inProgress[0].Labels[utils.RayWorkerReplicaNameKey], p.Labels[utils.RayWorkerReplicaNameKey])
		}
		assert.Empty(t, r.incompleteMultiHostReplicas)
	})

	t.Run("genuinely surplus in-progress group is deleted even while another group terminates", func(t *testing.T) {
		r, fakeClient, cluster, workerSpec, _, _ := setupScenario(t)

		// Replicas drops to 1: complete group 0 alone satisfies desired replicas, so in-progress group 2 is surplus.
		workerSpec.Replicas = ptr.To[int32](1)
		require.NoError(t, r.reconcileMultiHostWorkerGroup(ctx, cluster, workerSpec, listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace)))
		for _, p := range listMultiHostTestPods(ctx, t, fakeClient, cluster.Namespace) {
			assert.NotEqual(t, "2", p.Labels[utils.RayWorkerReplicaIndexKey], "surplus in-progress group must be deleted")
		}
		assert.Empty(t, r.incompleteMultiHostReplicas)
	})
}

// TestReconcilePods_MultiHostScaleDownAndReplace drives 3 two-host replica groups through reconcilePods, including
// the scale expectations, the way the Ray autoscaler scales them down and up again.
func TestReconcilePods_MultiHostScaleDownAndReplace(t *testing.T) {
	setupTest(t)
	features.SetFeatureGateDuringTest(t, features.RayMultiHostIndexing, true)
	ctx := context.Background()

	cluster, _ := newMultiHostTestCluster()
	cluster.Spec.EnableInTreeAutoscaling = new(true)
	workerSpec := &cluster.Spec.WorkerGroupSpecs[0]
	workerSpec.NumOfHosts = 2
	workerSpec.Replicas = ptr.To[int32](3)

	// podWrites counts the worker pod Creates and the pod Deletes that reach the API server.
	podWrites := 0
	r, fakeClient := newMultiHostTestReconcilerWithInterceptors(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok && pod.Labels[utils.RayNodeGroupLabelKey] == workerSpec.GroupName {
				podWrites++
			}
			return c.Create(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				podWrites++
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	workerPods := func() []corev1.Pod {
		podList := corev1.PodList{}
		require.NoError(t, fakeClient.List(ctx, &podList, client.InNamespace(cluster.Namespace), client.MatchingLabels{utils.RayNodeGroupLabelKey: workerSpec.GroupName}))
		return podList.Items
	}
	// replicaGroup returns the pod names and the replica name of the replica group with the given replica index.
	replicaGroup := func(index string) ([]string, string) {
		var podNames []string
		replicaName := ""
		for _, p := range workerPods() {
			if p.Labels[utils.RayWorkerReplicaIndexKey] == index {
				podNames = append(podNames, p.Name)
				replicaName = p.Labels[utils.RayWorkerReplicaNameKey]
			}
		}
		return podNames, replicaName
	}

	require.NoError(t, r.reconcilePods(ctx, cluster))
	requireCompleteMultiHostReplicaGroups(t, workerPods(), 2, 3)
	for _, p := range workerPods() {
		p.Finalizers = []string{"test.ray.io/keep-terminating"}
		require.NoError(t, fakeClient.Update(ctx, &p))
	}

	// Duplicate reconcile events change nothing.
	podWrites = 0
	for range 3 {
		require.NoError(t, r.reconcilePods(ctx, cluster))
	}
	require.Zero(t, podWrites)

	// The autoscaler removes the replica group in the middle: it names every pod of the group and lowers replicas.
	removedPods, removedReplica := replicaGroup("1")
	workerSpec.ScaleStrategy.WorkersToDelete = removedPods
	workerSpec.Replicas = ptr.To[int32](2)
	require.NoError(t, r.reconcilePods(ctx, cluster))
	require.Equal(t, 2, podWrites, "only the 2 pods of replica index 1 may be deleted")
	for _, p := range workerPods() {
		assert.Equal(t, p.Labels[utils.RayWorkerReplicaIndexKey] == "1", !p.DeletionTimestamp.IsZero(), p.Name)
	}

	// The autoscaler scales up again while the pods of replica index 1 are still terminating. Neither the same
	// operator nor a restarted one, which has no scale expectations, may delete those pods again or create a
	// replica group next to them.
	workerSpec.Replicas = ptr.To[int32](3)
	restarted := &RayClusterReconciler{
		Client:                     fakeClient,
		Recorder:                   &events.FakeRecorder{},
		Scheme:                     scheme.Scheme,
		rayClusterScaleExpectation: expectations.NewRayClusterScaleExpectation(fakeClient),
	}
	podWrites = 0
	for _, reconciler := range []*RayClusterReconciler{r, r, restarted, restarted} {
		require.NoError(t, reconciler.reconcilePods(ctx, cluster))
	}
	require.Zero(t, podWrites, "a terminating replica group holds its slot and replica index")
	require.Len(t, workerPods(), 6)

	// Once the terminating pods are gone, the replacement takes the freed replica index under a new replica name.
	for _, p := range workerPods() {
		if !p.DeletionTimestamp.IsZero() {
			p.Finalizers = nil
			require.NoError(t, fakeClient.Update(ctx, &p))
		}
	}
	workerSpec.ScaleStrategy.WorkersToDelete = nil
	require.NoError(t, restarted.reconcilePods(ctx, cluster))
	require.Equal(t, 2, podWrites)
	requireCompleteMultiHostReplicaGroups(t, workerPods(), 2, 3)
	_, replacementReplica := replicaGroup("1")
	assert.NotEqual(t, removedReplica, replacementReplica)
}
