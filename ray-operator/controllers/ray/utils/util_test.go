package utils

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	gwv1 "sigs.k8s.io/gateway-api/apis/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils/dashboardclient"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

func TestGetClusterDomainName(t *testing.T) {
	tests := []struct {
		name string
		env  string
		want string
	}{{
		name: "all good from env",
		env:  "abc.com",
		want: "abc.com",
	}, {
		name: "No env set",
		env:  "",
		want: DefaultDomainName,
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.env) > 0 {
				t.Setenv(ClusterDomainEnvKey, tt.env)
			}
			got := GetClusterDomainName()
			if got != tt.want {
				t.Errorf("Test %s failed expected: %s but got: %s", tt.name, tt.want, got)
			}
		})
	}
}

func TestStatus(t *testing.T) {
	pod := createSomePod()
	pod.Status.Phase = corev1.PodPending
	if !IsCreated(pod) {
		t.Fail()
	}
}

func TestCheckAllPodsRunning(t *testing.T) {
	tests := []struct {
		name     string
		pods     corev1.PodList
		expected bool
	}{
		{
			name: "should return true if all Pods are running",
			pods: corev1.PodList{
				Items: []corev1.Pod{
					*createSomePodWithPhase(corev1.PodRunning),
					*createSomePodWithPhase(corev1.PodRunning),
				},
			},
			expected: true,
		},
		{
			name: "should return false if there are no Pods",
			pods: corev1.PodList{
				Items: []corev1.Pod{},
			},
			expected: false,
		},
		{
			name: "should return false if any Pods don't have .status.phase Running",
			pods: corev1.PodList{
				Items: []corev1.Pod{
					*createSomePodWithPhase(corev1.PodPending),
					*createSomePodWithPhase(corev1.PodRunning),
				},
			},
			expected: false,
		},
		{
			name: "should return false if any Pods have a .status.condition of type: Ready that's not status: True",
			pods: corev1.PodList{
				Items: []corev1.Pod{
					*createSomePodWithPhase(corev1.PodRunning),
					*createSomePodWithCondition(corev1.PodReady, corev1.ConditionFalse),
				},
			},
			expected: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, CheckAllPodsRunning(context.Background(), tc.pods))
		})
	}
}

func TestWorkerPodName(t *testing.T) {
	tests := []struct {
		name     string
		prefix   string
		expected string
	}{
		{
			name:     "short cluster name, worker pod",
			prefix:   "ray-cluster-group-name-01",
			expected: "ray-cluster-group-name-01-worker-",
		},
		{
			name:     "long cluster name, worker pod",
			prefix:   "ray-cluster-0000000000000000000000011111111122222233333333333333-group-name",
			expected: "ray-cluster-00000000000000000000000111111111222222-worker-",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			str := PodName(test.prefix, rayv1.WorkerNode, true)
			if str != test.expected {
				t.Logf("expected: %q", test.expected)
				t.Logf("actual: %q", str)
				t.Error("PodName returned an unexpected string")
			}

			// 63 (max pod name length) - 5 random hexadecimal characters from generateName
			if len(str) > 58 {
				t.Error("Generated pod name is too long")
			}
		})
	}
}

func TestHeadPodName(t *testing.T) {
	defer os.Unsetenv(ENABLE_DETERMINISTIC_HEAD_POD_NAME)

	tests := []struct {
		name                       string
		prefix                     string
		enableDeterministicHeadPod string
		expected                   string
	}{
		{
			name:                       "short cluster name, deterministic head pod name",
			prefix:                     "ray-cluster-01",
			enableDeterministicHeadPod: "true",
			expected:                   "ray-cluster-01-head",
		},
		{
			name:                       "short cluster name, non-deterministic head pod name",
			prefix:                     "ray-cluster-01",
			enableDeterministicHeadPod: "false",
			expected:                   "ray-cluster-01-head-",
		},
		{
			name:                       "short cluster name, feature flag not set",
			prefix:                     "ray-cluster-01",
			enableDeterministicHeadPod: "unset",
			expected:                   "ray-cluster-01-head-",
		},
		{
			name:                       "long cluster name, deterministic head pod name",
			prefix:                     "ray-cluster-0000000000000000000000011111111122222233333333333333",
			enableDeterministicHeadPod: "true",
			expected:                   "ray-cluster-00000000000000000000000111111111222222-head",
		},
		{
			name:                       "long cluster name, non-deterministic head pod name",
			prefix:                     "ray-cluster-0000000000000000000000011111111122222233333333333333",
			enableDeterministicHeadPod: "false",
			expected:                   "ray-cluster-00000000000000000000000111111111222222-head-",
		},
		{
			name:                       "long cluster name, feature flag not set",
			prefix:                     "ray-cluster-0000000000000000000000011111111122222233333333333333",
			enableDeterministicHeadPod: "unset",
			expected:                   "ray-cluster-00000000000000000000000111111111222222-head-",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.enableDeterministicHeadPod == "unset" {
				os.Unsetenv(ENABLE_DETERMINISTIC_HEAD_POD_NAME)
			} else {
				os.Setenv(ENABLE_DETERMINISTIC_HEAD_POD_NAME, test.enableDeterministicHeadPod)
			}

			str := PodName(test.prefix, rayv1.HeadNode, !IsDeterministicHeadPodNameEnabled())
			if str != test.expected {
				t.Logf("expected: %q", test.expected)
				t.Logf("actual: %q", str)
				t.Error("PodName returned an unexpected string")
			}

			// 63 (max pod name length) - 5 random hexadecimal characters from generateName
			if len(str) > 58 {
				t.Error("Generated pod name is too long")
			}
		})
	}
}

func TestCheckName(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "shorten long string starting with numeric character",
			input:    "72fbcc7e-a661-4b18e-ca41-e903-fc3ae634b18e-lazer090scholar-director-s",
			expected: "rca41-e903-fc3ae634b18e-lazer090scholar-director-s",
		},
		{
			name:     "shorten long string starting with special character",
			input:    "--------566666--------444433-----------222222----------4444",
			expected: "r6666--------444433-----------222222----------4444",
		},
		{
			name:     "unchanged",
			input:    "acceptable-name-head-12345",
			expected: "acceptable-name-head-12345",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			str := CheckName(test.input)
			if str != test.expected {
				t.Logf("expected: %q", test.expected)
				t.Logf("actual: %q", str)
				t.Error("CheckName returned an unexpected string")
			}
		})
	}
}

func TestCheckRouteName(t *testing.T) {
	tests := []struct {
		name      string
		routeName string
		namespace string
		want      string
	}{{
		name:      "long route name truncated",
		routeName: "cv-traffic-training-202402090958",
		namespace: "development-namespace",
		want:      "cv-traffic-training-2024020909",
	}, {
		name:      "long route name w/number start truncated and number replaced",
		routeName: "2-step-cv-training-network-revisited",
		namespace: "development-namespace",
		want:      "r-step-cv-training-network-rev",
	}, {
		name:      "well-formatted and well-sized route name unaffected",
		routeName: "acceptable-name-head-12345",
		namespace: "development-namespace",
		want:      "acceptable-name-head-12345",
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			name := CheckRouteName(context.Background(), tc.routeName, tc.namespace)
			assert.Equal(t, tc.want, name)
		})
	}
}

func createSomePod() (pod *corev1.Pod) {
	return &corev1.Pod{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "Pod",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "raycluster-sample-small-group-worker-0",
			Namespace: "default",
		},
	}
}

func createSomePodWithPhase(phase corev1.PodPhase) (pod *corev1.Pod) {
	return &corev1.Pod{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "Pod",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "raycluster-sample-small-group-worker-0",
			Namespace: "default",
		},
		Status: corev1.PodStatus{
			Phase: phase,
		},
	}
}

func createSomePodWithCondition(typ corev1.PodConditionType, status corev1.ConditionStatus) (pod *corev1.Pod) {
	return &corev1.Pod{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "Pod",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "raycluster-sample-small-group-worker-0",
			Namespace: "default",
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{
					Type:   typ,
					Status: status,
				},
			},
		},
	}
}

func createRayHeadPodWithPhaseAndCondition(phase corev1.PodPhase, status corev1.ConditionStatus) (pod *corev1.Pod) {
	return &corev1.Pod{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "v1",
			Kind:       "Pod",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "raycluster-sample-head",
			Namespace: "default",
			Labels: map[string]string{
				"ray.io/node-type": string(rayv1.HeadNode),
			},
		},
		Status: corev1.PodStatus{
			Phase: phase,
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: status,
					Reason: ContainersNotReady,
				},
			},
		},
	}
}

func TestGetHeadGroupServiceAccountName(t *testing.T) {
	tests := []struct {
		name  string
		input *rayv1.RayCluster
		want  string
	}{
		{
			name: "Ray cluster with head group service account",
			input: &rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "raycluster-sample",
					Namespace: "default",
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								ServiceAccountName: "my-service-account",
							},
						},
					},
				},
			},
			want: "my-service-account",
		},
		{
			name: "Ray cluster without head group service account",
			input: &rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "raycluster-sample",
					Namespace: "default",
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{},
						},
					},
				},
			},
			want: "raycluster-sample",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, GetHeadGroupServiceAccountName(tc.input))
		})
	}
}

func TestCalculateAvailableReplicas(t *testing.T) {
	podList := corev1.PodList{
		Items: []corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{
					Name: "pod1",
					Labels: map[string]string{
						"ray.io/node-type": string(rayv1.HeadNode),
					},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name: "pod2",
					Labels: map[string]string{
						"ray.io/node-type": string(rayv1.WorkerNode),
					},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
					Conditions: []corev1.PodCondition{
						{
							Type:   corev1.PodReady,
							Status: corev1.ConditionTrue,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name: "pod2",
					Labels: map[string]string{
						"ray.io/node-type": string(rayv1.WorkerNode),
					},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodPending,
					Conditions: []corev1.PodCondition{
						{
							Type:   corev1.PodReady,
							Status: corev1.ConditionFalse,
						},
					},
				},
			},
			{
				ObjectMeta: metav1.ObjectMeta{
					Name: "pod2",
					Labels: map[string]string{
						"ray.io/node-type": string(rayv1.WorkerNode),
					},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodFailed,
				},
			},
		},
	}

	availableCount := CalculateAvailableReplicas(podList)
	assert.Equal(t, int32(1), availableCount, "expect 1 available replica")

	readyCount := CalculateReadyReplicas(podList)
	assert.Equal(t, int32(1), readyCount, "expect 1 ready replica")
}

func TestFindContainerPort(t *testing.T) {
	container := corev1.Container{
		Name: "ray-head",
		Ports: []corev1.ContainerPort{
			{
				Name:          "port1",
				ContainerPort: 10001,
			},
			{
				Name:          "port2",
				ContainerPort: 10002,
			},
		},
	}
	port := FindContainerPort(&container, "port1", -1)
	assert.NotEqual(t, int32(-1), port, "expect port1 found")
	port = FindContainerPort(&container, "port2", -1)
	assert.NotEqual(t, int32(-1), port, "expect port2 found")
	port = FindContainerPort(&container, "port3", -1)
	assert.Equal(t, int32(-1), port, "expect port3 not found")
}

func TestGenerateHeadServiceName(t *testing.T) {
	// GenerateHeadServiceName generates a Ray head service name. Note that there are two types of head services:
	//
	// (1) For RayCluster: If `HeadService.Name` in the cluster spec is not empty, it will be used as the head service name.
	// Otherwise, the name is generated based on the RayCluster CR's name.
	// (2) For RayService: It's important to note that the RayService CR not only possesses a head service owned by its RayCluster CR
	// but also maintains a separate head service for itself to facilitate zero-downtime upgrades. The name of the head service owned
	// by the RayService CR is generated based on the RayService CR's name.

	// [RayCluster]
	// Test 1: `HeadService.Name` is empty.
	headSvcName, err := GenerateHeadServiceName(RayClusterCRD, rayv1.RayClusterSpec{}, "raycluster-sample")
	expectedGeneratedSvcName := "raycluster-sample-head-svc"
	require.NoError(t, err)
	assert.Equal(t, expectedGeneratedSvcName, headSvcName)

	// Test 2: `HeadService.Name` is not empty.
	clusterSpecWithHeadService := rayv1.RayClusterSpec{
		HeadGroupSpec: rayv1.HeadGroupSpec{
			HeadService: &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name: "my-head-svc",
				},
			},
		},
	}

	headSvcName, err = GenerateHeadServiceName(RayClusterCRD, *clusterSpecWithHeadService.DeepCopy(), "raycluster-sample")
	require.NoError(t, err)
	assert.Equal(t, "my-head-svc", headSvcName)

	// [RayService]
	// Test 3: `HeadService.Name` is empty.
	headSvcName, err = GenerateHeadServiceName(RayServiceCRD, rayv1.RayClusterSpec{}, "rayservice-sample")
	expectedGeneratedSvcName = "rayservice-sample-head-svc"
	require.NoError(t, err)
	assert.Equal(t, expectedGeneratedSvcName, headSvcName)

	// Test 4: `HeadService.Name` is not empty.
	headSvcName, err = GenerateHeadServiceName(RayServiceCRD, *clusterSpecWithHeadService.DeepCopy(), "rayservice-sample")
	require.NoError(t, err)
	assert.Equal(t, expectedGeneratedSvcName, headSvcName)

	// [RayJob]
	// Test 5: `HeadService.Name` is empty.
	headSvcName, err = GenerateHeadServiceName(RayJobCRD, rayv1.RayClusterSpec{}, "rayjob-sample")
	expectedGeneratedSvcName = "rayjob-sample-head-svc"
	require.NoError(t, err)
	assert.Equal(t, expectedGeneratedSvcName, headSvcName)

	// Test 6: `HeadService.Name` is not empty.
	headSvcName, err = GenerateHeadServiceName(RayJobCRD, *clusterSpecWithHeadService.DeepCopy(), "rayjob-sample")
	require.NoError(t, err)
	assert.Equal(t, expectedGeneratedSvcName, headSvcName)
}

func TestGetWorkerGroupDesiredReplicas(t *testing.T) {
	// Test 1: `WorkerGroupSpec.Replicas` is nil.
	// `Replicas` is impossible to be nil in a real RayCluster CR as it has a default value assigned in the CRD.
	numOfHosts := int32(1)
	minReplicas := int32(1)
	maxReplicas := int32(5)

	workerGroupSpec := rayv1.WorkerGroupSpec{
		NumOfHosts:  numOfHosts,
		MinReplicas: &minReplicas,
		MaxReplicas: &maxReplicas,
	}
	assert.Equal(t, GetWorkerGroupDesiredReplicas(workerGroupSpec), minReplicas)

	// Test 2: `WorkerGroupSpec.Replicas` is not nil and is within the range.
	replicas := int32(3)
	workerGroupSpec.Replicas = &replicas
	assert.Equal(t, GetWorkerGroupDesiredReplicas(workerGroupSpec), replicas)

	// Test 3: `WorkerGroupSpec.Replicas` is not nil but is more than maxReplicas.
	replicas = int32(6)
	workerGroupSpec.Replicas = &replicas
	assert.Equal(t, GetWorkerGroupDesiredReplicas(workerGroupSpec), maxReplicas)

	// Test 4: `WorkerGroupSpec.Replicas` is not nil but is less than minReplicas.
	replicas = int32(0)
	workerGroupSpec.Replicas = &replicas
	assert.Equal(t, GetWorkerGroupDesiredReplicas(workerGroupSpec), minReplicas)

	// Test 5: `WorkerGroupSpec.Suspend` is true.
	suspend := true
	workerGroupSpec.MinReplicas = &maxReplicas
	workerGroupSpec.MaxReplicas = &minReplicas
	workerGroupSpec.Suspend = &suspend
	assert.Zero(t, GetWorkerGroupDesiredReplicas(workerGroupSpec))

	// Test 6: `WorkerGroupSpec.NumOfHosts` is 4.
	numOfHosts = int32(4)
	replicas = int32(5)
	suspend = false
	workerGroupSpec.NumOfHosts = numOfHosts
	workerGroupSpec.Replicas = &replicas
	workerGroupSpec.Suspend = &suspend
	workerGroupSpec.MinReplicas = &minReplicas
	workerGroupSpec.MaxReplicas = &maxReplicas
	assert.Equal(t, GetWorkerGroupDesiredReplicas(workerGroupSpec), replicas*numOfHosts)
}

func TestCalculateMinAndMaxReplicas(t *testing.T) {
	suspend := true

	tests := []struct {
		name     string
		specs    []rayv1.WorkerGroupSpec
		expected struct {
			minReplicas int32
			maxReplicas int32
		}
	}{
		{
			name: "Single group with one host",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  1,
					MinReplicas: ptr.To[int32](2),
					MaxReplicas: ptr.To[int32](3),
				},
			},
			expected: struct {
				minReplicas int32
				maxReplicas int32
			}{
				minReplicas: 2,
				maxReplicas: 3,
			},
		},
		{
			name: "Single group with four hosts",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  4,
					MinReplicas: ptr.To[int32](2),
					MaxReplicas: ptr.To[int32](3),
				},
			},
			expected: struct {
				minReplicas int32
				maxReplicas int32
			}{
				minReplicas: 8,
				maxReplicas: 12,
			},
		},
		{
			name: "Two worker groups: one with a single host, one with two hosts",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  1,
					MinReplicas: ptr.To[int32](4),
					MaxReplicas: ptr.To[int32](4),
				},
				{
					NumOfHosts:  2,
					MinReplicas: ptr.To[int32](3),
					MaxReplicas: ptr.To[int32](3),
				},
			},
			expected: struct {
				minReplicas int32
				maxReplicas int32
			}{
				minReplicas: 10,
				maxReplicas: 10,
			},
		},
		{
			name: "Two groups with suspended",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  1,
					MinReplicas: ptr.To[int32](3),
					MaxReplicas: ptr.To[int32](3),
					Suspend:     &suspend,
				},
				{
					NumOfHosts:  1,
					MinReplicas: ptr.To[int32](1),
					MaxReplicas: ptr.To[int32](1),
					Suspend:     &suspend,
				},
			},
			expected: struct {
				minReplicas int32
				maxReplicas int32
			}{
				minReplicas: 0,
				maxReplicas: 0,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cluster := &rayv1.RayCluster{
				Spec: rayv1.RayClusterSpec{
					WorkerGroupSpecs: tt.specs,
				},
			}

			// Check min replicas
			assert.Equal(t, tt.expected.minReplicas, CalculateMinReplicas(cluster))
			// Check max replicas
			assert.Equal(t, tt.expected.maxReplicas, CalculateMaxReplicas(cluster))
		})
	}
}

func TestCalculateDesiredReplicas(t *testing.T) {
	tests := []struct {
		group1Replicas    *int32
		group1MinReplicas *int32
		group1MaxReplicas *int32
		group2Replicas    *int32
		group2MinReplicas *int32
		group2MaxReplicas *int32
		name              string
		group1NumOfHosts  int32
		group2NumOfHosts  int32
		answer            int32
	}{
		{
			group1Replicas:    nil,
			group1NumOfHosts:  1,
			group1MinReplicas: ptr.To[int32](1),
			group1MaxReplicas: ptr.To[int32](5),
			group2Replicas:    nil,
			group2NumOfHosts:  1,
			group2MinReplicas: ptr.To[int32](2),
			group2MaxReplicas: ptr.To[int32](5),
			name:              "Both groups' Replicas are nil",
			answer:            3,
		},
		{
			group1Replicas:    ptr.To[int32](0),
			group1NumOfHosts:  1,
			group1MinReplicas: ptr.To[int32](2),
			group1MaxReplicas: ptr.To[int32](5),
			group2Replicas:    ptr.To[int32](6),
			group2NumOfHosts:  1,
			group2MinReplicas: ptr.To[int32](2),
			group2MaxReplicas: ptr.To[int32](5),
			name:              "Group1's Replicas is smaller than MinReplicas, and Group2's Replicas is more than MaxReplicas.",
			answer:            7,
		},
		{
			group1Replicas:    ptr.To[int32](6),
			group1NumOfHosts:  1,
			group1MinReplicas: ptr.To[int32](2),
			group1MaxReplicas: ptr.To[int32](5),
			group2Replicas:    ptr.To[int32](3),
			group2NumOfHosts:  1,
			group2MinReplicas: ptr.To[int32](2),
			group2MaxReplicas: ptr.To[int32](5),
			name:              "Group1's Replicas is more than MaxReplicas.",
			answer:            8,
		},
		{
			group1Replicas:    ptr.To[int32](3),
			group1NumOfHosts:  4,
			group1MinReplicas: ptr.To[int32](1),
			group1MaxReplicas: ptr.To[int32](6),
			group2Replicas:    ptr.To[int32](3),
			group2NumOfHosts:  1,
			group2MinReplicas: ptr.To[int32](2),
			group2MaxReplicas: ptr.To[int32](5),
			name:              "Group1's NumOfHosts is 4, and Group2's Replicas is 1.",
			answer:            15,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := rayv1.RayCluster{
				Spec: rayv1.RayClusterSpec{
					WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
						{
							GroupName:   "group1",
							Replicas:    tc.group1Replicas,
							NumOfHosts:  tc.group1NumOfHosts,
							MinReplicas: tc.group1MinReplicas,
							MaxReplicas: tc.group1MaxReplicas,
						},
						{
							GroupName:   "group2",
							Replicas:    tc.group2Replicas,
							NumOfHosts:  tc.group2NumOfHosts,
							MinReplicas: tc.group2MinReplicas,
							MaxReplicas: tc.group2MaxReplicas,
						},
					},
				},
			}
			assert.Equal(t, CalculateDesiredReplicas(&cluster), tc.answer)
		})
	}
}

func TestCalculateMaxReplicasOverflow(t *testing.T) {
	tests := []struct {
		name     string
		specs    []rayv1.WorkerGroupSpec
		expected int32
	}{
		{
			name: "Bug reproduction: issue report with replicas=1, minReplicas=3, numOfHosts=4",
			specs: []rayv1.WorkerGroupSpec{
				{
					GroupName:   "workergroup",
					Replicas:    ptr.To[int32](1),
					MinReplicas: ptr.To[int32](3),
					MaxReplicas: ptr.To[int32](2147483647), // Default max int32
					NumOfHosts:  4,
				},
			},
			expected: 2147483647, // Was -4 before fix, should be capped at max int32
		},
		{
			name: "Single group overflow with default maxReplicas and numOfHosts=4",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  4,
					MinReplicas: ptr.To[int32](3),
					MaxReplicas: ptr.To[int32](2147483647),
				},
			},
			expected: 2147483647, // Should be capped at max int32
		},
		{
			name: "Single group overflow with large values",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  1000,
					MinReplicas: ptr.To[int32](1),
					MaxReplicas: ptr.To[int32](2147483647),
				},
			},
			expected: 2147483647, // Should be capped
		},
		{
			name: "Multiple groups causing overflow when summed",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  2,
					MinReplicas: ptr.To[int32](1),
					MaxReplicas: ptr.To[int32](1500000000),
				},
				{
					NumOfHosts:  1,
					MinReplicas: ptr.To[int32](1),
					MaxReplicas: ptr.To[int32](1000000000),
				},
			},
			expected: 2147483647, // 3B + 1B > max int32, should be capped
		},
		{
			name: "No overflow with reasonable values",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  4,
					MinReplicas: ptr.To[int32](2),
					MaxReplicas: ptr.To[int32](100),
				},
			},
			expected: 400, // 100 * 4 = 400, no overflow
		},
		{
			name: "Edge case: exactly at max int32",
			specs: []rayv1.WorkerGroupSpec{
				{
					NumOfHosts:  1,
					MinReplicas: ptr.To[int32](1),
					MaxReplicas: ptr.To[int32](2147483647),
				},
			},
			expected: 2147483647, // Exactly at limit
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cluster := &rayv1.RayCluster{
				Spec: rayv1.RayClusterSpec{
					WorkerGroupSpecs: tc.specs,
				},
			}
			result := CalculateMaxReplicas(cluster)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestUnmarshalRuntimeEnv(t *testing.T) {
	tests := []struct {
		name           string
		runtimeEnvYAML string
		isErrorNil     bool
	}{
		{
			name:           "Empty runtimeEnvYAML",
			runtimeEnvYAML: "",
			isErrorNil:     true,
		},
		{
			name: "Valid runtimeEnvYAML",
			runtimeEnvYAML: `
env_vars:
  counter_name: test_counter
`,
			isErrorNil: true,
		},
		{
			name:           "Invalid runtimeEnvYAML",
			runtimeEnvYAML: `invalid_yaml_str`,
			isErrorNil:     false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := dashboardclient.UnmarshalRuntimeEnvYAML(tc.runtimeEnvYAML)
			if tc.isErrorNil {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestFindHeadPodReadyCondition(t *testing.T) {
	tests := []struct {
		name     string
		pod      *corev1.Pod
		expected metav1.Condition
	}{
		{
			name: "condition true if Ray head pod is running and ready",
			pod:  createRayHeadPodWithPhaseAndCondition(corev1.PodRunning, corev1.ConditionTrue),
			expected: metav1.Condition{
				Type:   string(rayv1.HeadPodReady),
				Status: metav1.ConditionTrue,
			},
		},
		{
			name: "condition false if Ray head pod is not running",
			pod:  createRayHeadPodWithPhaseAndCondition(corev1.PodPending, corev1.ConditionFalse),
			expected: metav1.Condition{
				Type:   string(rayv1.HeadPodReady),
				Status: metav1.ConditionFalse,
			},
		},
		{
			name: "condition false if Ray head pod is not ready",
			pod:  createRayHeadPodWithPhaseAndCondition(corev1.PodRunning, corev1.ConditionFalse),
			expected: metav1.Condition{
				Type:   string(rayv1.HeadPodReady),
				Status: metav1.ConditionFalse,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			headPodReadyCondition := FindHeadPodReadyCondition(tc.pod)
			assert.Equal(t, tc.expected.Status, headPodReadyCondition.Status)
		})
	}
}

func TestFindHeadPodReadyMessage(t *testing.T) {
	tests := []struct {
		name        string
		message     string
		wantMessage string
		wantReason  string
		status      []corev1.ContainerStatus
	}{{
		name:       "no message no status want original reason",
		wantReason: ContainersNotReady,
	}, {
		name:        "no container status want original reason",
		message:     "TooEarlyInTheMorning",
		wantMessage: "TooEarlyInTheMorning",
		wantReason:  ContainersNotReady,
	}, {
		name:    "one reason one status",
		message: "containers not ready",
		status: []corev1.ContainerStatus{{
			Name: "ray",
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{
					Reason:  "ImagePullBackOff",
					Message: `Back-off pulling image royproject/roy:latest: ErrImagePull: rpc error: code = NotFound`,
				},
			},
		}},
		wantReason:  "ImagePullBackOff",
		wantMessage: `containers not ready; ray: Back-off pulling image royproject/roy:latest: ErrImagePull: rpc error: code = NotFound`,
	}, {
		name:    "one reason two statuses only copy first",
		message: "aesthetic problems",
		status: []corev1.ContainerStatus{{
			Name: "indigo",
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{
					Reason:  "BadColor",
					Message: "too blue",
				},
			},
		}, {
			Name: "circle",
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					Reason:  "BadGeometry",
					Message: "too round",
				},
			},
		}},
		wantReason:  "BadColor",
		wantMessage: "aesthetic problems; indigo: too blue",
	}, {
		name: "no reason one status",
		status: []corev1.ContainerStatus{{
			Name: "my-image",
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					Reason:  "Crashed",
					Message: "bash not found",
				},
			},
		}},
		wantReason:  "Crashed",
		wantMessage: "my-image: bash not found",
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pod := createRayHeadPodWithPhaseAndCondition(corev1.PodPending, corev1.ConditionFalse)
			pod.Status.Conditions[0].Message = tc.message
			pod.Status.ContainerStatuses = tc.status
			cond := FindHeadPodReadyCondition(pod)
			if cond.Message != tc.wantMessage {
				t.Errorf("FindHeadPodReadyCondition(...) returned condition with message %q, but wanted %q", cond.Message, tc.wantMessage)
			}
			if cond.Reason != tc.wantReason {
				t.Errorf("FindHeadPodReadyCondition(...) returned condition with reason %q, but wanted %q", cond.Reason, tc.wantReason)
			}
		})
	}
}

func TestErrRayClusterReplicaFailureReason(t *testing.T) {
	assert.Equal(t, "FailedDeleteAllPods", RayClusterReplicaFailureReason(ErrFailedDeleteAllPods))
	assert.Equal(t, "FailedDeleteHeadPod", RayClusterReplicaFailureReason(ErrFailedDeleteHeadPod))
	assert.Equal(t, "FailedCreateHeadPod", RayClusterReplicaFailureReason(ErrFailedCreateHeadPod))
	assert.Equal(t, "FailedDeleteWorkerPod", RayClusterReplicaFailureReason(ErrFailedDeleteWorkerPod))
	assert.Equal(t, "FailedCreateWorkerPod", RayClusterReplicaFailureReason(ErrFailedCreateWorkerPod))
	assert.Equal(t, "FailedDeleteAllPods", RayClusterReplicaFailureReason(errors.Join(ErrFailedDeleteAllPods, errors.New("other error"))))
	assert.Equal(t, "FailedDeleteHeadPod", RayClusterReplicaFailureReason(errors.Join(ErrFailedDeleteHeadPod, errors.New("other error"))))
	assert.Equal(t, "FailedCreateHeadPod", RayClusterReplicaFailureReason(errors.Join(ErrFailedCreateHeadPod, errors.New("other error"))))
	assert.Equal(t, "FailedDeleteWorkerPod", RayClusterReplicaFailureReason(errors.Join(ErrFailedDeleteWorkerPod, errors.New("other error"))))
	assert.Equal(t, "FailedCreateWorkerPod", RayClusterReplicaFailureReason(errors.Join(ErrFailedCreateWorkerPod, errors.New("other error"))))
	assert.Empty(t, RayClusterReplicaFailureReason(errors.New("other error")))
}

func TestIsAutoscalingEnabled(t *testing.T) {
	tests := map[string]struct {
		spec     *rayv1.RayClusterSpec
		expected bool
	}{
		"should be false when spec is nil": {
			spec:     nil,
			expected: false,
		},
		"should be false when enableInTreeAutoscaling is nil": {
			spec: &rayv1.RayClusterSpec{
				EnableInTreeAutoscaling: nil,
			},
			expected: false,
		},
		"should be false when enableInTreeAutoscaling is false": {
			spec: &rayv1.RayClusterSpec{
				EnableInTreeAutoscaling: new(false),
			},
			expected: false,
		},
		"should be true when enableInTreeAutoscaling is true": {
			spec: &rayv1.RayClusterSpec{
				EnableInTreeAutoscaling: new(true),
			},
			expected: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, IsAutoscalingEnabled(tc.spec))
		})
	}
}

func TestIsAutoscalingV2Enabled(t *testing.T) {
	tests := map[string]struct {
		spec     *rayv1.RayClusterSpec
		expected bool
	}{
		"should be false when spec is nil": {
			spec:     nil,
			expected: false,
		},
		"should be false when autoscaler options is nil": {
			spec: &rayv1.RayClusterSpec{
				AutoscalerOptions: nil,
			},
			expected: false,
		},
		"should be false when autoscaler options is not v2": {
			spec: &rayv1.RayClusterSpec{
				AutoscalerOptions: &rayv1.AutoscalerOptions{Version: ptr.To(rayv1.AutoscalerVersionV1)},
			},
			expected: false,
		},
		"should be true when autoscaler options is v2": {
			spec: &rayv1.RayClusterSpec{
				AutoscalerOptions: &rayv1.AutoscalerOptions{Version: ptr.To(rayv1.AutoscalerVersionV2)},
			},
			expected: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, IsAutoscalingV2Enabled(tc.spec))
		})
	}
}

func TestIsAutoscalingV1Enabled(t *testing.T) {
	tests := map[string]struct {
		spec     *rayv1.RayClusterSpec
		expected bool
	}{
		"should be false when spec is nil": {
			spec:     nil,
			expected: false,
		},
		"should be false when autoscaler options is nil": {
			spec: &rayv1.RayClusterSpec{
				AutoscalerOptions: nil,
			},
			expected: false,
		},
		"should be false when autoscaler options is not v1": {
			spec: &rayv1.RayClusterSpec{
				AutoscalerOptions: &rayv1.AutoscalerOptions{Version: ptr.To(rayv1.AutoscalerVersionV2)},
			},
			expected: false,
		},
		"should be true when autoscaler options is v1": {
			spec: &rayv1.RayClusterSpec{
				AutoscalerOptions: &rayv1.AutoscalerOptions{Version: ptr.To(rayv1.AutoscalerVersionV1)},
			},
			expected: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, IsAutoscalingV1Enabled(tc.spec))
		})
	}
}

func TestIsGCSFaultToleranceEnabled(t *testing.T) {
	tests := []struct {
		name     string
		instance rayv1.RayCluster
		expected bool
	}{
		{
			name: "ray.io/ft-enabled is true",
			instance: rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						RayFTEnabledAnnotationKey: "true",
					},
				},
			},
			expected: true,
		},
		{
			name: "ray.io/ft-enabled is not set and GcsFaultToleranceOptions is set",
			instance: rayv1.RayCluster{
				Spec: rayv1.RayClusterSpec{
					GcsFaultToleranceOptions: &rayv1.GcsFaultToleranceOptions{},
				},
			},
			expected: true,
		},
		{
			name: "ray.io/ft-enabled is false",
			instance: rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						RayFTEnabledAnnotationKey: "false",
					},
				},
			},
			expected: false,
		},
		{
			name: "ray.io/ft-enabled is not set and GcsFaultToleranceOptions is not set",
			instance: rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{},
				},
			},
			expected: false,
		},
		{
			name: "ray.io/ft-enabled is using uppercase true",
			instance: rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						RayFTEnabledAnnotationKey: "TRUE",
					},
				},
			},
			expected: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := IsGCSFaultToleranceEnabled(&test.instance.Spec, test.instance.Annotations)
			assert.Equal(t, test.expected, result)
		})
	}
}

func createPodSpec(cpu, memory string) corev1.PodSpec {
	return corev1.PodSpec{
		Containers: []corev1.Container{
			{
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse(cpu),
						corev1.ResourceMemory: resource.MustParse(memory),
					},
				},
			},
		},
	}
}

func createRayClusterTemplate(
	head struct {
		cpu    string
		memory string
	},
	workers []struct {
		replicas    *int32
		minReplicas *int32
		suspend     *bool
		cpu         string
		memory      string
		numOfHosts  int32
	},
) *rayv1.RayCluster {
	cluster := &rayv1.RayCluster{
		Spec: rayv1.RayClusterSpec{
			HeadGroupSpec: rayv1.HeadGroupSpec{
				Template: corev1.PodTemplateSpec{
					Spec: createPodSpec(head.cpu, head.memory),
				},
			},
		},
	}

	for _, w := range workers {
		cluster.Spec.WorkerGroupSpecs = append(cluster.Spec.WorkerGroupSpecs, rayv1.WorkerGroupSpec{
			NumOfHosts:  w.numOfHosts,
			Replicas:    w.replicas,
			MinReplicas: w.minReplicas,
			Suspend:     w.suspend,
			Template: corev1.PodTemplateSpec{
				Spec: createPodSpec(w.cpu, w.memory),
			},
		})
	}

	return cluster
}

func TestCalculatePodResourceDoesNotMutateInput(t *testing.T) {
	podSpec := corev1.PodSpec{
		Containers: []corev1.Container{
			{
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("1"),
					},
					Limits: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("200Mi"),
					},
				},
			},
		},
	}
	wantRequests := podSpec.Containers[0].Resources.Requests.DeepCopy()

	got := CalculatePodResource(podSpec)

	assert.Equal(t, "1", got.Cpu().String())
	assert.Equal(t, "200Mi", got.Memory().String())
	assert.Equal(t, wantRequests, podSpec.Containers[0].Resources.Requests)
}

func TestCalculateResources(t *testing.T) {
	headStruct := struct {
		cpu    string
		memory string
	}{
		cpu:    "1",
		memory: "100Mi",
	}

	tests := []struct {
		expected struct {
			desiredResources corev1.ResourceList
			minResources     corev1.ResourceList
		}
		cluster *rayv1.RayCluster
		name    string
	}{
		{
			name:    "Single head pod with no worker groups",
			cluster: createRayClusterTemplate(headStruct, nil),
			expected: struct {
				desiredResources corev1.ResourceList
				minResources     corev1.ResourceList
			}{
				desiredResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
				minResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
			},
		},
		{
			name: "Head pod with one worker group",
			cluster: createRayClusterTemplate(headStruct, []struct {
				replicas    *int32
				minReplicas *int32
				suspend     *bool
				cpu         string
				memory      string
				numOfHosts  int32
			}{
				{
					numOfHosts:  2,
					replicas:    ptr.To[int32](4),
					minReplicas: ptr.To[int32](3),
					cpu:         "1",
					memory:      "200Mi",
					suspend:     nil,
				},
			}),
			expected: struct {
				desiredResources corev1.ResourceList
				minResources     corev1.ResourceList
			}{
				desiredResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("9"),
					corev1.ResourceMemory: resource.MustParse("1700Mi"),
				},
				minResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("7"),
					corev1.ResourceMemory: resource.MustParse("1300Mi"),
				},
			},
		},
		{
			name: "Head pod with two worker group with different resources",
			cluster: createRayClusterTemplate(headStruct, []struct {
				replicas    *int32
				minReplicas *int32
				suspend     *bool
				cpu         string
				memory      string
				numOfHosts  int32
			}{
				{
					numOfHosts:  2,
					replicas:    ptr.To[int32](2),
					minReplicas: ptr.To[int32](1),
					cpu:         "2",
					memory:      "100Mi",
					suspend:     nil,
				},
				{
					numOfHosts:  1,
					replicas:    ptr.To[int32](3),
					minReplicas: ptr.To[int32](0),
					cpu:         "1",
					memory:      "200Mi",
					suspend:     nil,
				},
			}),
			expected: struct {
				desiredResources corev1.ResourceList
				minResources     corev1.ResourceList
			}{
				desiredResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("12"),
					corev1.ResourceMemory: resource.MustParse("1100Mi"),
				},
				minResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("5"),
					corev1.ResourceMemory: resource.MustParse("300Mi"),
				},
			},
		},
		{
			name: "Head pod with suspended worker group",
			cluster: createRayClusterTemplate(headStruct, []struct {
				replicas    *int32
				minReplicas *int32
				suspend     *bool
				cpu         string
				memory      string
				numOfHosts  int32
			}{
				{
					numOfHosts:  2,
					replicas:    ptr.To[int32](3),
					minReplicas: ptr.To[int32](0),
					cpu:         "2",
					memory:      "200Mi",
					suspend:     new(true),
				},
			}),
			expected: struct {
				desiredResources corev1.ResourceList
				minResources     corev1.ResourceList
			}{
				desiredResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
				minResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
			},
		},
		{
			name: "Head pod with suspended worker group with min replicas",
			cluster: createRayClusterTemplate(headStruct, []struct {
				replicas    *int32
				minReplicas *int32
				suspend     *bool
				cpu         string
				memory      string
				numOfHosts  int32
			}{
				{
					numOfHosts:  1,
					replicas:    ptr.To[int32](3),
					minReplicas: ptr.To[int32](2),
					cpu:         "4",
					memory:      "200Mi",
					suspend:     new(true),
				},
			}),
			expected: struct {
				desiredResources corev1.ResourceList
				minResources     corev1.ResourceList
			}{
				desiredResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
				minResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
			},
		},
		{
			name: "Head pod with worker group having max possible replicas",
			cluster: createRayClusterTemplate(headStruct, []struct {
				replicas    *int32
				minReplicas *int32
				suspend     *bool
				cpu         string
				memory      string
				numOfHosts  int32
			}{
				{
					numOfHosts:  1,
					replicas:    ptr.To[int32](2147483647),
					minReplicas: ptr.To[int32](2147483647),
					cpu:         "1",
					memory:      "0",
					suspend:     nil,
				},
			}),
			expected: struct {
				desiredResources corev1.ResourceList
				minResources     corev1.ResourceList
			}{
				desiredResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2147483648"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
				minResources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2147483648"),
					corev1.ResourceMemory: resource.MustParse("100Mi"),
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			deepCopyCluster := tt.cluster.DeepCopy()

			desiredResource := CalculateDesiredResources(tt.cluster)
			assert.Equal(t, tt.expected.desiredResources.Cpu().String(), desiredResource.Cpu().String())
			assert.Equal(t, tt.expected.desiredResources.Memory().String(), desiredResource.Memory().String())
			assert.Equal(t, deepCopyCluster, tt.cluster)

			minResource := CalculateMinResources(tt.cluster)
			assert.Equal(t, tt.expected.minResources.Cpu().String(), minResource.Cpu().String())
			assert.Equal(t, tt.expected.minResources.Memory().String(), minResource.Memory().String())
			assert.Equal(t, deepCopyCluster, tt.cluster)
		})
	}
}

// helper function to return a Gateway object with GatewayStatus Conditions for testing.
func makeGatewayWithCondition(accepted bool, programmed bool) *gwv1.Gateway {
	var conditions []metav1.Condition

	if accepted {
		conditions = append(conditions, metav1.Condition{
			Type:   string(gwv1.GatewayConditionAccepted),
			Status: metav1.ConditionTrue,
		})
	}

	if programmed {
		conditions = append(conditions, metav1.Condition{
			Type:   string(gwv1.GatewayConditionProgrammed),
			Status: metav1.ConditionTrue,
		})
	}

	return &gwv1.Gateway{
		Status: gwv1.GatewayStatus{
			Conditions: conditions,
		},
	}
}

func TestIsGatewayReady(t *testing.T) {
	tests := []struct {
		gateway  *gwv1.Gateway
		name     string
		expected bool
	}{
		{
			name:     "missing Gateway instance",
			gateway:  nil,
			expected: false,
		},
		{
			name:     "Gateway created with Programmed condition only",
			gateway:  makeGatewayWithCondition(false, true),
			expected: false,
		},
		{
			name:     "Gateway created with Accepted condition only",
			gateway:  makeGatewayWithCondition(true, false),
			expected: false,
		},
		{
			name:     "Gateway created with both Accepted and Programmed conditions",
			gateway:  makeGatewayWithCondition(true, true),
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, IsGatewayReady(tt.gateway))
		})
	}
}

// helper function to return a HTTPRoute with HTTPRouteStatus for testing
func makeHTTPRouteWithParentRef(
	parentRefName string,
	namespace string,
	accepted bool,
	resolvedRefs bool,
) *gwv1.HTTPRoute {
	var acceptedStatus, resolvedRefsStatus metav1.ConditionStatus
	if accepted {
		acceptedStatus = metav1.ConditionTrue
	} else {
		acceptedStatus = metav1.ConditionFalse
	}
	if resolvedRefs {
		resolvedRefsStatus = metav1.ConditionTrue
	} else {
		resolvedRefsStatus = metav1.ConditionFalse
	}

	return &gwv1.HTTPRoute{
		Status: gwv1.HTTPRouteStatus{
			RouteStatus: gwv1.RouteStatus{
				Parents: []gwv1.RouteParentStatus{
					{
						ParentRef: gwv1.ParentReference{
							Name:      gwv1.ObjectName(parentRefName),
							Namespace: new(gwv1.Namespace(namespace)),
						},
						Conditions: []metav1.Condition{
							{
								Type:   string(gwv1.RouteConditionAccepted),
								Status: acceptedStatus,
							},
							{
								Type:   string(gwv1.RouteConditionResolvedRefs),
								Status: resolvedRefsStatus,
							},
						},
					},
				},
			},
		},
	}
}

func TestIsHTTPRouteReady(t *testing.T) {
	gateway := &gwv1.Gateway{
		ObjectMeta: metav1.ObjectMeta{Name: "test-gateway", Namespace: "test-ns"},
	}

	tests := []struct {
		httpRoute *gwv1.HTTPRoute
		name      string
		expected  bool
	}{
		{
			name:      "missing HTTPRoute",
			httpRoute: nil,
			expected:  false,
		},
		{
			name:      "ParentRef does not match",
			httpRoute: makeHTTPRouteWithParentRef("not-a-match", "other-test-ns", true, true),
			expected:  false,
		},
		{
			name:      "matching ParentRef with Accepted condition but without ResolvedRefs",
			httpRoute: makeHTTPRouteWithParentRef("test-gateway", "test-ns", true, false),
			expected:  false,
		},
		{
			name:      "matching ParentRef with ResolvedRefs but without Accepted",
			httpRoute: makeHTTPRouteWithParentRef("test-gateway", "test-ns", false, true),
			expected:  false,
		},
		{
			name:      "ready HTTPRoute with all required conditions",
			httpRoute: makeHTTPRouteWithParentRef("test-gateway", "test-ns", true, true),
			expected:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, IsHTTPRouteReady(gateway, tt.httpRoute))
		})
	}
}

func TestIsIncrementalUpgradeEnabled(t *testing.T) {
	tests := []struct {
		spec           *rayv1.RayServiceSpec
		name           string
		featureEnabled bool
		expected       bool
	}{
		{
			name:           "missing UpgradeStrategy Type",
			spec:           &rayv1.RayServiceSpec{},
			featureEnabled: true,
			expected:       false,
		},
		{
			name: "UpgradeStrategy Type is NewClusterWithIncrementalUpgrade but feature disabled",
			spec: &rayv1.RayServiceSpec{
				UpgradeStrategy: &rayv1.RayServiceUpgradeStrategy{
					Type: ptr.To(rayv1.RayServiceNewClusterWithIncrementalUpgrade),
				},
			},
			featureEnabled: false,
			expected:       false,
		},
		{
			name: "UpgradeStrategy Type is NewClusterWithIncrementalUpgrade and feature enabled",
			spec: &rayv1.RayServiceSpec{
				UpgradeStrategy: &rayv1.RayServiceUpgradeStrategy{
					Type: ptr.To(rayv1.RayServiceNewClusterWithIncrementalUpgrade),
				},
			},
			featureEnabled: true,
			expected:       true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.RayServiceIncrementalUpgrade, tc.featureEnabled)
			assert.Equal(t, tc.expected, IsIncrementalUpgradeEnabled(tc.spec))
		})
	}
}

func TestGetRayServiceClusterUpgradeOptions(t *testing.T) {
	upgradeOptions := &rayv1.ClusterUpgradeOptions{GatewayClassName: "gateway-class"}

	tests := []struct {
		rayServiceSpec  *rayv1.RayServiceSpec
		expectedOptions *rayv1.ClusterUpgradeOptions
		name            string
	}{
		{
			name:            "RayServiceSpec is nil, return nil ClusterUpgradeOptions",
			rayServiceSpec:  nil,
			expectedOptions: nil,
		},
		{
			name:            "UpgradeStrategy is nil, return nil ClusterUpgradeOptions",
			rayServiceSpec:  &rayv1.RayServiceSpec{},
			expectedOptions: nil,
		},
		{
			name: "Valid ClusterUpgradeOptions",
			rayServiceSpec: &rayv1.RayServiceSpec{
				UpgradeStrategy: &rayv1.RayServiceUpgradeStrategy{
					ClusterUpgradeOptions: upgradeOptions,
				},
			},
			expectedOptions: upgradeOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actualOptions := GetRayServiceClusterUpgradeOptions(tt.rayServiceSpec)
			assert.Equal(t, tt.expectedOptions, actualOptions)
		})
	}
}

func TestGetContainerCommand(t *testing.T) {
	tests := []struct {
		name              string
		additionalOptions []string
		expected          []string
		enableLoginShell  bool
	}{
		{
			name:              "enable login shell is false",
			enableLoginShell:  false,
			additionalOptions: []string{},
			expected:          []string{"/bin/bash", "-c", "--"},
		},
		{
			name:              "enable login shell is true",
			enableLoginShell:  true,
			additionalOptions: []string{},
			expected:          []string{"/bin/bash", "-cl", "--"},
		},
		{
			name:              "enable login shell is false and additional options is not empty",
			enableLoginShell:  false,
			additionalOptions: []string{"e"},
			expected:          []string{"/bin/bash", "-ce", "--"},
		},
		{
			name:              "enable login shell is true and additional options is not empty",
			enableLoginShell:  true,
			additionalOptions: []string{"e"},
			expected:          []string{"/bin/bash", "-cel", "--"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.enableLoginShell {
				os.Setenv("ENABLE_LOGIN_SHELL", "true")
				defer os.Unsetenv("ENABLE_LOGIN_SHELL")
			}
			assert.Equal(t, test.expected, GetContainerCommand(test.additionalOptions))
		})
	}
}

func TestGetWeightsFromHTTPRoute(t *testing.T) {
	activeClusterName := "rayservice-active"
	pendingClusterName := "rayservice-pending"

	// Helper to create a RayService with specified cluster names in its status.
	makeRayService := func(activeName, pendingName string) *rayv1.RayService {
		return &rayv1.RayService{
			Status: rayv1.RayServiceStatuses{
				ActiveServiceStatus:  rayv1.RayServiceStatus{RayClusterName: activeName},
				PendingServiceStatus: rayv1.RayServiceStatus{RayClusterName: pendingName},
			},
		}
	}

	// Helper to create an HTTPRoute with specified backend weights.
	makeHTTPRoute := func(activeWeight, pendingWeight *int32) *gwv1.HTTPRoute {
		backends := []gwv1.HTTPBackendRef{}
		if activeWeight != nil {
			backends = append(backends, gwv1.HTTPBackendRef{
				BackendRef: gwv1.BackendRef{
					BackendObjectReference: gwv1.BackendObjectReference{Name: gwv1.ObjectName(GenerateServeServiceName(activeClusterName))},
					Weight:                 activeWeight,
				},
			})
		}
		if pendingWeight != nil {
			backends = append(backends, gwv1.HTTPBackendRef{
				BackendRef: gwv1.BackendRef{
					BackendObjectReference: gwv1.BackendObjectReference{Name: gwv1.ObjectName(GenerateServeServiceName(pendingClusterName))},
					Weight:                 pendingWeight,
				},
			})
		}
		return &gwv1.HTTPRoute{
			Spec: gwv1.HTTPRouteSpec{
				Rules: []gwv1.HTTPRouteRule{{BackendRefs: backends}},
			},
		}
	}

	tests := []struct {
		httpRoute       *gwv1.HTTPRoute
		rayService      *rayv1.RayService
		name            string
		expectedActive  int32
		expectedPending int32
	}{
		{
			name:            "No HTTPRoute, return defaults for both weights",
			httpRoute:       nil,
			rayService:      makeRayService(activeClusterName, ""),
			expectedActive:  -1,
			expectedPending: -1,
		},
		{
			name:            "HTTPRoute with missing backends, return defaults for both weights",
			httpRoute:       &gwv1.HTTPRoute{Spec: gwv1.HTTPRouteSpec{Rules: []gwv1.HTTPRouteRule{{}}}},
			rayService:      makeRayService(activeClusterName, pendingClusterName),
			expectedActive:  -1,
			expectedPending: -1,
		},
		{
			name:            "Valid weights returned for both active and pending clusters",
			httpRoute:       makeHTTPRoute(new(int32(80)), new(int32(20))),
			rayService:      makeRayService(activeClusterName, pendingClusterName),
			expectedActive:  80,
			expectedPending: 20,
		},
		{
			name:            "Valid HTTPRoute with only active cluster backend",
			httpRoute:       makeHTTPRoute(new(int32(100)), nil),
			rayService:      makeRayService(activeClusterName, ""),
			expectedActive:  100,
			expectedPending: -1,
		},
		{
			name:            "Valid HTTPRoute with only pending cluster backend",
			httpRoute:       makeHTTPRoute(nil, new(int32(100))),
			rayService:      makeRayService("", pendingClusterName),
			expectedActive:  -1,
			expectedPending: 100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			active, pending := GetWeightsFromHTTPRoute(tt.httpRoute, tt.rayService)
			assert.Equal(t, tt.expectedActive, active, "Active weight mismatch")
			assert.Equal(t, tt.expectedPending, pending, "Pending weight mismatch")
		})
	}
}

func TestIsHTTPRouteEqual(t *testing.T) {
	tests := []struct {
		existing *gwv1.HTTPRoute
		desired  *gwv1.HTTPRoute
		name     string
		expected bool
	}{
		{
			name: "Exactly equal HTTPRoutes",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a", Port: ptr.To(gwv1.PortNumber(8000))}, Weight: new(int32(100))}},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a", Port: ptr.To(gwv1.PortNumber(8000))}, Weight: new(int32(100))}},
							},
						},
					},
				},
			},
			expected: true,
		},
		{
			name: "Hostnames nil vs empty slice - equal",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					// Empty slice
					Hostnames: []gwv1.Hostname{},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					// Nil slice
					Hostnames: nil,
				},
			},
			expected: true,
		},
		{
			name: "Different number of rules",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{BackendRefs: []gwv1.HTTPBackendRef{{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a"}}}}},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{BackendRefs: []gwv1.HTTPBackendRef{{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a"}}}}},
						{BackendRefs: []gwv1.HTTPBackendRef{{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-b"}}}}},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different number of backends",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a"}}},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a"}}},
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-b"}}},
							},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different backend weights",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a"}, Weight: new(int32(100))}},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a"}, Weight: new(int32(75))}},
							},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different backend names",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-old"}}},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-new"}}},
							},
						},
					},
				},
			},
			expected: false,
		},

		{
			name: "Different ParentRefs",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gateway-old"},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gateway-new"},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different ParentRef SectionName",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gw", SectionName: ptr.To(gwv1.SectionName("http"))},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gw", SectionName: ptr.To(gwv1.SectionName("https"))},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different ParentRef Port",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gw", Port: ptr.To(gwv1.PortNumber(80))},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gw", Port: ptr.To(gwv1.PortNumber(443))},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Equal ParentRef SectionName and Port",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gw", SectionName: ptr.To(gwv1.SectionName("http")), Port: ptr.To(gwv1.PortNumber(80))},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					CommonRouteSpec: gwv1.CommonRouteSpec{
						ParentRefs: []gwv1.ParentReference{
							{Name: "gw", SectionName: ptr.To(gwv1.SectionName("http")), Port: ptr.To(gwv1.PortNumber(80))},
						},
					},
				},
			},
			expected: true,
		},
		{
			name: "Different Hostnames",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Hostnames: []gwv1.Hostname{"example.com"},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Hostnames: []gwv1.Hostname{"different.com"},
				},
			},
			expected: false,
		},
		{
			name: "Different Matches",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							Matches: []gwv1.HTTPRouteMatch{
								{Path: &gwv1.HTTPPathMatch{Value: new("/api")}},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							Matches: []gwv1.HTTPRouteMatch{
								{Path: &gwv1.HTTPPathMatch{Value: new("/v2")}},
							},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different Filters",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							Filters: []gwv1.HTTPRouteFilter{
								{Type: gwv1.HTTPRouteFilterRequestHeaderModifier},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							Filters: []gwv1.HTTPRouteFilter{
								{Type: gwv1.HTTPRouteFilterRequestRedirect},
							},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Filters nil vs empty slice, should be equal for our check.",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							// Nil slice
							Filters: nil,
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							Filters: []gwv1.HTTPRouteFilter{},
						},
					},
				},
			},
			expected: true,
		},
		{
			name: "Different Backend Namespace",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a", Namespace: ptr.To(gwv1.Namespace("default"))}}},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a", Namespace: ptr.To(gwv1.Namespace("other-ns"))}}},
							},
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different Backend Port",
			existing: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a", Port: ptr.To(gwv1.PortNumber(8000))}}},
							},
						},
					},
				},
			},
			desired: &gwv1.HTTPRoute{
				Spec: gwv1.HTTPRouteSpec{
					Rules: []gwv1.HTTPRouteRule{
						{
							BackendRefs: []gwv1.HTTPBackendRef{
								{BackendRef: gwv1.BackendRef{BackendObjectReference: gwv1.BackendObjectReference{Name: "svc-a", Port: ptr.To(gwv1.PortNumber(9000))}}},
							},
						},
					},
				},
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsHTTPRouteEqual(tt.existing, tt.desired)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestIsGatewayEqual(t *testing.T) {
	tests := []struct {
		existing *gwv1.Gateway
		desired  *gwv1.Gateway
		name     string
		expected bool
	}{
		{
			name:     "Both nil",
			existing: nil,
			desired:  nil,
			expected: true,
		},
		{
			name:     "Existing nil",
			desired:  &gwv1.Gateway{},
			expected: false,
		},
		{
			name:     "Desired nil",
			existing: &gwv1.Gateway{},
			expected: false,
		},
		{
			name: "Exactly equal Gateways",
			existing: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					GatewayClassName: "test-class",
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			desired: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					GatewayClassName: "test-class",
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			expected: true,
		},
		{
			name: "Different GatewayClassName",
			existing: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					GatewayClassName: "test-class-old",
				},
			},
			desired: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					GatewayClassName: "test-class-new",
				},
			},
			expected: false,
		},
		{
			name: "Different number of Listeners",
			existing: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			desired: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 80},
						{Name: "https", Protocol: gwv1.HTTPSProtocolType, Port: 443},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different Listener Name",
			existing: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http-old", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			desired: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http-new", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different Listener Protocol",
			existing: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			desired: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPSProtocolType, Port: 80},
					},
				},
			},
			expected: false,
		},
		{
			name: "Different Listener Port",
			existing: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			desired: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 8080},
					},
				},
			},
			expected: false,
		},
		{
			name: "Equal Gateways ignoring defaulted AllowedRoutes",
			existing: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					GatewayClassName: "test-class",
					Listeners: []gwv1.Listener{
						{
							Name:     "http",
							Protocol: gwv1.HTTPProtocolType,
							Port:     80,
							AllowedRoutes: &gwv1.AllowedRoutes{
								Namespaces: &gwv1.RouteNamespaces{
									From: ptr.To(gwv1.NamespacesFromSame),
								},
							},
						},
					},
				},
			},
			desired: &gwv1.Gateway{
				Spec: gwv1.GatewaySpec{
					GatewayClassName: "test-class",
					Listeners: []gwv1.Listener{
						{Name: "http", Protocol: gwv1.HTTPProtocolType, Port: 80},
					},
				},
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsGatewayEqual(tt.existing, tt.desired)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestIsJobFinished(t *testing.T) {
	makeJob := func(conditions ...batchv1.JobCondition) *batchv1.Job {
		return &batchv1.Job{Status: batchv1.JobStatus{Conditions: conditions}}
	}
	cond := func(t batchv1.JobConditionType, s corev1.ConditionStatus) batchv1.JobCondition {
		return batchv1.JobCondition{Type: t, Status: s}
	}

	tests := []struct {
		name         string
		job          *batchv1.Job
		wantType     batchv1.JobConditionType
		wantFinished bool
	}{
		{
			name:         "no conditions",
			job:          makeJob(),
			wantFinished: false,
		},
		{
			name:         "complete",
			job:          makeJob(cond(batchv1.JobComplete, corev1.ConditionTrue)),
			wantType:     batchv1.JobComplete,
			wantFinished: true,
		},
		{
			name:         "failed",
			job:          makeJob(cond(batchv1.JobFailed, corev1.ConditionTrue)),
			wantType:     batchv1.JobFailed,
			wantFinished: true,
		},
		{
			name:         "failure target only (activeDeadlineSeconds window before Failed appears)",
			job:          makeJob(cond(batchv1.JobFailureTarget, corev1.ConditionTrue)),
			wantType:     batchv1.JobFailed,
			wantFinished: true,
		},
		{
			name:         "failure target false status is not finished",
			job:          makeJob(cond(batchv1.JobFailureTarget, corev1.ConditionFalse)),
			wantFinished: false,
		},
		{
			name: "failure target then failed",
			job: makeJob(
				cond(batchv1.JobFailureTarget, corev1.ConditionTrue),
				cond(batchv1.JobFailed, corev1.ConditionTrue),
			),
			wantType:     batchv1.JobFailed,
			wantFinished: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotType, gotFinished := IsJobFinished(tt.job)
			assert.Equal(t, tt.wantFinished, gotFinished)
			if tt.wantFinished {
				assert.Equal(t, tt.wantType, gotType)
			}
		})
	}
}

func TestGetGcsFaultToleranceBackend(t *testing.T) {
	assert.Equal(t, rayv1.GcsFTBackendRedis, GetGcsFaultToleranceBackend(nil))
	assert.Equal(t, rayv1.GcsFTBackendRedis, GetGcsFaultToleranceBackend(&rayv1.GcsFaultToleranceOptions{}))
	assert.Equal(t, rayv1.GcsFTBackendRedis, GetGcsFaultToleranceBackend(&rayv1.GcsFaultToleranceOptions{Backend: rayv1.GcsFTBackendRedis}))
	assert.Equal(t, rayv1.GcsFTBackendRocksDB, GetGcsFaultToleranceBackend(&rayv1.GcsFaultToleranceOptions{Backend: rayv1.GcsFTBackendRocksDB}))
}

func TestIsGCSFaultToleranceEmbedded(t *testing.T) {
	assert.False(t, IsGCSFaultToleranceEmbedded(nil))
	assert.False(t, IsGCSFaultToleranceEmbedded(&rayv1.GcsFaultToleranceOptions{}))
	assert.False(t, IsGCSFaultToleranceEmbedded(&rayv1.GcsFaultToleranceOptions{Backend: rayv1.GcsFTBackendRedis}))
	assert.True(t, IsGCSFaultToleranceEmbedded(&rayv1.GcsFaultToleranceOptions{Backend: rayv1.GcsFTBackendRocksDB}))
}

func TestSupportsFlexibleRestartPolicy(t *testing.T) {
	// Empty / unspecified version → original behavior (restrict to Never).
	assert.False(t, SupportsFlexibleRestartPolicy(""))
	// Invalid version string → treated as unsupported.
	assert.False(t, SupportsFlexibleRestartPolicy("not-a-version"))
	// Below the minimum → restrict to Never.
	assert.False(t, SupportsFlexibleRestartPolicy("2.55.0"))
	assert.False(t, SupportsFlexibleRestartPolicy("2.55.9"))
	// Exactly the minimum → flexible policy allowed.
	assert.True(t, SupportsFlexibleRestartPolicy("2.56.0"))
	// Above the minimum → flexible policy allowed.
	assert.True(t, SupportsFlexibleRestartPolicy("2.57.0"))
	assert.True(t, SupportsFlexibleRestartPolicy("3.0.0"))
}

func TestGetGCSStoragePVCName(t *testing.T) {
	instance := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "my-cluster"},
		Spec: rayv1.RayClusterSpec{
			GcsFaultToleranceOptions: &rayv1.GcsFaultToleranceOptions{Backend: rayv1.GcsFTBackendRocksDB},
		},
	}
	assert.Equal(t, "my-cluster-gcs-pvc", GetGCSStoragePVCName(instance))

	instance.Spec.GcsFaultToleranceOptions.Storage = &rayv1.GcsEmbeddedStorage{ClaimName: "byo-pvc"}
	assert.Equal(t, "byo-pvc", GetGCSStoragePVCName(instance))
}

func TestNodeLabelKey(t *testing.T) {
	key, err := NodeLabelKey("metadata.labels['topology.kubernetes.io/zone']")
	require.NoError(t, err)
	assert.Equal(t, "topology.kubernetes.io/zone", key)
	for _, bad := range []string{"", "metadata.labels", "metadata.labels[\"zone\"]", "metadata.annotations['zone']", "spec.providerID"} {
		_, err := NodeLabelKey(bad)
		require.ErrorContains(t, err, "only metadata.labels['<key>'] is supported", bad)
	}
}

func TestResolveNodeLabels(t *testing.T) {
	allowed := sets.New("topology.kubernetes.io/zone", "nvidia.com/gpu.clique")
	refs := []rayv1.LabelRef{
		{
			ValueFrom: rayv1.LabelRefSource{
				NodeRef: rayv1.NodeFieldRef{FieldPath: "metadata.labels['topology.kubernetes.io/zone']"},
			},
		},
		{
			Name: "ray.io/accelerator-domain",
			ValueFrom: rayv1.LabelRefSource{
				NodeRef: rayv1.NodeFieldRef{FieldPath: "metadata.labels['nvidia.com/gpu.clique']"},
			},
		},
	}
	nodeLabels := map[string]string{
		"topology.kubernetes.io/zone": "us-central1-a",
		"nvidia.com/gpu.clique":       "abc.0",
		"unrelated":                   "x",
	}

	labels, err := ResolveNodeLabels(nodeLabels, refs, allowed)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"topology.kubernetes.io/zone": "us-central1-a",
		"ray.io/accelerator-domain":   "abc.0",
	}, labels)

	_, err = ResolveNodeLabels(map[string]string{"topology.kubernetes.io/zone": "us-central1-a"}, refs, allowed)
	require.ErrorIs(t, err, ErrMissingNodeLabel)
	require.ErrorContains(t, err, `node lacks label "nvidia.com/gpu.clique"`)

	_, err = ResolveNodeLabels(nil, refs, allowed)
	require.ErrorIs(t, err, ErrMissingNodeLabel)
	require.ErrorContains(t, err, `node lacks label "topology.kubernetes.io/zone"; node lacks label "nvidia.com/gpu.clique"`)

	_, err = ResolveNodeLabels(nodeLabels, refs, sets.New("topology.kubernetes.io/zone"))
	require.NotErrorIs(t, err, ErrMissingNodeLabel)
	require.ErrorContains(t, err, `node label "nvidia.com/gpu.clique" is not in the operator's allowedNodeLabels`)

	// Mixed missing allowlisted label + non-allowlisted label must not match ErrMissingNodeLabel,
	// since re-reading the Node can never satisfy the disallowed labelRef.
	_, err = ResolveNodeLabels(nil, refs, sets.New("topology.kubernetes.io/zone"))
	require.NotErrorIs(t, err, ErrMissingNodeLabel)
	require.ErrorContains(t, err, `node lacks label "topology.kubernetes.io/zone"`)
	require.ErrorContains(t, err, `node label "nvidia.com/gpu.clique" is not in the operator's allowedNodeLabels`)

	_, err = ResolveNodeLabels(nil, []rayv1.LabelRef{
		{ValueFrom: rayv1.LabelRefSource{NodeRef: rayv1.NodeFieldRef{FieldPath: "spec.providerID"}}},
		refs[0],
	}, allowed)
	require.NotErrorIs(t, err, ErrMissingNodeLabel)
	require.ErrorContains(t, err, "only metadata.labels['<key>'] is supported")
	require.ErrorContains(t, err, `node lacks label "topology.kubernetes.io/zone"`)
}

type fakeTestManager struct {
	manager.Manager
	cli        client.Client
	cfg        *rest.Config
	httpClient *http.Client
}

func (m *fakeTestManager) GetClient() client.Client    { return m.cli }
func (m *fakeTestManager) GetConfig() *rest.Config     { return m.cfg }
func (m *fakeTestManager) GetHTTPClient() *http.Client { return m.httpClient }

func newHeadPodForTest(cluster *rayv1.RayCluster, name, podIP string, phase corev1.PodPhase, controlled bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cluster.Namespace,
			Labels: map[string]string{
				RayClusterLabelKey:  cluster.Name,
				RayNodeTypeLabelKey: string(rayv1.HeadNode),
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "ray-head"},
			},
		},
		Status: corev1.PodStatus{
			Phase: phase,
			PodIP: podIP,
		},
	}
	if controlled {
		pod.OwnerReferences = []metav1.OwnerReference{
			*metav1.NewControllerRef(cluster, rayv1.SchemeGroupVersion.WithKind("RayCluster")),
		}
	}
	return pod
}

func TestResolveOwnedHeadPod(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, rayv1.AddToScheme(scheme))

	cluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
			UID:       "cluster-uid-1",
		},
	}
	otherCluster := &rayv1.RayCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-cluster",
			Namespace: "default",
			UID:       "cluster-uid-other",
		},
	}

	tests := []struct {
		cluster *rayv1.RayCluster
		name    string
		wantPod string
		wantErr string
		pods    []client.Object
	}{
		{
			name:    "single running owned head pod succeeds",
			cluster: cluster,
			pods:    []client.Object{newHeadPodForTest(cluster, "head-owned", "10.0.0.5", corev1.PodRunning, true)},
			wantPod: "head-owned",
		},
		{
			name:    "ignores unowned pod when owned head pod exists",
			cluster: cluster,
			pods: []client.Object{
				newHeadPodForTest(cluster, "head-unowned", "10.0.0.99", corev1.PodRunning, false),
				newHeadPodForTest(otherCluster, "head-other-owner", "10.0.0.98", corev1.PodRunning, true),
				newHeadPodForTest(cluster, "head-owned", "10.0.0.5", corev1.PodRunning, true),
			},
			wantPod: "head-owned",
		},
		{
			name:    "unowned pod alone returns error",
			cluster: cluster,
			pods:    []client.Object{newHeadPodForTest(cluster, "head-unowned", "10.0.0.99", corev1.PodRunning, false)},
			wantErr: "unable to find head pod controlled by RayCluster",
		},
		{
			name:    "nil cluster returns error",
			cluster: nil,
			wantErr: "rayCluster is nil",
		},
		{
			name: "empty UID returns error",
			cluster: &rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{Name: "test-cluster", Namespace: "default"},
			},
			wantErr: "has empty UID",
		},
		{
			name:    "zero owned pods returns error",
			cluster: cluster,
			wantErr: "unable to find head pod controlled by RayCluster",
		},
		{
			name:    "multiple owned pods returns error",
			cluster: cluster,
			pods: []client.Object{
				newHeadPodForTest(cluster, "head-1", "10.0.0.5", corev1.PodRunning, true),
				newHeadPodForTest(cluster, "head-2", "10.0.0.6", corev1.PodRunning, true),
			},
			wantErr: "found 2 head pods controlled by RayCluster",
		},
		{
			name:    "pending pod returns error",
			cluster: cluster,
			pods:    []client.Object{newHeadPodForTest(cluster, "head-pending", "10.0.0.5", corev1.PodPending, true)},
			wantErr: `is in phase "Pending", expected "Running"`,
		},
		{
			name:    "failed pod returns error",
			cluster: cluster,
			pods:    []client.Object{newHeadPodForTest(cluster, "head-failed", "10.0.0.5", corev1.PodFailed, true)},
			wantErr: `is in phase "Failed", expected "Running"`,
		},
		{
			name:    "succeeded pod returns error",
			cluster: cluster,
			pods:    []client.Object{newHeadPodForTest(cluster, "head-succeeded", "10.0.0.5", corev1.PodSucceeded, true)},
			wantErr: `is in phase "Succeeded", expected "Running"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cli := clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(tt.pods...).Build()
			got, err := ResolveOwnedHeadPod(context.Background(), cli, tt.cluster)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, tt.wantPod, got.Name)
		})
	}
}

func TestResolveHeadPodDashboardPort(t *testing.T) {
	tests := []struct {
		cluster *rayv1.RayCluster
		pod     *corev1.Pod
		name    string
		want    int32
	}{
		{
			name: "rayStartParams dashboard-port takes precedence",
			cluster: &rayv1.RayCluster{
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						RayStartParams: map[string]string{"dashboard-port": "9265"},
					},
				},
			},
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Ports: []corev1.ContainerPort{{Name: DashboardPortName, ContainerPort: 8365}}},
					},
				},
			},
			want: 9265,
		},
		{
			name: "invalid rayStartParams falls back to container port",
			cluster: &rayv1.RayCluster{
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						RayStartParams: map[string]string{"dashboard-port": "not-a-port"},
					},
				},
			},
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Ports: []corev1.ContainerPort{{Name: DashboardPortName, ContainerPort: 8365}}},
					},
				},
			},
			want: 8365,
		},
		{
			name: "out-of-range rayStartParams falls back to container port",
			cluster: &rayv1.RayCluster{
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						RayStartParams: map[string]string{"dashboard-port": "70000"},
					},
				},
			},
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Ports: []corev1.ContainerPort{{Name: DashboardPortName, ContainerPort: 8365}}},
					},
				},
			},
			want: 8365,
		},
		{
			name:    "container port used when rayStartParams unset",
			cluster: &rayv1.RayCluster{},
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Ports: []corev1.ContainerPort{{Name: DashboardPortName, ContainerPort: 8465}}},
					},
				},
			},
			want: 8465,
		},
		{
			name:    "falls back to default dashboard port",
			cluster: &rayv1.RayCluster{},
			pod:     &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head"}}}},
			want:    DefaultDashboardPort,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ResolveHeadPodDashboardPort(tt.pod, tt.cluster))
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestGetRayDashboardClientFunc(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, rayv1.AddToScheme(scheme))

	t.Run("direct mode uses owned head pod IP and ignores url argument", func(t *testing.T) {
		var targetHits atomic.Int32
		var gotAuth atomic.Value
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			targetHits.Add(1)
			gotAuth.Store(r.Header.Get("x-ray-authorization"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"RUNNING"}`))
		}))
		defer srv.Close()

		parsed, err := url.Parse(srv.URL)
		require.NoError(t, err)
		host, portStr, err := net.SplitHostPort(parsed.Host)
		require.NoError(t, err)

		var unusedHits atomic.Int32
		unusedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			unusedHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer unusedSrv.Close()
		unusedURL, err := url.Parse(unusedSrv.URL)
		require.NoError(t, err)

		cluster := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "my-cluster", Namespace: "ns1", UID: "uid-1"},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					RayStartParams: map[string]string{"dashboard-port": portStr},
				},
				AuthOptions: &rayv1.AuthOptions{Mode: rayv1.AuthModeToken},
			},
		}
		pod := newHeadPodForTest(cluster, "my-cluster-head-abc", host, corev1.PodRunning, true)
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: CheckName(cluster.Name), Namespace: cluster.Namespace},
			Data:       map[string][]byte{RAY_AUTH_TOKEN_SECRET_KEY: []byte("secret-token")},
		}

		mgr := &fakeTestManager{
			cli: clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(pod, secret).Build(),
		}
		factory := GetRayDashboardClientFunc(context.Background(), mgr, false)
		c, err := factory(cluster, unusedURL.Host)
		require.NoError(t, err)

		info, err := c.GetJobInfo(context.Background(), "j1")
		require.NoError(t, err)
		assert.Equal(t, rayv1.JobStatusRunning, info.JobStatus)
		assert.Equal(t, int32(1), targetHits.Load())
		assert.Equal(t, int32(0), unusedHits.Load())
		assert.Equal(t, "Bearer secret-token", gotAuth.Load())
	})

	t.Run("direct mode formats IPv6 and unmaps IPv4-mapped IPv6 and rejects invalid PodIP", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			podIP   string
			wantURL string
			wantErr string
		}{
			{name: "IPv6", podIP: "fd00::1", wantURL: "http://[fd00::1]:8265/api/jobs/j1"},
			{name: "IPv4-mapped IPv6", podIP: "::ffff:10.0.0.2", wantURL: "http://10.0.0.2:8265/api/jobs/j1"},
			{name: "empty PodIP", podIP: "", wantErr: "empty PodIP"},
			{name: "invalid PodIP", podIP: "not-an-ip", wantErr: "invalid PodIP"},
			{name: "zoned IPv6 PodIP", podIP: "fe80::1%eth0", wantErr: "invalid PodIP"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cluster := &rayv1.RayCluster{
					ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns1", UID: "uid-1"},
				}
				pod := newHeadPodForTest(cluster, "c-head", tc.podIP, corev1.PodRunning, true)
				mgr := &fakeTestManager{
					cli: clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build(),
				}
				factory := GetRayDashboardClientFunc(context.Background(), mgr, false)
				c, err := factory(cluster, "ignored:8265")
				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					return
				}
				require.NoError(t, err)
				var capturedURL string
				origTransport := http.DefaultTransport
				http.DefaultTransport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
					capturedURL = req.URL.String()
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       ioNopCloserString(`{"job_id":"j1","status":"RUNNING"}`),
						Header:     make(http.Header),
					}, nil
				})
				defer func() { http.DefaultTransport = origTransport }()

				info, err := c.GetJobInfo(context.Background(), "j1")
				require.NoError(t, err)
				assert.Equal(t, rayv1.JobStatusRunning, info.JobStatus)
				assert.Equal(t, tc.wantURL, capturedURL)
			})
		}
	})

	t.Run("proxy mode uses pods/proxy with manager transport", func(t *testing.T) {
		cluster := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "my-cluster", Namespace: "ns1", UID: "uid-1"},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					RayStartParams: map[string]string{"dashboard-port": "8365"},
				},
			},
			Status: rayv1.RayClusterStatus{
				Head: rayv1.HeadInfo{ServiceName: "stale-service-name"},
			},
		}
		pod := newHeadPodForTest(cluster, "my-cluster-head-xyz", "10.0.0.7", corev1.PodRunning, true)
		var capturedPath string
		var transportCalled atomic.Bool
		mgr := &fakeTestManager{
			cli: clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build(),
			cfg: &rest.Config{Host: "https://apiserver.local:6443/"},
			httpClient: &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					transportCalled.Store(true)
					capturedPath = req.URL.String()
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       ioNopCloserString(`{"job_id":"j1","status":"SUCCEEDED"}`),
						Header:     make(http.Header),
					}, nil
				}),
			},
		}

		factory := GetRayDashboardClientFunc(context.Background(), mgr, true)
		c, err := factory(cluster, "ignored:8265")
		require.NoError(t, err)

		info, err := c.GetJobInfo(context.Background(), "j1")
		require.NoError(t, err)
		assert.True(t, transportCalled.Load())
		assert.Equal(t, rayv1.JobStatusSucceeded, info.JobStatus)
		assert.Equal(t, "https://apiserver.local:6443/api/v1/namespaces/ns1/pods/my-cluster-head-xyz:8365/proxy/api/jobs/j1", capturedPath)
	})

	t.Run("nil manager works in direct mode and errors in proxy mode", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"job_id":"j1","status":"RUNNING"}`))
		}))
		defer srv.Close()
		parsed, err := url.Parse(srv.URL)
		require.NoError(t, err)

		directFactory := GetRayDashboardClientFunc(context.Background(), nil, false)
		c, err := directFactory(&rayv1.RayCluster{}, parsed.Host)
		require.NoError(t, err)
		info, err := c.GetJobInfo(context.Background(), "j1")
		require.NoError(t, err)
		assert.Equal(t, rayv1.JobStatusRunning, info.JobStatus)

		proxyFactory := GetRayDashboardClientFunc(context.Background(), nil, true)
		_, err = proxyFactory(&rayv1.RayCluster{}, parsed.Host)
		require.ErrorContains(t, err, "manager is required")

		authCluster := &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "auth-c", Namespace: "ns1"},
			Spec:       rayv1.RayClusterSpec{AuthOptions: &rayv1.AuthOptions{Mode: rayv1.AuthModeToken}},
		}
		_, err = directFactory(authCluster, parsed.Host)
		require.ErrorContains(t, err, "manager is required to get auth secret")
	})

	t.Run("redirects are rejected on GetJobInfo and SubmitJobReq", func(t *testing.T) {
		for _, status := range []int{
			http.StatusMovedPermanently,
			http.StatusFound,
			http.StatusTemporaryRedirect,
			http.StatusPermanentRedirect,
		} {
			t.Run(http.StatusText(status), func(t *testing.T) {
				var targetHits atomic.Int32
				target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					targetHits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"job_id":"j1","status":"SUCCEEDED"}`))
				}))
				defer target.Close()

				redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, target.URL+"/redirected", status)
				}))
				defer redir.Close()

				parsed, err := url.Parse(redir.URL)
				require.NoError(t, err)
				host, portStr, err := net.SplitHostPort(parsed.Host)
				require.NoError(t, err)

				cluster := &rayv1.RayCluster{
					ObjectMeta: metav1.ObjectMeta{Name: "redir-c", Namespace: "ns1", UID: "uid-r"},
					Spec: rayv1.RayClusterSpec{
						HeadGroupSpec: rayv1.HeadGroupSpec{
							RayStartParams: map[string]string{"dashboard-port": portStr},
						},
					},
				}
				pod := newHeadPodForTest(cluster, "redir-c-head", host, corev1.PodRunning, true)
				mgr := &fakeTestManager{
					cli: clientFake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build(),
				}
				factory := GetRayDashboardClientFunc(context.Background(), mgr, false)
				c, err := factory(cluster, "ignored:8265")
				require.NoError(t, err)

				_, err = c.GetJobInfo(context.Background(), "j1")
				require.ErrorContains(t, err, "HTTP redirects are not allowed")

				_, err = c.SubmitJobReq(context.Background(), nil)
				require.ErrorContains(t, err, "HTTP redirects are not allowed")
				assert.Equal(t, int32(0), targetHits.Load())
			})
		}
	})
}

func ioNopCloserString(s string) *readCloserString {
	return &readCloserString{Reader: strings.NewReader(s)}
}

type readCloserString struct{ *strings.Reader }

func (*readCloserString) Close() error { return nil }

func TestRayHttpProxyClientNilClient(t *testing.T) {
	c := &RayHttpProxyClient{httpProxyURL: "http://127.0.0.1:8000/"}
	require.ErrorContains(t, c.CheckProxyActorHealth(context.Background()), "http client is nil")
}

func TestGetRayHttpProxyClientFunc(t *testing.T) {
	t.Run("direct mode IPv4 succeeds", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "/"+RayServeProxyHealthPath, r.URL.Path)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		parsed, err := url.Parse(srv.URL)
		require.NoError(t, err)
		host, portStr, err := net.SplitHostPort(parsed.Host)
		require.NoError(t, err)
		port, err := strconv.Atoi(portStr)
		require.NoError(t, err)

		factory := GetRayHttpProxyClientFunc(nil, false)
		c := factory(host, "ns1", "head-pod", port)
		require.NoError(t, c.CheckProxyActorHealth(context.Background()))
	})

	t.Run("direct mode formats IPv6 and rejects empty or invalid hostIp and port", func(t *testing.T) {
		factory := GetRayHttpProxyClientFunc(nil, false)
		ipv6Client := factory("fd00::1", "ns1", "head-pod", 8000).(*RayHttpProxyClient)
		assert.Equal(t, "http://[fd00::1]:8000/", ipv6Client.httpProxyURL)

		mappedClient := factory("::ffff:10.0.0.3", "ns1", "head-pod", 8000).(*RayHttpProxyClient)
		assert.Equal(t, "http://10.0.0.3:8000/", mappedClient.httpProxyURL)

		for _, tc := range []struct {
			host string
			port int
		}{
			{host: "", port: 8000},
			{host: "not-an-ip", port: 8000},
			{host: "fe80::1%eth0", port: 8000},
			{host: "10.0.0.3", port: 0},
			{host: "10.0.0.3", port: 70000},
		} {
			c := factory(tc.host, "ns1", "head-pod", tc.port)
			err := c.CheckProxyActorHealth(context.Background())
			require.ErrorContains(t, err, "empty httpProxyURL")
		}
	})

	t.Run("proxy mode hits pods/proxy health endpoint", func(t *testing.T) {
		var capturedURL string
		mgr := &fakeTestManager{
			cfg: &rest.Config{Host: "https://apiserver.local:6443/"},
			httpClient: &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					capturedURL = req.URL.String()
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       http.NoBody,
						Header:     make(http.Header),
					}, nil
				}),
			},
		}
		factory := GetRayHttpProxyClientFunc(mgr, true)
		c := factory("10.0.0.3", "ns1", "head-pod", 8000)
		require.NoError(t, c.CheckProxyActorHealth(context.Background()))
		assert.Equal(t, "https://apiserver.local:6443/api/v1/namespaces/ns1/pods/head-pod:8000/proxy/"+RayServeProxyHealthPath, capturedURL)
	})

	t.Run("proxy mode with nil manager fails cleanly", func(t *testing.T) {
		factory := GetRayHttpProxyClientFunc(nil, true)
		c := factory("10.0.0.3", "ns1", "head-pod", 8000)
		require.ErrorContains(t, c.CheckProxyActorHealth(context.Background()), "empty httpProxyURL")
	})

	t.Run("redirects are rejected by factory client and InitClient", func(t *testing.T) {
		for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect} {
			t.Run(http.StatusText(status), func(t *testing.T) {
				var targetHits atomic.Int32
				target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					targetHits.Add(1)
					w.WriteHeader(http.StatusOK)
				}))
				defer target.Close()

				redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, target.URL+"/redirected", status)
				}))
				defer redir.Close()

				parsed, err := url.Parse(redir.URL)
				require.NoError(t, err)
				host, portStr, err := net.SplitHostPort(parsed.Host)
				require.NoError(t, err)
				port, err := strconv.Atoi(portStr)
				require.NoError(t, err)

				factory := GetRayHttpProxyClientFunc(nil, false)
				c := factory(host, "ns1", "head-pod", port)
				require.ErrorContains(t, c.CheckProxyActorHealth(context.Background()), "HTTP redirects are not allowed")

				initClient := &RayHttpProxyClient{httpProxyURL: redir.URL + "/"}
				initClient.InitClient()
				require.ErrorContains(t, initClient.CheckProxyActorHealth(context.Background()), "HTTP redirects are not allowed")
				assert.Equal(t, int32(0), targetHits.Load())
			})
		}
	})
}
