package managercache

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
)

func TestK8sControllerRuntimeCacheSelectors_StripsNodeManagedFieldsAndAnnotations(t *testing.T) {
	selectors, err := K8sControllerRuntimeCacheSelectors()
	require.NoError(t, err)

	var nodeByObject cache.ByObject
	var found bool
	for obj, byObj := range selectors {
		if _, ok := obj.(*corev1.Node); ok {
			nodeByObject = byObj
			found = true
			break
		}
	}
	require.True(t, found, "expected ByObject entry for *corev1.Node")
	require.NotNil(t, nodeByObject.Transform)

	nodeMeta := &metav1.PartialObjectMetadata{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "node-1",
			Labels:      map[string]string{"topology.kubernetes.io/zone": "us-central1-a"},
			Annotations: map[string]string{"csi.volume.kubernetes.io/nodeid": `{"pd.csi.storage.gke.io":"node-1"}`},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate},
			},
		},
	}
	transformed, err := nodeByObject.Transform(nodeMeta)
	require.NoError(t, err)
	transformedMeta, ok := transformed.(*metav1.PartialObjectMetadata)
	require.True(t, ok)
	assert.Nil(t, transformedMeta.ManagedFields)
	assert.Nil(t, transformedMeta.Annotations)
	assert.Equal(t, "us-central1-a", transformedMeta.Labels["topology.kubernetes.io/zone"])
}

func TestK8sControllerRuntimeCacheSelectors_PodSelectorAndTransform(t *testing.T) {
	selectors, err := K8sControllerRuntimeCacheSelectors()
	require.NoError(t, err)

	var podByObject cache.ByObject
	var found bool
	for obj, byObj := range selectors {
		if _, ok := obj.(*corev1.Pod); ok {
			podByObject = byObj
			found = true
			break
		}
	}
	require.True(t, found, "expected ByObject entry for *corev1.Pod")
	require.NotNil(t, podByObject.Label, "expected Label selector to be preserved on *corev1.Pod")
	require.NotNil(t, podByObject.Transform, "expected Transform to be attached on *corev1.Pod")

	assert.True(t, podByObject.Label.Matches(labels.Set{utils.RayNodeTypeLabelKey: string(rayv1.HeadNode)}))
	assert.True(t, podByObject.Label.Matches(labels.Set{utils.RayNodeTypeLabelKey: string(rayv1.WorkerNode)}))
	assert.True(t, podByObject.Label.Matches(labels.Set{utils.RayNodeTypeLabelKey: string(rayv1.RedisCleanupNode)}))
	assert.False(t, podByObject.Label.Matches(labels.Set{utils.RayNodeTypeLabelKey: "unrelated"}))
	assert.False(t, podByObject.Label.Matches(labels.Set{}))
}

func TestTransformCachedPod_NonPodAndNilSafety(t *testing.T) {
	t.Run("nil interface", func(t *testing.T) {
		out, err := transformCachedPod(nil)
		require.NoError(t, err)
		assert.Nil(t, out)
	})

	t.Run("typed nil *corev1.Pod", func(t *testing.T) {
		var nilPod *corev1.Pod
		out, err := transformCachedPod(nilPod)
		require.NoError(t, err)
		assert.Nil(t, out)
	})

	t.Run("non-Pod object returned unchanged", func(t *testing.T) {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}}
		out, err := transformCachedPod(node)
		require.NoError(t, err)
		assert.Same(t, node, out)
	})
}

func TestTransformCachedPod_HeadAndNonWorkerPodsPreserved(t *testing.T) {
	largeVal := strings.Repeat("x", maxCachedWorkerEnvValueBytes+500)

	cases := []struct {
		name   string
		labels map[string]string
	}{
		{
			name:   "head pod",
			labels: map[string]string{utils.RayNodeTypeLabelKey: string(rayv1.HeadNode)},
		},
		{
			name:   "redis cleanup pod",
			labels: map[string]string{utils.RayNodeTypeLabelKey: string(rayv1.RedisCleanupNode)},
		},
		{
			name:   "pod without labels",
			labels: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "head-pod",
					Labels:      tc.labels,
					Annotations: map[string]string{"ray.io/kuberay-version": "nightly"},
					ManagedFields: []metav1.ManagedFieldsEntry{
						{Manager: "kuberay-operator", Operation: metav1.ManagedFieldsOperationUpdate},
					},
				},
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{
							Name: "init",
							Env: []corev1.EnvVar{
								{Name: "LARGE_ENV", Value: largeVal},
								{Name: "SHORT_ENV", Value: "ok"},
							},
						},
					},
					Containers: []corev1.Container{
						{
							Name: "ray-head",
							Env: []corev1.EnvVar{
								{Name: "LARGE_ENV", Value: largeVal},
								{Name: "ANOTHER_LARGE_ENV", Value: largeVal},
							},
						},
					},
				},
			}

			out, err := transformCachedPod(pod)
			require.NoError(t, err)
			got, ok := out.(*corev1.Pod)
			require.True(t, ok)

			assert.Nil(t, got.ManagedFields)
			assert.Equal(t, "nightly", got.Annotations["ray.io/kuberay-version"])
			assert.Len(t, got.Spec.InitContainers[0].Env, 2)
			assert.Len(t, got.Spec.Containers[0].Env, 2)
			assert.Equal(t, largeVal, got.Spec.Containers[0].Env[0].Value)
		})
	}
}

func TestTransformCachedPod_WorkerPodTrimsContainersAndInitContainers(t *testing.T) {
	exactBoundaryVal := strings.Repeat("a", maxCachedWorkerEnvValueBytes)
	overBoundaryVal := strings.Repeat("b", maxCachedWorkerEnvValueBytes+1)
	largeNodeLabelsVal := strings.Repeat("l", maxCachedWorkerEnvValueBytes+200)

	probe := &corev1.Probe{InitialDelaySeconds: 10}
	affinity := &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{},
	}
	tolerations := []corev1.Toleration{{Key: "cloud.google.com/gke-tpu", Operator: corev1.TolerationOpExists}}
	volumes := []corev1.Volume{{Name: "dshm"}}
	volumeMounts := []corev1.VolumeMount{{Name: "dshm", MountPath: "/dev/shm"}}

	workerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "worker-0",
			Namespace: "default",
			Labels: map[string]string{
				utils.RayNodeTypeLabelKey:  string(rayv1.WorkerNode),
				utils.RayNodeGroupLabelKey: "tpu-group",
			},
			Annotations: map[string]string{
				utils.RayNodeLabelsAnnotationKey: `{"zone":"us-central1-a"}`,
			},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kuberay-operator", Operation: metav1.ManagedFieldsOperationApply},
			},
		},
		Spec: corev1.PodSpec{
			NodeName:    "node-1",
			Volumes:     volumes,
			Affinity:    affinity,
			Tolerations: tolerations,
			InitContainers: []corev1.Container{
				{
					Name:         "wait-gcs-ready",
					Image:        "rayproject/ray:latest",
					Command:      []string{"/bin/sh", "-c"},
					Args:         []string{"ray health-check"},
					VolumeMounts: volumeMounts,
					Env: []corev1.EnvVar{
						{Name: "KEEP_SHORT", Value: "ok"},
						{Name: "KEEP_EXACT_1024", Value: exactBoundaryVal},
						{Name: "DROP_OVER_1024", Value: overBoundaryVal},
						{Name: utils.RAY_NODE_LABELS_JSON, Value: largeNodeLabelsVal},
					},
				},
				{
					Name: "all-dropped-init",
					Env: []corev1.EnvVar{
						{Name: "DROP_ONLY_LARGE", Value: overBoundaryVal},
					},
				},
			},
			Containers: []corev1.Container{
				{
					Name:           "ray-worker",
					Image:          "rayproject/ray:latest",
					Command:        []string{"/bin/bash", "-c"},
					Args:           []string{"ray start"},
					VolumeMounts:   volumeMounts,
					LivenessProbe:  probe,
					ReadinessProbe: probe,
					Env: []corev1.EnvVar{
						{Name: "RAY_IP", Value: "10.0.0.1"},
						{Name: "KEEP_EXACT_1024", Value: exactBoundaryVal},
						{Name: "DROP_OVER_1024", Value: overBoundaryVal},
						{
							Name: utils.RAY_NODE_LABELS_JSON,
							ValueFrom: &corev1.EnvVarSource{
								FieldRef: &corev1.ObjectFieldSelector{
									FieldPath: "metadata.annotations['ray.io/node-labels']",
								},
							},
						},
					},
				},
				{
					Name: "sidecar-no-drops",
					Env: []corev1.EnvVar{
						{Name: "SIMPLE", Value: "1"},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.0.0.2",
			InitContainerStatuses: []corev1.ContainerStatus{
				{Name: "wait-gcs-ready", Ready: true},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "ray-worker", Ready: true},
			},
		},
	}

	out, err := transformCachedPod(workerPod)
	require.NoError(t, err)
	got, ok := out.(*corev1.Pod)
	require.True(t, ok)

	assert.Nil(t, got.ManagedFields)

	// Verify InitContainers Env trimming.
	assert.Equal(t, []corev1.EnvVar{
		{Name: "KEEP_SHORT", Value: "ok"},
		{Name: "KEEP_EXACT_1024", Value: exactBoundaryVal},
		{Name: utils.RAY_NODE_LABELS_JSON, Value: largeNodeLabelsVal},
	}, got.Spec.InitContainers[0].Env)
	assert.Nil(t, got.Spec.InitContainers[1].Env)

	// Verify Containers Env trimming.
	assert.Equal(t, []corev1.EnvVar{
		{Name: "RAY_IP", Value: "10.0.0.1"},
		{Name: "KEEP_EXACT_1024", Value: exactBoundaryVal},
		{
			Name: utils.RAY_NODE_LABELS_JSON,
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{
					FieldPath: "metadata.annotations['ray.io/node-labels']",
				},
			},
		},
	}, got.Spec.Containers[0].Env)
	assert.Equal(t, []corev1.EnvVar{{Name: "SIMPLE", Value: "1"}}, got.Spec.Containers[1].Env)

	// Verify all other Pod fields remain intact.
	assert.Equal(t, "node-1", got.Spec.NodeName)
	assert.Equal(t, volumes, got.Spec.Volumes)
	assert.Equal(t, affinity, got.Spec.Affinity)
	assert.Equal(t, tolerations, got.Spec.Tolerations)
	assert.Equal(t, []string{"/bin/sh", "-c"}, got.Spec.InitContainers[0].Command)
	assert.Equal(t, []string{"ray health-check"}, got.Spec.InitContainers[0].Args)
	assert.Equal(t, volumeMounts, got.Spec.InitContainers[0].VolumeMounts)
	assert.Equal(t, []string{"/bin/bash", "-c"}, got.Spec.Containers[0].Command)
	assert.Equal(t, []string{"ray start"}, got.Spec.Containers[0].Args)
	assert.Equal(t, volumeMounts, got.Spec.Containers[0].VolumeMounts)
	assert.Equal(t, probe, got.Spec.Containers[0].LivenessProbe)
	assert.Equal(t, probe, got.Spec.Containers[0].ReadinessProbe)
	assert.Equal(t, "10.0.0.2", got.Status.PodIP)
	assert.Equal(t, []corev1.ContainerStatus{{Name: "wait-gcs-ready", Ready: true}}, got.Status.InitContainerStatuses)
	assert.JSONEq(t, `{"zone":"us-central1-a"}`, got.Annotations[utils.RayNodeLabelsAnnotationKey])
}

func TestEventForwarderCacheByObject(t *testing.T) {
	expectedNamespaces := map[string]cache.Config{
		metav1.NamespaceDefault: {},
		metav1.NamespaceSystem:  {},
	}

	t.Run("empty types allows all types server-side", func(t *testing.T) {
		byObject := EventForwarderCacheByObject(nil)
		require.NotNil(t, byObject.Field)
		assert.True(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Node", "type": "Warning"}))
		assert.True(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Node", "type": "Normal"}))
		assert.False(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Pod", "type": "Warning"}))
		assert.Equal(t, expectedNamespaces, byObject.Namespaces)
	})

	t.Run("single type adds type to server-side field selector", func(t *testing.T) {
		byObject := EventForwarderCacheByObject([]string{"Warning"})
		require.NotNil(t, byObject.Field)
		assert.True(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Node", "type": "Warning"}))
		assert.False(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Node", "type": "Normal"}))
		assert.False(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Pod", "type": "Warning"}))
		assert.Equal(t, expectedNamespaces, byObject.Namespaces)
	})

	t.Run("multiple types leaves type filtering to client-side", func(t *testing.T) {
		byObject := EventForwarderCacheByObject([]string{"Warning", "Normal"})
		require.NotNil(t, byObject.Field)
		assert.True(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Node", "type": "Warning"}))
		assert.True(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Node", "type": "Normal"}))
		assert.False(t, byObject.Field.Matches(fields.Set{"involvedObject.kind": "Pod", "type": "Warning"}))
		assert.Equal(t, expectedNamespaces, byObject.Namespaces)
	})
}
