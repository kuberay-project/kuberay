package utils

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

func TestInconsistentRayClusterStatus(t *testing.T) {
	newScheme := runtime.NewScheme()
	_ = rayv1.AddToScheme(newScheme)

	// Mock data
	timeNow := metav1.Now()
	oldStatus := rayv1.RayClusterStatus{
		State:                   rayv1.Ready,
		ReadyWorkerReplicas:     1,
		AvailableWorkerReplicas: 1,
		DesiredWorkerReplicas:   1,
		MinWorkerReplicas:       1,
		MaxWorkerReplicas:       10,
		LastUpdateTime:          &timeNow,
		Endpoints: map[string]string{
			ClientPortName:    strconv.Itoa(DefaultClientPort),
			DashboardPortName: strconv.Itoa(DefaultDashboardPort),
			GcsServerPortName: strconv.Itoa(DefaultGcsServerPort),
			MetricsPortName:   strconv.Itoa(DefaultMetricsPort),
		},
		Head: rayv1.HeadInfo{
			PodIP:     "10.244.0.6",
			ServiceIP: "10.96.140.249",
		},
		ObservedGeneration: 1,
		Reason:             "test reason",
	}

	// `inconsistentRayClusterStatus` is used to check whether the old and new RayClusterStatus are inconsistent
	// by comparing different fields. If the only differences between the old and new status are the `LastUpdateTime`
	// and `ObservedGeneration` fields, the status update will not be triggered.
	testCases := []struct {
		modifyStatus func(*rayv1.RayClusterStatus)
		name         string
		expectResult bool
	}{
		{
			name: "State is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.State = rayv1.Suspended
			},
			expectResult: true,
		},
		{
			name: "Reason is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.Reason = "new reason"
			},
			expectResult: true,
		},
		{
			name: "ReadyWorkerReplicas is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.ReadyWorkerReplicas = oldStatus.ReadyWorkerReplicas + 1
			},
			expectResult: true,
		},
		{
			name: "AvailableWorkerReplicas is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.AvailableWorkerReplicas = oldStatus.AvailableWorkerReplicas + 1
			},
			expectResult: true,
		},
		{
			name: "DesiredWorkerReplicas is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.DesiredWorkerReplicas = oldStatus.DesiredWorkerReplicas + 1
			},
			expectResult: true,
		},
		{
			name: "MinWorkerReplicas is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.MinWorkerReplicas = oldStatus.MinWorkerReplicas + 1
			},
			expectResult: true,
		},
		{
			name: "MaxWorkerReplicas is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.MaxWorkerReplicas = oldStatus.MaxWorkerReplicas + 1
			},
			expectResult: true,
		},
		{
			name: "Endpoints is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.Endpoints["fakeEndpoint"] = "10009"
			},
			expectResult: true,
		},
		{
			name: "Head.PodIP is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.Head.PodIP = "test head pod ip"
			},
			expectResult: true,
		},
		{
			name: "RayClusterReplicaFailure is updated, expect result to be true",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				meta.SetStatusCondition(&newStatus.Conditions, metav1.Condition{Type: string(rayv1.RayClusterReplicaFailure), Status: metav1.ConditionTrue})
			},
			expectResult: true,
		},
		{
			name: "LastUpdateTime is updated, expect result to be false",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.LastUpdateTime = &metav1.Time{Time: timeNow.Add(time.Hour)}
			},
			expectResult: false,
		},
		{
			name: "ObservedGeneration is updated, expect result to be false",
			modifyStatus: func(newStatus *rayv1.RayClusterStatus) {
				newStatus.ObservedGeneration = oldStatus.ObservedGeneration + 1
			},
			expectResult: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			newStatus := oldStatus.DeepCopy()
			testCase.modifyStatus(newStatus)
			result := InconsistentRayClusterStatus(oldStatus, *newStatus)
			assert.Equal(t, testCase.expectResult, result)
		})
	}
}

func TestInconsistentRayServiceStatuses(t *testing.T) {
	oldStatus := rayv1.RayServiceStatuses{
		ActiveServiceStatus: rayv1.RayServiceStatus{
			RayClusterName: "new-cluster",
			Applications: map[string]rayv1.AppStatus{
				DefaultServeAppName: {
					Status:  rayv1.ApplicationStatusEnum.RUNNING,
					Message: "OK",
					Deployments: map[string]rayv1.ServeDeploymentStatus{
						"serve-1": {
							Status:  rayv1.DeploymentStatusEnum.UNHEALTHY,
							Message: "error",
						},
					},
				},
			},
		},
		PendingServiceStatus: rayv1.RayServiceStatus{
			RayClusterName: "old-cluster",
			Applications: map[string]rayv1.AppStatus{
				DefaultServeAppName: {
					Status:  rayv1.ApplicationStatusEnum.NOT_STARTED,
					Message: "application not started yet",
					Deployments: map[string]rayv1.ServeDeploymentStatus{
						"serve-1": {
							Status:  rayv1.DeploymentStatusEnum.HEALTHY,
							Message: "Serve is healthy",
						},
					},
				},
			},
		},
		ServiceStatus: rayv1.NotRunning,
	}

	// Test 1: Update ServiceStatus only.
	newStatus := oldStatus.DeepCopy()
	newStatus.ServiceStatus = rayv1.Running
	assert.True(t, InconsistentRayServiceStatuses(oldStatus, *newStatus))

	// Test 2: Test RayServiceStatus
	newStatus = oldStatus.DeepCopy()
	assert.False(t, InconsistentRayServiceStatuses(oldStatus, *newStatus))
}

func TestSortMultiHostReplicaStatuses(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	statuses := []rayv1.MultiHostReplicaStatus{
		{GroupName: "group-b", ReplicaIndex: 0, ReplicaName: "group-b-aaaaa", Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 4, StartTime: &t0},
		{GroupName: "group-a", ReplicaIndex: 2, ReplicaName: "group-a-ccccc", Phase: rayv1.MultiHostReplicaProvisioning, ExpectedHosts: 4, StartTime: &t0},
		{GroupName: "group-a", ReplicaIndex: 1, ReplicaName: "group-a-zzzzz", Phase: rayv1.MultiHostReplicaDeleting, ExpectedHosts: 4, StartTime: &t0},
		{GroupName: "group-a", ReplicaIndex: 1, ReplicaName: "group-a-aaaaa", Phase: rayv1.MultiHostReplicaActive, ExpectedHosts: 4, StartTime: &t0},
	}

	SortMultiHostReplicaStatuses(statuses)

	assert.Equal(t, []string{
		"group-a-aaaaa",
		"group-a-zzzzz",
		"group-a-ccccc",
		"group-b-aaaaa",
	}, []string{
		statuses[0].ReplicaName,
		statuses[1].ReplicaName,
		statuses[2].ReplicaName,
		statuses[3].ReplicaName,
	})
}

func TestInconsistentRayClusterStatus_MultiHostReplicaStatuses(t *testing.T) {
	utcTime := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	plusTwoLoc := time.FixedZone("UTC+2", 2*60*60)
	sameInstantDifferentLoc := utcTime.In(plusTwoLoc)

	tA := metav1.NewTime(utcTime)
	tB := metav1.NewTime(utcTime.Add(time.Minute))
	entryA := rayv1.MultiHostReplicaStatus{
		GroupName:     "group-a",
		ReplicaName:   "group-a-11111",
		ReplicaIndex:  0,
		Phase:         rayv1.MultiHostReplicaActive,
		ExpectedHosts: 4,
		StartTime:     &tA,
	}
	entryB := rayv1.MultiHostReplicaStatus{
		GroupName:     "group-b",
		ReplicaName:   "group-b-22222",
		ReplicaIndex:  1,
		Phase:         rayv1.MultiHostReplicaProvisioning,
		ExpectedHosts: 8,
		StartTime:     &tB,
	}

	t.Run("nil and empty slice are treated as equal", func(t *testing.T) {
		oldStatus := rayv1.RayClusterStatus{MultiHostReplicaStatuses: nil}
		newStatus := rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{}}
		assert.False(t, InconsistentRayClusterStatus(oldStatus, newStatus))
		assert.False(t, InconsistentRayClusterStatus(newStatus, oldStatus))
		assert.True(t, EqualMultiHostReplicaStatuses(nil, []rayv1.MultiHostReplicaStatus{}))
	})

	t.Run("same entries in different order are equal without mutating inputs", func(t *testing.T) {
		oldStatus := rayv1.RayClusterStatus{
			MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{entryB, entryA},
		}
		newStatus := rayv1.RayClusterStatus{
			MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{entryA, entryB},
		}

		assert.False(t, InconsistentRayClusterStatus(oldStatus, newStatus))
		assert.True(t, EqualMultiHostReplicaStatuses(oldStatus.MultiHostReplicaStatuses, newStatus.MultiHostReplicaStatuses))
		assert.Equal(t, "group-b-22222", oldStatus.MultiHostReplicaStatuses[0].ReplicaName)
		assert.Equal(t, "group-a-11111", oldStatus.MultiHostReplicaStatuses[1].ReplicaName)
		assert.Equal(t, "group-a-11111", newStatus.MultiHostReplicaStatuses[0].ReplicaName)
		assert.Equal(t, "group-b-22222", newStatus.MultiHostReplicaStatuses[1].ReplicaName)
	})

	t.Run("same StartTime instant with different timezone, monotonic reading, or sub-second precision is equal", func(t *testing.T) {
		now := time.Now().Truncate(time.Second)
		tDiffLoc := metav1.NewTime(sameInstantDifferentLoc)
		tUTC := metav1.NewTime(utcTime)
		oldEntry := entryA
		oldEntry.StartTime = &tDiffLoc
		newEntry := entryA
		newEntry.StartTime = &tUTC

		assert.False(t, InconsistentRayClusterStatus(
			rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{oldEntry}},
			rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{newEntry}},
		))

		tMonoA := metav1.NewTime(now)
		tMonoB := metav1.NewTime(now.UTC())
		monoA := entryA
		monoA.StartTime = &tMonoA
		monoB := entryA
		monoB.StartTime = &tMonoB
		assert.False(t, InconsistentRayClusterStatus(
			rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{monoA}},
			rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{monoB}},
		))

		// Sub-second differences must be ignored because metav1.Time JSON marshaling
		// truncates to RFC3339 1-second precision.
		tSubSec := metav1.NewTime(utcTime.Add(500 * time.Millisecond))
		subSecEntry := entryA
		subSecEntry.StartTime = &tSubSec
		assert.True(t, EqualMultiHostReplicaStatuses(
			[]rayv1.MultiHostReplicaStatus{entryA},
			[]rayv1.MultiHostReplicaStatus{subSecEntry},
		))
		assert.False(t, InconsistentRayClusterStatus(
			rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{entryA}},
			rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{subSecEntry}},
		))

		// Nil StartTime handling: nil == nil, nil != non-nil.
		nilA := entryA
		nilA.StartTime = nil
		nilB := entryA
		nilB.StartTime = nil
		assert.True(t, EqualMultiHostReplicaStatuses(
			[]rayv1.MultiHostReplicaStatus{nilA},
			[]rayv1.MultiHostReplicaStatus{nilB},
		))
		assert.False(t, EqualMultiHostReplicaStatuses(
			[]rayv1.MultiHostReplicaStatus{nilA},
			[]rayv1.MultiHostReplicaStatus{entryA},
		))
		assert.False(t, EqualMultiHostReplicaStatuses(
			[]rayv1.MultiHostReplicaStatus{entryA},
			[]rayv1.MultiHostReplicaStatus{nilA},
		))
	})

	t.Run("field and length differences are detected", func(t *testing.T) {
		base := rayv1.RayClusterStatus{
			MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{entryA},
		}

		diffGroup := entryA
		diffGroup.GroupName = "group-other"
		assert.True(t, InconsistentRayClusterStatus(base, rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{diffGroup}}))

		diffName := entryA
		diffName.ReplicaName = "group-a-99999"
		assert.True(t, InconsistentRayClusterStatus(base, rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{diffName}}))

		diffPhase := entryA
		diffPhase.Phase = rayv1.MultiHostReplicaDeleting
		assert.True(t, InconsistentRayClusterStatus(base, rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{diffPhase}}))

		diffHosts := entryA
		diffHosts.ExpectedHosts = 8
		assert.True(t, InconsistentRayClusterStatus(base, rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{diffHosts}}))

		diffIndex := entryA
		diffIndex.ReplicaIndex = 2
		assert.True(t, InconsistentRayClusterStatus(base, rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{diffIndex}}))

		tDiff := metav1.NewTime(utcTime.Add(time.Second))
		diffTime := entryA
		diffTime.StartTime = &tDiff
		assert.True(t, InconsistentRayClusterStatus(base, rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{diffTime}}))

		assert.True(t, InconsistentRayClusterStatus(base, rayv1.RayClusterStatus{MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{entryA, entryB}}))
	})
}

func TestSanitizeRayClusterStatusForEmbedding(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC))
	original := rayv1.RayClusterStatus{
		State:                   rayv1.Ready,
		Reason:                  "all pods ready",
		ReadyWorkerReplicas:     4,
		AvailableWorkerReplicas: 4,
		DesiredWorkerReplicas:   4,
		Endpoints:               map[string]string{"client": "10001"},
		Head: rayv1.HeadInfo{
			PodIP:     "10.0.0.1",
			ServiceIP: "10.0.0.2",
		},
		MultiHostReplicaStatuses: []rayv1.MultiHostReplicaStatus{
			{
				GroupName:     "tpu-group",
				ReplicaName:   "tpu-group-abcde",
				ReplicaIndex:  0,
				Phase:         rayv1.MultiHostReplicaActive,
				ExpectedHosts: 4,
				StartTime:     &t0,
			},
		},
	}

	sanitized := SanitizeRayClusterStatusForEmbedding(original)

	assert.Nil(t, sanitized.MultiHostReplicaStatuses)
	assert.Equal(t, original.State, sanitized.State)
	assert.Equal(t, original.Reason, sanitized.Reason)
	assert.Equal(t, original.ReadyWorkerReplicas, sanitized.ReadyWorkerReplicas)
	assert.Equal(t, original.AvailableWorkerReplicas, sanitized.AvailableWorkerReplicas)
	assert.Equal(t, original.DesiredWorkerReplicas, sanitized.DesiredWorkerReplicas)
	assert.Equal(t, original.Head, sanitized.Head)
	assert.Len(t, original.MultiHostReplicaStatuses, 1)

	// Verify deep copy isolation for reference fields.
	sanitized.Endpoints["client"] = "99999"
	assert.Equal(t, "10001", original.Endpoints["client"])
}
