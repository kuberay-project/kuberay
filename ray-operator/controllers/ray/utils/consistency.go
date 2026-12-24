package utils

import (
	"cmp"
	"reflect"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/pkg/features"
)

// SortMultiHostReplicaStatuses sorts multi-host replica statuses canonically by
// (GroupName, ReplicaIndex, ReplicaName).
func SortMultiHostReplicaStatuses(statuses []rayv1.MultiHostReplicaStatus) {
	slices.SortFunc(statuses, func(a, b rayv1.MultiHostReplicaStatus) int {
		return cmp.Or(
			cmp.Compare(a.GroupName, b.GroupName),
			cmp.Compare(a.ReplicaIndex, b.ReplicaIndex),
			cmp.Compare(a.ReplicaName, b.ReplicaName),
		)
	})
}

func equalMultiHostReplicaStartTime(a, b *metav1.Time) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	aCopy := a.Rfc3339Copy()
	bCopy := b.Rfc3339Copy()
	return aCopy.Equal(&bCopy)
}

func equalMultiHostReplicaStatus(a, b rayv1.MultiHostReplicaStatus) bool {
	return a.GroupName == b.GroupName &&
		a.ReplicaName == b.ReplicaName &&
		a.ReplicaIndex == b.ReplicaIndex &&
		a.Phase == b.Phase &&
		a.ExpectedHosts == b.ExpectedHosts &&
		equalMultiHostReplicaStartTime(a.StartTime, b.StartTime)
}

// EqualMultiHostReplicaStatuses reports whether a and b contain the same multi-host
// replica statuses regardless of slice ordering, nil vs empty slices, or sub-second /
// timezone differences in StartTime. Inputs are never mutated.
func EqualMultiHostReplicaStatuses(a, b []rayv1.MultiHostReplicaStatus) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	if len(a) != len(b) {
		return false
	}
	// Fast path: O(R) zero-allocation element-wise check when both slices are already
	// in the same (typically canonical) order.
	fastMatch := true
	for i := range a {
		if !equalMultiHostReplicaStatus(a[i], b[i]) {
			fastMatch = false
			break
		}
	}
	if fastMatch {
		return true
	}
	aSorted := slices.Clone(a)
	bSorted := slices.Clone(b)
	SortMultiHostReplicaStatuses(aSorted)
	SortMultiHostReplicaStatuses(bSorted)
	for i := range aSorted {
		if !equalMultiHostReplicaStatus(aSorted[i], bSorted[i]) {
			return false
		}
	}
	return true
}

// SanitizeRayClusterStatusForEmbedding returns a deep copy of status with internal
// multi-host replica status entries cleared for embedding in RayJob and RayService.
func SanitizeRayClusterStatusForEmbedding(status rayv1.RayClusterStatus) rayv1.RayClusterStatus {
	copied := status.DeepCopy()
	copied.MultiHostReplicaStatuses = nil
	return *copied
}

// Checks whether the old and new RayClusterStatus are inconsistent by comparing different fields. If the only
// differences between the old and new status are the `LastUpdateTime` and `ObservedGeneration` fields, the
// status update will not be triggered.
//
// TODO (kevin85421): The field `ObservedGeneration` is not being well-maintained at the moment. In the future,
// this field should be used to determine whether to update this CR or not.
func InconsistentRayClusterStatus(oldStatus rayv1.RayClusterStatus, newStatus rayv1.RayClusterStatus) bool {
	if oldStatus.State != newStatus.State || oldStatus.Reason != newStatus.Reason {
		return true
	}
	if oldStatus.ReadyWorkerReplicas != newStatus.ReadyWorkerReplicas ||
		oldStatus.AvailableWorkerReplicas != newStatus.AvailableWorkerReplicas ||
		oldStatus.DesiredWorkerReplicas != newStatus.DesiredWorkerReplicas ||
		oldStatus.MinWorkerReplicas != newStatus.MinWorkerReplicas ||
		oldStatus.MaxWorkerReplicas != newStatus.MaxWorkerReplicas {
		return true
	}
	if !reflect.DeepEqual(oldStatus.Endpoints, newStatus.Endpoints) || !reflect.DeepEqual(oldStatus.Head, newStatus.Head) {
		return true
	}
	if !reflect.DeepEqual(oldStatus.Conditions, newStatus.Conditions) {
		return true
	}
	if !EqualMultiHostReplicaStatuses(oldStatus.MultiHostReplicaStatuses, newStatus.MultiHostReplicaStatuses) {
		return true
	}
	return false
}

// Checks whether the old and new RayServiceStatus are inconsistent by comparing different fields.
// The RayClusterStatus field is only for observability in RayService CR, and changes to it will not trigger the status update.
func inconsistentRayServiceStatus(oldStatus rayv1.RayServiceStatus, newStatus rayv1.RayServiceStatus) bool {
	if oldStatus.RayClusterName != newStatus.RayClusterName {
		return true
	}

	if len(oldStatus.Applications) != len(newStatus.Applications) {
		return true
	}

	var ok bool
	for appName, newAppStatus := range newStatus.Applications {
		var oldAppStatus rayv1.AppStatus
		if oldAppStatus, ok = oldStatus.Applications[appName]; !ok {
			return true
		}

		if oldAppStatus.Status != newAppStatus.Status {
			return true
		} else if oldAppStatus.Message != newAppStatus.Message {
			return true
		}

		if len(oldAppStatus.Deployments) != len(newAppStatus.Deployments) {
			return true
		}

		for deploymentName, newDeploymentStatus := range newAppStatus.Deployments {
			var oldDeploymentStatus rayv1.ServeDeploymentStatus
			if oldDeploymentStatus, ok = oldAppStatus.Deployments[deploymentName]; !ok {
				return true
			}

			if oldDeploymentStatus.Status != newDeploymentStatus.Status {
				return true
			} else if oldDeploymentStatus.Message != newDeploymentStatus.Message {
				return true
			}
		}
	}

	if features.Enabled(features.RayServiceIncrementalUpgrade) {
		// Also check for changes in IncrementalUpgrade related Status fields.
		if oldStatus.TrafficRoutedPercent != newStatus.TrafficRoutedPercent ||
			oldStatus.TargetCapacity != newStatus.TargetCapacity ||
			oldStatus.LastTrafficMigratedTime != newStatus.LastTrafficMigratedTime {
			return true
		}
	}

	return false
}

// Determine whether to update the status of the RayService instance.
func InconsistentRayServiceStatuses(oldStatus rayv1.RayServiceStatuses, newStatus rayv1.RayServiceStatuses) bool {
	if oldStatus.ServiceStatus != newStatus.ServiceStatus {
		return true
	}

	if oldStatus.NumServeEndpoints != newStatus.NumServeEndpoints {
		return true
	}

	if !reflect.DeepEqual(oldStatus.Conditions, newStatus.Conditions) {
		return true
	}

	if inconsistentRayServiceStatus(oldStatus.ActiveServiceStatus, newStatus.ActiveServiceStatus) {
		return true
	}

	if inconsistentRayServiceStatus(oldStatus.PendingServiceStatus, newStatus.PendingServiceStatus) {
		return true
	}

	return false
}
