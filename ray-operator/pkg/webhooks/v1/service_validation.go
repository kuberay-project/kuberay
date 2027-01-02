package v1

import (
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// validateServiceExternalIPs rejects non-empty spec.externalIPs on operator-managed Service templates.
// oldSvc is nil on create. When oldSvc carries the same externalIPs slice, the update is allowed
// so existing resources are not blocked from unrelated updates such as finalizer removal.
func validateServiceExternalIPs(fldPath *field.Path, oldSvc, newSvc *corev1.Service) *field.Error {
	if newSvc == nil || len(newSvc.Spec.ExternalIPs) == 0 {
		return nil
	}
	if oldSvc != nil && slices.Equal(oldSvc.Spec.ExternalIPs, newSvc.Spec.ExternalIPs) {
		return nil
	}
	return field.Forbidden(fldPath.Child("spec", "externalIPs"), "should not be set")
}
