package v1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

func validateHeadGroupService(spec, old *rayv1.RayClusterSpec, specPath *field.Path) field.ErrorList {
	var allErrs field.ErrorList
	headGroupPath := specPath.Child("headGroupSpec")

	if spec.HeadGroupSpec.ServiceType == corev1.ServiceTypeExternalName {
		allErrs = append(allErrs, field.Invalid(
			headGroupPath.Child("serviceType"),
			spec.HeadGroupSpec.ServiceType,
			"serviceType must not be ExternalName",
		))
	}

	if headSvc := spec.HeadGroupSpec.HeadService; headSvc != nil {
		allErrs = append(allErrs, validateServiceTypeAndExternalName(headSvc, headGroupPath.Child("headService"))...)
	}

	if old != nil {
		var oldName, newName string
		if old.HeadGroupSpec.HeadService != nil {
			oldName = old.HeadGroupSpec.HeadService.Name
		}
		if spec.HeadGroupSpec.HeadService != nil {
			newName = spec.HeadGroupSpec.HeadService.Name
		}
		if oldName != newName {
			allErrs = append(allErrs, field.Invalid(
				headGroupPath.Child("headService", "metadata", "name"),
				newName,
				"headService.metadata.name is immutable",
			))
		}
	}

	return allErrs
}

func validateServeService(svc *corev1.Service, svcPath *field.Path) field.ErrorList {
	if svc == nil {
		return nil
	}
	return validateServiceTypeAndExternalName(svc, svcPath)
}

func validateServiceTypeAndExternalName(svc *corev1.Service, svcPath *field.Path) field.ErrorList {
	var allErrs field.ErrorList
	if svc.Spec.Type == corev1.ServiceTypeExternalName {
		allErrs = append(allErrs, field.Invalid(
			svcPath.Child("spec", "type"),
			svc.Spec.Type,
			"service spec.type must not be ExternalName",
		))
	}
	if svc.Spec.ExternalName != "" {
		allErrs = append(allErrs, field.Invalid(
			svcPath.Child("spec", "externalName"),
			svc.Spec.ExternalName,
			"service spec.externalName must not be set",
		))
	}
	return allErrs
}
