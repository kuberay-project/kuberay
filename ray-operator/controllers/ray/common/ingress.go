package common

import (
	"context"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	"github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
)

const IngressClassAnnotationKey = utils.IngressClassAnnotationKey

// BuildIngressForHeadService Builds the ingress for head service dashboard.
// This is used to expose dashboard for external traffic.
func BuildIngressForHeadService(ctx context.Context, cluster rayv1.RayCluster, allowedAnnotations []string) (*networkingv1.Ingress, error) {
	log := ctrl.LoggerFrom(ctx)

	labels := map[string]string{
		utils.RayClusterLabelKey:                cluster.Name,
		utils.RayIDLabelKey:                     utils.CheckLabel(utils.GenerateIdentifier(cluster.Name, rayv1.HeadNode)),
		utils.KubernetesApplicationNameLabelKey: utils.ApplicationName,
		utils.KubernetesCreatedByLabelKey:       utils.ComponentName,
	}

	// Copy only operator-allowed cluster annotations onto the Ingress. Always exclude
	// IngressClassAnnotationKey so the deprecated annotation is not set alongside
	// Spec.IngressClassName.
	annotation := utils.FilterIngressAnnotations(cluster.Annotations, allowedAnnotations, true)

	ingressOptions := cluster.Spec.HeadGroupSpec.IngressOptions

	pathType := networkingv1.PathTypePrefix
	if ingressOptions != nil && ingressOptions.PathType != nil {
		pathType = networkingv1.PathType(*ingressOptions.PathType)
	}

	path := "/"
	if ingressOptions != nil && ingressOptions.Path != nil {
		path = *ingressOptions.Path
	}

	servicePorts := getServicePorts(cluster)
	dashboardPort := int32(utils.DefaultDashboardPort)
	if port, ok := servicePorts["dashboard"]; ok {
		dashboardPort = port
	}

	headSvcName, err := utils.GenerateHeadServiceName(utils.RayClusterCRD, cluster.Spec, cluster.Name)
	if err != nil {
		return nil, err
	}
	paths := []networkingv1.HTTPIngressPath{
		{
			Path:     path,
			PathType: &pathType,
			Backend: networkingv1.IngressBackend{
				Service: &networkingv1.IngressServiceBackend{
					Name: headSvcName,
					Port: networkingv1.ServiceBackendPort{
						Number: dashboardPort,
					},
				},
			},
		},
	}

	rule := networkingv1.IngressRule{
		IngressRuleValue: networkingv1.IngressRuleValue{
			HTTP: &networkingv1.HTTPIngressRuleValue{
				Paths: paths,
			},
		},
	}
	if ingressOptions != nil && ingressOptions.Host != nil {
		rule.Host = *ingressOptions.Host
	}

	ingress := &networkingv1.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:        utils.CheckName(utils.GenerateIngressName(cluster.Name)),
			Namespace:   cluster.Namespace,
			Labels:      labels,
			Annotations: annotation,
		},
		Spec: networkingv1.IngressSpec{
			Rules: []networkingv1.IngressRule{rule},
		},
	}

	if ingressOptions != nil && len(ingressOptions.TLS) > 0 {
		ingress.Spec.TLS = make([]networkingv1.IngressTLS, len(ingressOptions.TLS))
		copy(ingress.Spec.TLS, ingressOptions.TLS)
	}

	// Get ingress class name from rayCluster annotations. this is a required field to use ingress.
	if ingressClassName, ok := cluster.Annotations[IngressClassAnnotationKey]; !ok {
		log.Info("Ingress class annotation is not set for the cluster.", "clusterNamespace", cluster.Namespace, "clusterName", cluster.Name)
	} else {
		// TODO: in AWS EKS, set up IngressClassName will cause an error due to conflict with annotation.
		ingress.Spec.IngressClassName = &ingressClassName
	}

	return ingress, nil
}
