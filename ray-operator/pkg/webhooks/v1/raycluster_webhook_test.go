package v1

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

var _ = Describe("RayCluster validating webhook", func() {
	Context("when name is too long", func() {
		It("should return error", func() {
			longName := "this-name-is-tooooooooooooooooooooooooooooooooooooooooooo-long-and-should-be-invalid"
			rayCluster := rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      longName,
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{},
							},
						},
					},
					WorkerGroupSpecs: []rayv1.WorkerGroupSpec{},
				},
			}

			err := k8sClient.Create(context.TODO(), &rayCluster)
			Expect(err).To(HaveOccurred())

			Expect(err.Error()).To(ContainSubstring(fmt.Sprintf("RayCluster.ray.io \"%s\" is invalid: metadata.name", longName)))
		})
	})

	Context("when name isn't a DNS1035 label", func() {
		It("should return error", func() {
			rayCluster := rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Namespace: "default",
					Name:      "invalid.name",
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{},
							},
						},
					},
					WorkerGroupSpecs: []rayv1.WorkerGroupSpec{},
				},
			}

			err := k8sClient.Create(context.TODO(), &rayCluster)
			Expect(err).To(HaveOccurred())

			Expect(err.Error()).To(ContainSubstring("RayCluster.ray.io \"invalid.name\" is invalid: metadata.name:"))
		})
	})

	Context("when groupNames are not unique", func() {
		var name, namespace string
		var rayCluster rayv1.RayCluster

		BeforeEach(func() {
			namespace = "default"
			name = fmt.Sprintf("test-raycluster-%d", rand.IntnRange(1000, 9000))
		})

		It("should return error", func() {
			rayCluster = rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: namespace,
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{},
							},
						},
					},
					WorkerGroupSpecs: []rayv1.WorkerGroupSpec{
						{
							GroupName: "group1",
							Template: corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{},
								},
							},
						},
						{
							GroupName: "group1",
							Template: corev1.PodTemplateSpec{
								Spec: corev1.PodSpec{
									Containers: []corev1.Container{},
								},
							},
						},
					},
				},
			}

			err := k8sClient.Create(context.TODO(), &rayCluster)
			Expect(err).To(HaveOccurred())

			Expect(err.Error()).To(ContainSubstring("Duplicate value: {\"groupName\":\"group1\"}"))
		})
	})

	Context("headService validation", func() {
		It("should reject ExternalName headService type and externalName", func() {
			rc := rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("test-ext-%d", rand.IntnRange(1000, 9000)),
					Namespace: "default",
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						HeadService: &corev1.Service{
							Spec: corev1.ServiceSpec{
								Type:         corev1.ServiceTypeExternalName,
								ExternalName: "other-svc.other-ns.svc.cluster.local",
							},
						},
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: "rayproject/ray:2.52.0"}}},
						},
					},
				},
			}
			err := k8sClient.Create(context.TODO(), &rc)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("ExternalName"))
		})

		It("should reject adding or changing headService.metadata.name on update while allowing other updates", func() {
			rc := rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("test-imm-%d", rand.IntnRange(1000, 9000)),
					Namespace: "default",
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: "rayproject/ray:2.52.0"}}},
						},
					},
				},
			}
			Expect(k8sClient.Create(context.TODO(), &rc)).To(Succeed())

			rc.Annotations = map[string]string{"example.com/updated": "true"}
			Expect(k8sClient.Update(context.TODO(), &rc)).To(Succeed())

			rc.Spec.HeadGroupSpec.HeadService = &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Name: "other-head-svc"},
			}
			err := k8sClient.Update(context.TODO(), &rc)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("headService.metadata.name is immutable"))
		})

		It("should allow creating with a custom headService.metadata.name and reject renaming it", func() {
			rc := rayv1.RayCluster{
				ObjectMeta: metav1.ObjectMeta{
					Name:      fmt.Sprintf("test-custom-%d", rand.IntnRange(1000, 9000)),
					Namespace: "default",
				},
				Spec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						HeadService: &corev1.Service{
							ObjectMeta: metav1.ObjectMeta{Name: "custom-valid-head-svc"},
							Spec:       corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP},
						},
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-head", Image: "rayproject/ray:2.52.0"}}},
						},
					},
				},
			}
			Expect(k8sClient.Create(context.TODO(), &rc)).To(Succeed())

			rc.Spec.HeadGroupSpec.HeadService.Name = "renamed-head-svc"
			err := k8sClient.Update(context.TODO(), &rc)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("headService.metadata.name is immutable"))
		})
	})
})
