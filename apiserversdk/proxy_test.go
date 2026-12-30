package apiserversdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	k8sclient "k8s.io/client-go/kubernetes/typed/core/v1"
	eventsv1client "k8s.io/client-go/kubernetes/typed/events/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/ray-project/kuberay/apiserver/pkg/auth"
	"github.com/ray-project/kuberay/apiserver/pkg/manager"
	apiserverutil "github.com/ray-project/kuberay/apiserversdk/util"
	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
	rayutil "github.com/ray-project/kuberay/ray-operator/controllers/ray/utils"
	rayclient "github.com/ray-project/kuberay/ray-operator/pkg/client/clientset/versioned/typed/ray/v1"
)

var (
	ln                    net.Listener
	cfg                   *rest.Config
	rayClient             *rayclient.RayV1Client
	k8sClient             *k8sclient.CoreV1Client
	k8sClientWithoutProxy *k8sclient.CoreV1Client
	eventsClient          *eventsv1client.EventsV1Client
	testEnv               *envtest.Environment
	lastReq               atomic.Pointer[http.Request]
)

func TestProxy(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Proxy Suite")
}

var _ = BeforeSuite(func(_ SpecContext) {
	By("bootstrapping test environment")
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "ray-operator", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

	var err error
	cfg, err = testEnv.Start()
	Expect(err).ToNot(HaveOccurred())
	Expect(cfg).ToNot(BeNil())

	ctrl := gomock.Controller{}
	// mock client manager
	mockClientManager := manager.NewMockClientManagerInterface(&ctrl)

	mux, err := NewMux(MuxConfig{
		KubernetesConfig: cfg,
		AuthMode:         auth.ModeServiceAccount,
		Middleware: func(handler http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				lastReq.Store(r.Clone(r.Context()))
				handler.ServeHTTP(w, r)
			})
		},
	}, mockClientManager)
	Expect(err).ToNot(HaveOccurred())
	Expect(mux).ToNot(BeNil())

	ln, err = net.Listen("tcp", "127.0.0.1:0")
	Expect(err).ToNot(HaveOccurred())
	Expect(ln).ToNot(BeNil())
	go func() {
		svc := &http.Server{Handler: mux, ReadHeaderTimeout: time.Minute}
		err := svc.Serve(ln)
		Expect(err).To(MatchError(net.ErrClosed))
	}()

	proxyCfg := &rest.Config{Host: "http://" + ln.Addr().String()}
	rayClient = rayclient.NewForConfigOrDie(proxyCfg)
	k8sClient = k8sclient.NewForConfigOrDie(proxyCfg)
	k8sClientWithoutProxy = k8sclient.NewForConfigOrDie(cfg)
	eventsClient = eventsv1client.NewForConfigOrDie(proxyCfg)
})

var _ = AfterSuite(func() {
	By("tearing down the test environment")
	_ = testEnv.Stop()
	_ = ln.Close()
})

var _ = Describe("RayCluster", Ordered, func() {
	It("Create RayCluster", func() {
		_, err := rayClient.RayClusters("default").Create(context.Background(), &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{Name: "proxy-test"},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					RayStartParams: make(map[string]string),
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "test",
									Image: "test",
								},
							},
						},
					},
				},
			},
		}, metav1.CreateOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(lastReq.Load().Method).To(Equal(http.MethodPost))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayclusters"))
	})
	It("Get RayCluster", func() {
		cluster, err := rayClient.RayClusters("default").Get(context.Background(), "proxy-test", metav1.GetOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(cluster.Name).To(Equal("proxy-test"))
		Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayclusters/proxy-test"))
	})
	It("List RayCluster", func() {
		clusters, err := rayClient.RayClusters("default").List(context.Background(), metav1.ListOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(clusters.Items).To(HaveLen(1))
		Expect(clusters.Items[0].Name).To(Equal("proxy-test"))
		Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayclusters"))
	})
	It("Delete RayCluster", func() {
		err := rayClient.RayClusters("default").Delete(context.Background(), "proxy-test", metav1.DeleteOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(lastReq.Load().Method).To(Equal(http.MethodDelete))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayclusters/proxy-test"))
	})
})

var _ = Describe("RayJob", Ordered, func() {
	It("Create RayJob", func() {
		_, err := rayClient.RayJobs("default").Create(context.Background(), &rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{Name: "proxy-test-job"},
			Spec: rayv1.RayJobSpec{
				Entrypoint: "echo hello",
				RayClusterSpec: &rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						RayStartParams: make(map[string]string),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:  "test",
										Image: "test",
									},
								},
							},
						},
					},
				},
			},
		}, metav1.CreateOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(lastReq.Load().Method).To(Equal(http.MethodPost))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayjobs"))
	})
	It("Get RayJob", func() {
		job, err := rayClient.RayJobs("default").Get(context.Background(), "proxy-test-job", metav1.GetOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(job.Name).To(Equal("proxy-test-job"))
		Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayjobs/proxy-test-job"))
	})
	It("List RayJob", func() {
		jobs, err := rayClient.RayJobs("default").List(context.Background(), metav1.ListOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(jobs.Items).To(HaveLen(1))
		Expect(jobs.Items[0].Name).To(Equal("proxy-test-job"))
		Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayjobs"))
	})
	It("Delete RayJob", func() {
		err := rayClient.RayJobs("default").Delete(context.Background(), "proxy-test-job", metav1.DeleteOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(lastReq.Load().Method).To(Equal(http.MethodDelete))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayjobs/proxy-test-job"))
	})
})

var _ = Describe("RayService", Ordered, func() {
	It("Create RayService", func() {
		_, err := rayClient.RayServices("default").Create(context.Background(), &rayv1.RayService{
			ObjectMeta: metav1.ObjectMeta{Name: "proxy-test-service"},
			Spec: rayv1.RayServiceSpec{
				RayClusterSpec: rayv1.RayClusterSpec{
					HeadGroupSpec: rayv1.HeadGroupSpec{
						RayStartParams: make(map[string]string),
						Template: corev1.PodTemplateSpec{
							Spec: corev1.PodSpec{
								Containers: []corev1.Container{
									{
										Name:  "test",
										Image: "test",
									},
								},
							},
						},
					},
				},
			},
		}, metav1.CreateOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(lastReq.Load().Method).To(Equal(http.MethodPost))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayservices"))
	})
	It("Get RayService", func() {
		service, err := rayClient.RayServices("default").Get(context.Background(), "proxy-test-service", metav1.GetOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(service.Name).To(Equal("proxy-test-service"))
		Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayservices/proxy-test-service"))
	})
	It("Update RayService", func() {
		service, err := rayClient.RayServices("default").Get(context.Background(), "proxy-test-service", metav1.GetOptions{})
		Expect(err).ToNot(HaveOccurred())
		service.Spec.RayClusterSpec.HeadGroupSpec.Template.Spec.Containers[0].Image = "new-image"
		_, err = rayClient.RayServices("default").Update(context.Background(), service, metav1.UpdateOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(lastReq.Load().Method).To(Equal(http.MethodPut))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayservices/proxy-test-service"))

		updatedSvc, err := rayClient.RayServices("default").Get(context.Background(), "proxy-test-service", metav1.GetOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(updatedSvc.Spec.RayClusterSpec.HeadGroupSpec.Template.Spec.Containers[0].Image).To(Equal("new-image"))
	})
	It("List RayService", func() {
		services, err := rayClient.RayServices("default").List(context.Background(), metav1.ListOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(services.Items).To(HaveLen(1))
		Expect(services.Items[0].Name).To(Equal("proxy-test-service"))
		Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayservices"))
	})
	It("Delete RayService", func() {
		err := rayClient.RayServices("default").Delete(context.Background(), "proxy-test-service", metav1.DeleteOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(lastReq.Load().Method).To(Equal(http.MethodDelete))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/ray.io/v1/namespaces/default/rayservices/proxy-test-service"))
	})
})

var _ = Describe("events", Ordered, func() {
	It("List events", func() {
		events, err := eventsClient.Events("default").List(context.Background(), metav1.ListOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(events.Items).To(BeEmpty())
		Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
		Expect(lastReq.Load().RequestURI).To(Equal("/apis/events.k8s.io/v1/namespaces/default/events"))
	})
	It("Only GET method is allowed for events endpoint", func() {
		event := &eventsv1.Event{}
		_, err := eventsClient.Events("default").Create(context.Background(), event, metav1.CreateOptions{})
		Expect(err).To(HaveOccurred())
		Expect(err).To(MatchError(ContainSubstring("the server does not allow this method on the requested resource")))
	})
	It("Only querying KubeRay CR events", func() {
		testEvent := &corev1.Event{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "test-event-",
				Namespace:    "default",
			},
			InvolvedObject: corev1.ObjectReference{
				Kind:       "RayCluster",
				Namespace:  "default",
				Name:       "test-event",
				APIVersion: "ray.io/v1",
			},
			Type:    "Normal",
			Reason:  "Testing",
			Message: "This is a test event",
			Source: corev1.EventSource{
				Component: "test-component",
			},
		}
		testEvent2 := testEvent.DeepCopy()
		testEvent2.InvolvedObject.APIVersion = ""
		// Events created through the core API are readable through events.k8s.io/v1
		// since both APIs are backed by the same storage.
		_, err := k8sClientWithoutProxy.Events("default").Create(context.Background(), testEvent, metav1.CreateOptions{})
		Expect(err).ToNot(HaveOccurred())
		_, err = k8sClientWithoutProxy.Events("default").Create(context.Background(), testEvent2, metav1.CreateOptions{})
		Expect(err).ToNot(HaveOccurred())
		events, err := eventsClient.Events("default").List(context.Background(), metav1.ListOptions{})
		Expect(err).ToNot(HaveOccurred())
		Expect(events.Items).To(HaveLen(1))
		Expect(events.Items[0].ObjectMeta.GenerateName).To(Equal(testEvent.ObjectMeta.GenerateName))
		Expect(events.Items[0].Regarding.APIVersion).To(Equal("ray.io/v1"))
		// Test the user selector won't override "regarding.apiVersion=ray.io/v1"
		fieldSelectorString := "regarding.apiVersion="
		events, err = eventsClient.Events("default").List(context.Background(), metav1.ListOptions{FieldSelector: fieldSelectorString})
		Expect(err).ToNot(HaveOccurred())
		Expect(events.Items).To(BeEmpty())
	})
})

var _ = Describe("not match", Ordered, func() {
	It("List Pods", func() {
		_, err := k8sClient.Pods("default").List(context.Background(), metav1.ListOptions{})
		Expect(err).To(MatchError(ContainSubstring("the server could not find the requested resource")))
	})
})

var _ = Describe("kuberay service", Ordered, func() {
	svcName := "head-svc"

	AfterEach(func() {
		_ = k8sClientWithoutProxy.Services("default").Delete(context.Background(), svcName, metav1.DeleteOptions{})
	})

	Context("when a service has the KubeRay label", func() {
		BeforeEach(func() {
			_, err := k8sClientWithoutProxy.Services("default").Create(context.Background(), &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name: svcName,
					Labels: map[string]string{
						rayutil.KubernetesApplicationNameLabelKey: rayutil.ApplicationName,
					},
				},
				Spec: corev1.ServiceSpec{
					Ports: []corev1.ServicePort{
						{Name: "http", Port: 80, TargetPort: intstr.FromInt(80)},
					},
				},
			}, metav1.CreateOptions{})
			Expect(err).ToNot(HaveOccurred())
		})

		// Since envtest doesn't create a full K8s cluster but only the control plane, we cannot actually hit the pod.
		// So we just check the request and skip checking the error which is always a 404.
		It("should allow proxying to KubeRay-labeled service", func() {
			r := k8sClient.Services("default").ProxyGet("http", svcName, "80", "foo/bar", nil)
			_, _ = r.DoRaw(context.Background()) // Expect 404 due to envtest limitation
			Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
			Expect(lastReq.Load().RequestURI).To(Equal("/api/v1/namespaces/default/services/http:head-svc:80/proxy/foo/bar"))
		})
		It("should allow proxying to KubeRay-labeled service without trailing slash", func() {
			r := k8sClient.Services("default").ProxyGet("http", svcName, "80", "", nil)
			_, _ = r.DoRaw(context.Background()) // Expect 404 due to envtest limitation
			Expect(lastReq.Load().Method).To(Equal(http.MethodGet))
			Expect(lastReq.Load().RequestURI).To(Equal("/api/v1/namespaces/default/services/http:head-svc:80/proxy"))

			// We register both "/proxy" and "/proxy/" to prevent implicit redirects.
			// This test make sure trailing slash issue is handled correctly.
			// Without explicitly handling "/proxy", a request to it will be redirected to "/proxy/".
			// Also, a POST request to "/proxy" will be changed from POST to GET, and drops the body.
			restClient := k8sClient.RESTClient()
			_, _ = restClient.Post().
				Namespace("default").
				Resource("services").
				Name("http:head-svc:80").
				SubResource("proxy").
				DoRaw(context.Background())

			Expect(lastReq.Load().Method).To(Equal(http.MethodPost))
			Expect(lastReq.Load().RequestURI).To(Equal("/api/v1/namespaces/default/services/http:head-svc:80/proxy"))
		})
	})

	Context("when a service lacks the KubeRay label", func() {
		BeforeEach(func() {
			_, err := k8sClientWithoutProxy.Services("default").Create(context.Background(), &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name: svcName,
				},
				Spec: corev1.ServiceSpec{
					Ports: []corev1.ServicePort{
						{Name: "http", Port: 80, TargetPort: intstr.FromInt(80)},
					},
				},
			}, metav1.CreateOptions{})
			Expect(err).ToNot(HaveOccurred())
		})

		It("should reject proxying to service without KubeRay label", func() {
			r := k8sClient.Services("default").ProxyGet("http", svcName, "80", "foo/bar", nil)
			_, err := r.DoRaw(context.Background())
			Expect(err).To(HaveOccurred())
			var statusErr *apierrors.StatusError
			ok := errors.As(err, &statusErr)
			Expect(ok).To(BeTrue())
			Expect(statusErr.Status().Details.Causes[0].Message).To(Equal("kuberay service not found"))
		})
	})
})

var _ = Describe("retryRoundTripper", func() {
	It("should not retry on successful status OK", func() {
		var attempts int32
		mock := &mockRoundTripper{
			fn: func(_ *http.Request) (*http.Response, error) {
				atomic.AddInt32(&attempts, 1)
				return &http.Response{ /* Always return OK status */
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("OK")),
				}, nil
			},
		}
		retrier := newRetryRoundTripper(mock)
		req, err := http.NewRequest(http.MethodGet, "http://test", nil)
		Expect(err).ToNot(HaveOccurred())
		resp, err := retrier.RoundTrip(req)
		Expect(err).ToNot(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(attempts).To(Equal(int32(1)))
	})

	It("should retry failed requests and eventually succeed", func() {
		const maxFailure = 2
		var attempts int32
		mock := &mockRoundTripper{
			fn: func(_ *http.Request) (*http.Response, error) {
				count := atomic.AddInt32(&attempts, 1)
				if count <= maxFailure {
					return &http.Response{
						StatusCode: http.StatusInternalServerError,
						Body:       io.NopCloser(strings.NewReader("internal error")),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("ok")),
				}, nil
			},
		}
		retrier := newRetryRoundTripper(mock)
		req, err := http.NewRequest(http.MethodGet, "http://test", nil)
		Expect(err).ToNot(HaveOccurred())
		resp, err := retrier.RoundTrip(req)
		Expect(err).ToNot(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(attempts).To(Equal(int32(maxFailure + 1)))
	})

	It("Retries exceed maximum retry counts", func() {
		var attempts int32
		mock := &mockRoundTripper{
			fn: func(_ *http.Request) (*http.Response, error) {
				atomic.AddInt32(&attempts, 1)
				return &http.Response{ /* Always return retriable status */
					StatusCode: http.StatusInternalServerError,
					Body:       io.NopCloser(strings.NewReader("internal error")),
				}, nil
			},
		}
		retrier := newRetryRoundTripper(mock)
		req, err := http.NewRequest(http.MethodGet, "http://test", nil)
		Expect(err).ToNot(HaveOccurred())
		resp, err := retrier.RoundTrip(req)
		Expect(err).ToNot(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusInternalServerError))
		Expect(attempts).To(Equal(int32(apiserverutil.HTTPClientDefaultMaxRetry + 1)))
	})

	It("Retries on request with body", func() {
		const testBody = "test-body"
		const maxFailure = 2
		var attempts int32
		mock := &mockRoundTripper{
			fn: func(req *http.Request) (*http.Response, error) {
				count := atomic.AddInt32(&attempts, 1)
				reqBody, err := io.ReadAll(req.Body)
				Expect(err).ToNot(HaveOccurred())
				Expect(string(reqBody)).To(Equal(testBody))

				if count <= maxFailure {
					return &http.Response{
						StatusCode: http.StatusInternalServerError,
						Body:       io.NopCloser(strings.NewReader("internal error")),
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader("ok")),
				}, nil
			},
		}
		retrier := newRetryRoundTripper(mock)
		body := bytes.NewBufferString(testBody)
		req, err := http.NewRequest(http.MethodPost, "http://test", body)
		Expect(err).ToNot(HaveOccurred())
		resp, err := retrier.RoundTrip(req)
		Expect(err).ToNot(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(attempts).To(Equal(int32(maxFailure + 1)))
	})

	It("should not retry on non-retriable status", func() {
		var attempts int32
		mock := &mockRoundTripper{
			fn: func(_ *http.Request) (*http.Response, error) {
				atomic.AddInt32(&attempts, 1)
				return &http.Response{ /* Always return non-retriable status */
					StatusCode: http.StatusNotFound,
					Body:       io.NopCloser(strings.NewReader("Not Found")),
				}, nil
			},
		}
		retrier := newRetryRoundTripper(mock)
		req, err := http.NewRequest(http.MethodGet, "http://test", nil)
		Expect(err).ToNot(HaveOccurred())
		resp, err := retrier.RoundTrip(req)
		Expect(err).ToNot(HaveOccurred())
		Expect(resp.StatusCode).To(Equal(http.StatusNotFound))
		Expect(attempts).To(Equal(int32(1)))
	})

	It("should respect context timeout and stop retrying", func() {
		mock := &mockRoundTripper{
			fn: func(_ *http.Request) (*http.Response, error) {
				time.Sleep(100 * time.Millisecond)
				return &http.Response{
					StatusCode: http.StatusInternalServerError,
					Body:       io.NopCloser(strings.NewReader("internal error")),
				}, nil
			},
		}
		retrier := newRetryRoundTripper(mock)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://test", nil)
		Expect(err).ToNot(HaveOccurred())
		resp, err := retrier.RoundTrip(req)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("retry timeout exceeded context deadline"))
		Expect(resp).ToNot(BeNil())
	})
})

type mockRoundTripper struct {
	fn func(*http.Request) (*http.Response, error)
}

func (m *mockRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return m.fn(req)
}

var _ = Describe("Caller bearer token passthrough", func() {
	var (
		upstream          *httptest.Server
		proxyServer       *httptest.Server
		upstreamCalls     atomic.Int32
		authHeadersMu     sync.Mutex
		seenAuthHeaders   []string
		upstreamStatusMap atomic.Value
	)

	setUpstreamStatus := func(statuses map[string]int) {
		upstreamStatusMap.Store(statuses)
	}
	getSeenAuthHeaders := func() []string {
		authHeadersMu.Lock()
		defer authHeadersMu.Unlock()
		return append([]string(nil), seenAuthHeaders...)
	}
	resetSeenAuthHeaders := func() {
		authHeadersMu.Lock()
		defer authHeadersMu.Unlock()
		seenAuthHeaders = nil
	}

	BeforeEach(func() {
		upstreamCalls.Store(0)
		resetSeenAuthHeaders()
		setUpstreamStatus(map[string]int{})

		upstream = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			upstreamCalls.Add(1)
			authHeadersMu.Lock()
			seenAuthHeaders = append(seenAuthHeaders, r.Header.Get("Authorization"))
			authHeadersMu.Unlock()

			statuses, _ := upstreamStatusMap.Load().(map[string]int)
			if code, ok := statuses[r.URL.Path]; ok && code != 0 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(code)
				if code == http.StatusUnauthorized {
					_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Unauthorized","code":401}`))
					return
				}
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`))
				return
			}

			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/v1/namespaces/team-b/services":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"kind":"ServiceList","apiVersion":"v1","items":[{"metadata":{"name":"head-svc","namespace":"team-b","labels":{"app.kubernetes.io/name":"kuberay"}}}]}`))
			case "/api/v1/namespaces/team-b/configmaps/team-b-ct":
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"team-b-ct","namespace":"team-b"},"data":{"name":"team-b-ct","namespace":"team-b","cpu":"2","memory":"4"}}`))
			default:
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			}
		}))

		mux, err := NewMux(MuxConfig{
			KubernetesConfig: &rest.Config{ //nolint:gosec // test fixture credentials used to verify stripping
				Host:        upstream.URL,
				BearerToken: "server-sa-credential",
				Username:    "server-admin",
				Password:    "server-pass",
			},
			Middleware: func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodOptions {
						w.WriteHeader(http.StatusNoContent)
						return
					}
					next.ServeHTTP(w, r)
				})
			},
		}, nil)
		Expect(err).ToNot(HaveOccurred())
		proxyServer = httptest.NewServer(mux)
	})

	AfterEach(func() {
		proxyServer.Close()
		upstream.Close()
	})

	It("rejects missing, empty, non-Bearer, and duplicate Authorization headers across routes", func() {
		routes := []struct {
			method string
			path   string
			body   string
		}{
			{method: http.MethodGet, path: "/apis/ray.io/v1/namespaces/team-b/rayclusters"},
			{method: http.MethodPost, path: "/apis/ray.io/v1/namespaces/team-b/rayclusters", body: `{"spec":{"headGroupSpec":{"computeTemplate":"team-b-ct"}}}`},
			{method: http.MethodGet, path: "/apis/events.k8s.io/v1/namespaces/team-b/events"},
			{method: http.MethodGet, path: "/api/v1/namespaces/team-b/services/http:head-svc:8265/proxy"},
		}
		badHeaders := [][]string{
			nil,
			{""},
			{"12345"},
			{"Basic dXNlcjpwYXNz"},
			{"Bearer "},
			{"Bearer one", "Bearer two"},
		}

		client := proxyServer.Client()
		for _, route := range routes {
			for _, hdrs := range badHeaders {
				req, err := http.NewRequestWithContext(context.Background(), route.method, proxyServer.URL+route.path, strings.NewReader(route.body))
				Expect(err).ToNot(HaveOccurred())
				if route.body != "" {
					req.Header.Set("Content-Type", "application/json")
				}
				for _, h := range hdrs {
					req.Header.Add("Authorization", h)
				}
				resp, err := client.Do(req)
				Expect(err).ToNot(HaveOccurred())
				_ = resp.Body.Close()
				Expect(resp.StatusCode).To(Equal(http.StatusUnauthorized), "route=%s %s headers=%v", route.method, route.path, hdrs)
				Expect(resp.Header.Get("WWW-Authenticate")).To(Equal("Bearer"))
			}
		}
		Expect(upstreamCalls.Load()).To(Equal(int32(0)))
	})

	It("forwards caller bearer credential without falling back to server credentials", func() {
		client := proxyServer.Client()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, proxyServer.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", nil)
		Expect(err).ToNot(HaveOccurred())
		req.Header.Set("Authorization", "Bearer caller-cred")
		resp, err := client.Do(req)
		Expect(err).ToNot(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(getSeenAuthHeaders()).To(Equal([]string{"Bearer caller-cred"}))

		// Verify requireKubeRayService and proxy both receive the caller credential.
		resetSeenAuthHeaders()
		req, err = http.NewRequestWithContext(context.Background(), http.MethodGet, proxyServer.URL+"/api/v1/namespaces/team-b/services/http:head-svc:8265/proxy/", nil)
		Expect(err).ToNot(HaveOccurred())
		req.Header.Set("Authorization", "Bearer caller-proxy-cred")
		resp, err = client.Do(req)
		Expect(err).ToNot(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(getSeenAuthHeaders()).To(Equal([]string{"Bearer caller-proxy-cred", "Bearer caller-proxy-cred"}))

		// Verify compute template middleware and proxy both receive the caller credential.
		resetSeenAuthHeaders()
		ctBody := `{"spec":{"headGroupSpec":{"computeTemplate":"team-b-ct","template":{"spec":{"containers":[{"name":"ray-head"}]}}}}}`
		req, err = http.NewRequestWithContext(context.Background(), http.MethodPost, proxyServer.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", strings.NewReader(ctBody))
		Expect(err).ToNot(HaveOccurred())
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer caller-ct-cred")
		resp, err = client.Do(req)
		Expect(err).ToNot(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(getSeenAuthHeaders()).To(Equal([]string{"Bearer caller-ct-cred", "Bearer caller-ct-cred"}))
	})

	It("preserves caller credential when Connection header names Authorization", func() {
		client := proxyServer.Client()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, proxyServer.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", nil)
		Expect(err).ToNot(HaveOccurred())
		req.Header.Set("Authorization", "Bearer caller-cred")
		req.Header.Set("Connection", "Authorization")
		resp, err := client.Do(req)
		Expect(err).ToNot(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Expect(getSeenAuthHeaders()).To(Equal([]string{"Bearer caller-cred"}))
	})

	It("propagates upstream 401 and 403 responses on service proxy and compute template lookups", func() {
		client := proxyServer.Client()
		ctBody := `{"spec":{"headGroupSpec":{"computeTemplate":"team-b-ct"}}}`

		for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
			setUpstreamStatus(map[string]int{
				"/api/v1/namespaces/team-b/services":             code,
				"/api/v1/namespaces/team-b/configmaps/team-b-ct": code,
			})

			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, proxyServer.URL+"/api/v1/namespaces/team-b/services/http:head-svc:8265/proxy/", nil)
			Expect(err).ToNot(HaveOccurred())
			req.Header.Set("Authorization", "Bearer caller-cred")
			resp, err := client.Do(req)
			Expect(err).ToNot(HaveOccurred())
			_ = resp.Body.Close()
			Expect(resp.StatusCode).To(Equal(code))

			req, err = http.NewRequestWithContext(context.Background(), http.MethodPost, proxyServer.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", strings.NewReader(ctBody))
			Expect(err).ToNot(HaveOccurred())
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer caller-cred")
			resp, err = client.Do(req)
			Expect(err).ToNot(HaveOccurred())
			_ = resp.Body.Close()
			Expect(resp.StatusCode).To(Equal(code))
		}
	})

	It("runs outer middleware before bearer authentication", func() {
		client := proxyServer.Client()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodOptions, proxyServer.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", nil)
		Expect(err).ToNot(HaveOccurred())
		resp, err := client.Do(req)
		Expect(err).ToNot(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusNoContent))
		Expect(upstreamCalls.Load()).To(Equal(int32(0)))
	})

	It("returns an error for invalid AuthMode", func() {
		_, err := NewMux(MuxConfig{
			KubernetesConfig: &rest.Config{Host: upstream.URL},
			AuthMode:         auth.Mode("invalid"),
		}, nil)
		Expect(err).To(HaveOccurred())
	})

	It("does not mutate http.DefaultClient for plain HTTP configs without timeout", func() {
		origTransport := http.DefaultClient.Transport
		origTimeout := http.DefaultClient.Timeout

		mux, err := NewMux(MuxConfig{
			KubernetesConfig: &rest.Config{Host: upstream.URL},
		}, nil)
		Expect(err).ToNot(HaveOccurred())
		Expect(mux).ToNot(BeNil())
		if origTransport == nil {
			Expect(http.DefaultClient.Transport).To(BeNil())
		} else {
			Expect(http.DefaultClient.Transport).To(BeIdenticalTo(origTransport))
		}
		Expect(http.DefaultClient.Timeout).To(Equal(origTimeout))
	})

	It("replaces a typed-nil or service-account ClientManager in passthrough mode", func() {
		baseCfg := &rest.Config{ //nolint:gosec // test fixture credential used to verify stripping
			Host:        upstream.URL,
			BearerToken: "server-sa-credential",
		}
		saCM, err := manager.NewClientManagerWithAuthMode(baseCfg, auth.ModeServiceAccount)
		Expect(err).ToNot(HaveOccurred())

		ctBody := `{"spec":{"headGroupSpec":{"computeTemplate":"team-b-ct","template":{"spec":{"containers":[{"name":"ray-head"}]}}}}}`
		for _, cm := range []manager.ClientManagerInterface{(*manager.ClientManager)(nil), saCM} {
			resetSeenAuthHeaders()
			mux, err := NewMux(MuxConfig{KubernetesConfig: baseCfg}, cm)
			Expect(err).ToNot(HaveOccurred())
			srv := httptest.NewServer(mux)

			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", strings.NewReader(ctBody))
			Expect(err).ToNot(HaveOccurred())
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer caller-ct-cred")
			resp, err := srv.Client().Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			srv.Close()
			Expect(err).ToNot(HaveOccurred())
			Expect(resp.StatusCode).To(Equal(http.StatusOK))
			Expect(getSeenAuthHeaders()).To(Equal([]string{"Bearer caller-ct-cred", "Bearer caller-ct-cred"}))
		}
	})

	It("applies KubernetesConfig.Timeout to the service lookup client in passthrough mode", func() {
		slowUpstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		defer slowUpstream.Close()

		mux, err := NewMux(MuxConfig{
			KubernetesConfig: &rest.Config{
				Host:    slowUpstream.URL,
				Timeout: 25 * time.Millisecond,
			},
		}, nil)
		Expect(err).ToNot(HaveOccurred())
		srv := httptest.NewServer(mux)
		defer srv.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/v1/namespaces/team-b/services/http:head-svc:8265/proxy/", nil)
		Expect(err).ToNot(HaveOccurred())
		req.Header.Set("Authorization", "Bearer caller-cred")
		resp, err := srv.Client().Do(req)
		Expect(err).ToNot(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusInternalServerError))
	})

	It("initializes a service-account ClientManager when nil, typed-nil, or passthrough-scoped", func() {
		baseCfg := &rest.Config{ //nolint:gosec // test fixture credential used to verify service-account mode
			Host:        upstream.URL,
			BearerToken: "server-sa-credential",
		}
		passthroughCM, err := manager.NewClientManagerWithAuthMode(baseCfg, auth.ModePassthrough)
		Expect(err).ToNot(HaveOccurred())

		ctBody := `{"spec":{"headGroupSpec":{"computeTemplate":"team-b-ct","template":{"spec":{"containers":[{"name":"ray-head"}]}}}}}`
		for _, cm := range []manager.ClientManagerInterface{nil, (*manager.ClientManager)(nil), passthroughCM} {
			resetSeenAuthHeaders()
			mux, err := NewMux(MuxConfig{
				KubernetesConfig: baseCfg,
				AuthMode:         auth.ModeServiceAccount,
			}, cm)
			Expect(err).ToNot(HaveOccurred())
			srv := httptest.NewServer(mux)

			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", strings.NewReader(ctBody))
			Expect(err).ToNot(HaveOccurred())
			req.Header.Set("Content-Type", "application/json")
			resp, err := srv.Client().Do(req)
			if resp != nil {
				_ = resp.Body.Close()
			}
			srv.Close()
			Expect(err).ToNot(HaveOccurred())
			Expect(resp.StatusCode).To(Equal(http.StatusOK))
			Expect(getSeenAuthHeaders()).To(Equal([]string{"Bearer server-sa-credential", "Bearer server-sa-credential"}))
		}

		// Plain HTTP config with no auth or timeout must still produce a non-nil proxy transport.
		mux, err := NewMux(MuxConfig{
			KubernetesConfig: &rest.Config{Host: upstream.URL},
			AuthMode:         auth.ModeServiceAccount,
		}, nil)
		Expect(err).ToNot(HaveOccurred())
		srv := httptest.NewServer(mux)
		defer srv.Close()

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/apis/ray.io/v1/namespaces/team-b/rayclusters", nil)
		Expect(err).ToNot(HaveOccurred())
		resp, err := srv.Client().Do(req)
		Expect(err).ToNot(HaveOccurred())
		_ = resp.Body.Close()
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
	})
})
