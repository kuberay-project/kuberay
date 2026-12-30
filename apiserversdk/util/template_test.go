package util

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8errors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubernetesfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/ray-project/kuberay/apiserver/pkg/auth"
	"github.com/ray-project/kuberay/apiserver/pkg/client"
	"github.com/ray-project/kuberay/apiserver/pkg/manager"
)

func TestComputeTemplateMiddlewareContextAndAuthErrors(t *testing.T) {
	gr := schema.GroupResource{Resource: "configmaps"}
	tests := []struct {
		name           string
		k8sErr         error
		wantStatus     int
		wantWWWAuth    string
		wantNextCalled bool
	}{
		{
			name:        "unauthorized returns 401 with challenge header",
			k8sErr:      k8errors.NewUnauthorized("invalid"),
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: "Bearer",
		},
		{
			name:       "forbidden returns 403",
			k8sErr:     k8errors.NewForbidden(gr, "team-b-ct", errors.New("denied")),
			wantStatus: http.StatusForbidden,
		},
		{
			name:        "missing bearer auth returns 401 with challenge header",
			k8sErr:      auth.ErrMissingBearerAuth,
			wantStatus:  http.StatusUnauthorized,
			wantWWWAuth: "Bearer",
		},
		{
			name:       "not found returns 422",
			k8sErr:     k8errors.NewNotFound(gr, "team-b-ct"),
			wantStatus: http.StatusUnprocessableEntity,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockClientManager := manager.NewMockClientManagerInterface(ctrl)
			mockKubeClient := client.NewMockKubernetesClientInterface(ctrl)
			mockClientManager.EXPECT().KubernetesClient().Return(mockKubeClient)

			fakeClientset := kubernetesfake.NewClientset()
			fakeClientset.PrependReactor("get", "configmaps", func(_ k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, tc.k8sErr
			})
			mockKubeClient.EXPECT().ConfigMapClient("team-b").Return(fakeClientset.CoreV1().ConfigMaps("team-b"))

			var gotContextVal string
			var nextCalled bool
			mw := NewComputeTemplateMiddleware(mockClientManager)
			mux := http.NewServeMux()
			mux.Handle("POST /apis/ray.io/v1/namespaces/{namespace}/rayclusters", mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				nextCalled = true
				w.WriteHeader(http.StatusCreated)
			})))

			body := `{"spec":{"headGroupSpec":{"computeTemplate":"team-b-ct"}}}`
			req := httptest.NewRequestWithContext(auth.WithBearerToken(t.Context(), "caller-cred"), http.MethodPost, "/apis/ray.io/v1/namespaces/team-b/rayclusters", bytes.NewBufferString(body))
			req.Header.Set("Content-Type", "application/json")
			gotContextVal, _ = auth.BearerTokenFromContext(req.Context())
			require.Equal(t, "caller-cred", gotContextVal)

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			assert.Equal(t, tc.wantStatus, rec.Code)
			assert.Equal(t, tc.wantWWWAuth, rec.Header().Get("WWW-Authenticate"))
			assert.Equal(t, tc.wantNextCalled, nextCalled)
		})
	}
}
