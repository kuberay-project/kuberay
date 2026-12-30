package manager

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/ray-project/kuberay/apiserver/pkg/auth"
)

func TestNewClientManagerWithAuthModeDoesNotMutateDefaultClient(t *testing.T) {
	var seenAuth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"demo","namespace":"default"}}`))
	}))
	defer srv.Close()

	origTransport := http.DefaultClient.Transport
	origTimeout := http.DefaultClient.Timeout

	baseCfg := &rest.Config{
		Host:        srv.URL,
		BearerToken: "server-cred",
	}

	passthroughCM, err := NewClientManagerWithAuthMode(baseCfg, auth.ModePassthrough)
	require.NoError(t, err)
	assert.Equal(t, origTransport, http.DefaultClient.Transport)
	assert.Equal(t, origTimeout, http.DefaultClient.Timeout)

	_, err = passthroughCM.KubernetesClient().ConfigMapClient("default").Get(t.Context(), "demo", metav1.GetOptions{})
	require.ErrorIs(t, err, auth.ErrMissingBearerAuth)

	_, err = passthroughCM.KubernetesClient().ConfigMapClient("default").Get(auth.WithBearerToken(t.Context(), "caller-cred"), "demo", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "Bearer caller-cred", seenAuth.Load())

	saCM, err := NewClientManagerWithAuthMode(baseCfg, auth.ModeServiceAccount)
	require.NoError(t, err)
	_, err = saCM.KubernetesClient().ConfigMapClient("default").Get(t.Context(), "demo", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "Bearer server-cred", seenAuth.Load())
}

func TestNewClientManagerWithAuthModeRespectsTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	for _, mode := range []auth.Mode{auth.ModePassthrough, auth.ModeServiceAccount} {
		t.Run(string(mode), func(t *testing.T) {
			cm, err := NewClientManagerWithAuthMode(&rest.Config{
				Host:    srv.URL,
				Timeout: 25 * time.Millisecond,
			}, mode)
			require.NoError(t, err)

			ctx := t.Context()
			if mode == auth.ModePassthrough {
				ctx = auth.WithBearerToken(ctx, "caller-cred")
			}
			_, err = cm.KubernetesClient().ConfigMapClient("default").Get(ctx, "demo", metav1.GetOptions{})
			require.Error(t, err)
			assert.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}
