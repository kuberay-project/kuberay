package util

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	k8errors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/ray-project/kuberay/apiserver/pkg/auth"
)

func TestWrapAuthErrors(t *testing.T) {
	gr := schema.GroupResource{Group: "ray.io", Resource: "rayclusters"}

	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
	}{
		{
			name:     "unauthorized kubernetes error",
			err:      k8errors.NewUnauthorized("invalid credentials"),
			wantCode: codes.Unauthenticated,
		},
		{
			name:     "forbidden kubernetes error",
			err:      k8errors.NewForbidden(gr, "demo", errors.New("denied")),
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "missing bearer auth error",
			err:      auth.ErrMissingBearerAuth,
			wantCode: codes.Unauthenticated,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := Wrap(tc.err, "operation failed")
			assert.True(t, IsUserErrorCodeMatch(wrapped, tc.wantCode))

			wrappedf := Wrapf(tc.err, "operation %s failed", "x")
			assert.True(t, IsUserErrorCodeMatch(wrappedf, tc.wantCode))

			k8sWrapped := WrapKubernetesError(fmt.Errorf("outer: %w", tc.err), "k8s op failed")
			require.NotNil(t, k8sWrapped)
			assert.Equal(t, tc.wantCode, k8sWrapped.ExternalStatusCode())
		})
	}
}

func TestWrapKubernetesErrorPreservesAuthUserError(t *testing.T) {
	unauthErr := fmt.Errorf("populate: %w", NewUnauthenticatedError(errors.New("raw"), "Unauthorized"))
	got := WrapKubernetesError(unauthErr, "create cluster failed")
	assert.Equal(t, codes.Unauthenticated, got.ExternalStatusCode())

	forbiddenErr := fmt.Errorf("populate: %w", NewPermissionDeniedError(errors.New("raw"), "Forbidden"))
	got = WrapKubernetesError(forbiddenErr, "create cluster failed")
	assert.Equal(t, codes.PermissionDenied, got.ExternalStatusCode())

	internalErr := WrapKubernetesError(errors.New("boom"), "create cluster failed")
	assert.Equal(t, codes.Internal, internalErr.ExternalStatusCode())
}
