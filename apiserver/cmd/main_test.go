package main

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	api "github.com/ray-project/kuberay/proto/go_client"
)

type panicTestClusterServer struct {
	api.UnimplementedClusterServiceServer
}

func (s *panicTestClusterServer) GetCluster(_ context.Context, req *api.GetClusterRequest) (*api.Cluster, error) {
	if req.Name == "trigger-panic" {
		panic("simulated handler panic")
	}
	return &api.Cluster{Name: req.Name, Namespace: req.Namespace}, nil
}

func TestNewGRPCServerRecoversFromHandlerPanic(t *testing.T) {
	lc := net.ListenConfig{}
	lis, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer lis.Close()

	srv := newGRPCServer(5 * time.Second)
	api.RegisterClusterServiceServer(srv, &panicTestClusterServer{})

	// Also register a minimal streaming service to exercise stream panic recovery.
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.StreamRecovery",
		HandlerType: (*any)(nil),
		Streams: []grpc.StreamDesc{
			{
				StreamName: "PanicStream",
				Handler: func(_ any, _ grpc.ServerStream) error {
					panic("simulated stream panic")
				},
			},
		},
	}, struct{}{})

	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := api.NewClusterServiceClient(conn)

	// Unary panic is returned as codes.Internal and does not crash the server.
	_, err = client.GetCluster(t.Context(), &api.GetClusterRequest{Name: "trigger-panic", Namespace: "default"})
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))

	// Subsequent unary call succeeds on the same server.
	cluster, err := client.GetCluster(t.Context(), &api.GetClusterRequest{Name: "healthy", Namespace: "default"})
	require.NoError(t, err)
	assert.Equal(t, "healthy", cluster.Name)
	assert.Equal(t, "default", cluster.Namespace)

	// Stream panic is returned as codes.Internal and leaves the server healthy.
	stream, err := conn.NewStream(t.Context(), &grpc.StreamDesc{StreamName: "PanicStream"}, "/test.StreamRecovery/PanicStream")
	require.NoError(t, err)
	err = stream.RecvMsg(new(any))
	require.Error(t, err)
	assert.Equal(t, codes.Internal, status.Code(err))

	cluster, err = client.GetCluster(t.Context(), &api.GetClusterRequest{Name: "still-healthy", Namespace: "default"})
	require.NoError(t, err)
	assert.Equal(t, "still-healthy", cluster.Name)
}
