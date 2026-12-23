package session

import (
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream" //nolint:staticcheck // SA1019: avoid promoting indirect k8s.io/streaming dependency in go.mod.
	"k8s.io/apimachinery/pkg/util/intstr"
)

func TestSelectTargetPod(t *testing.T) {
	now := metav1.Now()
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo-head-svc",
			Namespace: "default",
		},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{
				{Name: "dashboard", Port: 8265, TargetPort: intstr.FromString("dash-port"), Protocol: corev1.ProtocolTCP},
				{Name: "client", Port: 10001, TargetPort: intstr.FromInt32(20001), Protocol: corev1.ProtocolTCP},
				{Name: "serve", Port: 8000, Protocol: corev1.ProtocolTCP},
			},
		},
	}

	makePod := func(name string, phase corev1.PodPhase, ready bool, deleting bool) corev1.Pod {
		condStatus := corev1.ConditionFalse
		if ready {
			condStatus = corev1.ConditionTrue
		}
		var deletionTS *metav1.Time
		if deleting {
			deletionTS = &now
		}
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "default",
				DeletionTimestamp: deletionTS,
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name: "ray-head",
						Ports: []corev1.ContainerPort{
							{Name: "dash-port", ContainerPort: 18265, Protocol: corev1.ProtocolTCP},
						},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: phase,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: condStatus},
				},
			},
		}
	}

	pods := []corev1.Pod{
		makePod("pending-pod", corev1.PodPending, false, false),
		makePod("deleting-pod", corev1.PodRunning, true, true),
		makePod("not-ready-pod", corev1.PodRunning, false, false),
		makePod("ready-pod", corev1.PodRunning, true, false),
	}

	pod, portMap, err := selectTargetPod(svc, pods, []appPort{dashboardPort, clientPort, servePort})
	require.NoError(t, err)
	assert.Equal(t, "ready-pod", pod.Name)
	assert.Equal(t, map[int]uint16{
		8265:  18265,
		10001: 20001,
		8000:  8000,
	}, portMap)

	// No running non-deleting pods should fail.
	_, _, err = selectTargetPod(svc, pods[:2], []appPort{dashboardPort})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no running pod")
}

func TestResolveServicePortsHeadlessAndUDP(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "head-0", Namespace: "default"},
	}

	headlessSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "headless-svc", Namespace: "default"},
		Spec: corev1.ServiceSpec{
			ClusterIP: corev1.ClusterIPNone,
			Ports: []corev1.ServicePort{
				{Name: "dashboard", Port: 8265, TargetPort: intstr.FromString("ignored"), Protocol: corev1.ProtocolTCP},
			},
		},
	}
	portMap, err := resolveServicePorts(headlessSvc, pod, []appPort{dashboardPort})
	require.NoError(t, err)
	assert.Equal(t, map[int]uint16{8265: 8265}, portMap)

	udpSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "udp-svc", Namespace: "default"},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{
				{Name: "dashboard", Port: 8265, Protocol: corev1.ProtocolUDP},
			},
		},
	}
	_, err = resolveServicePorts(udpSvc, pod, []appPort{dashboardPort})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "UDP protocol is not supported")
}

type fakeStreamConnection struct {
	closeChan chan bool
	closed    atomic.Bool
}

func newFakeStreamConnection() *fakeStreamConnection {
	return &fakeStreamConnection{
		closeChan: make(chan bool),
	}
}

func (c *fakeStreamConnection) CreateStream(_ http.Header) (httpstream.Stream, error) {
	return nil, assert.AnError
}

func (c *fakeStreamConnection) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		close(c.closeChan)
	}
	return nil
}

func (c *fakeStreamConnection) CloseChan() <-chan bool {
	return c.closeChan
}

func (c *fakeStreamConnection) SetIdleTimeout(_ time.Duration) {}

func (c *fakeStreamConnection) RemoveStreams(_ ...httpstream.Stream) {}

func TestPodTunnelActiveLifecycle(t *testing.T) {
	var disconnects atomic.Int32
	tunnel := newPodTunnel(nil, nil, "default", "demo-head-svc", []appPort{dashboardPort}, io.Discard, false, func() {
		disconnects.Add(1)
	})
	tunnel.dialWaitTimeout = 200 * time.Millisecond

	// Waiting with no active connection should time out cleanly.
	_, err := tunnel.getActive(context.Background(), 50*time.Millisecond)
	require.Error(t, err)

	// Launching getActive concurrently with setActive should wake the waiter.
	waiterDone := make(chan *activeForward, 1)
	go func() {
		af, getErr := tunnel.getActive(context.Background(), time.Second)
		if getErr == nil {
			waiterDone <- af
		}
	}()

	time.Sleep(20 * time.Millisecond)
	conn1 := newFakeStreamConnection()
	af1 := &activeForward{podName: "head-1", streamConn: conn1, portMap: map[int]uint16{8265: 8265}}
	tunnel.setActive(af1)

	select {
	case got := <-waiterDone:
		assert.Equal(t, "head-1", got.podName)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active forward")
	}

	// Clearing closes the active connection and notifies onDisconnect once.
	tunnel.clearActive()
	assert.True(t, conn1.closed.Load())
	assert.Equal(t, int32(1), disconnects.Load())
	tunnel.clearActive()
	assert.Equal(t, int32(1), disconnects.Load())

	// Re-activating works with a fresh ready channel.
	conn2 := newFakeStreamConnection()
	af2 := &activeForward{podName: "head-2", streamConn: conn2, portMap: map[int]uint16{8265: 8265}}
	tunnel.setActive(af2)
	got, err := tunnel.getActive(context.Background(), time.Second)
	require.NoError(t, err)
	assert.Equal(t, "head-2", got.podName)

	tunnel.closeActive()
	assert.True(t, conn2.closed.Load())
}
