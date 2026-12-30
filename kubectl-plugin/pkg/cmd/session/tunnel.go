package session

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/httpstream" //nolint:staticcheck // SA1019: avoid promoting indirect k8s.io/streaming dependency in go.mod.
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/kubernetes"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
	kubectlutil "k8s.io/kubectl/pkg/util"
	"k8s.io/kubectl/pkg/util/podutils"
)

const defaultDialWaitTimeout = 2 * time.Second

type activeForward struct {
	streamConn httpstream.Connection
	portMap    map[int]uint16
	podName    string
	requestID  atomic.Int64
	closeOnce  sync.Once
}

func (af *activeForward) close() {
	af.closeOnce.Do(func() {
		_ = af.streamConn.Close()
	})
}

func (af *activeForward) createStreams(servicePort int) (httpstream.Stream, httpstream.Stream, error) {
	remotePort, ok := af.portMap[servicePort]
	if !ok {
		return nil, nil, fmt.Errorf("port %d is not forwarded", servicePort)
	}

	reqID := af.requestID.Add(1)
	headers := http.Header{}
	headers.Set(corev1.StreamType, corev1.StreamTypeError)
	headers.Set(corev1.PortHeader, strconv.Itoa(int(remotePort)))
	headers.Set(corev1.PortForwardRequestIDHeader, strconv.FormatInt(reqID, 10))

	errorStream, err := af.streamConn.CreateStream(headers)
	if err != nil {
		af.close()
		return nil, nil, fmt.Errorf("error creating error stream: %w", err)
	}
	// Client does not write to the error stream.
	_ = errorStream.Close()

	headers.Set(corev1.StreamType, corev1.StreamTypeData)
	dataStream, err := af.streamConn.CreateStream(headers)
	if err != nil {
		af.streamConn.RemoveStreams(errorStream)
		af.close()
		return nil, nil, fmt.Errorf("error creating data stream: %w", err)
	}

	return dataStream, errorStream, nil
}

func (af *activeForward) bridgeConn(conn net.Conn, dataStream, errorStream httpstream.Stream, pipeMode bool) {
	defer func() {
		_ = conn.Close()
	}()

	type readAllResult struct {
		err     error
		message []byte
	}
	errorChan := make(chan readAllResult, 1)
	go func() {
		message, err := io.ReadAll(errorStream)
		errorChan <- readAllResult{message: message, err: err}
	}()

	localError := make(chan struct{})
	localDone := make(chan struct{})
	remoteDone := make(chan struct{})

	go func() {
		defer close(remoteDone)
		_, _ = io.Copy(conn, dataStream)
	}()

	go func() {
		defer close(localDone)
		defer func() {
			_ = dataStream.Close()
		}()
		if _, err := io.Copy(dataStream, conn); err != nil && !isClosedNetworkError(err) {
			close(localError)
		}
	}()

	if pipeMode {
		select {
		case <-remoteDone:
		case <-localDone:
		case <-localError:
		}
	} else {
		select {
		case <-remoteDone:
		case <-localError:
		}
	}

	_ = conn.Close()
	// Reset dataStream before waiting on errorChan so blocked writes cannot deadlock errorStream.
	_ = dataStream.Reset()

	errResult := <-errorChan
	af.streamConn.RemoveStreams(errorStream, dataStream)
	if errResult.err != nil || len(errResult.message) > 0 {
		af.close()
	}
}

func isClosedNetworkError(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "use of closed network connection")
}

type podTunnel struct {
	kubeClient      kubernetes.Interface
	restConfig      *restclient.Config
	out             io.Writer
	onDisconnect    func()
	connectFn       func(context.Context) (*activeForward, error)
	ready           chan struct{}
	active          *activeForward
	namespace       string
	svcName         string
	appPorts        []appPort
	dialWaitTimeout time.Duration
	mu              sync.Mutex
	verbose         bool
}

func newPodTunnel(
	kubeClient kubernetes.Interface,
	restConfig *restclient.Config,
	namespace string,
	svcName string,
	appPorts []appPort,
	out io.Writer,
	verbose bool,
	onDisconnect func(),
) *podTunnel {
	t := &podTunnel{
		kubeClient:      kubeClient,
		restConfig:      restConfig,
		namespace:       namespace,
		svcName:         svcName,
		appPorts:        appPorts,
		out:             out,
		verbose:         verbose,
		onDisconnect:    onDisconnect,
		ready:           make(chan struct{}),
		dialWaitTimeout: defaultDialWaitTimeout,
	}
	t.connectFn = t.connect
	return t
}

func (t *podTunnel) setActive(af *activeForward) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active = af
	select {
	case <-t.ready:
	default:
		close(t.ready)
	}
}

func (t *podTunnel) clearActive() {
	t.mu.Lock()
	af := t.active
	if af != nil {
		t.active = nil
		t.ready = make(chan struct{})
	}
	t.mu.Unlock()

	if af != nil {
		af.close()
		if t.onDisconnect != nil {
			t.onDisconnect()
		}
	}
}

func (t *podTunnel) closeActive() {
	t.mu.Lock()
	af := t.active
	t.mu.Unlock()
	if af != nil {
		af.close()
	}
}

func (t *podTunnel) getActive(ctx context.Context, waitTimeout time.Duration) (*activeForward, error) {
	timer := time.NewTimer(waitTimeout)
	defer timer.Stop()

	for {
		t.mu.Lock()
		if t.active != nil {
			af := t.active
			t.mu.Unlock()
			return af, nil
		}
		ready := t.ready
		t.mu.Unlock()

		select {
		case <-ready:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, fmt.Errorf("port-forward to service %s/%s is not connected", t.namespace, t.svcName)
		}
	}
}

func (t *podTunnel) dialPipe(ctx context.Context, servicePort int) (net.Conn, error) {
	af, err := t.getActive(ctx, t.dialWaitTimeout)
	if err != nil {
		return nil, err
	}
	dataStream, errorStream, err := af.createStreams(servicePort)
	if err != nil {
		return nil, err
	}
	clientConn, serverConn := net.Pipe()
	go af.bridgeConn(serverConn, dataStream, errorStream, true)
	return clientConn, nil
}

func (t *podTunnel) forwardTCPConn(ctx context.Context, conn net.Conn, servicePort int) {
	af, err := t.getActive(ctx, t.dialWaitTimeout)
	if err != nil {
		_ = conn.Close()
		return
	}
	dataStream, errorStream, err := af.createStreams(servicePort)
	if err != nil {
		_ = conn.Close()
		return
	}
	af.bridgeConn(conn, dataStream, errorStream, false)
}

func (t *podTunnel) run(ctx context.Context) {
	defer t.clearActive()

	for {
		if ctx.Err() != nil {
			return
		}

		af, err := t.connectFn(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			_, _ = fmt.Fprintf(t.out, "failed to port-forward: %v. Retrying in %v ...\n\n", err, reconnectDelay)
		} else if ctx.Err() != nil {
			af.close()
			return
		} else {
			t.setActive(af)
			if t.verbose {
				_, _ = fmt.Fprintf(t.out, "Forwarding connected to pod %s/%s\n", t.namespace, af.podName)
			}

			select {
			case <-ctx.Done():
				af.close()
				return
			case <-af.streamConn.CloseChan():
			}

			t.clearActive()
			if ctx.Err() != nil {
				return
			}
			_, _ = fmt.Fprintf(t.out, "lost connection to pod %s. Retrying in %v ...\n\n", af.podName, reconnectDelay)
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(reconnectDelay):
		}
	}
}

func (t *podTunnel) connect(ctx context.Context) (*activeForward, error) {
	svc, err := t.kubeClient.CoreV1().Services(t.namespace).Get(ctx, t.svcName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("failed to get service %s/%s: %w", t.namespace, t.svcName, err)
	}
	if len(svc.Spec.Selector) == 0 {
		return nil, fmt.Errorf("service %s/%s has no pod selector", t.namespace, t.svcName)
	}

	selector := labels.SelectorFromSet(svc.Spec.Selector).String()
	podList, err := t.kubeClient.CoreV1().Pods(t.namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("failed to list pods for service %s/%s: %w", t.namespace, t.svcName, err)
	}

	pod, portMap, err := selectTargetPod(svc, podList.Items, t.appPorts)
	if err != nil {
		return nil, err
	}

	streamConn, err := dialPodPortForward(t.kubeClient, t.restConfig, t.namespace, pod.Name)
	if err != nil {
		return nil, err
	}

	return &activeForward{
		podName:    pod.Name,
		streamConn: streamConn,
		portMap:    portMap,
	}, nil
}

func selectTargetPod(svc *corev1.Service, pods []corev1.Pod, appPorts []appPort) (*corev1.Pod, map[int]uint16, error) {
	candidates := make([]*corev1.Pod, 0, len(pods))
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodRunning && p.DeletionTimestamp == nil {
			candidates = append(candidates, p)
		}
	}
	if len(candidates) == 0 {
		return nil, nil, fmt.Errorf("no running pod found for service %s/%s", svc.Namespace, svc.Name)
	}

	sort.Sort(sort.Reverse(podutils.ActivePods(candidates)))
	pod := candidates[0]
	portMap, err := resolveServicePorts(svc, pod, appPorts)
	if err != nil {
		return nil, nil, err
	}
	return pod, portMap, nil
}

func resolveServicePorts(svc *corev1.Service, pod *corev1.Pod, appPorts []appPort) (map[int]uint16, error) {
	if err := checkUDPOnlyServicePorts(svc, appPorts); err != nil {
		return nil, err
	}

	portMap := make(map[int]uint16, len(appPorts))
	for _, p := range appPorts {
		if p.port <= 0 || p.port > math.MaxInt32 {
			return nil, fmt.Errorf("invalid service port %d", p.port)
		}
		containerPort, err := kubectlutil.LookupContainerPortNumberByServicePort(*svc, *pod, int32(p.port))
		if err != nil {
			return nil, fmt.Errorf("failed to resolve service port %d for service %s/%s: %w", p.port, svc.Namespace, svc.Name, err)
		}
		if containerPort <= 0 || containerPort > math.MaxUint16 {
			return nil, fmt.Errorf("resolved container port %d for service port %d is out of range", containerPort, p.port)
		}
		portMap[p.port] = uint16(containerPort)
	}
	return portMap, nil
}

func checkUDPOnlyServicePorts(svc *corev1.Service, appPorts []appPort) error {
	udpPorts := sets.New[int]()
	tcpPorts := sets.New[int]()
	for _, sp := range svc.Spec.Ports {
		portNum := int(sp.Port)
		switch sp.Protocol {
		case corev1.ProtocolUDP:
			udpPorts.Insert(portNum)
		case corev1.ProtocolTCP, "":
			tcpPorts.Insert(portNum)
		}
	}
	udpOnly := udpPorts.Difference(tcpPorts)
	for _, p := range appPorts {
		if udpOnly.Has(p.port) {
			return fmt.Errorf("UDP protocol is not supported for service %s/%s port %d", svc.Namespace, svc.Name, p.port)
		}
	}
	return nil
}

func dialPodPortForward(
	kubeClient kubernetes.Interface,
	restConfig *restclient.Config,
	namespace string,
	podName string,
) (httpstream.Connection, error) {
	req := kubeClient.CoreV1().RESTClient().Post().
		Resource("pods").
		Namespace(namespace).
		Name(podName).
		SubResource("portforward")
	pfURL := req.URL()

	transport, upgrader, err := spdy.RoundTripperFor(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create SPDY round tripper: %w", err)
	}
	spdyDialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, pfURL)

	dialer := spdyDialer
	if !cmdutil.PortForwardWebsockets.IsDisabled() {
		tunnelingDialer, err := portforward.NewSPDYOverWebsocketDialer(pfURL, restConfig)
		if err != nil {
			return nil, fmt.Errorf("failed to create websocket port-forward dialer: %w", err)
		}
		dialer = portforward.NewFallbackDialer(tunnelingDialer, spdyDialer, func(err error) bool {
			return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
		})
	}

	streamConn, protocol, err := dialer.Dial(portforward.PortForwardProtocolV1Name)
	if err != nil {
		return nil, fmt.Errorf("error upgrading connection: %w", err)
	}
	if protocol != portforward.PortForwardProtocolV1Name {
		_ = streamConn.Close()
		return nil, fmt.Errorf("unable to negotiate protocol: client supports %q, server returned %q", portforward.PortForwardProtocolV1Name, protocol)
	}
	return streamConn, nil
}
