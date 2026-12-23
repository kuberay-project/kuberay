package session

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/cli-runtime/pkg/genericiooptions"
	cmdutil "k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/kubectl/pkg/util/templates"

	"github.com/ray-project/kuberay/kubectl-plugin/pkg/util"
	"github.com/ray-project/kuberay/kubectl-plugin/pkg/util/client"
	"github.com/ray-project/kuberay/kubectl-plugin/pkg/util/completion"
)

type appPort struct {
	name string
	role string
	port int
	http bool
}

type SessionOptions struct {
	cmdFactory     cmdutil.Factory
	ioStreams      *genericiooptions.IOStreams
	currentContext string
	ResourceType   util.ResourceType
	ResourceName   string
	namespace      string
	Verbose        bool
}

const reconnectDelay = 3 * time.Second

var (
	dashboardPort = appPort{
		name: "Ray Dashboard",
		role: "dashboard",
		port: 8265,
		http: true,
	}
	clientPort = appPort{
		name: "Ray Interactive Client",
		port: 10001,
	}
	servePort = appPort{
		name: "Ray Serve",
		role: "serve",
		port: 8000,
		http: true,
	}
)

var (
	sessionLong = templates.LongDesc(`
		Forward local ports to the Ray resources.

		Forward different local ports depending on the resource type: RayCluster, RayJob, or RayService.
		HTTP endpoints are served on a per-resource .localhost hostname so browser state stays separated across resources.
	`)

	sessionExample = templates.Examples(`
		# Without specifying the resource type, forward local ports to the Ray cluster
		kubectl ray session my-raycluster

		# Forward local ports to the Ray cluster
		kubectl ray session raycluster/my-raycluster

		# Forward local ports to the Ray cluster used for the Ray job
		kubectl ray session rayjob/my-rayjob

		# Forward local ports to the Ray cluster used for the RayService resource
		kubectl ray session rayservice/my-rayservice
	`)
)

func NewSessionOptions(cmdFactory cmdutil.Factory, streams genericiooptions.IOStreams) *SessionOptions {
	return &SessionOptions{
		cmdFactory: cmdFactory,
		ioStreams:  &streams,
	}
}

func NewSessionCommand(cmdFactory cmdutil.Factory, streams genericiooptions.IOStreams) *cobra.Command {
	options := NewSessionOptions(cmdFactory, streams)

	cmd := &cobra.Command{
		Use:     "session (RAYCLUSTER | TYPE/NAME)",
		Short:   "Forward local ports to the Ray resources.",
		Long:    sessionLong,
		Example: sessionExample,
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) != 1 {
				return cmdutil.UsageErrorf(cmd, "accepts 1 arg, received %d\n%s", len(args), cmd.Use)
			}
			return nil
		},
		ValidArgsFunction: completion.RayClusterResourceNameCompletionFunc(cmdFactory),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := options.Complete(cmd, args); err != nil {
				return err
			}
			return options.Run(cmd.Context(), cmdFactory)
		},
	}

	cmd.Flags().BoolVarP(&options.Verbose, "verbose", "v", false, "verbose output")

	return cmd
}

func (options *SessionOptions) Complete(cmd *cobra.Command, args []string) error {
	namespace, _, err := options.cmdFactory.ToRawKubeConfigLoader().Namespace()
	if err != nil {
		return fmt.Errorf("failed to get namespace: %w", err)
	}
	options.namespace = namespace

	context, err := cmd.Flags().GetString("context")
	if err != nil || context == "" {
		config, err := options.cmdFactory.ToRawKubeConfigLoader().RawConfig()
		if err != nil {
			return fmt.Errorf("error retrieving raw config: %w", err)
		}
		context = config.CurrentContext
	}
	options.currentContext = context

	typeAndName := strings.Split(args[0], "/")
	if len(typeAndName) == 1 {
		options.ResourceType = util.RayCluster
		options.ResourceName = typeAndName[0]
	} else {
		if len(typeAndName) != 2 || typeAndName[1] == "" {
			return cmdutil.UsageErrorf(cmd, "invalid resource type/name: %s", args[0])
		}

		switch typeAndName[0] {
		case string(util.RayCluster):
			options.ResourceType = util.RayCluster
		case string(util.RayJob):
			options.ResourceType = util.RayJob
		case string(util.RayService):
			options.ResourceType = util.RayService
		default:
			return cmdutil.UsageErrorf(cmd, "unsupported resource type: %s", typeAndName[0])
		}

		options.ResourceName = typeAndName[1]
	}

	return nil
}

func (options *SessionOptions) Run(ctx context.Context, factory cmdutil.Factory) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	k8sClient, err := client.NewClient(factory)
	if err != nil {
		return fmt.Errorf("failed to create client: %w", err)
	}

	svcName, err := k8sClient.GetRayHeadSvcName(ctx, options.namespace, options.ResourceType, options.ResourceName)
	if err != nil {
		return err
	}
	if svcName == "" {
		return fmt.Errorf("the head service of %s %s/%s is not available yet", options.ResourceType, options.namespace, options.ResourceName)
	}

	restConfig, err := factory.ToRESTConfig()
	if err != nil {
		return fmt.Errorf("failed to get REST config: %w", err)
	}

	svc, err := k8sClient.KubernetesClient().CoreV1().Services(options.namespace).Get(ctx, svcName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get head service %s/%s: %w", options.namespace, svcName, err)
	}

	var appPorts []appPort
	switch options.ResourceType {
	case util.RayCluster:
		appPorts = []appPort{dashboardPort, clientPort}
	case util.RayJob:
		appPorts = []appPort{dashboardPort}
	case util.RayService:
		appPorts = []appPort{dashboardPort, servePort}
	default:
		return fmt.Errorf("unsupported resource type: %s", options.ResourceType)
	}

	apiServerHost := restConfig.Host
	if parsed, parseErr := url.Parse(restConfig.Host); parseErr == nil && parsed.Host != "" {
		apiServerHost = parsed.Host
	}

	type endpoint struct {
		host      string
		listeners []loopbackListener
		appPort   appPort
	}

	endpoints := make([]endpoint, 0, len(appPorts))
	closeAllListeners := func() {
		for _, ep := range endpoints {
			for _, ln := range ep.listeners {
				_ = ln.Close()
			}
		}
	}

	for _, p := range appPorts {
		listeners, listenErr := listenLoopback(ctx, p.port)
		if listenErr != nil {
			closeAllListeners()
			return fmt.Errorf("failed to listen on local port %d: %w", p.port, listenErr)
		}
		ep := endpoint{
			appPort:   p,
			listeners: listeners,
		}
		if p.http {
			ep.host = sessionHostname(apiServerHost, options.namespace, options.ResourceType, options.ResourceName, svc.Name, string(svc.UID), p.role)
		}
		endpoints = append(endpoints, ep)
	}
	defer closeAllListeners()

	out := options.ioStreams.Out
	_, _ = fmt.Fprintf(out, "Forwarding ports to service %s\n", svcName)
	for _, ep := range endpoints {
		if ep.appPort.http {
			_, _ = fmt.Fprintf(out, "%s: http://%s:%d\n", ep.appPort.name, ep.host, ep.appPort.port)
		} else {
			_, _ = fmt.Fprintf(out, "%s: http://localhost:%d\n", ep.appPort.name, ep.appPort.port)
		}
	}
	_, _ = fmt.Fprintln(out)

	var (
		transportsMu sync.Mutex
		transports   []*http.Transport
		servers      []*http.Server
	)

	tunnel := newPodTunnel(k8sClient.KubernetesClient(), restConfig, options.namespace, svcName, appPorts, out, options.Verbose, func() {
		transportsMu.Lock()
		snapshot := append([]*http.Transport(nil), transports...)
		transportsMu.Unlock()
		for _, tr := range snapshot {
			tr.CloseIdleConnections()
		}
	})

	for _, ep := range endpoints {
		if !ep.appPort.http {
			continue
		}
		port := ep.appPort.port
		tr := &http.Transport{
			DialContext: func(dialCtx context.Context, _, _ string) (conn loopbackConn, err error) {
				return tunnel.dialPipe(dialCtx, port)
			},
			ForceAttemptHTTP2:   false,
			DisableCompression:  true,
			IdleConnTimeout:     90 * time.Second,
			MaxIdleConnsPerHost: 32,
		}
		transports = append(transports, tr)
		proxy := newSessionReverseProxy(ep.host, port, tr)
		handler := newSessionHTTPHandler(ep.appPort.name, ep.host, port, proxy)
		srv := &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 10 * time.Second,
		}
		servers = append(servers, srv)
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		tunnel.run(ctx)
	})

	serverIdx := 0
	for _, ep := range endpoints {
		if ep.appPort.http {
			srv := servers[serverIdx]
			serverIdx++
			for _, ln := range ep.listeners {
				wg.Go(func() {
					_ = srv.Serve(ln)
				})
			}
		} else {
			port := ep.appPort.port
			for _, ln := range ep.listeners {
				wg.Go(func() {
					serveTCPListener(ctx, ln, func(conn loopbackConn) {
						tunnel.forwardTCPConn(ctx, conn, port)
					})
				})
			}
		}
	}

	<-ctx.Done()
	for _, srv := range servers {
		_ = srv.Close()
	}
	closeAllListeners()
	tunnel.closeActive()

	wg.Wait()
	return nil
}
