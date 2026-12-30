package e2e

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Calling ray plugin `session` command", Ordered, func() {
	var namespace string

	BeforeEach(func() {
		namespace = createTestNamespace()
		deployTestRayCluster(namespace)
		DeferCleanup(func() {
			deleteTestNamespace(namespace)
			namespace = ""
		})
	})

	It("succeed in forwarding RayCluster and should be able to cancel", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cmd, dashboardURLCh := startSessionWithDashboardURL(ctx, namespace, "raycluster-kuberay")
		// Make sure we kill the whole process group, even if the test is failure
		defer cleanUpCmdProcessAndCheckPortForwarding(cmd)

		done := make(chan error, 1)
		go func() {
			done <- cmd.Wait()
		}()

		dashboardURL := waitForDashboardURL(dashboardURLCh)
		httpClient := newLocalhostLoopbackClient()

		// Send a request to the per-resource dashboard URL, it should succeed
		Eventually(func(g Gomega) {
			status, err := httpGetStatus(ctx, httpClient, dashboardURL)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(status).To(Equal(http.StatusOK))
		}, 10*time.Second, 500*time.Millisecond).Should(Succeed())

		// Requests with bare localhost Host should be rejected with 421 Misdirected Request
		status, err := httpGetStatus(ctx, httpClient, "http://localhost:8265")
		Expect(err).NotTo(HaveOccurred())
		Expect(status).To(Equal(http.StatusMisdirectedRequest))

		pgid, err := syscall.Getpgid(cmd.Process.Pid)
		Expect(err).NotTo(HaveOccurred())

		// Send Interrupt signal to the process group
		// This will also send the signal to all child processes
		err = syscall.Kill(-pgid, syscall.SIGINT)
		Expect(err).NotTo(HaveOccurred())

		select {
		case err = <-done:
			if err != nil {
				exitErr := &exec.ExitError{}
				Expect(errors.As(err, &exitErr)).To(BeTrue())
				ws := exitErr.Sys().(syscall.WaitStatus)
				Expect(ws.Signal()).To(Equal(syscall.SIGINT))
			}
		case <-time.After(3 * time.Second):
			Fail("kubectl ray session did not terminate after SIGINT")
		}
	})

	It("should reconnect after pod connection is lost", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sessionCmd, dashboardURLCh := startSessionWithDashboardURL(ctx, namespace, "raycluster-kuberay")
		// Make sure we kill the whole process group, even if the test is failure
		defer cleanUpCmdProcessAndCheckPortForwarding(sessionCmd)
		GinkgoWriter.Printf("[%s] session started pid=%d namespace=%s\n", time.Now().Format(time.RFC3339Nano), sessionCmd.Process.Pid, namespace)

		dashboardURL := waitForDashboardURL(dashboardURLCh)
		httpClient := newLocalhostLoopbackClient()

		// Send a request to the per-resource dashboard URL, it should succeed
		Eventually(func(g Gomega) {
			status, err := httpGetStatus(ctx, httpClient, dashboardURL)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(status).To(Equal(http.StatusOK))
		}, 10*time.Second, 500*time.Millisecond).Should(Succeed())

		// Get the current head pod name
		cmd := exec.Command("kubectl", "get", "--namespace", namespace, "raycluster/raycluster-kuberay", "-o", "jsonpath={.status.head.podName}")
		output, err := cmd.CombinedOutput()
		Expect(err).NotTo(HaveOccurred())
		oldPodName := strings.TrimSpace(string(output))
		Expect(oldPodName).NotTo(BeEmpty())
		GinkgoWriter.Printf("[%s] old head pod=%q\n", time.Now().Format(time.RFC3339Nano), oldPodName)
		var newPodName string

		// Delete the pod
		cmd = exec.Command("kubectl", "delete", "--namespace", namespace, "pod", oldPodName)
		output, err = cmd.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), "kubectl delete output: %s", string(output))
		GinkgoWriter.Printf("[%s] delete completed output=%q\n", time.Now().Format(time.RFC3339Nano), string(output))

		// Wait for the current replacement pod to be ready. Resolve the current head
		// pod on every attempt because it may be replaced again while becoming ready.
		Eventually(func(g Gomega) {
			cmd := exec.Command("kubectl", "get", "--namespace", namespace, "raycluster/raycluster-kuberay", "-o", "jsonpath={.status.head.podName}")
			output, err := cmd.CombinedOutput()
			g.Expect(err).NotTo(HaveOccurred(), "failed to get the current head pod: %s", string(output))

			candidatePodName := strings.TrimSpace(string(output))
			g.Expect(candidatePodName).NotTo(BeEmpty(), "current head pod name is empty")
			g.Expect(candidatePodName).NotTo(Equal(oldPodName), "head pod has not changed")

			cmd = exec.Command(
				"kubectl", "get", "--namespace", namespace, "pod", candidatePodName,
				"-o", "jsonpath={.status.conditions[?(@.type==\"Ready\")].status}",
			)
			output, err = cmd.CombinedOutput()
			g.Expect(err).NotTo(HaveOccurred(), "failed to get replacement head pod %q: %s", candidatePodName, string(output))
			g.Expect(strings.TrimSpace(string(output))).To(Equal("True"), "replacement head pod %q is not ready", candidatePodName)

			newPodName = candidatePodName
		}, 180*time.Second, 1*time.Second).Should(Succeed())
		GinkgoWriter.Printf("[%s] replacement head pod ready=%q\n", time.Now().Format(time.RFC3339Nano), newPodName)

		// Send a request to the per-resource dashboard URL, it should succeed
		Eventually(func(g Gomega) {
			status, err := httpGetStatus(ctx, httpClient, dashboardURL)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(status).To(Equal(http.StatusOK))
		}, 60*time.Second, 500*time.Millisecond).Should(Succeed())
	})

	It("should not succeed", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cmd := exec.CommandContext(ctx, "kubectl", "ray", "session", "--namespace", namespace, "fakeclustername")
		output, err := cmd.CombinedOutput()

		Expect(err).To(HaveOccurred())
		Expect(output).ToNot(ContainElements("fakeclustername"))
	})

	It("should stop forwarding cleanly when only the session PID is signaled", func() {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		cmd, dashboardURLCh := startSessionWithDashboardURL(ctx, namespace, "raycluster-kuberay")
		defer cleanUpCmdProcessAndCheckPortForwarding(cmd)

		done := make(chan error, 1)
		go func() {
			done <- cmd.Wait()
		}()

		dashboardURL := waitForDashboardURL(dashboardURLCh)
		httpClient := newLocalhostLoopbackClient()

		Eventually(func(g Gomega) {
			status, err := httpGetStatus(ctx, httpClient, dashboardURL)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(status).To(Equal(http.StatusOK))
		}, 30*time.Second, 500*time.Millisecond).Should(Succeed())

		// Signal the session PID only, not the process group.
		err := syscall.Kill(cmd.Process.Pid, syscall.SIGTERM)
		Expect(err).NotTo(HaveOccurred())

		select {
		case <-done:
		case <-time.After(30 * time.Second):
			Fail("kubectl ray session did not terminate after SIGTERM")
		}
	})
})

type dashboardURLWriter struct {
	ch   chan string
	buf  bytes.Buffer
	mu   sync.Mutex
	sent bool
}

func (w *dashboardURLWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sent {
		return len(p), nil
	}
	w.buf.Write(p)
	for {
		line, err := w.buf.ReadString('\n')
		if err != nil {
			// Incomplete line; put it back and wait for the next Write.
			w.buf.WriteString(line)
			break
		}
		if rawURL, ok := strings.CutPrefix(strings.TrimSpace(line), "Ray Dashboard: "); ok {
			w.ch <- rawURL
			w.sent = true
			close(w.ch)
			w.buf.Reset()
			break
		}
	}
	return len(p), nil
}

func startSessionWithDashboardURL(ctx context.Context, namespace, resource string) (*exec.Cmd, <-chan string) {
	GinkgoHelper()
	cmd := exec.CommandContext(ctx, "kubectl", "ray", "session", "--namespace", namespace, resource)
	// Run in its own process group so the deferred cleanup can kill the group
	// without signaling the test process itself.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	watcher := &dashboardURLWriter{ch: make(chan string, 1)}
	cmd.Stdout = io.MultiWriter(GinkgoWriter, watcher)
	cmd.Stderr = GinkgoWriter

	err := cmd.Start()
	Expect(err).NotTo(HaveOccurred())
	return cmd, watcher.ch
}

func waitForDashboardURL(ch <-chan string) string {
	GinkgoHelper()
	var dashboardURL string
	Eventually(ch, 30*time.Second, 100*time.Millisecond).Should(Receive(&dashboardURL))
	parsed, err := url.Parse(dashboardURL)
	Expect(err).NotTo(HaveOccurred())
	host := parsed.Hostname()
	Expect(host).To(HaveSuffix(".localhost"))
	Expect(host).NotTo(Equal("localhost"))
	return dashboardURL
}

// newLocalhostLoopbackClient resolves localhost and *.localhost directly to loopback
// so tests do not depend on the container's OS DNS configuration.
func newLocalhostLoopbackClient() *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	return &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err == nil && (strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost")) {
					conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort("127.0.0.1", port))
					if dialErr == nil {
						return conn, nil
					}
					return dialer.DialContext(ctx, network, net.JoinHostPort("::1", port))
				}
				return dialer.DialContext(ctx, network, addr)
			},
		},
	}
}

func httpGetStatus(ctx context.Context, client *http.Client, targetURL string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	return resp.StatusCode, nil
}

func cleanUpCmdProcessAndCheckPortForwarding(cmd *exec.Cmd) {
	pgid, _ := syscall.Getpgid(cmd.Process.Pid)
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
	// prevent zombie process
	_ = cmd.Wait()
	// Check if the port-forwarding process is still running
	_, err := exec.CommandContext(context.Background(), "lsof", "-i", ":8265").CombinedOutput()
	Expect(err).To(HaveOccurred())
}
