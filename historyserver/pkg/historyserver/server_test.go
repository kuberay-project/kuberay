package historyserver

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/emicklei/go-restful/v3"
	"k8s.io/client-go/rest"

	"github.com/ray-project/kuberay/historyserver/pkg/collector/types"
)

func TestNewServerHandlerLiveProxyTimeout(t *testing.T) {
	cliMgr := &ClientManager{configs: []*rest.Config{{Host: "http://127.0.0.1:8080"}}}

	tests := []struct {
		name               string
		useKubernetesProxy bool
		timeout            time.Duration
		wantErr            bool
	}{
		{name: "direct proxy", useKubernetesProxy: false, timeout: 90 * time.Second},
		{name: "kubernetes proxy", useKubernetesProxy: true, timeout: 75 * time.Second},
		{name: "zero timeout", timeout: 0, wantErr: true},
		{name: "negative timeout", timeout: -5 * time.Second, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, err := NewServerHandler(&types.RayHistoryServerConfig{}, "/dashboard", nil, cliMgr, nil, tc.useKubernetesProxy, false, true, tc.timeout)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for timeout %s, got nil", tc.timeout)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if h.httpClient.Timeout != tc.timeout {
				t.Errorf("httpClient.Timeout = %s, want %s", h.httpClient.Timeout, tc.timeout)
			}
		})
	}
}

func TestRedirectRequestLiveProxyTimeout(t *testing.T) {
	releaseSlow := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/slow") {
			select {
			case <-releaseSlow:
			case <-r.Context().Done():
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(func() {
		close(releaseSlow)
		upstream.Close()
	})

	cliMgr := &ClientManager{configs: []*rest.Config{{Host: upstream.URL}}}
	h, err := NewServerHandler(&types.RayHistoryServerConfig{}, "/dashboard", nil, cliMgr, nil, true, false, true, 150*time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	call := func(path string) *httptest.ResponseRecorder {
		req := restful.NewRequest(httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		req.SetAttribute(ATTRIBUTE_SERVICE_NAME, ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: 8265})
		rec := httptest.NewRecorder()
		h.redirectRequest(req, restful.NewResponse(rec))
		return rec
	}

	if rec := call("/api/fast"); rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("fast request got status=%d body=%q, want 200 ok", rec.Code, rec.Body.String())
	}

	start := time.Now()
	if rec := call("/api/slow"); rec.Code != http.StatusBadGateway {
		t.Fatalf("slow request status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
	if elapsed := time.Since(start); elapsed >= 2*time.Second {
		t.Errorf("slow request took %s, expected timeout around 150ms", elapsed)
	}
}

func TestRedirectRequestExtendsWriteDeadline(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(200 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(upstream.Close)

	cliMgr := &ClientManager{configs: []*rest.Config{{Host: upstream.URL}}}
	h, err := NewServerHandler(&types.RayHistoryServerConfig{}, "/dashboard", nil, cliMgr, nil, true, false, true, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	ws := new(restful.WebService)
	ws.Route(ws.GET("/proxy").To(func(req *restful.Request, resp *restful.Response) {
		req.SetAttribute(ATTRIBUTE_SERVICE_NAME, ServiceInfo{ServiceName: "head-svc", Namespace: "default", Port: 8265})
		h.redirectRequest(req, resp)
	}))
	container := restful.NewContainer()
	container.Add(ws)

	srv := httptest.NewUnstartedServer(container)
	srv.Config.WriteTimeout = 80 * time.Millisecond
	srv.Start()
	t.Cleanup(srv.Close)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/proxy", nil)
	if err != nil {
		t.Fatalf("failed to create request: %v", err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("proxied request failed despite extended write deadline: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("failed to read response body: %v", err)
	}
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("got status=%d body=%q, want 200 ok", resp.StatusCode, string(body))
	}
}
