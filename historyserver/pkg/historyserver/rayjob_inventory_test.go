package historyserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/emicklei/go-restful/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/ray-project/kuberay/historyserver/pkg/utils"
	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

func newRayJobInventoryHandler(t *testing.T, objects []client.Object, sessions []utils.ClusterInfo, enableLiveClusters, enableRayJobInventory bool) *ServerHandler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := rayv1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add Ray types to scheme: %v", err)
	}
	return &ServerHandler{
		reader:                &mockStorageReader{clusters: sessions},
		clientManager:         &ClientManager{clients: []client.Client{fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()}},
		enableLiveClusters:    enableLiveClusters,
		enableRayJobInventory: enableRayJobInventory,
	}
}

func getRayJobInventory(t *testing.T, handler *ServerHandler) (*httptest.ResponseRecorder, []RayJobInventoryEntry) {
	t.Helper()
	previousContainer := restful.DefaultContainer
	restful.DefaultContainer = restful.NewContainer()
	t.Cleanup(func() { restful.DefaultContainer = previousContainer })
	registerRayJobInventory(handler)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/rayjobs", nil)
	resp := httptest.NewRecorder()
	restful.DefaultContainer.ServeHTTP(resp, req)

	var entries []RayJobInventoryEntry
	if resp.Code == http.StatusOK {
		if err := json.Unmarshal(resp.Body.Bytes(), &entries); err != nil {
			t.Fatalf("failed to decode inventory response %q: %v", resp.Body.String(), err)
		}
	}
	return resp, entries
}

func TestRayJobInventory(t *testing.T) {
	jobs := []client.Object{
		&rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "job-with-history"},
			Status: rayv1.RayJobStatus{
				JobStatus:           rayv1.JobStatusRunning,
				JobDeploymentStatus: rayv1.JobDeploymentStatusRunning,
				RayClusterName:      "cluster-a",
			},
		},
		&rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "job-borrowing-cluster"},
			Status:     rayv1.RayJobStatus{RayClusterName: "shared"},
		},
		&rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{Namespace: "team-b", Name: "job-waiting"},
			Status: rayv1.RayJobStatus{
				JobStatus:           rayv1.JobStatusPending,
				JobDeploymentStatus: rayv1.JobDeploymentStatusInitializing,
			},
		},
	}
	sessions := []utils.ClusterInfo{
		{Namespace: "team-a", Name: "cluster-a", SessionName: "session_2026-01-11_19-38-40_146706_2", OwnerKind: "rayjob", OwnerName: "job-with-history"},
		// An earlier retry's cluster still belongs to the job.
		{Namespace: "team-a", Name: "cluster-a-old", SessionName: "session_2026-01-11_19-00-00_146706_1", OwnerKind: "RaYjOb", OwnerName: "job-with-history"},
		// A cluster borrowed through clusterSelector belongs to another job.
		{Namespace: "team-a", Name: "shared", SessionName: "session_2026-01-11_19-00-00_146706_9", OwnerKind: "rayjob", OwnerName: "job-other"},
	}

	resp, entries := getRayJobInventory(t, newRayJobInventoryHandler(t, jobs, sessions, false, true))
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", resp.Code, resp.Body.String())
	}
	if len(entries) != 3 {
		t.Fatalf("expected 3 RayJobs, got %d: %+v", len(entries), entries)
	}

	wantOrder := []string{"team-a/job-borrowing-cluster", "team-a/job-with-history", "team-b/job-waiting"}
	for i, entry := range entries {
		if entry.Namespace+"/"+entry.Name != wantOrder[i] {
			t.Errorf("entry %d = %s/%s, want %s", i, entry.Namespace, entry.Name, wantOrder[i])
		}
	}

	withHistory := entries[1]
	if want := []string{"session_2026-01-11_19-00-00_146706_1", "session_2026-01-11_19-38-40_146706_2"}; len(withHistory.Sessions) != 2 || withHistory.Sessions[0] != want[0] || withHistory.Sessions[1] != want[1] {
		t.Errorf("job-with-history sessions = %v, want %v", withHistory.Sessions, want)
	}
	if !withHistory.HistoryAvailable {
		t.Error("job-with-history should report historyAvailable")
	}
	if withHistory.JobStatus != "RUNNING" || withHistory.JobDeploymentStatus != "Running" || withHistory.RayCluster != "cluster-a" {
		t.Errorf("job-with-history status fields = %+v", withHistory)
	}

	borrowing := entries[0]
	if len(borrowing.Sessions) != 0 || borrowing.HistoryAvailable {
		t.Errorf("job-borrowing-cluster must not inherit another job's sessions: %+v", borrowing)
	}

	waiting := entries[2]
	if waiting.Sessions == nil || len(waiting.Sessions) != 0 || waiting.HistoryAvailable {
		t.Errorf("job-waiting sessions = %v (want empty, non-nil) and historyAvailable false", waiting.Sessions)
	}
	if waiting.RayCluster != "" {
		t.Errorf("job-waiting rayCluster = %q, want empty", waiting.RayCluster)
	}
}

func TestRayJobInventoryLiveSessionFollowsLiveClustersFlag(t *testing.T) {
	jobs := []client.Object{
		&rayv1.RayJob{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "job-running"},
			Status:     rayv1.RayJobStatus{RayClusterName: "cluster-running"},
		},
	}
	clusters := []client.Object{
		&rayv1.RayCluster{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "cluster-running"}},
	}

	t.Run("Offers a live session when live clusters are enabled", func(t *testing.T) {
		resp, entries := getRayJobInventory(t, newRayJobInventoryHandler(t, append(jobs, clusters...), nil, true, true))
		if resp.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", resp.Code, resp.Body.String())
		}
		if len(entries) != 1 || len(entries[0].Sessions) != 1 || entries[0].Sessions[0] != "live" {
			t.Fatalf("expected the running RayJob to offer session %q, got %+v", "live", entries)
		}
	})

	t.Run("Omits a live session when live clusters are disabled", func(t *testing.T) {
		resp, entries := getRayJobInventory(t, newRayJobInventoryHandler(t, append(jobs, clusters...), nil, false, true))
		if resp.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", resp.Code, resp.Body.String())
		}
		if len(entries) != 1 || len(entries[0].Sessions) != 0 || entries[0].HistoryAvailable {
			t.Fatalf("expected no sessions while live clusters are disabled, got %+v", entries)
		}
	})
}

func TestRayJobInventoryDisabledByDefault(t *testing.T) {
	resp, _ := getRayJobInventory(t, newRayJobInventoryHandler(t, nil, nil, false, false))
	if resp.Code != http.StatusNotFound {
		t.Fatalf("expected /rayjobs to stay unregistered, got %d: %s", resp.Code, resp.Body.String())
	}
}
