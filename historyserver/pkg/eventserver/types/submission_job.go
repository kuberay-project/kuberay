package types

import (
	"maps"
	"slices"
	"sync"
	"time"
)

// SubmissionJobConfig is the config of SUBMISSION_JOB_DEFINITION_EVENT.
// Ray masks the env_vars values in SerializedRuntimeEnv before export.
type SubmissionJobConfig struct {
	Metadata             map[string]string `json:"metadata"`
	SerializedRuntimeEnv string            `json:"serializedRuntimeEnv"`
}

// SubmissionJobStateTransition is one entry of SUBMISSION_JOB_LIFECYCLE_EVENT.
// Ray fills every field from the job's current JobInfo, so the latest
// transition holds the values the Ray Dashboard shows.
// Ref: https://github.com/ray-project/ray/blob/57eb4449db0fd947ffd304817e4e063bcf7adeb3/python/ray/dashboard/modules/job/common.py#L435-L442
type SubmissionJobStateTransition struct {
	State                  JobStatus `json:"state"`
	Timestamp              time.Time `json:"timestamp"`
	Message                string    `json:"message"`
	ErrorType              string    `json:"errorType"`
	DriverNodeID           string    `json:"driverNodeId"`
	DriverAgentHttpAddress string    `json:"driverAgentHttpAddress"`
	// DriverExitCode is nil until the entrypoint exits.
	DriverExitCode *int `json:"driverExitCode"`
}

func (t SubmissionJobStateTransition) GetState() string {
	return string(t.State)
}

func (t SubmissionJobStateTransition) GetTimestamp() time.Time {
	return t.Timestamp
}

// SubmissionJob is a job submitted through the Ray Jobs API, built from
// SUBMISSION_JOB_DEFINITION_EVENT and SUBMISSION_JOB_LIFECYCLE_EVENT.
// Unlike Job, it exists even when the entrypoint never starts a Ray driver.
type SubmissionJob struct {
	SubmissionID string              `json:"submissionId"`
	EntryPoint   string              `json:"entrypoint"`
	Config       SubmissionJobConfig `json:"config"`

	// StateTransitions is sorted by timestamp.
	StateTransitions []SubmissionJobStateTransition `json:"stateTransitions"`
}

// LatestTransition returns the most recent state transition, if any.
func (s SubmissionJob) LatestTransition() (SubmissionJobStateTransition, bool) {
	if len(s.StateTransitions) == 0 {
		return SubmissionJobStateTransition{}, false
	}
	return s.StateTransitions[len(s.StateTransitions)-1], true
}

// StartTime is when the job was submitted. Ray sets start_time when the job
// enters PENDING.
// Ref: https://github.com/ray-project/ray/blob/57eb4449db0fd947ffd304817e4e063bcf7adeb3/python/ray/dashboard/modules/job/job_manager.py#L548
func (s SubmissionJob) StartTime() time.Time {
	for _, tr := range slices.Backward(s.StateTransitions) {
		if tr.State == PENDING {
			return tr.Timestamp
		}
	}
	return time.Time{}
}

// EndTime is when the job reached a terminal status.
// Ref: https://github.com/ray-project/ray/blob/57eb4449db0fd947ffd304817e4e063bcf7adeb3/python/ray/dashboard/modules/job/common.py#L547
func (s SubmissionJob) EndTime() time.Time {
	if tr, ok := s.LatestTransition(); ok && tr.State.IsTerminal() {
		return tr.Timestamp
	}
	return time.Time{}
}

// DeepCopy returns a deep copy of the SubmissionJob.
func (s SubmissionJob) DeepCopy() SubmissionJob {
	cp := s
	cp.Config.Metadata = maps.Clone(s.Config.Metadata)
	if s.StateTransitions != nil {
		cp.StateTransitions = make([]SubmissionJobStateTransition, len(s.StateTransitions))
		for i, tr := range s.StateTransitions {
			if tr.DriverExitCode != nil {
				code := *tr.DriverExitCode
				tr.DriverExitCode = &code
			}
			cp.StateTransitions[i] = tr
		}
	}
	return cp
}

// SubmissionJobMap holds the submission jobs of one cluster session, keyed by submission ID.
type SubmissionJobMap struct {
	SubmissionJobMap map[string]SubmissionJob
	Mu               sync.Mutex
}

func NewSubmissionJobMap() *SubmissionJobMap {
	return &SubmissionJobMap{
		SubmissionJobMap: make(map[string]SubmissionJob),
	}
}

// CreateOrMergeSubmissionJob finds or creates the submission job and runs mergeFn on it.
func (m *SubmissionJobMap) CreateOrMergeSubmissionJob(submissionID string, mergeFn func(*SubmissionJob)) {
	m.Mu.Lock()
	defer m.Mu.Unlock()

	job, exists := m.SubmissionJobMap[submissionID]
	if !exists {
		job = SubmissionJob{SubmissionID: submissionID}
	}
	mergeFn(&job)
	m.SubmissionJobMap[submissionID] = job
}

// ClusterSubmissionJobMap holds a SubmissionJobMap per cluster session.
type ClusterSubmissionJobMap struct {
	ClusterSubmissionJobMap map[string]*SubmissionJobMap
	Mu                      sync.RWMutex
}

func (c *ClusterSubmissionJobMap) GetOrCreateSubmissionJobMap(clusterSessionKey string) *SubmissionJobMap {
	c.Mu.Lock()
	defer c.Mu.Unlock()

	jobMap, exists := c.ClusterSubmissionJobMap[clusterSessionKey]
	if !exists {
		jobMap = NewSubmissionJobMap()
		c.ClusterSubmissionJobMap[clusterSessionKey] = jobMap
	}
	return jobMap
}
