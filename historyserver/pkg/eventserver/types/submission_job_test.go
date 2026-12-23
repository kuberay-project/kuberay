package types

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSubmissionJobTimes(t *testing.T) {
	at := func(sec int64) time.Time { return time.Unix(sec, 0).UTC() }
	tests := []struct {
		name        string
		transitions []SubmissionJobStateTransition
		wantStart   time.Time
		wantEnd     time.Time
	}{
		{
			name:        "no transitions",
			transitions: nil,
		},
		{
			name:        "running",
			transitions: []SubmissionJobStateTransition{{State: PENDING, Timestamp: at(100)}, {State: JOBRUNNING, Timestamp: at(101)}},
			wantStart:   at(100),
		},
		{
			name:        "stopped",
			transitions: []SubmissionJobStateTransition{{State: PENDING, Timestamp: at(100)}, {State: JOBRUNNING, Timestamp: at(101)}, {State: STOPPED, Timestamp: at(105)}},
			wantStart:   at(100),
			wantEnd:     at(105),
		},
		{
			name:        "PENDING event lost",
			transitions: []SubmissionJobStateTransition{{State: JOBRUNNING, Timestamp: at(101)}, {State: JOBFAILED, Timestamp: at(105)}},
			wantEnd:     at(105),
		},
		{
			name:        "resubmitted with the same ID",
			transitions: []SubmissionJobStateTransition{{State: PENDING, Timestamp: at(100)}, {State: SUCCEEDED, Timestamp: at(105)}, {State: PENDING, Timestamp: at(200)}, {State: JOBRUNNING, Timestamp: at(201)}, {State: JOBFAILED, Timestamp: at(260)}},
			wantStart:   at(200),
			wantEnd:     at(260),
		},
		{
			name:        "resubmitted and still running",
			transitions: []SubmissionJobStateTransition{{State: PENDING, Timestamp: at(100)}, {State: SUCCEEDED, Timestamp: at(105)}, {State: PENDING, Timestamp: at(200)}, {State: JOBRUNNING, Timestamp: at(201)}},
			wantStart:   at(200),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := SubmissionJob{StateTransitions: tt.transitions}
			assert.True(t, tt.wantStart.Equal(job.StartTime()), "start time %v", job.StartTime())
			assert.True(t, tt.wantEnd.Equal(job.EndTime()), "end time %v", job.EndTime())
		})
	}
}

func TestSubmissionJobDeepCopy(t *testing.T) {
	exitCode := 1
	original := SubmissionJob{
		SubmissionID: "sub-1",
		Config:       SubmissionJobConfig{Metadata: map[string]string{"owner": "team-a"}},
		StateTransitions: []SubmissionJobStateTransition{
			{State: JOBFAILED, Timestamp: time.Unix(100, 0).UTC(), DriverExitCode: &exitCode},
		},
	}

	cp := original.DeepCopy()
	require.Equal(t, original, cp)

	cp.Config.Metadata["owner"] = "team-b"
	cp.StateTransitions[0].Message = "changed"
	*cp.StateTransitions[0].DriverExitCode = 2

	assert.Equal(t, "team-a", original.Config.Metadata["owner"])
	assert.Empty(t, original.StateTransitions[0].Message)
	assert.Equal(t, 1, *original.StateTransitions[0].DriverExitCode)
}
