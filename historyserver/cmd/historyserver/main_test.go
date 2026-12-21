package main

import (
	"flag"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ray-project/kuberay/historyserver/pkg/historyserver"
	"github.com/ray-project/kuberay/historyserver/pkg/storage/localtest"
)

func TestReplayOptions(t *testing.T) {
	for _, tc := range []struct {
		name         string
		flags        []string
		modeEnv      string
		intervalEnv  string
		wantStorage  bool
		wantInterval time.Duration
		wantErr      string
	}{
		{name: "default", wantInterval: time.Minute},
		{name: "flags", flags: []string{"--storage-only", "--storage-refresh-interval=15s"}, wantStorage: true, wantInterval: 15 * time.Second},
		{name: "env overrides flags", flags: []string{"--storage-only=false", "--storage-refresh-interval=2m"}, modeEnv: "true", intervalEnv: "45s", wantStorage: true, wantInterval: 45 * time.Second},
		{name: "invalid mode", modeEnv: "yes", wantErr: "STORAGE_ONLY"},
		{name: "invalid duration", intervalEnv: "fast", wantErr: "STORAGE_REFRESH_INTERVAL"},
		{name: "zero interval", flags: []string{"--storage-only", "--storage-refresh-interval=0"}, wantErr: "must be > 0"},
		{name: "negative interval", modeEnv: "true", intervalEnv: "-1s", wantErr: "must be > 0"},
		{name: "live proxy conflict", flags: []string{"--enable-live-clusters"}, modeEnv: "true", wantErr: "mutually exclusive"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("STORAGE_ONLY", tc.modeEnv)
			t.Setenv("STORAGE_REFRESH_INTERVAL", tc.intervalEnv)
			fs := flag.NewFlagSet("historyserver", flag.ContinueOnError)
			var opts replayOptions
			opts.registerFlags(fs)
			require.NoError(t, fs.Parse(tc.flags))
			err := opts.applyEnvAndValidate()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantStorage, opts.storageOnly)
			require.Equal(t, tc.wantInterval, opts.refreshInterval)
		})
	}
}

func TestStorageOnlySkipsKubernetesClient(t *testing.T) {
	cfg := historyserver.ClientManagerConfig{Kubeconfigs: filepath.Join(t.TempDir(), "missing")}
	reader := localtest.NewMockReader()
	opts := replayOptions{storageOnly: true, refreshInterval: time.Minute}
	processor, manager, err := opts.newProcessor(reader, cfg)
	require.NoError(t, err)
	require.NotNil(t, processor)
	require.Nil(t, manager)

	// Live proxying is off in both cases. Only storage-only bypasses Kubernetes.
	opts.storageOnly = false
	_, _, err = opts.newProcessor(reader, cfg)
	require.ErrorContains(t, err, "failed to create client manager")
}
