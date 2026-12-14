package tos

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHistoryEnvironmentPriority(t *testing.T) {
	legacy := map[string]string{
		"TOS_BUCKET": "legacy-bucket", "TOS_REGION": "cn-shanghai", "TOS_ENDPOINT": "legacy.example.com",
		"TOS_ACCESS_KEY": "legacy-access", "TOS_SECRET_KEY": "legacy-secret", "TOS_SECURITY_TOKEN": "legacy-token",
	}
	cases := []struct {
		name     string
		history  map[string]string
		data     map[string]any
		want     config
		wantErr  bool
		unsetNew bool
	}{
		{
			name: "unset history variables use legacy configuration", unsetNew: true,
			want: config{
				Bucket: "legacy-bucket", Region: "cn-shanghai", Endpoint: "https://legacy.example.com",
				AccessKey: "legacy-access", SecretKey: "legacy-secret", SecurityToken: "legacy-token",
			},
		},
		{
			name: "empty history variables use legacy configuration",
			want: config{
				Bucket: "legacy-bucket", Region: "cn-shanghai", Endpoint: "https://legacy.example.com",
				AccessKey: "legacy-access", SecretKey: "legacy-secret", SecurityToken: "legacy-token",
			},
		},
		{
			name: "history values override conflicting legacy values",
			history: map[string]string{
				"TOS_BUCKET": "history-bucket", "TOS_REGION": "cn-beijing", "TOS_ENDPOINT": "history.example.com",
				"TOS_ACCESS_KEY": "history-access", "TOS_SECRET_KEY": "history-secret", "TOS_SECURITY_TOKEN": "history-token",
			},
			want: config{
				Bucket: "history-bucket", Region: "cn-beijing", Endpoint: "https://history.example.com",
				AccessKey: "history-access", SecretKey: "history-secret", SecurityToken: "history-token",
			},
		},
		{
			name:    "fallback is independent for every field",
			history: map[string]string{"TOS_BUCKET": "history-bucket", "TOS_ACCESS_KEY": "history-access"},
			want: config{
				Bucket: "history-bucket", Region: "cn-shanghai", Endpoint: "https://legacy.example.com",
				AccessKey: "history-access", SecretKey: "legacy-secret", SecurityToken: "legacy-token",
			},
		},
		{
			name:    "JSON fields override history environment while omitted fields use fallback",
			history: map[string]string{"TOS_BUCKET": "history-bucket", "TOS_REGION": "cn-beijing"},
			data:    map[string]any{"tosBucket": "json-bucket"},
			want: config{
				Bucket: "json-bucket", Region: "cn-beijing", Endpoint: "https://legacy.example.com",
				AccessKey: "legacy-access", SecretKey: "legacy-secret", SecurityToken: "legacy-token",
			},
		},
		{
			name:    "explicit empty JSON field does not fall back",
			history: map[string]string{"TOS_BUCKET": "history-bucket"}, data: map[string]any{"tosBucket": ""}, wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for name, value := range legacy {
				t.Setenv(name, value)
				t.Setenv("RAY_HISTORY_"+name, "")
				if tc.unsetNew {
					require.NoError(t, os.Unsetenv("RAY_HISTORY_"+name))
				}
			}
			for name, value := range tc.history {
				t.Setenv("RAY_HISTORY_"+name, value)
			}
			got, err := loadConfig(tc.data)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, *got)
			for name, value := range legacy {
				require.Equal(t, value, os.Getenv(name), "reading History configuration must not rewrite business environment variables")
			}
		})
	}
}

func TestHistoryOnlyEnvironment(t *testing.T) {
	values := map[string]string{
		"TOS_BUCKET": "history-bucket", "TOS_REGION": "cn-beijing", "TOS_ENDPOINT": "history.example.com",
		"TOS_ACCESS_KEY": "history-access", "TOS_SECRET_KEY": "history-secret", "TOS_SECURITY_TOKEN": "history-token",
	}
	for name, value := range values {
		t.Setenv(name, "")
		t.Setenv("RAY_HISTORY_"+name, value)
	}
	got, err := loadConfig(nil)
	require.NoError(t, err)
	require.Equal(t, config{
		Bucket: "history-bucket", Region: "cn-beijing", Endpoint: "https://history.example.com",
		AccessKey: "history-access", SecretKey: "history-secret", SecurityToken: "history-token",
	}, *got)
}
