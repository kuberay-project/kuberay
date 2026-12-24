package main

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDefaultEventDataDir(t *testing.T) {
	t.Run("default RAY_TMP_ROOT", func(t *testing.T) {
		t.Setenv("RAY_TMP_ROOT", "")
		assert.Equal(t, filepath.Join("/tmp/ray", "event-data"), defaultEventDataDir())
	})

	t.Run("custom RAY_TMP_ROOT", func(t *testing.T) {
		customRoot := filepath.Join(t.TempDir(), "ray-tmp")
		t.Setenv("RAY_TMP_ROOT", customRoot)
		assert.Equal(t, filepath.Join(customRoot, "event-data"), defaultEventDataDir())
	})
}
