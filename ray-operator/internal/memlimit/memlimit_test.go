package memlimit

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
}

func TestDetectCgroupMemoryLimit(t *testing.T) {
	t.Run("cgroup v2 flat container", func(t *testing.T) {
		dir := t.TempDir()
		cgRoot := filepath.Join(dir, "cgroup")
		writeFile(t, filepath.Join(cgRoot, "memory.max"), "536870912\n")
		procCgroup := filepath.Join(dir, "cgroup.proc")
		procMount := filepath.Join(dir, "mountinfo")
		writeFile(t, procCgroup, "0::/\n")
		writeFile(t, procMount, fmt.Sprintf("36 29 0:27 /kubepods/pod1 %s rw,nosuid - cgroup2 cgroup2 rw\n", cgRoot))

		limit, ok := detectCgroupMemoryLimit(procCgroup, procMount, filepath.Join(dir, "missing-meminfo"))
		require.True(t, ok)
		assert.Equal(t, int64(536870912), limit)
	})

	t.Run("cgroup v2 nested hierarchy chooses minimum", func(t *testing.T) {
		dir := t.TempDir()
		cgRoot := filepath.Join(dir, "cgroup")
		writeFile(t, filepath.Join(cgRoot, "memory.max"), "max\n")
		writeFile(t, filepath.Join(cgRoot, "parent", "memory.max"), "268435456\n")
		writeFile(t, filepath.Join(cgRoot, "parent", "child", "memory.max"), "536870912\n")
		procCgroup := filepath.Join(dir, "cgroup.proc")
		procMount := filepath.Join(dir, "mountinfo")
		writeFile(t, procCgroup, "0::/parent/child\n")
		writeFile(t, procMount, fmt.Sprintf("36 29 0:27 / %s rw,nosuid - cgroup2 cgroup2 rw\n", cgRoot))

		limit, ok := detectCgroupMemoryLimit(procCgroup, procMount, filepath.Join(dir, "missing-meminfo"))
		require.True(t, ok)
		assert.Equal(t, int64(268435456), limit)
	})

	t.Run("cgroup v2 max returns not found", func(t *testing.T) {
		dir := t.TempDir()
		cgRoot := filepath.Join(dir, "cgroup")
		writeFile(t, filepath.Join(cgRoot, "memory.max"), "max\n")
		procCgroup := filepath.Join(dir, "cgroup.proc")
		procMount := filepath.Join(dir, "mountinfo")
		writeFile(t, procCgroup, "0::/\n")
		writeFile(t, procMount, fmt.Sprintf("36 29 0:27 / %s rw - cgroup2 cgroup2 rw\n", cgRoot))

		_, ok := detectCgroupMemoryLimit(procCgroup, procMount, filepath.Join(dir, "missing-meminfo"))
		assert.False(t, ok)
	})

	t.Run("cgroup v1 chooses minimum of limit_in_bytes and hierarchical_memory_limit", func(t *testing.T) {
		dir := t.TempDir()
		cgRoot := filepath.Join(dir, "memory")
		writeFile(t, filepath.Join(cgRoot, "memory.limit_in_bytes"), "9223372036854771712\n")
		writeFile(t, filepath.Join(cgRoot, "sub", "memory.limit_in_bytes"), "536870912\n")
		writeFile(t, filepath.Join(cgRoot, "sub", "memory.stat"), "cache 0\nhierarchical_memory_limit 402653184\n")
		procCgroup := filepath.Join(dir, "cgroup.proc")
		procMount := filepath.Join(dir, "mountinfo")
		procMem := filepath.Join(dir, "meminfo")
		writeFile(t, procCgroup, "4:memory:/sub\n")
		writeFile(t, procMount, fmt.Sprintf("38 29 0:30 / %s rw - cgroup cgroup rw,memory\n", cgRoot))
		writeFile(t, procMem, "MemTotal:       16777216 kB\n")

		limit, ok := detectCgroupMemoryLimit(procCgroup, procMount, procMem)
		require.True(t, ok)
		assert.Equal(t, int64(402653184), limit)
	})

	t.Run("cgroup v1 ignores unlimited sentinel and values >= MemTotal", func(t *testing.T) {
		dir := t.TempDir()
		cgRoot := filepath.Join(dir, "memory")
		writeFile(t, filepath.Join(cgRoot, "memory.limit_in_bytes"), "9223372036854771712\n")
		writeFile(t, filepath.Join(cgRoot, "memory.stat"), "hierarchical_memory_limit 17179869184\n")
		procCgroup := filepath.Join(dir, "cgroup.proc")
		procMount := filepath.Join(dir, "mountinfo")
		procMem := filepath.Join(dir, "meminfo")
		writeFile(t, procCgroup, "4:memory:/\n")
		writeFile(t, procMount, fmt.Sprintf("38 29 0:30 / %s rw - cgroup cgroup rw,memory\n", cgRoot))
		writeFile(t, procMem, "MemTotal:       16777216 kB\n")

		_, ok := detectCgroupMemoryLimit(procCgroup, procMount, procMem)
		assert.False(t, ok)
	})

	t.Run("missing proc files return false", func(t *testing.T) {
		dir := t.TempDir()
		_, ok := detectCgroupMemoryLimit(
			filepath.Join(dir, "no-cgroup"),
			filepath.Join(dir, "no-mountinfo"),
			filepath.Join(dir, "no-meminfo"),
		)
		assert.False(t, ok)
	})
}

func TestSetFromCgroupRespectsExistingGOMEMLIMIT(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() {
		debug.SetMemoryLimit(prev)
	})

	t.Setenv("GOMEMLIMIT", "256MiB")
	soft, cg, applied := SetFromCgroup()
	assert.False(t, applied)
	assert.Zero(t, soft)
	assert.Zero(t, cg)
}
