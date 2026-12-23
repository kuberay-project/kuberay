package memlimit

import (
	"bufio"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
)

const (
	defaultMemLimitDenominator = 10
	// Values at or above 1 PiB represent "unlimited" in cgroup v1 (e.g. PAGE_COUNTER_MAX).
	cgroupV1UnlimitedThreshold int64 = 1 << 50
	defaultProcCgroupPath            = "/proc/self/cgroup"
	defaultProcMountInfoPath         = "/proc/self/mountinfo"
	defaultProcMemInfoPath           = "/proc/meminfo"
	defaultCgroupV2MountPoint        = "/sys/fs/cgroup"
	defaultCgroupV1MountPoint        = "/sys/fs/cgroup/memory"
)

// SetFromCgroup configures Go's soft memory limit to 90% of the effective
// cgroup memory limit when GOMEMLIMIT is not already set in the environment.
func SetFromCgroup() (softLimit, cgroupLimit int64, applied bool) {
	if _, set := os.LookupEnv("GOMEMLIMIT"); set {
		return 0, 0, false
	}
	cgroupLimit, ok := detectCgroupMemoryLimit(defaultProcCgroupPath, defaultProcMountInfoPath, defaultProcMemInfoPath)
	if !ok || cgroupLimit <= 0 {
		return 0, 0, false
	}
	softLimit = cgroupLimit - cgroupLimit/defaultMemLimitDenominator
	if softLimit <= 0 {
		return 0, 0, false
	}
	debug.SetMemoryLimit(softLimit)
	return softLimit, cgroupLimit, true
}

func detectCgroupMemoryLimit(procCgroupPath, procMountInfoPath, procMemInfoPath string) (int64, bool) {
	v2Path, v1Path, err := parseProcCgroup(procCgroupPath)
	if err != nil {
		return 0, false
	}
	v2Mount, v1Mount := parseProcMountInfo(procMountInfoPath)

	if v2Path != "" {
		mountPoint, mountRoot := defaultCgroupV2MountPoint, "/"
		if v2Mount.mountPoint != "" {
			mountPoint, mountRoot = v2Mount.mountPoint, v2Mount.root
		}
		if limit, ok := readCgroupV2Limit(mountPoint, mountRoot, v2Path); ok {
			return limit, true
		}
	}

	if v1Path != "" {
		mountPoint, mountRoot := defaultCgroupV1MountPoint, "/"
		if v1Mount.mountPoint != "" {
			mountPoint, mountRoot = v1Mount.mountPoint, v1Mount.root
		}
		hostMemTotal := readMemTotalBytes(procMemInfoPath)
		if limit, ok := readCgroupV1Limit(mountPoint, mountRoot, v1Path, hostMemTotal); ok {
			return limit, true
		}
	}

	return 0, false
}

type cgroupMount struct {
	root       string
	mountPoint string
}

func parseProcCgroup(path string) (v2Path, v1Path string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", "", err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		parts := strings.SplitN(scanner.Text(), ":", 3)
		if len(parts) != 3 {
			continue
		}
		controllers, cgPath := parts[1], parts[2]
		if parts[0] == "0" && controllers == "" {
			v2Path = cgPath
		} else if slices.Contains(strings.Split(controllers, ","), "memory") {
			v1Path = cgPath
		}
	}
	return v2Path, v1Path, scanner.Err()
}

func parseProcMountInfo(path string) (v2Mount, v1Mount cgroupMount) {
	f, err := os.Open(path)
	if err != nil {
		return cgroupMount{}, cgroupMount{}
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		sep := slices.Index(fields, "-")
		if sep < 5 || sep+3 >= len(fields) {
			continue
		}
		root, mountPoint := fields[3], fields[4]
		fsType, superOpts := fields[sep+1], fields[sep+3]
		if fsType == "cgroup2" && v2Mount.mountPoint == "" {
			v2Mount = cgroupMount{root: root, mountPoint: mountPoint}
		} else if fsType == "cgroup" && v1Mount.mountPoint == "" && slices.Contains(strings.Split(superOpts, ","), "memory") {
			v1Mount = cgroupMount{root: root, mountPoint: mountPoint}
		}
	}
	return v2Mount, v1Mount
}

func relativeCgroupDir(mountRoot, cgroupPath string) (string, bool) {
	cleanedPath := filepath.Clean("/" + cgroupPath)
	cleanedRoot := filepath.Clean("/" + mountRoot)
	if cleanedPath == "/" {
		return ".", true
	}
	if cleanedRoot == "/" {
		return strings.TrimPrefix(cleanedPath, "/"), true
	}
	if cleanedPath == cleanedRoot {
		return ".", true
	}
	prefix := cleanedRoot + "/"
	if !strings.HasPrefix(cleanedPath, prefix) {
		return "", false
	}
	return strings.TrimPrefix(cleanedPath, prefix), true
}

func readCgroupV2Limit(mountPoint, mountRoot, cgroupPath string) (int64, bool) {
	relDir, ok := relativeCgroupDir(mountRoot, cgroupPath)
	if !ok {
		return 0, false
	}
	root, err := os.OpenRoot(mountPoint)
	if err != nil {
		return 0, false
	}
	defer root.Close()

	var minLimit int64
	dir := relDir
	for {
		if raw, err := readRootFile(root, filepath.Join(dir, "memory.max")); err == nil {
			if raw != "max" {
				if val, err := strconv.ParseInt(raw, 10, 64); err == nil && val > 0 {
					if minLimit == 0 || val < minLimit {
						minLimit = val
					}
				}
			}
		}
		if dir == "." || dir == "" {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return minLimit, minLimit > 0
}

func readCgroupV1Limit(mountPoint, mountRoot, cgroupPath string, hostMemTotal int64) (int64, bool) {
	relDir, ok := relativeCgroupDir(mountRoot, cgroupPath)
	if !ok {
		return 0, false
	}
	root, err := os.OpenRoot(mountPoint)
	if err != nil {
		return 0, false
	}
	defer root.Close()

	var minLimit int64
	record := func(val int64) {
		if val <= 0 || val >= cgroupV1UnlimitedThreshold {
			return
		}
		if hostMemTotal > 0 && val >= hostMemTotal {
			return
		}
		if minLimit == 0 || val < minLimit {
			minLimit = val
		}
	}

	dir := relDir
	for {
		if raw, err := readRootFile(root, filepath.Join(dir, "memory.limit_in_bytes")); err == nil {
			if val, err := strconv.ParseInt(raw, 10, 64); err == nil {
				record(val)
			}
		}
		if raw, err := readRootFile(root, filepath.Join(dir, "memory.stat")); err == nil {
			for line := range strings.SplitSeq(raw, "\n") {
				fields := strings.Fields(line)
				if len(fields) == 2 && fields[0] == "hierarchical_memory_limit" {
					if val, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
						record(val)
					}
				}
			}
		}
		if dir == "." || dir == "" {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return minLimit, minLimit > 0
}

func readRootFile(root *os.Root, relPath string) (string, error) {
	data, err := root.ReadFile(relPath)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

func readMemTotalBytes(path string) int64 {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 2 && fields[0] == "MemTotal:" {
			kb, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil || kb <= 0 {
				return 0
			}
			return kb * 1024
		}
	}
	return 0
}
