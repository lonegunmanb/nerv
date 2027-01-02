//go:build linux

package cli_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func step7PluginPIDs(pluginPath string) []int {
	clean := filepath.Clean(pluginPath)
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	pids := make([]int, 0, 1)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 {
			continue
		}
		exe, err := os.Readlink(filepath.Join("/proc", entry.Name(), "exe"))
		if err != nil {
			continue
		}
		exe = strings.TrimSuffix(exe, " (deleted)")
		if filepath.Clean(exe) == clean {
			pids = append(pids, pid)
		}
	}
	return pids
}

func step7LinuxProcessState(pid int) string {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return ""
	}
	end := bytes.LastIndexByte(raw, ')')
	if end < 0 || end+2 >= len(raw) {
		return ""
	}
	return strings.TrimSpace(string(raw[end+2 : end+3]))
}

func step7ProcessGone(pid int) bool {
	if pid <= 0 {
		return true
	}
	return step7LinuxProcessState(pid) == ""
}

func TestStep7LinuxProcessGoneRejectsZombie(t *testing.T) {
	cmd := exec.Command("sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start short-lived child: %v", err)
	}
	pid := cmd.Process.Pid
	step5Until(t, t.Context(), "exited child zombie", func() bool {
		return step7LinuxProcessState(pid) == "Z"
	})
	if step7ProcessGone(pid) {
		t.Fatalf("unreaped zombie pid %d reported as gone", pid)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("reap child %d: %v", pid, err)
	}
	step5Until(t, t.Context(), "reaped child disappears", func() bool {
		return step7ProcessGone(pid)
	})
}
