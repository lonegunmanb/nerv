//go:build windows

package cli_test

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"unsafe"
)

const (
	step7TH32CSSnapProcess              = 0x00000002
	step7ProcessQueryLimitedInformation = 0x1000
	step7StillActive                    = 259
)

var (
	step7Kernel32                   = syscall.NewLazyDLL("kernel32.dll")
	step7CreateToolhelp32Snapshot   = step7Kernel32.NewProc("CreateToolhelp32Snapshot")
	step7Process32FirstW            = step7Kernel32.NewProc("Process32FirstW")
	step7Process32NextW             = step7Kernel32.NewProc("Process32NextW")
	step7OpenProcess                = step7Kernel32.NewProc("OpenProcess")
	step7CloseHandle                = step7Kernel32.NewProc("CloseHandle")
	step7GetExitCodeProcess         = step7Kernel32.NewProc("GetExitCodeProcess")
	step7QueryFullProcessImageNameW = step7Kernel32.NewProc("QueryFullProcessImageNameW")
)

type step7ProcessEntry32 struct {
	Size              uint32
	Usage             uint32
	ProcessID         uint32
	DefaultHeapID     uintptr
	ModuleID          uint32
	Threads           uint32
	ParentProcessID   uint32
	PriorityClassBase int32
	Flags             uint32
	ExeFile           [260]uint16
}

func step7WindowsImagePath(pid uint32) string {
	handle, _, _ := step7OpenProcess.Call(step7ProcessQueryLimitedInformation, 0, uintptr(pid))
	if handle == 0 {
		return ""
	}
	defer step7CloseHandle.Call(handle)
	buffer := make([]uint16, 1024)
	size := uint32(len(buffer))
	ok, _, _ := step7QueryFullProcessImageNameW.Call(
		handle,
		0,
		uintptr(unsafe.Pointer(&buffer[0])),
		uintptr(unsafe.Pointer(&size)),
	)
	if ok == 0 || size == 0 {
		return ""
	}
	return syscall.UTF16ToString(buffer[:size])
}

func step7PluginPIDs(pluginPath string) []int {
	clean := filepath.Clean(pluginPath)
	snapshot, _, _ := step7CreateToolhelp32Snapshot.Call(step7TH32CSSnapProcess, 0)
	if snapshot == 0 || snapshot == uintptr(syscall.InvalidHandle) {
		return nil
	}
	defer step7CloseHandle.Call(snapshot)
	entry := step7ProcessEntry32{Size: uint32(unsafe.Sizeof(step7ProcessEntry32{}))}
	ok, _, _ := step7Process32FirstW.Call(snapshot, uintptr(unsafe.Pointer(&entry)))
	if ok == 0 {
		return nil
	}
	pids := make([]int, 0, 1)
	for {
		if entry.ProcessID > 0 {
			image := filepath.Clean(step7WindowsImagePath(entry.ProcessID))
			if strings.EqualFold(image, clean) {
				pids = append(pids, int(entry.ProcessID))
			}
		}
		entry.Size = uint32(unsafe.Sizeof(step7ProcessEntry32{}))
		ok, _, _ = step7Process32NextW.Call(snapshot, uintptr(unsafe.Pointer(&entry)))
		if ok == 0 {
			break
		}
	}
	return pids
}

func step7ProcessGone(pid int) bool {
	if pid <= 0 {
		return true
	}
	handle, _, _ := step7OpenProcess.Call(step7ProcessQueryLimitedInformation, 0, uintptr(uint32(pid)))
	if handle == 0 {
		return true
	}
	defer step7CloseHandle.Call(handle)
	var exitCode uint32
	ok, _, _ := step7GetExitCodeProcess.Call(handle, uintptr(unsafe.Pointer(&exitCode)))
	if ok == 0 {
		return false
	}
	return exitCode != step7StillActive
}

func TestStep7WindowsProcessLiveness(t *testing.T) {
	if step7ProcessGone(os.Getpid()) {
		t.Fatal("current process reported as gone")
	}
}
