//go:build windows

package inspect

import "golang.org/x/sys/windows"

// pidAlive reports whether pid belongs to a running process. Windows has no
// signal 0, so ask the kernel for a query handle and close it immediately.
func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return false
	}
	_ = windows.CloseHandle(h)
	return true
}
