//go:build !windows

package inspect

import (
	"errors"
	"syscall"
)

// pidAlive reports whether pid belongs to a running process. Signal 0 performs
// the permission and existence checks without delivering anything.
func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	if err == nil {
		return true
	}
	// EPERM means it exists but belongs to another user: still alive.
	return errors.Is(err, syscall.EPERM)
}
