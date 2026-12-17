//go:build unix

package transport

import (
	"errors"
	"fmt"
	"syscall"
)

func processGroupAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

func killGroup(pid int) error {
	if pid <= 0 {
		return fmt.Errorf("transport: refusing to kill process group for pid %d", pid)
	}
	err := syscall.Kill(-pid, syscall.SIGKILL)
	if err == nil || errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return fmt.Errorf("transport: kill process group %d: %w", pid, err)
}
