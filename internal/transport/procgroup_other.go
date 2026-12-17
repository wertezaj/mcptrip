//go:build !unix

package transport

import (
	"errors"
	"syscall"
)

// Returning nil makes Start refuse to run: without process groups the
// child's descendants cannot be torn down.
func processGroupAttr() *syscall.SysProcAttr { return nil }

func killGroup(pid int) error {
	return errors.New("transport: process-group teardown is only implemented on unix")
}
