//go:build !linux && !windows

package main

import (
	"errors"
	"fmt"
	"runtime"
)

func readProcess(int) (proc, error) {
	return proc{}, fmt.Errorf("reading a process on %s: %w", runtime.GOOS, errors.ErrUnsupported)
}
