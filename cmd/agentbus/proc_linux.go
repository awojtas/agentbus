package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func readProcess(pid int) (proc, error) {
	dir := filepath.Join("/proc", strconv.Itoa(pid))
	stat, err := os.ReadFile(filepath.Join(dir, "stat"))
	if err != nil {
		return proc{}, err
	}
	// The command's name, in parentheses, can hold spaces and parentheses, so the fields after it
	// start at the last ')': state, then the parent's ID.
	i := bytes.LastIndexByte(stat, ')')
	fields := strings.Fields(string(stat[i+1:]))
	if i < 0 || len(fields) < 2 {
		return proc{}, fmt.Errorf("%s/stat: unexpected format", dir)
	}
	ppid, err := strconv.Atoi(fields[1])
	if err != nil {
		return proc{}, fmt.Errorf("%s/stat: %w", dir, err)
	}
	exe, err := os.Readlink(filepath.Join(dir, "exe"))
	if err != nil {
		return proc{}, err
	}
	cmdline, err := os.ReadFile(filepath.Join(dir, "cmdline"))
	if err != nil {
		return proc{}, err
	}
	return proc{
		ppid: ppid,
		name: filepath.Base(strings.TrimSuffix(exe, " (deleted)")),
		args: strings.Split(strings.TrimSuffix(string(cmdline), "\x00"), "\x00"),
	}, nil
}
