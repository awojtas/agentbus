package main

import (
	"fmt"
	"unsafe"

	"golang.org/x/sys/windows"
)

func readProcess(pid int) (proc, error) {
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return proc{}, err
	}
	defer windows.CloseHandle(snap)
	var e windows.ProcessEntry32
	e.Size = uint32(unsafe.Sizeof(e))
	for err = windows.Process32First(snap, &e); err == nil; err = windows.Process32Next(snap, &e) {
		if int(e.ProcessID) == pid {
			break
		}
	}
	if err != nil {
		return proc{}, fmt.Errorf("process %d: %w", pid, err)
	}
	p := proc{ppid: int(e.ParentProcessID), name: windows.UTF16ToString(e.ExeFile[:])}

	h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return proc{}, err
	}
	defer windows.CloseHandle(h)
	var n uint32
	buf := make([]byte, 1024)
	err = windows.NtQueryInformationProcess(h, windows.ProcessCommandLineInformation, unsafe.Pointer(&buf[0]), uint32(len(buf)), &n)
	if err == windows.STATUS_INFO_LENGTH_MISMATCH && n > uint32(len(buf)) {
		buf = make([]byte, n)
		err = windows.NtQueryInformationProcess(h, windows.ProcessCommandLineInformation, unsafe.Pointer(&buf[0]), uint32(len(buf)), &n)
	}
	if err != nil {
		return proc{}, fmt.Errorf("process %d's command line: %w", pid, err)
	}
	line := (*windows.NTUnicodeString)(unsafe.Pointer(&buf[0])).String()
	if p.args, err = windows.DecomposeCommandLine(line); err != nil {
		return proc{}, fmt.Errorf("process %d's command line: %w", pid, err)
	}
	return p, nil
}
