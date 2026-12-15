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
	// Room for the longest command line Windows allows, 32767 UTF-16 characters, after the
	// UNICODE_STRING header, so a short buffer's status, which varies, never needs handling.
	buf := make([]byte, int(unsafe.Sizeof(windows.NTUnicodeString{}))+2*32768)
	var n uint32
	err = windows.NtQueryInformationProcess(h, windows.ProcessCommandLineInformation, unsafe.Pointer(&buf[0]), uint32(len(buf)), &n)
	if err != nil {
		return proc{}, fmt.Errorf("process %d's command line: %w", pid, err)
	}
	line := (*windows.NTUnicodeString)(unsafe.Pointer(&buf[0])).String()
	if p.args, err = windows.DecomposeCommandLine(line); err != nil {
		return proc{}, fmt.Errorf("process %d's command line: %w", pid, err)
	}
	return p, nil
}
