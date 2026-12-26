package newest

import (
	"errors"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"unicode/utf16"
	"unsafe"

	"golang.org/x/sys/windows"
)

const exeName = "agentbus.exe"

// setHome points what finds a person's files, and the daemon's, at the world's own.
func (w *world) setHome(t *testing.T) {
	t.Setenv("USERPROFILE", w.home)
	t.Setenv("APPDATA", w.home)
	t.Setenv("LOCALAPPDATA", w.runtime)
}

var (
	kernel32                   = windows.NewLazySystemDLL("kernel32.dll")
	attachConsole              = kernel32.NewProc("AttachConsole")
	freeConsole                = kernel32.NewProc("FreeConsole")
	readConsoleOutputCharacter = kernel32.NewProc("ReadConsoleOutputCharacterW")
	writeConsoleInput          = kernel32.NewProc("WriteConsoleInputW")

	// attached is held while this process is attached to a harness's console: it can have only one.
	attached sync.Mutex
)

// tui is a harness running in a hidden console of its own. A console keeps its screen as text, so
// reading one needs no terminal emulator, as a pseudoconsole's output would.
type tui struct {
	pid uint32
	// process is kept open until kill, so its ID can't pass to another process.
	process windows.Handle
	killed  sync.Once
}

// startTUI runs a harness in the project's folder, in its own console. Its environment is only what
// is named here, so nothing of the session running the tests reaches it.
func (w *world) startTUI(t *testing.T, env []string, args ...string) *tui {
	t.Helper()
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = syscall.EscapeArg(a)
	}
	// cmd stays when the harness exits, so what it printed can still be read. npm installs a harness
	// as a batch file, which has to be called for cmd to come back from it.
	line, err := windows.UTF16PtrFromString(`cmd.exe /d /v:on /s /c "mode con cols=150 lines=50 & call ` +
		strings.Join(quoted, " ") + ` & echo ` + exited + ` !errorlevel! & ping -n 600 127.0.0.1 >nul"`)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{
		"PATH", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "CODEX_HOME", "CLAUDE_CONFIG_DIR",
		"SystemRoot", "SystemDrive", "ComSpec", "PATHEXT", "TEMP", "TMP", "ProgramData", "ProgramFiles",
	} {
		env = append(env, k+"="+os.Getenv(k))
	}
	block := utf16.Encode([]rune(strings.Join(env, "\x00") + "\x00\x00"))
	dir, err := windows.UTF16PtrFromString(w.project)
	if err != nil {
		t.Fatal(err)
	}
	// Not os/exec, which always gives a process its standard handles: the harness needs the console's.
	si := &windows.StartupInfo{Flags: windows.STARTF_USESHOWWINDOW, ShowWindow: windows.SW_HIDE}
	si.Cb = uint32(unsafe.Sizeof(*si))
	var pi windows.ProcessInformation
	if err := windows.CreateProcess(nil, line, nil, nil, false,
		windows.CREATE_NEW_CONSOLE|windows.CREATE_UNICODE_ENVIRONMENT, &block[0], dir, si, &pi); err != nil {
		t.Fatalf("start %s: %v", args[0], err)
	}
	windows.CloseHandle(pi.Thread)
	ui := &tui{pid: pi.ProcessId, process: pi.Process}
	w.t.Cleanup(func() {
		if w.t.Failed() {
			w.t.Logf("%s's screen:\n%s", args[0], ui.screen())
		}
		ui.kill()
	})
	return ui
}

// console opens the harness's console by name, CONIN$ or CONOUT$, for f to use.
func (u *tui) console(name string, f func(windows.Handle) error) error {
	attached.Lock()
	defer attached.Unlock()
	// The one the tests were started in, if any: their output goes to go test's pipe, not to it.
	freeConsole.Call()
	if ok, _, err := attachConsole.Call(uintptr(u.pid)); ok == 0 {
		return os.NewSyscallError("AttachConsole", err)
	}
	defer freeConsole.Call()
	path, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return err
	}
	h, err := windows.CreateFile(path, windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, 0, 0)
	if err != nil {
		return os.NewSyscallError("CreateFile "+name, err)
	}
	defer windows.CloseHandle(h)
	return f(h)
}

// screen is what the console's window shows, less its blank lines.
func (u *tui) screen() string {
	var lines []string
	err := u.console("CONOUT$", func(h windows.Handle) error {
		var info windows.ConsoleScreenBufferInfo
		if err := windows.GetConsoleScreenBufferInfo(h, &info); err != nil {
			return os.NewSyscallError("GetConsoleScreenBufferInfo", err)
		}
		row := make([]uint16, info.Size.X)
		for y := info.Window.Top; y <= info.Window.Bottom; y++ {
			var n uint32
			// A COORD is passed by value: X in the low half, Y in the high.
			if ok, _, err := readConsoleOutputCharacter.Call(uintptr(h), uintptr(unsafe.Pointer(&row[0])),
				uintptr(len(row)), uintptr(uint32(uint16(y))<<16), uintptr(unsafe.Pointer(&n))); ok == 0 {
				return os.NewSyscallError("ReadConsoleOutputCharacter", err)
			}
			lines = append(lines, strings.TrimRight(string(utf16.Decode(row[:n])), " "))
		}
		return nil
	})
	if err != nil {
		lines = append(lines, err.Error())
	}
	return strings.Join(slices.DeleteFunc(lines, func(l string) bool { return l == "" }), "\n")
}

// keyRecord is an INPUT_RECORD that holds a KEY_EVENT_RECORD.
type keyRecord struct {
	eventType, _            uint16
	down                    int32
	repeat, key, scan, char uint16
	controlKeys             uint32
}

// press types keys, by the names tmux has for them.
func (u *tui) press(t *testing.T, keys ...string) {
	t.Helper()
	const keyEvent, enhanced = 1, 0x100
	var records []keyRecord
	for _, k := range keys {
		var r keyRecord
		switch k {
		case "Enter":
			r = keyRecord{key: windows.VK_RETURN, scan: 0x1c, char: '\r'}
		case "Down":
			r = keyRecord{key: windows.VK_DOWN, scan: 0x50, controlKeys: enhanced}
		default:
			t.Fatalf("no key is named %s", k)
		}
		r.eventType, r.repeat = keyEvent, 1
		up := r
		r.down = 1
		records = append(records, r, up)
	}
	if err := u.console("CONIN$", func(h windows.Handle) error {
		var n uint32
		if ok, _, err := writeConsoleInput.Call(uintptr(h), uintptr(unsafe.Pointer(&records[0])),
			uintptr(len(records)), uintptr(unsafe.Pointer(&n))); ok == 0 {
			return os.NewSyscallError("WriteConsoleInput", err)
		}
		if int(n) != len(records) {
			return errors.New("the console took only some of the keys")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// kill ends everything in the console.
func (u *tui) kill() {
	u.killed.Do(func() {
		exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(int(u.pid))).Run()
		windows.CloseHandle(u.process)
	})
}
