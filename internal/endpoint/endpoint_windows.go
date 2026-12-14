package endpoint

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

// Dir is %LOCALAPPDATA%\agentbus.
func Dir() (string, error) {
	base, err := os.UserCacheDir() // %LOCALAPPDATA% on Windows
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "agentbus"), nil
}

// userOnlyDir creates dir and replaces its DACL with a protected one granting only the current
// user, inherited by everything in it. Applying it every time also repairs an existing directory.
func userOnlyDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := checkDir(dir); err != nil {
		return err
	}
	u, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	sd, err := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;" + u.User.Sid.String() + ")")
	if err != nil {
		return err
	}
	dacl, _, err := sd.DACL()
	if err != nil {
		return err
	}
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil); err != nil {
		return fmt.Errorf("restrict %s to this user: %w", dir, err)
	}
	return nil
}

// checkDir refuses a junction or symlink in place of the directory, which would point the DACL
// and the socket somewhere else.
//
// Unlike Unix it doesn't check the owner. The Unix check exists because Dir can fall back to the
// shared temp directory, where another user could make the directory first; Dir here is always in
// the user's own profile, which no other non-admin user can write to, and userOnlyDir's protected
// DACL keeps them out of it. An owner check would also refuse a directory a process running as
// administrator made, which Windows gives to the Administrators group rather than the user.
func checkDir(dir string) error {
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 || fi.Mode()&os.ModeIrregular != 0 {
		return fmt.Errorf("%s isn't a plain directory", dir)
	}
	return nil
}
