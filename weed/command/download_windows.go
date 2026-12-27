package command

import (
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

// On Windows, mode 0600 does not restrict an inherited DACL. Check both
// open handles before writing any data to the staging file.
func checkDownloadAccess(current, staged *os.File) error {
	const security = windows.OWNER_SECURITY_INFORMATION | windows.GROUP_SECURITY_INFORMATION | windows.DACL_SECURITY_INFORMATION
	original, err := windows.GetSecurityInfo(windows.Handle(current.Fd()), windows.SE_FILE_OBJECT, security)
	if err != nil {
		return err
	}
	replacement, err := windows.GetSecurityInfo(windows.Handle(staged.Fd()), windows.SE_FILE_OBJECT, security)
	if err != nil {
		return err
	}
	if want := original.String(); want == "" || want != replacement.String() {
		return fmt.Errorf("cannot preserve Windows access controls for %s", current.Name())
	}
	return nil
}
