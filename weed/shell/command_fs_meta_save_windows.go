package shell

import (
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

func metaFileHasLinks(f *os.File, _ os.FileInfo) (bool, error) {
	var info windows.ByHandleFileInformation
	err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info)
	return info.NumberOfLinks > 1, err
}

func createMetaReplacement(name string) (*os.File, error) {
	// Keep the backup private from creation, even in a shared directory.
	sd, err := windows.SecurityDescriptorFromString("D:P(A;;FA;;;OW)")
	if err != nil {
		return nil, err
	}
	path, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil, err
	}
	sa := windows.SecurityAttributes{SecurityDescriptor: sd}
	sa.Length = uint32(unsafe.Sizeof(sa))
	h, err := windows.CreateFile(path, windows.GENERIC_WRITE|windows.WRITE_DAC, 0, &sa,
		windows.CREATE_NEW, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(h), name), nil
}

func setMetaAccess(f, old *os.File, mode os.FileMode) error {
	sd, err := windows.GetSecurityInfo(windows.Handle(old.Fd()), windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	// OWNER RIGHTS entries are relative to the owner of the replacement.
	owner, _, err := sd.Owner()
	if err != nil {
		return err
	}
	staged, err := windows.GetSecurityInfo(windows.Handle(f.Fd()), windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	newOwner, _, err := staged.Owner()
	if err != nil {
		return err
	}
	if !owner.Equals(newOwner) {
		return errors.New("cannot replace backup with a different Windows owner")
	}
	acl, _, err := sd.DACL()
	if err != nil {
		return err
	}
	control, _, err := sd.Control()
	if err != nil {
		return err
	}
	flags := windows.SECURITY_INFORMATION(windows.DACL_SECURITY_INFORMATION)
	if control&windows.SE_DACL_PROTECTED != 0 {
		flags |= windows.PROTECTED_DACL_SECURITY_INFORMATION
	} else {
		flags |= windows.UNPROTECTED_DACL_SECURITY_INFORMATION
	}
	if err := windows.SetSecurityInfo(windows.Handle(f.Fd()), windows.SE_FILE_OBJECT, flags, nil, nil, acl, nil); err != nil {
		return err
	}
	return f.Chmod(mode)
}

func metaPermissionsChanged(before, after os.FileInfo) bool {
	return before.Mode() != after.Mode()
}

func publishNewMetaFile(tmp, name string) error {
	from, err := windows.UTF16PtrFromString(tmp)
	if err != nil {
		return err
	}
	to, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return err
	}
	return windows.MoveFile(from, to)
}
