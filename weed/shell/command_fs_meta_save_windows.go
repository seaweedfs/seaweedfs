package shell

import (
	"os"

	"golang.org/x/sys/windows"
)

func metaFileHasLinks(f *os.File, _ os.FileInfo) (bool, error) {
	var info windows.ByHandleFileInformation
	err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info)
	return info.NumberOfLinks > 1, err
}
