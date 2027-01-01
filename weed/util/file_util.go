package util

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

const maxFilenameLength = 255

func TestFolderWritable(folder string) (err error) {
	fileInfo, err := os.Stat(folder)
	if err != nil {
		return err
	}
	if !fileInfo.IsDir() {
		return errors.New("Not a valid folder!")
	}
	perm := fileInfo.Mode().Perm()
	glog.V(0).Infoln("Folder", folder, "Permission:", perm)
	if 0200&perm != 0 {
		return nil
	}
	return errors.New("Not writable!")
}

func GetFileSize(file *os.File) (size int64, err error) {
	var fi os.FileInfo
	if fi, err = file.Stat(); err == nil {
		size = fi.Size()
	}
	return
}

// FsyncDir flushes a directory entry so a rename/create/unlink inside it
// survives a crash. Directory fsync is not supported on every platform
// (notably Windows), where it is skipped rather than treated as an error.
func FsyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	if err = d.Sync(); err != nil && !errors.Is(err, os.ErrInvalid) {
		return fmt.Errorf("sync dir %s: %v", dir, err)
	}
	return nil
}

// EnsurePrivateDir makes dir a directory that only this user can use. One that
// is there already, possibly made by someone else in a shared temp directory, is
// taken only if it belongs to this user and nobody else could write to it.
func EnsurePrivateDir(dir string) error {
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0755); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); !os.IsExist(err) {
		return err
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	if runtime.GOOS == "windows" {
		// no owner or mode to compare, and the temp directory is per user
		return nil
	}
	parentInfo, err := os.Stat(parent)
	if err != nil {
		return err
	}
	// a file system mounted there can report any owner
	if !DirOwnedBySelf(fi) || FileDeviceId(fi) != FileDeviceId(parentInfo) {
		return fmt.Errorf("%s does not belong to this user", dir)
	}
	if fi.Mode().Perm()&0022 != 0 {
		return fmt.Errorf("%s is writable by other users", dir)
	}
	if fi.Mode().Perm() != 0700 {
		if err := os.Chmod(dir, 0700); err != nil {
			glog.Warningf("%s stays readable by other users: %v", dir, err)
		}
	}
	return nil
}

// HistoryFile returns where an interactive shell keeps its history: in a private
// directory of this user below the temp directory, as commands can hold keys. A
// history this user has in the temp directory itself, its earlier place, is moved.
func HistoryFile(name string) (string, error) {
	dir := "weed-history"
	if uid := os.Getuid(); uid >= 0 {
		dir = fmt.Sprintf("%s-%d", dir, uid)
	}
	dir = filepath.Join(os.TempDir(), dir)
	if err := EnsurePrivateDir(dir); err != nil {
		return "", err
	}
	file, earlier := filepath.Join(dir, name), filepath.Join(os.TempDir(), name)
	if fi, err := os.Lstat(earlier); err == nil && fi.Mode().IsRegular() &&
		(runtime.GOOS == "windows" || DirOwnedBySelf(fi)) && !FileExists(file) {
		if err := os.Rename(earlier, file); err != nil {
			glog.V(1).Infof("move history: %v", err)
		}
	}
	return file, nil
}

func FileExists(filename string) bool {

	_, err := os.Stat(filename)
	if os.IsNotExist(err) {
		return false
	}
	return true

}

func FolderExists(folder string) bool {

	fileInfo, err := os.Stat(folder)
	if err != nil {
		return false
	}
	return fileInfo.IsDir()

}

func CheckFile(filename string) (exists, canRead, canWrite bool, modTime time.Time, fileSize int64) {
	exists = true
	fi, err := os.Stat(filename)
	if os.IsNotExist(err) {
		exists = false
		return
	}
	if err != nil {
		glog.Errorf("check %s: %v", filename, err)
		return
	}
	if fi.Mode()&0400 != 0 {
		canRead = true
	}
	if fi.Mode()&0200 != 0 {
		canWrite = true
	}
	modTime = fi.ModTime()
	fileSize = fi.Size()
	return
}

// ResolvePath expands a leading "~", "~/", or "~username/" in path to the
// corresponding home directory, mirroring shell tilde expansion. A path
// without a leading "~" or whose tilde cannot be resolved is returned
// unchanged so callers can pass any user-supplied path through this helper
// without worrying about non-tilde inputs or lookup failures.
//
// Forward slashes are always recognised as separators after the tilde;
// the platform-native separator is also accepted so "~\\data" works on
// Windows. Backslashes are deliberately not treated as separators on
// other platforms because they are legal characters in usernames and
// path segments there.
func ResolvePath(path string) string {

	if !strings.HasPrefix(path, "~") {
		return path
	}

	if path == "~" {
		if usr, err := user.Current(); err == nil {
			return usr.HomeDir
		}
		return path
	}

	isSep := func(b byte) bool {
		return b == '/' || b == byte(filepath.Separator)
	}

	if isSep(path[1]) {
		if usr, err := user.Current(); err == nil {
			return filepath.Join(usr.HomeDir, path[2:])
		}
		return path
	}

	// "~username" or "~username<sep>rest"
	name := path[1:]
	rest := ""
	for i := 0; i < len(name); i++ {
		if isSep(name[i]) {
			rest = name[i+1:]
			name = name[:i]
			break
		}
	}
	usr, err := user.Lookup(name)
	if err != nil {
		return path
	}
	if rest == "" {
		return usr.HomeDir
	}
	return filepath.Join(usr.HomeDir, rest)
}

// ResolveCommaSeparatedPaths splits paths on "," and runs each entry through
// ResolvePath, then rejoins them. This lets flags like `weed mini -dir` or
// `weed volume -dir` accept tilde-prefixed entries (e.g. "~/d1,~/d2") even
// in the comma-separated form the help text advertises.
func ResolveCommaSeparatedPaths(paths string) string {
	if !strings.Contains(paths, "~") {
		return paths
	}
	parts := strings.Split(paths, ",")
	for i, p := range parts {
		parts[i] = ResolvePath(p)
	}
	return strings.Join(parts, ",")
}

func FileNameBase(filename string) string {
	lastDotIndex := strings.LastIndex(filename, ".")
	if lastDotIndex < 0 {
		return filename
	}
	return filename[:lastDotIndex]
}

func ToShortFileName(path string) string {
	fileName := filepath.Base(path)
	if fileNameBytes := []byte(fileName); len(fileNameBytes) > maxFilenameLength {
		shaStr := fmt.Sprintf("%x", sha256.Sum256(fileNameBytes))
		fileNameBase := FileNameBase(fileName)
		if len(fileName)-len(fileNameBase) > maxFilenameLength-8 {
			fileNameBase = fileName
		}
		fileExt := fileName[len(fileNameBase):]
		fileNameBaseBates := bytes.ToValidUTF8([]byte(fileNameBase)[:maxFilenameLength-len([]byte(fileExt))-8], []byte{})
		shortFileName := string(fileNameBaseBates) + shaStr[len(shaStr)-8:]
		return filepath.Join(filepath.Dir(path), shortFileName) + fileExt
	}
	return path
}

// Copied from os.WriteFile(), adding file sync.
// see https://github.com/golang/go/issues/20599
func WriteFile(name string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err1 := f.Sync(); err1 != nil && err == nil {
		err = err1
	}
	if err1 := f.Close(); err1 != nil && err == nil {
		err = err1
	}
	return err
}
