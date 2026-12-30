//go:build !linux

package node

import (
	"errors"
	"io/fs"
	"os"
	"time"
)

// The program runs on Linux only: Run says so before any of these is used.
var errLinux = errors.New("sw-block host runs on Linux with systemd")

func private(fs.FileInfo) error         { return errLinux }
func mounted(*os.Root) error            { return errLinux }
func serialOf(*os.Root) (string, error) { return "", errLinux }
func usableOf(*os.Root) (uint64, error) { return 0, errLinux }
func lockFile(string) error             { return errLinux }
func lockedByAnother(error) bool        { return false }
func lockVolume(string) (func(), error) { return nil, errLinux }
func umask(int)                         {}
func uptime() time.Duration             { return 0 }

func renameNew(*os.Root, string, string) error { return errLinux }
func allocated(fs.FileInfo) uint64             { return 0 }
