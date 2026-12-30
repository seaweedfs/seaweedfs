//go:build !linux

package csi

import (
	"context"
	"errors"
)

// FilesystemUsage is not read here. The CSI node plugin runs on Linux only;
// this file lets the package build and its tests run elsewhere.
func (r *realMountUtil) FilesystemUsage(context.Context, string) (FilesystemUsage, error) {
	return FilesystemUsage{}, errors.ErrUnsupported
}
