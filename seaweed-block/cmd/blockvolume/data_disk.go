package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A data disk that is not mounted looks like an empty one. With --disk-root
// and --disk-permit a named volume's process opens and creates nothing before
// it has seen the disk's mark, and works below the directory it then holds:
// a mount that goes or changes later leads none of its files elsewhere.
//
// The premise: from before the disk is opened until the process ends nobody
// renames, moves or replaces a directory from --disk-root down to the volume's
// own, nobody else changes anything in that one, and nothing is mounted or
// unmounted on the way or below. The checks keep other users out, not root and
// not another program of this user. Whoever moves a volume's directory holds
// that volume's host lock, and so this process takes it first.

const diskMarkName = "sw-block-disk.json"

var (
	// errDiskRefused: this is not the disk that the start names. Final.
	errDiskRefused = errors.New("the data disk is refused")
	// errDiskUnknown: the disk could not be examined. Restartable.
	errDiskUnknown = errors.New("the data disk could not be examined")
)

// diskFile is a disk's mark or its permit on this server. The mark has the
// number of the one permit that fits it, and the server's name, which is only
// shown.
type diskFile struct {
	Format int    `json:"format"`
	ID     string `json:"id"`
	Serial string `json:"serial"`
	Server string `json:"server"`
	Number string `json:"number"`
}

func parseDiskFile(b []byte) (diskFile, error) {
	var f diskFile
	if err := json.Unmarshal(b, &f); err != nil {
		return f, err
	}
	if f.Format != 1 || f.ID == "" {
		return f, fmt.Errorf("format %d, id %q; this program knows format 1", f.Format, f.ID)
	}
	return f, nil
}

// dataDisk is the disk that a start names, and what the process holds of it.
// The descriptors are never closed: the exit record is written through them.
type dataDisk struct {
	root         string // --disk-root
	permit       string // --disk-permit: the file and its number
	number       string
	base         string // the durable root, relative to root
	id, serial   string // from the permit
	recordOpened atomic.Bool

	mu       sync.Mutex // an exit reads these at any time
	mount    uint64     // the id of the mount at root
	fd       int        // root
	baseFD   int        // the durable root; -1: not held yet
	volumeFD int        // the volume's directory; -1: not held yet
	volume   string     // its name below the durable root
}

func dataDiskFlags(f *flags) error {
	if f.diskRoot == "" && f.diskPermit == "" {
		return nil
	}
	if f.diskRoot == "" || f.diskPermit == "" || f.namedVolume == "" {
		return errors.New("--disk-root and --disk-permit are given together, with --named-volume")
	}
	i := strings.LastIndexByte(f.diskPermit, ',')
	if i <= 0 || i == len(f.diskPermit)-1 {
		return fmt.Errorf("--disk-permit %q: want FILE,NUMBER", f.diskPermit)
	}
	if !filepath.IsAbs(f.diskRoot) || !filepath.IsAbs(f.durableRoot) {
		return errors.New("--disk-root and, with it, --durable-root are absolute paths")
	}
	base, err := filepath.Rel(f.diskRoot, f.durableRoot)
	if err != nil || !filepath.IsLocal(base) {
		return fmt.Errorf("--durable-root %s does not lie at or below --disk-root %s", f.durableRoot, f.diskRoot)
	}
	f.disk = &dataDisk{root: filepath.Clean(f.diskRoot), permit: f.diskPermit[:i], number: f.diskPermit[i+1:], base: base, fd: -1, baseFD: -1, volumeFD: -1}
	return nil
}

// refuse is a final refusal; found says what is there instead of the disk.
func (d *dataDisk) refuse(found string) error {
	return fmt.Errorf("%w: %s: this is not disk %s: not mounted, empty, or another disk (%s). Nothing was created. Do not restore before you know which", errDiskRefused, d.root, d.id, found)
}

// refusePermit: this server has not given the disk to this start.
func (d *dataDisk) refusePermit(found string) error {
	return fmt.Errorf("%w: the permit %s does not allow this start: %s. Nothing was opened or created", errDiskRefused, d.permit, found)
}

func (d *dataDisk) checkPermit(b []byte) error {
	p, err := parseDiskFile(b)
	if err != nil {
		return d.refusePermit(err.Error())
	}
	if p.Number != d.number {
		return d.refusePermit(fmt.Sprintf("its number is %q, the start names %q", p.Number, d.number))
	}
	d.id, d.serial = p.ID, p.Serial
	return nil
}

func (d *dataDisk) checkMark(b []byte) error {
	m, err := parseDiskFile(b)
	switch {
	case err != nil:
		return d.refuse("its mark: " + err.Error())
	case m.ID != d.id:
		return d.refuse(fmt.Sprintf("the mark there is of disk %s, server %s", m.ID, m.Server))
	case m.Serial != d.serial:
		return d.refuse(fmt.Sprintf("the mark there has serial %q, the permit %q", m.Serial, d.serial))
	case m.Number != d.number:
		return fmt.Errorf("%w: disk %s was given to a server again since; this permit is old: the mark at %s has number %q, the permit %q. Nothing was opened or created", errDiskRefused, d.id, d.root, m.Number, d.number)
	}
	return nil
}

func fdPath(fd int) string { return "/proc/self/fd/" + strconv.Itoa(fd) }

// exitDir is where the exit record goes: the held durable root, or nowhere
// before the disk is known.
func (d *dataDisk) exitDir() string {
	if d == nil {
		return ""
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.baseFD < 0 {
		return ""
	}
	return fdPath(d.baseFD)
}

// diskExit is the exit for an error of the data disk, nil for any other.
func diskExit(err error) *workspaceExit {
	switch {
	case errors.Is(err, errDiskRefused):
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: "disk_refused", detail: err.Error()}
	case errors.Is(err, errDiskUnknown):
		return &workspaceExit{code: exitWorkspaceRetry, reason: "disk_unknown", detail: err.Error() + "; nothing was created; the unit starts it again"}
	}
	return nil
}

// diskHeadStore sends no write of the opening to the record while the disk is
// not the one mounted at its place. A mount that changes after the check, with
// the write on its way, is not seen: the copy is then whole on its disk, and
// the next start refuses until that disk is mounted.
type diskHeadStore struct {
	*chunkstore.LayoutStore
	d *dataDisk
}

func (s diskHeadStore) UpdateHead(ctx context.Context, expectedGen uint64, next layout.Head, cause layout.HeadWriteCause) error {
	if !s.d.recordOpened.Load() {
		if err := s.d.stillMounted(); err != nil {
			return err
		}
	}
	err := s.LayoutStore.UpdateHead(ctx, expectedGen, next, cause)
	if err == nil {
		s.d.recordOpened.Store(true)
	}
	return err
}
