package node

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// A data disk is this server's while its mark and the permit here agree. Only
// take-disk makes the two; nothing takes a permit away in this version, so no
// old start can meet a new one.

const (
	markName = "sw-block-disk.json"
	markTemp = "." + markName + "."
)

// permitDir is on another disk than the volumes' data.
var permitDir = "/var/lib/sw-block/disks"

var (
	diskIDForm = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	// plainPath: a path goes into the settings of a unit, where a blank or a % is
	// more than a letter.
	plainPath = regexp.MustCompile(`^(/[A-Za-z0-9._-]+)+$`)
)

// diskFile is a mark or a permit.
type diskFile struct {
	Format int    `json:"format"`
	ID     string `json:"id"`
	Serial string `json:"serial"`
	Number string `json:"number"`
	Server string `json:"server,omitempty"` // the mark: who took the disk
	Path   string `json:"path,omitempty"`   // the permit: where the disk is
}

// holder is the name that the disk's volumes have in their records. A person
// chooses the id, so another server may have the same; the number is drawn. No id
// has a colon: a volume from before, which has the id alone, is told apart.
func (f diskFile) holder() string { return fmt.Sprintf("%s:%.16s", f.ID, f.Number) }

func parseDiskFile(b []byte) (f diskFile, err error) {
	if err = json.Unmarshal(b, &f); err == nil && (f.Format != 1 || f.ID == "" || f.Number == "") {
		err = errors.New("it is of another version, or has no id or number")
	}
	return f, err
}

// no is a reason that callers rely on, and its text for people.
type no struct{ reason, detail string }

func nof(reason, format string, args ...any) *no { return &no{reason, fmt.Sprintf(format, args...)} }

// What list says of a disk, by the reason why nothing is started there.
var diskStates = map[string]string{"": "here", "disk_not_here": "not here", "disk_not_known": "not known", "guard_unknown": "not known", "serial_differs": "serial differs"}

// openDisk is a disk that has passed: every file is reached from its held root,
// so a mount that changes leads none elsewhere. It is held for one piece of work
// only: a disk that nobody uses can be unmounted.
type openDisk struct {
	root   *os.Root
	permit diskFile
}

func (d *openDisk) close() { _ = d.root.Close() }

func readPermit(id string) (diskFile, *no) {
	dir, err := openPermits()
	if err != nil {
		return diskFile{}, nof("disk_not_known", "the permits of this server cannot be read: %v", err)
	}
	defer dir.Close()
	b, _, err := readPrivate(dir, id)
	if errors.Is(err, fs.ErrNotExist) {
		return diskFile{}, nof("disk_not_here", "this server has no permit for disk %s", id)
	}
	var p diskFile
	if err == nil {
		p, err = parseDiskFile(b)
	}
	if err == nil && (p.ID != id || !plainPath.MatchString(p.Path)) {
		err = errors.New("it is for another disk, or has no path")
	}
	if err != nil {
		return diskFile{}, nof("disk_not_known", "the permit for disk %s cannot be read: %v", id, err)
	}
	// Looked for after the permit was read: if the note is gone, the permit is safe.
	if noted, err := hasNote(id); noted {
		return p, nof("disk_not_known", "disk %s is just being taken, or its taking did not come to its end and nobody knows whether its permit is safe (%s, error: %v); if no take-disk is at work, the disk is used again after a reboot of the server", id, takingNote, err)
	}
	return p, nil
}

// takingNote is there while a disk is taken: a link that names the disk, made
// before anything is written and gone after the permits' directory was synced. In
// between the permit can be read, and a power loss could take it away. If the
// sync fails or the program is killed, the note stays until the server's next
// boot: an error of a sync is told once, so a later one proves nothing. Until
// then the disk is not used, by any program of this boot, and no other one is
// taken. A permit without a note was made safe in this boot, or read from the disk
// after it. It lies in the notes' place, which only the boot makes. Without that
// place a note may be lost, so no disk is taken and no volume gets its first wish.
// A disk that has a wish had its proof before.
var takingNote = notePlace + "/taking"

// noteUnknown: without the notes' place nobody knows whether a note was there. It
// is root's and not in the units' write paths: no volume's process takes a note
// away.
func noteUnknown() (verdict, bool) {
	st, err := os.Lstat(notePlace)
	if err == nil && !st.IsDir() {
		err = fmt.Errorf("%s is no directory", notePlace)
	}
	if err == nil {
		err = private(st)
	}
	return placeUnknown(err)
}

func makeNote(id string) error {
	err := os.Symlink(id, takingNote)
	if errors.Is(err, fs.ErrExist) {
		of, _ := os.Readlink(takingNote)
		return fmt.Errorf("the taking of disk %q did not come to its end in this boot, so no disk is taken before a reboot of the server: %w", of, err)
	}
	return err
}

func hasNote(id string) (bool, error) {
	of, err := os.Readlink(takingNote)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err != nil || of == id, err
}

// failedSync: the error is of a sync, and not of a file that could not be made,
// opened or written.
func failedSync(err error) bool {
	var p *fs.PathError
	return errors.As(err, &p) && p.Op == "sync"
}

func openPermits() (*os.Root, error) {
	dir, err := os.OpenRoot(permitDir)
	if err != nil {
		return nil, err
	}
	st, err := dir.Stat(".")
	if err == nil {
		err = private(st)
	}
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	return dir, nil
}

// permits are the ids of all disks that this server has a permit for.
func permits() ([]string, *no) {
	dir, err := openPermits()
	var entries []fs.DirEntry
	if err == nil {
		entries, err = fs.ReadDir(dir.FS(), ".")
		_ = dir.Close()
	}
	if err != nil {
		return nil, nof("disk_not_known", "the permits of this server cannot be read: %v", err)
	}
	var ids []string
	for _, e := range entries {
		if diskIDForm.MatchString(e.Name()) {
			ids = append(ids, e.Name())
		}
	}
	return ids, nil
}

// open looks whether the disk of a permit is here: mounted, with the mark that
// fits, on the device with the serial of the taking.
func open(id string) (*openDisk, *no) {
	p, bad := readPermit(id)
	if bad != nil {
		return nil, bad
	}
	root, err := openMounted(p.Path)
	if errors.Is(err, errNotMounted) {
		return nil, nof("disk_not_here", "disk %s is not here: %v", id, err)
	}
	if err != nil {
		return nil, nof("disk_not_known", "disk %s: %v", id, err)
	}
	if bad := checkMark(root, p); bad != nil {
		_ = root.Close()
		return nil, bad
	}
	return &openDisk{root, p}, nil
}

func checkMark(root *os.Root, p diskFile) *no {
	b, _, err := readPrivate(root, markName)
	if errors.Is(err, fs.ErrNotExist) {
		return nof("disk_not_here", "disk %s is not here: what is mounted at %s has no mark", p.ID, p.Path)
	}
	if err != nil {
		return nof("disk_not_known", "the mark at %s cannot be read: %v", p.Path, err)
	}
	m, err := parseDiskFile(b)
	if err != nil || m.ID != p.ID || m.Number != p.Number || m.Serial != p.Serial {
		return nof("disk_not_here", "disk %s is not here: the mark at %s is of disk %q, server %q, and does not fit the permit", p.ID, p.Path, m.ID, m.Server)
	}
	if p.Serial == "" {
		return nil
	}
	serial, err := serialOf(root)
	if err != nil {
		return nof("disk_not_known", "the serial of the disk at %s cannot be read: %v", p.Path, err)
	}
	if serial != p.Serial {
		return nof("serial_differs", "the disk at %s tells the serial %q; disk %s had %q when it was taken", p.Path, serial, p.ID, p.Serial)
	}
	return nil
}

// errNotMounted: PATH is not the root of a mounted file system.
var errNotMounted = errors.New("nothing is mounted there")

func openMounted(path string) (*os.Root, error) {
	root, err := os.OpenRoot(path)
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
		return nil, fmt.Errorf("%w: %w", errNotMounted, err)
	}
	if err != nil {
		return nil, err
	}
	if err = mounted(root); err == nil {
		var st fs.FileInfo
		if st, err = root.Stat("."); err == nil {
			err = private(st)
		}
	}
	if err != nil {
		_ = root.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return root, nil
}

// volumesOn are the ids that have a wish, and those that have a directory of
// their own, on the disk.
func volumesOn(root *os.Root) (wishes, copies []string, err error) {
	list := func(dir, suffix string) (ids []string) {
		entries, e := fs.ReadDir(root.FS(), dir)
		if e != nil && !errors.Is(e, fs.ErrNotExist) {
			err = errors.Join(err, e)
		}
		for _, e := range entries {
			id, ok := strings.CutSuffix(e.Name(), suffix)
			if _, bad := layout.ParseVolumeID(id); ok && bad == nil {
				ids = append(ids, id)
			}
		}
		return ids
	}
	wishes, copies = list(wishDir, ".json"), list(volumeDir, "")
	return wishes, copies, err
}

// makePlaces makes the two directories that the first volume of a disk needs. A
// program that died half way may have left one with the wrong owner.
func (d *openDisk) makePlaces(uid, gid int) error {
	for _, p := range []struct {
		name string
		mode os.FileMode
		uid  int
	}{{wishDir, 0o750, 0}, {volumeDir, 0o700, uid}} {
		err := d.root.Mkdir(p.name, 0o700)
		if err == nil || errors.Is(err, fs.ErrExist) {
			err = errors.Join(d.root.Chown(p.name, p.uid, gid), d.root.Chmod(p.name, p.mode))
		}
		if err != nil {
			return err
		}
	}
	return syncRoot(d.root)
}

type takeCall struct {
	Path     string `json:"path"`
	ID       string `json:"id"`
	NoSerial bool   `json:"no_serial"`
}

// takeDisk makes an empty disk this server's: the mark, whole and safe, and only
// then the permit. The mark gets its name by a link, which never writes over
// another: of two calls at once one is refused.
func (n *Node) takeDisk(c takeCall) Answer {
	refused := func(reason, format string, args ...any) Answer {
		return Answer{Outcome: outRefused, Reason: reason, Detail: fmt.Sprintf(format, args...)}
	}
	if !diskIDForm.MatchString(c.ID) || !plainPath.MatchString(c.Path) || filepath.Clean(c.Path) != c.Path {
		return refused("name_not_plain", "id %q, path %q: letters, digits, dot, dash and underscore only, and the path is absolute", c.ID, c.Path)
	}
	if bad, unknown := noteUnknown(); unknown {
		return refused(bad.reason, "%s", bad.detail)
	}
	if !n.taking.TryLock() {
		return refused("at_work", "a disk is just being taken")
	}
	defer n.taking.Unlock()
	dir, err := openPermits()
	if err != nil {
		return refused("permits_not_private", "%s: %v; only root may write there", permitDir, err)
	}
	_ = dir.Close()
	root, err := openMounted(c.Path)
	if errors.Is(err, errNotMounted) {
		return refused("no_mount", "%v; mount the disk first", err)
	}
	if err != nil {
		return refused("disk_not_known", "%v", err)
	}
	defer root.Close()

	b, _, err := readPrivate(root, markName)
	if err == nil {
		return n.takenBefore(c, root, b)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return refused("disk_not_known", "the mark at %s cannot be read: %v", c.Path, err)
	}
	if _, bad := readPermit(c.ID); bad == nil || bad.reason != "disk_not_here" {
		return refused("permit_is_there", "this server has a permit for disk %s already and this disk has no mark; take it under another id", c.ID)
	}
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return refused("disk_not_known", "%s: %v", c.Path, err)
	}
	for _, e := range entries {
		if e.Name() != "lost+found" && !strings.HasPrefix(e.Name(), markTemp) {
			return refused("disk_not_empty", "%s has %q; only an empty disk is taken", c.Path, e.Name())
		}
	}
	serial, err := serialOf(root)
	if err != nil {
		return refused("disk_not_known", "the serial of the disk at %s cannot be read: %v", c.Path, err)
	}
	if serial == "" && !c.NoSerial {
		return refused("no_serial", "the disk at %s tells no serial, so a copy of it would not be found out; take it with no_serial if you accept that", c.Path)
	}

	if err := makeNote(c.ID); err != nil {
		return refused("taking_not_safe", "%v; nothing was written", err)
	}
	a, unsure := n.writeTaking(root, c, serial)
	if !unsure {
		if err := os.Remove(takingNote); err != nil {
			return Answer{Outcome: outNotKnown, Reason: "taking_not_safe", Detail: fmt.Sprintf("disk %s is not used before a reboot of the server: %v", c.ID, err)}
		}
	}
	if a.Outcome == outTaken {
		n.lookAt(c.ID)
		n.wake(c.ID) // it may have been looked at with the note
	}
	return a
}

// writeTaking writes the mark and then the permit. unsure: the note has to stay.
func (n *Node) writeTaking(root *os.Root, c takeCall, serial string) (a Answer, unsure bool) {
	refused := func(reason, format string, args ...any) (Answer, bool) {
		return Answer{Outcome: outRefused, Reason: reason, Detail: fmt.Sprintf(format, args...)}, false
	}
	random := make([]byte, 16)
	_, _ = rand.Read(random) // it never fails
	number := hex.EncodeToString(random)
	mark, _ := json.Marshal(diskFile{Format: 1, ID: c.ID, Serial: serial, Number: number, Server: n.setup.Server})
	temp := markTemp + number
	if err := writeNew(root, temp, mark, 0o644, 0); err != nil {
		return refused("mark_not_written", "%v", err)
	}
	err := root.Link(temp, markName)
	_ = root.Remove(temp)
	if errors.Is(err, fs.ErrExist) {
		return refused("disk_has_a_mark", "%s got a mark while it was taken", c.Path)
	}
	if err != nil {
		return refused("mark_not_written", "%v", err)
	}
	if err = syncRoot(root); err == nil {
		unsure, err = n.writePermit(diskFile{Format: 1, ID: c.ID, Serial: serial, Number: number, Path: c.Path})
	}
	if err != nil {
		return Answer{Outcome: outNotKnown, Reason: "taking_not_safe", Detail: fmt.Sprintf("disk %s has its mark, and its permit on this server is missing or not known to be safe: %v", c.ID, err)}, unsure
	}
	return Answer{Outcome: outTaken, Server: n.setup.Server, Holder: diskFile{ID: c.ID, Number: number}.holder()}, false
}

// takenBefore answers for a disk that has a mark. It is never written over.
func (n *Node) takenBefore(c takeCall, root *os.Root, mark []byte) Answer {
	m, err := parseDiskFile(mark)
	a := Answer{Outcome: outRefused, Server: m.Server}
	wishes, copies, listed := volumesOn(root)
	a.Volumes = append(wishes, copies...)
	slices.Sort(a.Volumes)
	a.Volumes = slices.Compact(a.Volumes)
	found := fmt.Sprintf("the mark at %s is of disk %q, server %q; volumes on it: %v", c.Path, m.ID, m.Server, a.Volumes)
	if listed != nil {
		found += fmt.Sprintf(", and not all could be looked for (%v)", listed)
	}
	if err != nil || m.ID != c.ID {
		a.Reason, a.Detail = "disk_has_a_mark", found
		return a
	}
	p, bad := readPermit(c.ID)
	switch {
	case bad != nil && bad.reason != "disk_not_here":
		a.Reason, a.Detail = bad.reason, bad.detail
	case bad != nil:
		a.Reason, a.Detail = "mark_without_permit", found+"; this server has no permit for it, and this version cannot take such a disk back"
	case p.Number != m.Number || p.Serial != m.Serial:
		a.Reason, a.Detail = "permit_does_not_fit", found+"; the permit here is of another taking, and this version cannot take such a disk back"
	case p.Path != c.Path:
		a.Reason, a.Detail = "path_differs", fmt.Sprintf("disk %s was taken at %s and is named at %s; its path does not change in this version", c.ID, p.Path, c.Path)
	default:
		if bad := checkMark(root, p); bad != nil { // a copy of the disk has the same mark
			a.Reason, a.Detail = bad.reason, bad.detail
			return a
		}
		return Answer{Outcome: outTaken, Server: m.Server, Holder: m.holder()}
	}
	return a
}

// writePermit gives the disk to this server. unsure: a sync failed, or the permit
// has its name and was not seen safe.
func (n *Node) writePermit(p diskFile) (unsure bool, err error) {
	dir, err := openPermits()
	if err != nil {
		return false, err
	}
	defer dir.Close()
	b, _ := json.Marshal(p)
	temp := ".new-" + p.Number
	if err := writeNew(dir, temp, b, 0o640, n.gid); err != nil {
		return failedSync(err), err
	}
	err = os.Link(filepath.Join(permitDir, temp), filepath.Join(permitDir, p.ID))
	_ = dir.Remove(temp)
	if err != nil {
		return false, err
	}
	err = syncRoot(dir)
	return err != nil, err
}

// makePermitDir makes the permits' place, or gives it the right owner and mode
// if nobody else could write there.
func makePermitDir(gid int) error {
	if _, err := os.Lstat(permitDir); errors.Is(err, fs.ErrNotExist) {
		parent := filepath.Dir(permitDir)
		if bad, unknown := noteUnknown(); unknown {
			return fmt.Errorf("%s: %s", permitDir, bad.detail)
		}
		if err := makeNote("-"); err != nil { // that is no disk's id
			return err
		}
		err := errors.Join(os.MkdirAll(parent, 0o755), os.Mkdir(permitDir, 0o750))
		if err != nil { // no place and no sync: the next program may try again
			return errors.Join(err, os.Remove(takingNote))
		}
		for _, p := range []string{parent, filepath.Dir(parent)} {
			if err == nil {
				err = syncDir(p)
			}
		}
		if err == nil {
			err = os.Remove(takingNote)
		}
		if err != nil {
			return err
		}
	}
	dir, err := openPermits()
	if err != nil {
		return fmt.Errorf("%s: %w", permitDir, err)
	}
	defer dir.Close()
	return errors.Join(dir.Chown(".", 0, gid), dir.Chmod(".", 0o750))
}
