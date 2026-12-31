// Package hold is the note that a volume's disk has failed: one file per volume
// of this server, on another file system than the volume's. The volume's process
// writes it, before anybody is told of the fault. While it is there no copy of the
// volume is opened here. Only the node manager takes it away, when a person said so.
package hold

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"
)

// ErrNone: there is no hold of this volume.
var ErrNone = errors.New("the volume is not held")

// ErrAnother: the hold that is there is not the one that was looked at.
var ErrAnother = errors.New("the volume has another hold")

// Record is what a hold says. Volume is the full id of the record, which a restore
// keeps.
type Record struct {
	Format    int       `json:"format"`
	Volume    string    `json:"volume"`
	Name      string    `json:"name"` // the volume's lock goes by it, and the disk that has it may be gone
	Disk      string    `json:"disk"`
	Wish      uint64    `json:"wish"`
	Boot      string    `json:"boot"`
	Time      time.Time `json:"time"`
	Operation string    `json:"operation"`
	Error     string    `json:"error"`

	Mark string `json:"-"` // of the file as it was read: which fault a person has looked at
}

// Write writes the hold of r.Volume. After a nil it is safe on the disk of dir. A
// hold that is there already stays as it is. It does not make dir: a place that is
// away may be a file system that is not mounted.
func Write(dir string, r Record) error {
	path, err := pathOf(dir, r.Volume)
	if err != nil {
		return err
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "."+r.Volume+".new-") // 0600
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Link(f.Name(), path); err != nil && !errors.Is(err, os.ErrExist) { // it has its name only as a whole
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	_, err = read(path, r.Volume) // one that was there and cannot be read is no hold that can be told
	return err
}

// Look looks for the hold of a volume. With an error nobody knows if there is one.
func Look(dir, volume string) (*Record, error) {
	path, err := pathOf(dir, volume)
	if err != nil {
		return nil, err
	}
	r, err := read(path, volume)
	if errors.Is(err, os.ErrNotExist) {
		_, err = os.ReadDir(dir) // without its place, that it is missing says nothing
	}
	return r, err
}

// Release takes the hold with this mark away for good; with ErrAnother it returns
// the one that is there. lock takes the volume's lock by its name and gives it back;
// while a process has it nothing is released. guard makes sure that the volume's
// guard is there before the hold is touched, and done takes it away after all is
// safe, if it was made here: a hold that is gone from sight and not from the disk
// comes back with a power loss, and until then every opener finds the guard.
func Release(dir, volume, mark string, lock func(name string) (unlock func(), err error), guard func() (done func() error, err error)) (Record, error) {
	r, err := Look(dir, volume)
	if err != nil {
		return Record{}, err
	}
	if r == nil {
		return Record{}, ErrNone
	}
	unlock, err := lock(r.Name)
	if err != nil {
		return Record{}, err
	}
	defer unlock()
	now, err := Look(dir, volume) // under the lock nobody writes another one
	if err != nil {
		return Record{}, err
	}
	if now == nil { // another call was first
		return Record{}, ErrNone
	}
	if now.Mark != mark || now.Name != r.Name {
		return *now, ErrAnother
	}
	path, err := pathOf(dir, volume)
	if err != nil {
		return Record{}, err
	}
	done, err := guard()
	if err != nil {
		return Record{}, err
	}
	if err := os.Remove(path); err != nil {
		return Record{}, err
	}
	if err := syncDir(dir); err != nil {
		return Record{}, err
	}
	return *now, done()
}

const maxRecord = 64 << 10 // more than any hold has

func read(path, volume string) (*Record, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0) // a pipe would hold up the opening
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if st, err := f.Stat(); err != nil || !st.Mode().IsRegular() {
		return nil, errors.Join(err, fmt.Errorf("the hold %s is not a plain file", path))
	}
	b, err := io.ReadAll(io.LimitReader(f, maxRecord+1))
	if err == nil && len(b) > maxRecord {
		err = fmt.Errorf("the hold %s is too long", path)
	}
	if err != nil {
		return nil, err
	}
	var r Record
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("the hold %s cannot be read: %w", path, err)
	}
	if r.Format != 1 || r.Volume != volume {
		return nil, fmt.Errorf("the hold %s has format %d and names the volume %q; want 1 and its own", path, r.Format, r.Volume)
	}
	sum := sha256.Sum256(b)
	r.Mark = hex.EncodeToString(sum[:])[:16]
	return &r, nil
}

// pathOf refuses an id that is not one: it comes from a call and becomes a path.
func pathOf(dir, volume string) (string, error) {
	if len(volume) != 32 || strings.Trim(volume, "0123456789abcdef") != "" {
		return "", fmt.Errorf("%q is not the id of a volume", volume)
	}
	return filepath.Join(dir, volume+".json"), nil
}

func syncDir(dir string) error {
	if runtime.GOOS == "windows" { // it cannot sync a directory; the block volume runs on Linux
		return nil
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Drop takes the hold of a volume away if it is about this disk: the volume's copy
// there was removed for good, and no other one is ever opened while the volume is
// held. The caller has the volume's lock. A hold about another disk stays.
func Drop(dir, volume, disk string) error {
	r, err := Look(dir, volume)
	if err != nil || r == nil || r.Disk != disk {
		return err
	}
	path, err := pathOf(dir, volume)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return syncDir(dir)
}
