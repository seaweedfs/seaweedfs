package node

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"time"
)

// wish is what is wanted of a volume: the file <disk>/wish/<volume id>.json.
// Only this program writes it. The volume's process reads it and has its own
// type for it (cmd/blockvolume/wish.go).
type wish struct {
	N    *uint64  `json:"n"`
	Want string   `json:"want"` // run, stopped or gone
	Args []string `json:"args"` // of the volume's process, without its place in the record
	Boot string   `json:"boot"` // the boot in which this file was written
}

const (
	wishDir   = "wish"
	volumeDir = "volumes" // the volumes' durable root
	wantRun   = "run"
	wantStop  = "stopped"
	wantGone  = "gone" // its copy was removed: only the number goes on, and the volume lies on this disk

	maxFile = 64 << 10 // more than any wish, mark or permit has
)

var bootIDForm = regexp.MustCompile(`^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)

func newWish(n uint64, want string, args []string, boot string) wish {
	return wish{N: &n, Want: want, Args: args, Boot: boot}
}

// gone is the next wish of a volume whose copy was removed: no ports and no size.
func (w wish) gone(boot string) wish {
	return newWish(*w.N+1, wantGone, []string{"--named-volume", w.arg("--named-volume"), "--server-id", w.arg("--server-id")}, boot)
}

func (w wish) bytes() []byte {
	b, _ := json.Marshal(w) // strings and a number
	return b
}

func parseWish(b []byte) (wish, error) {
	var w wish
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&w); err != nil {
		return w, err
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return w, errors.New("there is more after it")
	}
	if w.N == nil || w.Args == nil || (w.Want != wantRun && w.Want != wantStop && w.Want != wantGone) {
		return w, errors.New("it needs a number n, args, and want: run, stopped or gone")
	}
	return w, nil
}

// arg is the value of an argument, "" without it.
func (w wish) arg(name string) string {
	value, _ := w.last(name)
	return value
}

// last goes by the place of each word, since a value can look like an argument.
// Of an argument that is there more than once the last one counts, as for the process.
func (w wish) last(name string) (value string, there bool) {
	for i := 0; i < len(w.Args); i++ {
		word, v, _ := strings.Cut(w.Args[i], "=")
		if !isSwitch(word) {
			if i++; i == len(w.Args) {
				break
			}
			v = w.Args[i]
		}
		if word == name {
			value, there = v, true
		}
	}
	return value, there
}

func isSwitch(word string) bool {
	check, known := callArgs[strings.TrimPrefix(word, "--")]
	return known && check == nil || word == "--allow-external-nvme-bind" || word == "--restart-note"
}

// aWish is a wish as it was read from its disk.
type aWish struct {
	wish
	raw     []byte
	written time.Time
}

// readWish is fs.ErrNotExist if the volume has none on this disk.
func (d *openDisk) readWish(id string) (aWish, error) {
	b, at, err := readPrivate(d.root, wishDir+"/"+id+".json")
	if err != nil {
		return aWish{}, err
	}
	w, err := parseWish(b)
	if err != nil {
		return aWish{}, fmt.Errorf("it is not understood: %w", err)
	}
	return aWish{wish: w, raw: b, written: at}, nil
}

// writeWish writes the volume's wish as a whole: a new file, synced, then its
// name, then the directory. An error before it has its name changed nothing.
// After that it is seen, and only a call without an error makes it safe.
func (d *openDisk) writeWish(id string, b []byte, gid int) (seen bool, err error) {
	if len(b) > maxFile { // readPrivate would refuse it
		return false, fmt.Errorf("it has %d bytes, more than %d", len(b), maxFile)
	}
	dir, err := d.root.OpenRoot(wishDir)
	if err != nil {
		return false, err
	}
	defer dir.Close()
	temp := "." + id + ".new"
	if err := writeNew(dir, temp, b, 0o640, gid); err != nil {
		return false, err
	}
	if err := dir.Rename(temp, id+".json"); err != nil {
		_ = dir.Remove(temp)
		return false, err
	}
	return true, syncRoot(dir)
}

// writeNew makes a file of root and gid with this content and syncs it.
func writeNew(dir *os.Root, name string, b []byte, mode os.FileMode, gid int) error {
	if err := dir.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = errors.Join(f.Chown(0, gid), f.Chmod(mode))
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		_ = dir.Remove(name)
	}
	return err
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func syncRoot(dir *os.Root) error {
	f, err := dir.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// readPrivate reads a plain file that only root and this program's user may
// change.
func readPrivate(dir *os.Root, name string) ([]byte, time.Time, error) {
	if st, err := dir.Lstat(name); err != nil {
		return nil, time.Time{}, err
	} else if !st.Mode().IsRegular() { // a pipe would hold up the opening
		return nil, time.Time{}, fmt.Errorf("%s is not a plain file", name)
	}
	f, err := dir.Open(name)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err == nil {
		err = private(st)
	}
	if err != nil {
		return nil, time.Time{}, err
	}
	b, err := io.ReadAll(io.LimitReader(f, maxFile+1))
	if err == nil && len(b) > maxFile {
		err = fmt.Errorf("%s is too long", name)
	}
	return b, st.ModTime(), err
}
