//go:build linux

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

const volumeID = 65532 // the image's user and group

// prepareDir runs the command for base/m, the mounted directory, and a path
// below it. An empty mode is not given.
func prepareDir(base, path, mode string) (exit int, said string) {
	args := []string{"prepare-dir", "--base", base + "/m", "--path", base + "/" + path, "--owner", fmt.Sprintf("%d:%d", volumeID, volumeID)}
	if mode != "" {
		args = append(args, "--mode", mode)
	}
	var stdout, stderr bytes.Buffer
	defer syscall.Umask(syscall.Umask(0o777)) // a mode must not depend on it
	exit = run(args, &stdout, &stderr)
	return exit, stderr.String()
}

func must(t *testing.T, errs ...error) {
	t.Helper()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
}

// facts is the owner, the mode and the change time of all at and below path.
func facts(t *testing.T, path string) string {
	t.Helper()
	var all strings.Builder
	must(t, filepath.WalkDir(path, func(p string, _ fs.DirEntry, err error) error {
		var st syscall.Stat_t
		if err = errors.Join(err, syscall.Lstat(p, &st)); err == nil {
			fmt.Fprintf(&all, "%s %d:%d %o %d.%09d\n", p, st.Uid, st.Gid, st.Mode, st.Ctim.Sec, st.Ctim.Nsec)
		}
		return err
	}))
	return all.String()
}

// clockSteps waits until a change made now gets a later change time than one
// made before the call.
func clockSteps(t *testing.T) {
	t.Helper()
	probe := t.TempDir()
	changed := func() int64 {
		var st syscall.Stat_t
		must(t, os.Chmod(probe, 0o700), syscall.Stat(probe, &st))
		return st.Ctim.Nano()
	}
	first := changed()
	must(t, waits.Poll(t.Context(), "a later change time", time.Millisecond, func(context.Context) (bool, error) { return changed() > first, nil }))
}

func wantDir(t *testing.T, path string, owner, mode int) {
	t.Helper()
	want := fmt.Sprintf("%s %d:%d %o ", path, owner, owner, syscall.S_IFDIR|mode)
	if got, _, _ := strings.Cut(facts(t, path), "\n"); !strings.HasPrefix(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

func inRootsContainer(t *testing.T) string {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("this gives directories to another user: run it as root in a disposable container")
	}
	return t.TempDir()
}

// The first containers of a volume's pod and of blockmaster's run this
// command as root. It makes the way and hands over the one directory it is
// asked for.
func TestPrepareDirHandsOverOneDirectory(t *testing.T) {
	const kept = 0o750
	for _, c := range []struct {
		name, path, mode string
		there            bool
		want             int
	}{
		{"new, with two missing names on the way", "m/a/b/d", "0710", false, 0o710},
		{"new, no mode", "m/a/b/d", "", false, 0o700},
		{"there", "m/a/b/d", "0700", true, 0o700},
		{"there, no mode", "m/a/b/d", "", true, kept},
		{"the mounted directory itself", "m", "0700", true, 0o700},
	} {
		t.Run(c.name, func(t *testing.T) {
			base := inRootsContainer(t)
			dir := filepath.Join(base, c.path)
			must(t, os.Mkdir(base+"/m", 0o755))
			if c.there {
				must(t, os.MkdirAll(dir, 0o755), os.Chown(dir, 1234, 1234), os.Chmod(dir, kept))
			}
			if exit, said := prepareDir(base, c.path, c.mode); exit != 0 {
				t.Fatalf("exit %d: %s", exit, said)
			}
			wantDir(t, dir, volumeID, c.want)
			for way := filepath.Dir(dir); way != base && way != filepath.Dir(base); way = filepath.Dir(way) {
				wantDir(t, way, 0, 0o755)
			}
			before := facts(t, base)
			clockSteps(t)
			if exit, said := prepareDir(base, c.path, c.mode); exit != 0 {
				t.Fatalf("the second run: exit %d: %s", exit, said)
			}
			if after := facts(t, base); after != before {
				t.Errorf("the second run changed\n%sto\n%s", before, after)
			}
		})
	}
}

func TestPrepareDirTouchesNothingBelow(t *testing.T) {
	base := inRootsContainer(t)
	dir, outside := base+"/m/d", base+"/outside"
	must(t, os.MkdirAll(dir+"/sub", 0o755), os.WriteFile(outside, nil, 0o600), os.WriteFile(dir+"/sub/file", nil, 0o600),
		syscall.Mkfifo(dir+"/sub/pipe", 0o600), os.Symlink(outside, dir+"/sub/link"))
	before := facts(t, dir+"/sub") + facts(t, outside)
	clockSteps(t)
	if exit, said := prepareDir(base, "m/d", "0700"); exit != 0 {
		t.Fatalf("exit %d: %s", exit, said)
	}
	wantDir(t, dir, volumeID, 0o700)
	if after := facts(t, dir+"/sub") + facts(t, outside); after != before {
		t.Errorf("changed\n%sto\n%s", before, after)
	}
}

func TestPrepareDirRefusesALinkOrAFile(t *testing.T) {
	for place, at := range map[string]string{"as the mounted directory": "m", "on the way": "m/a", "as the directory": "m/a/d"} {
		for kind, put := range map[string]func(outside, at string) error{
			"a link": os.Symlink,
			"a file": func(_, at string) error { return os.WriteFile(at, nil, 0o600) },
		} {
			t.Run(kind+" "+place, func(t *testing.T) {
				base := inRootsContainer(t)
				at, outside := filepath.Join(base, at), base+"/outside"
				must(t, os.MkdirAll(base+"/m/a/d", 0o755), os.RemoveAll(at), put(outside, at),
					os.MkdirAll(outside+strings.TrimPrefix(base+"/m/a/d", at), 0o755)) // the link leads to such a directory
				before := facts(t, base)
				clockSteps(t)
				if exit, said := prepareDir(base, "m/a/d", "0700"); exit != 1 || !strings.Contains(said, at) {
					t.Errorf("exit %d, %q; want exit 1 and %s", exit, said, at)
				}
				if after := facts(t, base); after != before {
					t.Errorf("changed\n%sto\n%s", before, after)
				}
			})
		}
	}
}
