package main

import (
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestDataDiskFlags(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the flags take absolute paths of a Linux host")
	}
	for name, c := range map[string]struct {
		root, permit, durable, name string
		base, want                  string
	}{
		"below":          {"/d/", "/s/p,7", "/d/v", "n", "v", ""},
		"at":             {"/d", "/s/a,b,7", "/d", "n", ".", ""},
		"beside":         {"/d", "/s/p,7", "/data", "n", "", "does not lie"},
		"no permit":      {"/d", "", "/d/v", "n", "", "together"},
		"no root":        {"", "/s/p,7", "/d/v", "n", "", "together"},
		"not named":      {"/d", "/s/p,7", "/d/v", "", "", "--named-volume"},
		"no number":      {"/d", "/s/p", "/d/v", "n", "", "FILE,NUMBER"},
		"empty number":   {"/d", "/s/p,", "/d/v", "n", "", "FILE,NUMBER"},
		"relative paths": {"d", "/s/p,7", "d/v", "n", "", "absolute"},
	} {
		f := flags{diskRoot: c.root, diskPermit: c.permit, durableRoot: c.durable, namedVolume: c.name}
		err := dataDiskFlags(&f)
		if c.want != "" {
			if err == nil || !strings.Contains(err.Error(), c.want) || f.disk != nil {
				t.Errorf("%s: %v; want an error with %q", name, err, c.want)
			}
			continue
		}
		if err != nil || f.disk.base != c.base || f.disk.number != "7" {
			t.Errorf("%s: %v, %+v; want base %q, number 7", name, err, f.disk, c.base)
		}
	}
}

// No exit record goes below --durable-root by its name when a disk is named:
// not before the disk is known, and not when the arguments did not parse.
func TestDataDiskExitRecordWaitsForTheDisk(t *testing.T) {
	root := t.TempDir()
	d := &dataDisk{root: root, base: "volumes", fd: -1, baseFD: -1, volumeFD: -1}
	f := flags{durableRoot: filepath.Join(root, "volumes"), volumeID: "n1", disk: d}
	if p := lastExitPath(f); p != "" {
		t.Errorf("before the disk is known the exit record goes to %s", p)
	}
	d.baseFD = 7
	if p := filepath.ToSlash(lastExitPath(f)); !strings.HasPrefix(p, "/proc/self/fd/7/.last-exit-") {
		t.Errorf("the exit record goes to %s; want the held directory", p)
	}
	f, err := parseFlagsForExit([]string{"--no-such-flag", "--durable-root", root, "--disk-root", root})
	if err == nil || lastExitPath(f) != "" {
		t.Errorf("arguments that do not parse: %v, exit record at %q; want none", err, lastExitPath(f))
	}
}
