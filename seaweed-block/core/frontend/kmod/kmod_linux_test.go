//go:build linux

package kmod

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The host may have loaded the kernel module already, and the image may have
// no modprobe: a loaded module needs none, and without one the error says
// what to do on the host.
func TestAKernelModuleNeedsModprobeOnlyWhenItIsNotLoaded(t *testing.T) {
	load := func(module string) error { return Load(module, "one=1", "two=2") }
	const absent = "no-such-module-here"
	bin := t.TempDir()
	t.Setenv("PATH", bin)

	t.Run("loaded", func(t *testing.T) {
		all, err := filepath.Glob("/sys/module/*_*")
		if err != nil || len(all) == 0 {
			t.Skipf("no module with an underscore is shown here: %v", err)
		}
		loaded := strings.ReplaceAll(filepath.Base(all[0]), "_", "-") // named as modprobe and we name it
		if err := load(loaded); err != nil {
			t.Errorf("%s is loaded and there is no modprobe: %v", loaded, err)
		}
	})
	const want = "kernel module no-such-module-here is not loaded; on the host: modprobe no-such-module-here one=1 two=2"
	if err := load(absent); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("not loaded and there is no modprobe: %v; want %q", err, want)
	}

	asked := filepath.Join(bin, "asked")
	if err := os.WriteFile(filepath.Join(bin, "modprobe"), []byte("#!/bin/sh\necho \"$*\" >> "+asked+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := load(absent); err != nil {
		t.Errorf("modprobe loads it: %v", err)
	}
	if got, _ := os.ReadFile(asked); string(got) != absent+" one=1 two=2\n" {
		t.Errorf("modprobe was asked %q", got)
	}
}
