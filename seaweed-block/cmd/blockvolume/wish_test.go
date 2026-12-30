package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

const wishVolume = "0123456789abcdef0123456789abcdef"

func wishFile(t *testing.T, args ...string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), wishVolume+".json")
	b, err := json.Marshal(map[string]any{"n": 3, "want": "run", "args": args})
	if err == nil {
		err = os.WriteFile(file, b, 0o600)
	}
	if err != nil {
		t.Fatal(err)
	}
	return file
}

func namedWishArgs(t *testing.T, more ...string) []string {
	return append([]string{"--named-volume", "n1", "--server-id", "s1", "--replica-id", "r1",
		"--data-addr", "127.0.0.1:1", "--ctrl-addr", "127.0.0.1:2", "--durable-root", t.TempDir(),
		"--durable-impl", "walstore-chunk", "--chunk-filer", "127.0.0.1:3", "--chunk-path", "/v"}, more...)
}

// The command line and the wish have different flags, and no flag twice.
func TestWishFlagsBelongToOneOfTheTwo(t *testing.T) {
	good := namedWishArgs(t, "--chunk-capture-interval", "0", "--chunk-snapshot-schedule", "daily:3")
	f, err := parseFlags([]string{"--wish", wishFile(t, good...), "--wish-number", "3"})
	if err != nil {
		t.Fatal(err)
	}
	if !f.restartOnly() || f.volumeID != "n1" || f.namedOpen.VolumeID != f.wishID || f.namedOpen.Gen != 0 ||
		!f.chunk.captureIntervalSet || f.chunk.snapshotSchedule.keep != 3 || !slices.Equal(f.wishArgs, good) {
		t.Errorf("the flags from the wish: %+v", f)
	}

	for name, args := range map[string][]string{
		"a position": namedWishArgs(t, "--at", wishVolume+",1"), "a disk": namedWishArgs(t, "--disk-root", "/d"),
		"another wish": namedWishArgs(t, "--wish-number", "3"), "the version": namedWishArgs(t, "--version"),
		"help": {"-h"}, "a word": namedWishArgs(t, "word"), "no volume": {"--server-id", "s1"},
		"an unknown flag": namedWishArgs(t, "--later"), "no arguments": nil,
	} {
		t.Run(name, func(t *testing.T) {
			f, err := parseFlagsForExit([]string{"--wish", wishFile(t, args...), "--wish-number", "3"})
			if !errors.Is(err, errWishNotUnderstood) || f.durableRoot != "" {
				t.Errorf("a wish with %s: %v, the durable root %q; want not understood, and none", name, err, f.durableRoot)
			}
		})
	}
	for name, line := range map[string][]string{
		"no number": {"--wish", wishFile(t, good...)}, "no file": {"--wish-number", "3"},
		"a word": {"--wish", wishFile(t, good...), "--wish-number", "3", "word"},
	} {
		if _, err := parseFlags(line); err == nil || wishExit(err) != nil {
			t.Errorf("a command line with %s: %v; want an invalid argument", name, err)
		}
	}
}

// The manager writes a wish again with the boot in which it does it. The process
// takes no notice: a wish that differs only there has not changed.
func TestWishTheBootIsNoChange(t *testing.T) {
	args := namedWishArgs(t)
	file := wishFile(t, args...)
	write := func(boot string, args []string) {
		t.Helper()
		b, err := json.Marshal(map[string]any{"n": 3, "want": "run", "args": args, "boot": boot})
		if err == nil {
			err = os.WriteFile(file, b, 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	write("one", args)
	f, err := parseFlags([]string{"--wish", file, "--wish-number", "3"})
	if err != nil {
		t.Fatalf("a wish that names its boot: %v", err)
	}
	write("another", args)
	if err := f.checkWish(); err != nil {
		t.Errorf("the wish was written again in another boot: %v; want no change", err)
	}
	write("another", append(args, "--chunk-capture-interval", "0"))
	if err := f.checkWish(); !errors.Is(err, errWishChanged) {
		t.Errorf("its arguments changed too: %v; want a changed wish", err)
	}
}
