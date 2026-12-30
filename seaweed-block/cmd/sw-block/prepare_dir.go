package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/ops"
)

const prepareDirUsage = "sw-block prepare-dir --base <mounted dir> --path <dir> --owner <uid>:<gid> [--mode 0700]"

// runPrepareDir hands one directory to the user that a container runs as,
// for the first container of its pod, which runs as root.
func runPrepareDir(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block prepare-dir", flag.ContinueOnError)
	fs.SetOutput(stderr)
	base := fs.String("base", "", "the mounted directory; it must be there")
	path := fs.String("path", "", "the directory to hand over: --base itself or one below it. Missing names on the way are made for root, 0755")
	owner := fs.String("owner", "", "its owner, <uid>:<gid>. What lies below keeps its owner")
	modeFlag := fs.String("mode", "", "its mode, octal; without it a new one gets 0700 and an old one keeps its own")
	if err := fs.Parse(args); err != nil {
		return ops.VolumeStatusExitInvalid
	}
	invalid := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "sw-block prepare-dir: "+format+"\nusage: "+prepareDirUsage+"\n", a...)
		return ops.VolumeStatusExitInvalid
	}
	if fs.NArg() != 0 {
		return invalid("unexpected args %s", strings.Join(fs.Args(), " "))
	}
	for _, p := range []string{*base, *path} {
		if !filepath.IsAbs(p) || filepath.Clean(p) != p || p == "/" {
			return invalid("%q is not a full, plain path below /", p)
		}
	}
	if *path != *base && !strings.HasPrefix(*path, *base+"/") {
		return invalid("%q is not below %q", *path, *base)
	}
	u, g, _ := strings.Cut(*owner, ":")
	uid, errU := strconv.ParseUint(u, 10, 31)
	gid, errG := strconv.ParseUint(g, 10, 31)
	if errU != nil || errG != nil {
		return invalid("--owner %q is not <uid>:<gid>", *owner)
	}
	var mode *os.FileMode
	if *modeFlag != "" {
		m, err := strconv.ParseUint(*modeFlag, 8, 32)
		if err != nil || m > 0o777 {
			return invalid("--mode %q is not an octal mode up to 0777", *modeFlag)
		}
		mode = new(os.FileMode)
		*mode = os.FileMode(m)
	}
	if err := prepareOneDir(*base, *path, int(uid), int(gid), mode); err != nil {
		fmt.Fprintf(stderr, "sw-block prepare-dir: %s: %v\n", *path, err)
		return 1
	}
	return ops.VolumeStatusExitOK
}
