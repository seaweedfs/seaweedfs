package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strings"
	"time"
)

var bundleUnitName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.@:-]*$`)
var bundlePID = regexp.MustCompile(`^[1-9][0-9]{0,9}$`)

func validBundleLocalSources(units, pids []string) bool {
	for _, u := range units {
		if len(u) > 256 || !bundleUnitName.MatchString(u) {
			return false
		}
	}
	for _, p := range pids {
		if !bundlePID.MatchString(p) {
			return false
		}
	}
	return true
}
func bundleCommand(ctx context.Context, command string, args ...string) ([]byte, error) {
	var out bundleBuffer
	cmd := exec.CommandContext(ctx, command, args...)
	cmd.Stdout = &out
	cmd.Stderr = &out
	cmd.WaitDelay = time.Second
	err := cmd.Run()
	return out.Bytes(), err
}
func (b *logBundle) collectLocal(ctx context.Context, units, pids []string) {
	if len(units) == 0 && len(pids) == 0 {
		b.add("startup-flags.json", nil, errors.New("no service unit or local process selected"))
	}
	for i, u := range units {
		flags, err := bundleCommand(ctx, "systemctl", "show", "--property=ExecStart", "--value", "--", u)
		b.add(fmt.Sprintf("unit-%03d-flags.txt", i+1), flags, err)
		raw, err := bundleCommand(ctx, "journalctl", "--no-pager", "--utc", "--output=short-iso-precise", "--since="+b.Since.Format(time.RFC3339Nano), "--until="+b.Until.Format(time.RFC3339Nano), "--unit="+u)
		if err == nil {
			raw, err = recentBundleLog(raw, b.Since, b.Until)
		}
		b.add(fmt.Sprintf("unit-%03d.log", i+1), raw, err)
	}
	for i, pid := range pids {
		var raw []byte
		var err error
		if runtime.GOOS != "linux" {
			err = errors.New("process startup arguments require this Linux host")
		} else {
			f, e := os.Open("/proc/" + pid + "/cmdline")
			err = e
			if err == nil {
				raw, err = io.ReadAll(io.LimitReader(f, bundleSourceLimit+1))
				f.Close()
			}
			if len(raw) > bundleSourceLimit {
				raw = nil
				err = errors.New("process arguments exceed collection bound")
			}
		}
		var data []byte
		if len(raw) == 0 && err == nil {
			err = errors.New("process has no startup arguments")
		}
		if err == nil {
			data, err = json.Marshal(strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00"))
		}
		if err != nil {
			err = errors.New("process startup arguments unavailable")
		}
		b.add(fmt.Sprintf("process-%03d-flags.json", i+1), data, err)
	}
}
