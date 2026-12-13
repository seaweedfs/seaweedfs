package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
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

// Discover running and inactive template instances without reading settings files.
func defaultBundleUnits(ctx context.Context) (bundleStrings, error) {
	raw, err := bundleCommand(ctx, "systemctl", "list-units", "sw-blockvolume*.service", "--all", "--plain", "--no-legend", "--no-pager")
	found := map[string]bool{}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		unit := fields[0]
		if !strings.HasPrefix(unit, "sw-blockvolume") || !strings.HasSuffix(unit, ".service") {
			continue
		}
		if !validBundleLocalSources([]string{unit}, nil) {
			err = errors.New("a holder unit name could not be collected")
			continue
		}
		found[unit] = true
	}
	holders := make([]string, 0, len(found))
	for unit := range found {
		holders = append(holders, unit)
	}
	sort.Strings(holders)
	if len(holders) > 31 {
		holders = holders[:31]
		err = errors.New("holder unit discovery exceeds collection bound")
	}
	if len(holders) == 0 {
		holders = []string{"sw-blockvolume.service"}
	}
	return append(bundleStrings{"sw-blockmaster.service"}, holders...), err
}

func (b *logBundle) collectLocal(ctx context.Context, units, pids []string) {
	if len(units) == 0 && len(pids) == 0 {
		b.addSource("startup-flags.json", nil, errors.New("no service unit or local process selected"), true)
	}
	for i, u := range units {
		flags, err := bundleCommand(ctx, "systemctl", "show", "--property=ExecStart", "--value", "--", u)
		b.addCommand(fmt.Sprintf("unit-%03d-flags.txt", i+1), flags, err, err)
		raw, cmdErr := bundleCommand(ctx, "journalctl", "--no-pager", "--utc", "--output=short-iso-precise", "--since="+b.Since.UTC().Format("2006-01-02 15:04:05.000000 UTC"), "--until="+b.Until.UTC().Format("2006-01-02 15:04:05.000000 UTC"), "--unit="+u)
		b.discover(raw)
		err = cmdErr
		if err == nil {
			// The whole output was discovered: a window with no records is
			// only unavailable, not unproven.
			raw, err = recentBundleLog(raw, b.Since, b.Until)
		}
		b.addCommand(fmt.Sprintf("unit-%03d.log", i+1), raw, cmdErr, err)
	}
	for i, pid := range pids {
		var raw []byte
		var err error
		gone := false // the process does not exist: nothing to discover
		if runtime.GOOS != "linux" {
			err = errors.New("process startup arguments require this Linux host")
		} else {
			raw, gone, err = readBundleProcessArgs(ctx, pid)
		}
		var data []byte
		if err == nil {
			data, err = json.Marshal(bundleProcessArgs(raw))
		}
		name := fmt.Sprintf("process-%03d-flags.json", i+1)
		// A process that is gone holds nothing to discover. Any other
		// failure left its credentials unshown: arguments unread (over the
		// bound, unreadable, not this Linux host), or read before the
		// process ran a product program (errBundleArgsNotProduct).
		if err != nil && !gone {
			b.unproven(name)
		}
		if err != nil {
			data = nil
			err = errors.New("process startup arguments unavailable")
		}
		b.addSource(name, data, err, true)
	}
}

// bundleProductPrograms are the programs whose startup arguments carry the
// product's credentials. A selected process shows them only while it runs
// one: right after an exec its command line reads empty, and a wrapper that
// has not exec'd yet holds another program's arguments.
var bundleProductPrograms = map[string]bool{
	"blockvolume": true,
	"blockmaster": true,
	"blockcsi":    true,
	"sw-block":    true,
}

// bundleArgsWait bounds how long a selected process may take to show a
// product program's arguments (an exec in progress, a wrapper about to exec).
const bundleArgsWait = 2 * time.Second

var errBundleArgsNotProduct = errors.New("process does not run a product program")

func bundleProcessArgs(raw []byte) []string {
	return strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
}

// readBundleProcessArgs reads pid's command line until it shows a product
// program, for at most bundleArgsWait (and the collection's budget). gone
// reports a process that does not exist.
func readBundleProcessArgs(ctx context.Context, pid string) (raw []byte, gone bool, err error) {
	deadline := time.Now().Add(bundleArgsWait)
	for {
		f, e := os.Open("/proc/" + pid + "/cmdline")
		if e != nil {
			return nil, errors.Is(e, os.ErrNotExist), e
		}
		raw, err = io.ReadAll(io.LimitReader(f, bundleSourceLimit+1))
		f.Close()
		if err != nil {
			return nil, false, err
		}
		if len(raw) > bundleSourceLimit {
			return nil, false, errors.New("process arguments exceed collection bound")
		}
		if len(raw) > 0 && bundleProductPrograms[filepath.Base(bundleProcessArgs(raw)[0])] {
			return raw, false, nil
		}
		if !time.Now().Before(deadline) {
			return nil, false, errBundleArgsNotProduct
		}
		select {
		case <-ctx.Done():
			return nil, false, errBundleArgsNotProduct
		case <-time.After(50 * time.Millisecond):
		}
	}
}
