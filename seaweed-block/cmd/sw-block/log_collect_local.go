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
	"unicode/utf8"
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
		var raw, env []byte
		var refused []string
		var err error
		if runtime.GOOS != "linux" {
			err = errors.New("process startup arguments require this Linux host")
		} else {
			raw, env, refused, err = readBundleProcess(ctx, pid)
		}
		var data []byte
		if err == nil {
			data, err = json.Marshal(bundleProcessArgs(raw))
		}
		if err == nil {
			// The credentials the process took from its environment; they
			// are discovered, never written. Only their values are: the
			// JSON's own punctuation is not read as text. One that cannot
			// be masked everywhere leaves the source unproven.
			// Learned first: a refused entry leaves the source unproven,
			// and its name is printed redacted by the other values.
			if !b.discoverValues(env) || len(refused) > 0 {
				err = errors.New("an environment credential cannot be masked")
			}
		}
		name := fmt.Sprintf("process-%03d-flags.json", i+1)
		// Any failure left the process's credentials unshown: arguments or
		// environment unread (gone, over the bound, unreadable, not this
		// Linux host), read before the process ran a product program, read
		// across a change of process, or a credential that cannot be masked.
		if err != nil {
			b.unproven(name)
			data = nil
			err = errors.New("process startup arguments unavailable")
			for _, k := range refused {
				b.refusedEnv = append(b.refusedEnv, bundleRefusedEnv{pid: pid, name: k})
			}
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

var (
	errBundleArgsNotProduct = errors.New("process does not run a product program")
	errBundleProcReplaced   = errors.New("process changed while it was read")
	errBundleProcLate       = errors.New("process read after the collection budget")
)

// bundleProc reads the process table (/proc). Tests stand in a table.
var bundleProc = struct {
	read     func(path string) ([]byte, error)
	readlink func(path string) (string, error)
}{read: readBundleProcFile, readlink: os.Readlink}

func readBundleProcFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, bundleSourceLimit+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > bundleSourceLimit {
		return nil, errors.New("process arguments exceed collection bound")
	}
	return raw, nil
}

func bundleProcessArgs(raw []byte) []string {
	return strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
}

// bundleProcIdentity names one process: its start time (a reused PID has
// another) and its executable (an exec changes it).
type bundleProcIdentity struct{ start, exe string }

func readBundleProcIdentity(pid string) (bundleProcIdentity, error) {
	stat, err := bundleProc.read("/proc/" + pid + "/stat")
	if err != nil {
		return bundleProcIdentity{}, err
	}
	// The command name may hold spaces and parentheses: fields follow the
	// last ')'. The first is field 3 (state); the start time is field 22.
	i := strings.LastIndexByte(string(stat), ')')
	var fields []string
	if i >= 0 {
		fields = strings.Fields(string(stat[i+1:]))
	}
	if len(fields) < 20 {
		return bundleProcIdentity{}, errors.New("process status unreadable")
	}
	exe, err := bundleProc.readlink("/proc/" + pid + "/exe")
	if err != nil {
		return bundleProcIdentity{}, err
	}
	return bundleProcIdentity{start: fields[19], exe: exe}, nil
}

// bundleEnvSecrets returns, as a JSON array, every value of the environment
// entries whose names are credential keys (the iSCSI CHAP secret, for one),
// for discovery. A name may appear more than once, and which value a
// program takes depends on how it reads it: all are kept. Names are not
// kept: two that are not UTF-8 can share one JSON form. A value that is not
// UTF-8 has no JSON form that is its bytes, so only a changed form of it
// could be learned: it is left out. refused names, once each, the entries
// whose value cannot be masked (not UTF-8, or not maskable); any leaves the
// source unproven. Only the operator is told them, never the bundle. The
// other values are still returned, so they are learned and a refused name
// that holds one is redacted.
func bundleEnvSecrets(raw []byte) (values []byte, refused []string) {
	found, seen := []string{}, map[string]bool{}
	for _, kv := range strings.Split(string(raw), "\x00") {
		k, v, ok := strings.Cut(kv, "=")
		if ok && v != "" && bundleSensitiveKey(k) {
			if !utf8.ValidString(v) || !bundleMaskable(v) {
				if !seen[k] {
					seen[k] = true
					refused = append(refused, k)
				}
			}
			if utf8.ValidString(v) {
				found = append(found, v)
			}
		}
	}
	values, _ = json.Marshal(found)
	return values, refused
}

// readBundleProcess reads a selected process's command line and the
// credential entries of its environment, once its command line names a
// product program: it rereads for at most bundleArgsWait. The reads are
// bound to one process: its identity is read before and after, and any
// change refuses them. A read that completes after the collection's budget
// or the wait is refused too. Any error leaves the source unproven.
func readBundleProcess(ctx context.Context, pid string) (args, env []byte, refused []string, err error) {
	deadline := time.Now().Add(bundleArgsWait)
	for {
		if ctx.Err() != nil {
			return nil, nil, nil, errBundleProcLate
		}
		before, err := readBundleProcIdentity(pid)
		if err != nil {
			return nil, nil, nil, err
		}
		args, err = bundleProc.read("/proc/" + pid + "/cmdline")
		if err != nil {
			return nil, nil, nil, err
		}
		if len(args) > 0 && bundleProductPrograms[filepath.Base(bundleProcessArgs(args)[0])] {
			raw, err := bundleProc.read("/proc/" + pid + "/environ")
			if err != nil {
				return nil, nil, nil, err
			}
			after, err := readBundleProcIdentity(pid)
			if err != nil {
				return nil, nil, nil, err
			}
			if after != before {
				return nil, nil, nil, errBundleProcReplaced
			}
			if ctx.Err() != nil || time.Now().After(deadline) {
				return nil, nil, nil, errBundleProcLate
			}
			env, refused = bundleEnvSecrets(raw)
			return args, env, refused, nil
		}
		if !time.Now().Before(deadline) {
			return nil, nil, nil, errBundleArgsNotProduct
		}
		select {
		case <-ctx.Done():
			return nil, nil, nil, errBundleProcLate
		case <-time.After(50 * time.Millisecond):
		}
	}
}
