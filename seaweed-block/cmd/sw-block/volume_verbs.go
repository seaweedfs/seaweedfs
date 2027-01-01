package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// The whole-job volume commands: each runs on the volume's host, prints
// every step before it runs it, and stops at the first step that answers
// otherwise than expected, saying how to go on. A volume is an instance of
// the sw-blockvolume@ unit; its settings file is the only state they keep.

// The sentence volume stop ends with (and the help and the page say): what
// it promises, and only that.
// It is printed after the unit stopped, so it speaks of the writes between
// the cut and the stop, in the past: with no guest counted at the check, only
// a guest that connected after it can have made one. stopRecoveryPointForced
// closes a stop that went on with a guest connected or uncounted (--force).
const (
	stopRecoveryPoint       = "recovery point in the object store: the cut at %s; the unit is stopped, and a write acknowledged after the cut (only from a guest that connected after the check) is on this host's disk only"
	stopRecoveryPointForced = "recovery point in the object store: the cut at %s; the unit is stopped, and writes a guest made after the cut (one was connected or could not be counted: --force) are on this host's disk only"
)

const volumeUsage = `usage: sudo /usr/local/bin/sw-block volume start <volume> [flags]
       sudo /usr/local/bin/sw-block volume stop <volume> [--force] [--no-cut] [--timeout 2m]
       sudo /usr/local/bin/sw-block volume backup <volume> --name S
       sudo /usr/local/bin/sw-block volume restore <volume> --snapshot S --as <new> [start flags for <new>]
       sudo /usr/local/bin/sw-block volume restore <volume> --snapshot S --as <new> --abort

start: an existing volume (in the cluster spec) as the systemd unit
sw-blockvolume@<volume>: writes /etc/sw-block/volumes/<volume>.env, resolves
the volume's layout id (with --chunk-filer), starts the unit, waits until it
serves, and prints the connect command. A new volume, until volume start
can create one: add it to blockmaster's cluster spec and restart blockmaster
(the standalone page's "Required setup"), then volume start.

stop: refuses while a guest is connected (unless --force), takes a cut,
refuses when the cut failed or its outcome is unknown (unless --no-cut),
releases a walstore-chunk volume's lease (released only when blockmaster
recorded it; otherwise "not released" or "release not confirmed" and exit
1), stops and disables the unit so it stays stopped across reboot, and
ends with: "` + stopRecoveryPoint + `".

backup: a named snapshot of a running walstore-chunk volume (--name is
required; the same command with the same --name resumes it, never a second).

restore: the snapshot into a new volume on this host (same master, chunk
filer and SeaweedFS TLS files as the source), then volume start for it.
Interrupted anywhere, the same command finishes it; --abort undoes it (stops
and deletes the new volume, releases the snapshot, removes its settings).`

// volumeHelp is the usage, with the stop sentence's time shown as <time>.
func volumeHelp() string { return strings.Replace(volumeUsage, "%s", "<time>", 1) }

// verbEnv is where the commands act: the CLI fixes it (runVolume); tests
// give their own directory, systemctl and clock.
type verbEnv struct {
	EtcDir    string                                                    // the settings files (/etc/sw-block/volumes)
	Systemctl func(ctx context.Context, args ...string) (string, error) // runs systemctl, returns its output
	HTTP      *http.Client
	Now       func() time.Time        // the time the commands print (the cut's)
	Poll      time.Duration           // between readiness reads
	Step      func(name string) error // called before each step; nil in the CLI
}

func (e verbEnv) step(out io.Writer, name, what string) error {
	fmt.Fprintf(out, "+ %s\n", what)
	if e.Step != nil {
		return e.Step(name)
	}
	return nil
}

var volumeNameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func volumeUnit(v string) string { return "sw-blockvolume@" + v + ".service" }

// unitState is systemctl is-active's answer for unit. is-active exits
// non-zero for every state but active, so its output decides: a known state
// word is the answer; anything else (systemctl missing, a bus error) is an
// error and certifies no state.
func unitState(ctx context.Context, env verbEnv, unit string) (string, error) {
	out, err := env.Systemctl(ctx, "is-active", unit)
	switch out {
	case "active", "inactive", "failed", "activating", "deactivating", "reloading", "refreshing", "maintenance":
		return out, nil
	}
	return "", fmt.Errorf("systemctl is-active %s: %q (%v)", unit, out, err)
}

// unitStopped: only inactive and failed are a stopped unit.
func unitStopped(state string) bool { return state == "inactive" || state == "failed" }

func runVolume(args []string, stdout, stderr io.Writer) int {
	if len(args) < 2 || !strings.Contains(" start stop backup restore ", " "+args[0]+" ") {
		fmt.Fprintln(stderr, volumeHelp())
		return ops.VolumeStatusExitInvalid
	}
	if asksHelp(args[1:]) { // the usage and the verb's flags, to stdout; it needs no root
		fmt.Fprintln(stdout, volumeHelp())
		fmt.Fprintln(stdout)
		switch args[0] {
		case "start":
			_, _, _ = parseVolumeStart(args[1:], stdout)
		case "stop":
			_, _ = parseVolumeStop(args[1:], stdout)
		case "backup":
			_, _ = parseVolumeBackup(args[1:], stdout)
		default:
			_, _ = parseVolumeRestore(args[1:], stdout)
		}
		return 0
	}
	if os.Geteuid() != 0 {
		fmt.Fprintf(stderr, "sw-block volume %s: needs root (systemctl and /etc/sw-block): run with sudo\n", args[0])
		return ops.VolumeStatusExitInvalid
	}
	env := verbEnv{EtcDir: "/etc/sw-block/volumes", HTTP: &http.Client{Timeout: 10 * time.Second}, Now: time.Now, Poll: time.Second,
		Systemctl: func(ctx context.Context, a ...string) (string, error) {
			out, err := exec.CommandContext(ctx, "systemctl", a...).CombinedOutput()
			return strings.TrimSpace(string(out)), err
		}}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	switch args[0] {
	case "backup":
		o, err := parseVolumeBackup(args[1:], stderr)
		if err != nil {
			return ops.VolumeStatusExitInvalid
		}
		return volumeBackup(ctx, env, o, stdout, stderr)
	case "restore":
		o, err := parseVolumeRestore(args[1:], stderr)
		if err != nil {
			return ops.VolumeStatusExitInvalid
		}
		if o.Abort {
			return volumeRestoreAbort(ctx, env, o, stdout, stderr)
		}
		return volumeRestore(ctx, env, o, args[1:], stdout, stderr)
	}
	if args[0] == "start" {
		spec, opts, err := parseVolumeStart(args[1:], stderr)
		if err != nil {
			return ops.VolumeStatusExitInvalid
		}
		return volumeStart(ctx, env, spec, opts, stdout, stderr)
	}
	opts, err := parseVolumeStop(args[1:], stderr)
	if err != nil {
		return ops.VolumeStatusExitInvalid
	}
	return volumeStop(ctx, env, opts, stdout, stderr)
}

type startOpts struct {
	Replace bool
	Wait    time.Duration
}

func parseVolumeStart(args []string, stderr io.Writer) (volumeSpec, startOpts, error) {
	fs := flag.NewFlagSet("sw-block volume start", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var v volumeSpec
	var o startOpts
	var size string
	fs.StringVar(&v.Master, "master", "127.0.0.1:9180", "blockmaster address")
	fs.StringVar(&v.ServerID, "server-id", "", "this host's server id in the cluster spec (required)")
	fs.StringVar(&v.ReplicaID, "replica-id", "", "the volume's replica id on this host (required)")
	fs.StringVar(&v.DataAddr, "data-addr", "", "replication data address (required)")
	fs.StringVar(&v.CtrlAddr, "ctrl-addr", "", "replication control address (required)")
	fs.StringVar(&v.StatusAddr, "status-addr", "", "status address, loopback (required)")
	fs.StringVar(&v.DurableRoot, "durable-root", "", "local data directory (default /var/lib/sw-block-volume/<volume>, the unit's state directory)")
	fs.StringVar(&size, "size", "", "volume size, the cluster spec's (required): 256MiB, 1GiB, ...")
	fs.StringVar(&v.NVMeListen, "nvme-listen", "", "NVMe/TCP listen address (required)")
	fs.StringVar(&v.NQN, "nqn", "", "NVMe subsystem NQN (default nqn.2026-05.io.seaweedfs:<volume>)")
	fs.StringVar(&v.ISCSIListen, "iscsi-listen", "", "iSCSI listen address (optional)")
	fs.StringVar(&v.IQN, "iqn", "", "iSCSI target IQN (with --iscsi-listen)")
	fs.StringVar(&v.ChunkFiler, "chunk-filer", "", "SeaweedFS filer gRPC address: walstore-chunk (snapshots, restore); without it walstore")
	fs.StringVar(&v.ChunkPath, "chunk-path", "/swblock/chunks", "chunk store path on the filer")
	fs.StringVar(&v.ChunkTLS.Cert, "chunk-tls-cert", "", "with --chunk-filer, when SeaweedFS's gRPC has TLS on: the certificate (PEM) the volume presents to the filer and masters")
	fs.StringVar(&v.ChunkTLS.Key, "chunk-tls-key", "", "the key of --chunk-tls-cert (PEM)")
	fs.StringVar(&v.ChunkTLS.CA, "chunk-ca", "", "CA (PEM) the SeaweedFS servers' certificates must verify against (security.toml [grpc] ca)")
	fs.BoolVar(&o.Replace, "replace", false, "replace a different settings file (the unit must be stopped)")
	fs.DurationVar(&o.Wait, "wait", 2*time.Minute, "how long to wait until the volume serves")
	if err := fs.Parse(volumeArgsFirst(args)); err != nil {
		return v, o, err
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(stderr, volumeHelp())
		return v, o, errors.New("one volume")
	}
	v.VolumeID = fs.Arg(0)
	bad := func(msg string) (volumeSpec, startOpts, error) {
		fmt.Fprintf(stderr, "sw-block volume start: %s\n", msg)
		return v, o, errors.New(msg)
	}
	if !volumeNameRE.MatchString(v.VolumeID) {
		return bad(fmt.Sprintf("volume name %q: letters, digits, '.', '_', '-' (a systemd instance name)", v.VolumeID))
	}
	for _, r := range []struct{ name, val string }{{"--server-id", v.ServerID}, {"--replica-id", v.ReplicaID}, {"--data-addr", v.DataAddr},
		{"--ctrl-addr", v.CtrlAddr}, {"--status-addr", v.StatusAddr}, {"--size", size}, {"--nvme-listen", v.NVMeListen}} {
		if r.val == "" {
			return bad(r.name + " is required")
		}
	}
	if (v.ISCSIListen == "") != (v.IQN == "") {
		return bad("--iscsi-listen and --iqn go together")
	}
	if t := v.ChunkTLS; t.Enabled() {
		switch {
		case t.Cert == "" || t.Key == "" || t.CA == "" || v.ChunkFiler == "":
			return bad("--chunk-tls-cert, --chunk-tls-key and --chunk-ca go together, with --chunk-filer")
		case !filepath.IsAbs(t.Cert) || !filepath.IsAbs(t.Key) || !filepath.IsAbs(t.CA):
			return bad("--chunk-tls-cert, --chunk-tls-key and --chunk-ca: absolute paths (the unit does not run in this directory)")
		case strings.ContainsFunc(t.Cert+t.Key+t.CA, func(r rune) bool { return unicode.IsSpace(r) || !strconv.IsPrint(r) || strings.ContainsRune(`"'\`, r) }):
			return bad("--chunk-tls-cert, --chunk-tls-key and --chunk-ca: paths without spaces, quotes, backslashes or control characters (the unit splits its extra arguments on spaces and removes quotes and backslashes)")
		}
		if err := t.Check(); err != nil {
			return bad("--chunk-tls-cert/--chunk-tls-key/--chunk-ca: " + err.Error())
		}
	}
	b, err := parseSize("--size", size)
	if err != nil || b%4096 != 0 {
		return bad(fmt.Sprintf("--size %q: a positive multiple of 4KiB", size))
	}
	v.Blocks = b / 4096
	if v.DurableRoot == "" {
		v.DurableRoot = "/var/lib/sw-block-volume/" + v.VolumeID
	}
	if v.NQN == "" {
		v.NQN = "nqn.2026-05.io.seaweedfs:" + v.VolumeID
	}
	if v.ChunkFiler != "" {
		v.Chunk, v.BlockSize = true, 4096
	}
	return v, o, nil
}

// volumeArgsFirst lets the volume name come before the flags too.
func volumeArgsFirst(args []string) []string {
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		return append(append([]string{}, args[1:]...), args[0])
	}
	return args
}

// volumeStart runs start's steps. An identical re-run is safe: each step is
// done again or found done.
func volumeStart(ctx context.Context, env verbEnv, v volumeSpec, o startOpts, stdout, stderr io.Writer) int {
	fail := func(step, msg, next string) int {
		fmt.Fprintf(stderr, "sw-block volume start: %s: %s\n", step, msg)
		if next != "" {
			fmt.Fprintf(stderr, "sw-block volume start: %s\n", next)
		}
		return 1
	}
	unit := volumeUnit(v.VolumeID)
	if v.Chunk {
		if err := env.step(stdout, "resolve", "resolve "+v.VolumeID+"'s layout id at "+v.Master); err != nil {
			return fail("resolve", err.Error(), "run the same command again")
		}
		id, err := resolveVolumeID(ctx, v.Master, v.VolumeID)
		if err != nil {
			return fail("resolve", err.Error(), "is "+v.VolumeID+" in blockmaster's cluster spec, and blockmaster running? (volume start starts an existing volume)")
		}
		v.LayoutID = id.String()
	}
	path := filepath.Join(env.EtcDir, v.VolumeID+".env")
	body := renderEnv("# sw-block volume start "+v.VolumeID+": settings of "+unit+"\n", v.env())
	old, err := os.ReadFile(path)
	switch {
	case err == nil && string(old) == body:
		if err := env.step(stdout, "settings", "keep "+path+" (unchanged)"); err != nil {
			return fail("settings", err.Error(), "run the same command again")
		}
	case err == nil && !o.Replace:
		return fail("settings", path+" exists with other settings", "pass --replace to replace it (stop the volume first), or start another volume")
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return fail("settings", err.Error(), "")
	default:
		if err == nil { // --replace: only over a stopped unit
			st, serr := unitState(ctx, env, unit)
			if serr != nil {
				return fail("settings", "cannot tell whether "+unit+" is stopped: "+serr.Error(), "check systemctl, then run the same command again")
			}
			if !unitStopped(st) {
				return fail("settings", unit+" is "+st, "stop it first: sudo /usr/local/bin/sw-block volume stop "+v.VolumeID)
			}
		}
		if err := env.step(stdout, "settings", "write "+path); err != nil {
			return fail("settings", err.Error(), "run the same command again")
		}
		if err := writeFileAtomic(path, []byte(body), 0o640); err != nil {
			return fail("settings", err.Error(), "")
		}
	}
	if v.Chunk {
		if code := prepareVolumeStart(ctx, v, stdout, stderr); code != 0 {
			return code
		}
	}
	if err := env.step(stdout, "unit", "systemctl enable --now "+unit); err != nil {
		return fail("unit", err.Error(), "run the same command again")
	}
	if out, err := env.Systemctl(ctx, "enable", "--now", unit); err != nil {
		return fail("unit", fmt.Sprintf("%v: %s", err, out), "see: journalctl -u "+unit)
	}
	if err := env.step(stdout, "serve", fmt.Sprintf("wait until %s serves (up to %s)", v.VolumeID, o.Wait)); err != nil {
		return fail("serve", err.Error(), "run the same command again")
	}
	deadline := time.Now().Add(o.Wait) // real time: env.Now dates only what the commands print
	for {
		ok, why := frontendReady(ctx, env, v.StatusAddr, v.VolumeID)
		if ok {
			break
		}
		if st, serr := unitState(ctx, env, unit); serr == nil && unitStopped(st) {
			return fail("serve", unit+" is "+st, "see: journalctl -u "+unit)
		}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			return fail("serve", fmt.Sprintf("not serving after %s: %s", o.Wait, why), "the unit keeps running; see: journalctl -u "+unit+", and run the same command again to wait")
		}
		select {
		case <-ctx.Done():
		case <-time.After(env.Poll):
		}
	}
	fmt.Fprintf(stdout, "\nsw-block volume start: %s serves (%s).\n", v.VolumeID, unit)
	fmt.Fprintf(stdout, "Connect:\n  sudo nvme connect -t tcp -a %s -s %s -n %s --ctrl-loss-tmo=180 --reconnect-delay=2\n",
		shQuote(hostOf(v.NVMeListen)), shQuote(portOf(v.NVMeListen)), shQuote(v.NQN))
	if v.ISCSIListen != "" {
		fmt.Fprintf(stdout, "Or over iSCSI:\n  sudo iscsiadm -m discovery -t sendtargets -p %s\n  sudo iscsiadm -m node -T %s -p %s --login\n",
			shQuote(v.ISCSIListen), shQuote(v.IQN), shQuote(v.ISCSIListen))
		fmt.Fprintf(stdout, "Before stopping: unmount it, then sudo nvme disconnect -n %s (over iSCSI: sudo iscsiadm -m node -T %s -p %s --logout); then sudo /usr/local/bin/sw-block volume stop %s\n",
			shQuote(v.NQN), shQuote(v.IQN), shQuote(v.ISCSIListen), v.VolumeID)
		return 0
	}
	fmt.Fprintf(stdout, "Before stopping: unmount it, then sudo nvme disconnect -n %s; then sudo /usr/local/bin/sw-block volume stop %s\n", shQuote(v.NQN), v.VolumeID)
	return 0
}

// asksHelp says whether args ask for the usage (-h, -help, --help, before
// any "--" terminator).
func asksHelp(args []string) bool {
	for _, a := range args {
		switch a {
		case "--":
			return false
		case "-h", "-help", "--help":
			return true
		}
	}
	return false
}

func hostOf(addr string) string {
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return addr[:i]
	}
	return addr
}

func portOf(addr string) string {
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return addr[i+1:]
	}
	return ""
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, mode); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func getJSON(ctx context.Context, env verbEnv, url string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := answer.DoHTTP(env.HTTP, req, answer.Unsent)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: http %d: %s", url, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return json.NewDecoder(resp.Body).Decode(into)
}

// frontendReady: /status names this volume, Healthy, and FrontendPrimaryReady
// (the frontend admits guest I/O); Healthy alone is not enough (a refused
// durable admission, a missing workspace lease or an ACK-profile refusal
// clears only readiness). why is the reason it is not ready yet.
func frontendReady(ctx context.Context, env verbEnv, statusAddr, volume string) (bool, string) {
	var st struct {
		VolumeID             string
		Healthy              bool
		FrontendPrimaryReady bool
		NotReadyReason       string
	}
	if err := getJSON(ctx, env, "http://"+statusAddr+"/status?volume="+volume, &st); err != nil {
		return false, "status unreadable: " + err.Error()
	}
	switch {
	case st.VolumeID != volume:
		return false, fmt.Sprintf("status names volume %q", st.VolumeID)
	case !st.Healthy:
		return false, "not Healthy: " + st.NotReadyReason
	case !st.FrontendPrimaryReady:
		return false, "Healthy, frontend not ready: " + st.NotReadyReason
	}
	return true, ""
}

type stopOpts struct {
	Volume       string
	Force, NoCut bool
	Timeout      time.Duration
	Deadline     time.Time // optional absolute bound on the cut (--deadline)
}

func parseVolumeStop(args []string, stderr io.Writer) (stopOpts, error) {
	fs := flag.NewFlagSet("sw-block volume stop", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o stopOpts
	fs.BoolVar(&o.Force, "force", false, "stop although a guest is connected (it gets I/O errors), or although whether one is connected cannot be read")
	fs.BoolVar(&o.NoCut, "no-cut", false, "stop without a cut (or although the cut failed): the recovery point in the object store does not move")
	fs.DurationVar(&o.Timeout, "timeout", 2*time.Minute, "the cut's progress window: the stop waits while the cut progresses and gives up (outcome unknown) only after this long without progress")
	deadline := fs.String("deadline", "", "optional absolute RFC3339 deadline: the only total bound on the cut")
	if err := fs.Parse(volumeArgsFirst(args)); err != nil {
		return o, err
	}
	if *deadline != "" {
		d, err := time.Parse(time.RFC3339Nano, *deadline)
		if err != nil || d.IsZero() {
			return o, errors.New("--deadline must be an absolute RFC3339 time")
		}
		o.Deadline = d
	}
	if fs.NArg() != 1 || !volumeNameRE.MatchString(fs.Arg(0)) {
		fmt.Fprintln(stderr, volumeHelp())
		return o, errors.New("one volume")
	}
	o.Volume = fs.Arg(0)
	return o, nil
}

// readEnvFile reads a settings file volume start wrote.
func readEnvFile(path string) (map[string]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	e := map[string]string{}
	for _, line := range strings.Split(string(b), "\n") {
		k, val, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok || strings.HasPrefix(k, "#") {
			continue
		}
		if uq, err := strconv.Unquote(val); err == nil {
			val = uq
		}
		e[k] = val
	}
	return e, nil
}

// volumeStop runs stop's steps: guests, cut, unit. Every refusal stops
// before the unit is touched.
func volumeStop(ctx context.Context, env verbEnv, o stopOpts, stdout, stderr io.Writer) int {
	refuse := func(step, msg string) int {
		fmt.Fprintf(stderr, "sw-block volume stop: %s: %s\n", step, msg)
		return ops.VolumeStatusExitInvalid
	}
	unit := volumeUnit(o.Volume)
	e, err := readEnvFile(filepath.Join(env.EtcDir, o.Volume+".env"))
	if err != nil {
		return refuse("settings", fmt.Sprintf("%v (was %s started with sudo /usr/local/bin/sw-block volume start?)", err, o.Volume))
	}
	status := e["SWB_STATUS_ADDR"]
	st, serr := unitState(ctx, env, unit)
	switch {
	case serr != nil:
		return refuse("unit", "cannot tell whether "+unit+" runs: "+serr.Error()+"; nothing was done")
	case unitStopped(st):
		if code := disableStoppedVolumeUnit(ctx, env, unit, stdout, stderr); code != 0 {
			return code
		}
		fmt.Fprintf(stdout, "sw-block volume stop: %s is not running (%s): nothing to cut or stop\n", unit, st)
		if e["SWB_DURABLE_IMPL"] != "walstore-chunk" {
			return 0
		}
		// A rerun reads the master's lease record: released, moved, or the
		// lease ended without a release. It never asks for another run.
		r := releaseLease(ctx, env, e, false, stdout)
		fmt.Fprintln(stdout, r.Message)
		if !r.Released && !r.Legacy {
			return 1
		}
		return 0
	}
	if st != "active" {
		// activating, deactivating, reloading: a holder may still be live,
		// so the guest read and the cut stay; if the holder is down they
		// refuse, and --force --no-cut stops the unit anyway.
		fmt.Fprintf(stdout, "  %s is %s: a holder may still run; if it does not, the steps below refuse and --force --no-cut stops the unit\n", unit, st)
	}
	if err := env.step(stdout, "guests", "read the guests connected to "+o.Volume); err != nil {
		return refuse("guests", err.Error())
	}
	var g struct {
		Frontends map[string]int `json:"frontends"`
		Connected int            `json:"connected"`
	}
	gerr := getJSON(ctx, env, "http://"+status+"/status/guests?volume="+o.Volume, &g)
	switch {
	case gerr != nil && !o.Force:
		return refuse("guests", fmt.Sprintf("cannot read whether a guest is connected: %v; pass --force to stop anyway", gerr))
	case gerr == nil && g.Connected > 0 && !o.Force:
		return refuse("guests", fmt.Sprintf("%d guest connection(s) %v: disconnect them first (unmount, then sudo nvme disconnect, or iscsiadm logout); "+
			"stopping now gives a connected guest I/O errors. A host that vanished (killed, partitioned) still counts until its TCP connection closes: "+
			"if you know no guest uses %s, --force stops it. This protects the guest; it does not make the stop complete.", g.Connected, g.Frontends, o.Volume))
	case gerr == nil && g.Connected > 0:
		fmt.Fprintf(stdout, "  %d guest connection(s) %v; stopping anyway (--force): they get I/O errors\n", g.Connected, g.Frontends)
	case gerr != nil:
		fmt.Fprintf(stdout, "  guests unknown (%v); stopping anyway (--force)\n", gerr)
	default:
		fmt.Fprintln(stdout, "  none connected (as counted: NVMe/TCP and iSCSI)")
	}
	chunk := e["SWB_DURABLE_IMPL"] == "walstore-chunk"
	final := ""
	switch {
	case !chunk:
		final = "walstore: no object store; all data is on this host only"
	case o.NoCut:
		fmt.Fprintln(stdout, "+ no cut (--no-cut)")
		final = "no cut taken (--no-cut): " + lastConfirmedCut(ctx, env, status, o.Volume) + "; the unit is stopped, and writes acknowledged after it are on this host's disk only"
	default:
		if err := env.step(stdout, "cut", "cut "+o.Volume+" (publish to the object store)"); err != nil {
			return refuse("cut", err.Error())
		}
		// The time printed is taken before the request: the cut's barrier is
		// no earlier, so "writes after it" never claims a write the cut missed.
		cutAt := env.Now()
		res, err := volumeCut(ctx, env, status, o.Volume, o.Timeout, o.Deadline)
		if err != nil {
			return refuse("cut", fmt.Sprintf("%v. Nothing was stopped; the local data is safe on this host; %s. "+
				"Running the same command again starts a fresh attempt, which can upload everything again after a failed cut; a cut whose outcome is unknown may settle without uploading again (a cut has no total time limit, only its progress window). "+
				"Or pass --no-cut to stop without a cut.", err, lastConfirmedCut(ctx, env, status, o.Volume)))
		}
		fmt.Fprintf(stdout, "  cut: LSN %d, head generation %d (the time below is the request's start; the cut covers every write before it)\n", *res.CutLSN, *res.HeadGen)
		point := stopRecoveryPoint
		if gerr != nil || g.Connected > 0 { // only with --force, which a connected or uncounted guest needs
			point = stopRecoveryPointForced
		}
		final = fmt.Sprintf(point, cutAt.UTC().Format(time.RFC3339))
	}
	if !chunk {
		return stopUnit(ctx, env, unit, o.Volume, final, stdout, stderr)
	}
	// The holder releases its lease before the unit stops: a SIGTERM drains
	// without the recorded release, and only that record reads stopped.
	r := releaseLease(ctx, env, e, true, stdout)
	fmt.Fprintln(stdout, r.Message)
	if code := stopUnit(ctx, env, unit, o.Volume, final, stdout, stderr); code != 0 || r.Released || r.Legacy {
		return code
	}
	return 1
}

// stopUnit stops and disables the unit, then prints the closing lines.
func stopUnit(ctx context.Context, env verbEnv, unit, volume, final string, stdout, stderr io.Writer) int {
	if err := env.step(stdout, "unit", "systemctl stop "+unit); err != nil {
		fmt.Fprintf(stderr, "sw-block volume stop: unit: %v\n", err)
		return ops.VolumeStatusExitInvalid
	}
	if out, err := env.Systemctl(ctx, "stop", unit); err != nil {
		fmt.Fprintf(stderr, "sw-block volume stop: unit: %v: %s (see: journalctl -u %s; run the same command again)\n", err, out, unit)
		return 1
	}
	if code := disableStoppedVolumeUnit(ctx, env, unit, stdout, stderr); code != 0 {
		return code
	}
	fmt.Fprintf(stdout, "sw-block volume stop: %s stopped; restart command: sudo /usr/local/bin/sw-block volume start %s (the same flags; follow the outcome printed above)\n", unit, volume)
	fmt.Fprintln(stdout, final)
	return 0
}

// Disabling persists stop across reboot; start's enable --now restores it.
func disableStoppedVolumeUnit(ctx context.Context, env verbEnv, unit string, stdout, stderr io.Writer) int {
	fmt.Fprintf(stdout, "+ systemctl disable %s (stay stopped across reboot)\n", unit)
	if out, err := env.Systemctl(ctx, "disable", unit); err != nil {
		fmt.Fprintf(stderr, "sw-block volume stop: unit: stopped but could not disable boot start: %v: %s; rerun volume stop\n", err, out)
		return 1
	}
	return 0
}

// cutAnswer is the part of POST /chunk/cut's success body volume stop checks.
type cutAnswer struct {
	VolumeID string  `json:"volumeID"`
	CutID    string  `json:"cutID"`
	CutLSN   *uint64 `json:"cutLSN"`  // required (0 is a legitimate empty volume's)
	HeadGen  *uint64 `json:"headGen"` // required
}

// volumeCutSlack is added to the stop's cut window before silence is an
// unknown outcome (a test shortens it).
var volumeCutSlack = 5 * time.Second

// volumeCut is the stop's observed manual cut (CutTime r7): one POST; an
// answer within the window is the cut's, otherwise the cut's
// handle is read by its id until it ends. Only a rise of its sequence renews
// the wait: no rise for timeout plus slack, or the deadline passed, is an
// unknown outcome, as is a holder that no longer knows the id. Only a
// complete success answer for this volume is a cut; a refusal is an error,
// and anything else is an unknown outcome: the cut may have published.
func volumeCut(ctx context.Context, env verbEnv, status, volume string, timeout time.Duration, deadline time.Time) (cutAnswer, error) {
	slack := volumeCutSlack
	payload := map[string]any{"volumeID": volume, "timeoutMs": timeout.Milliseconds()}
	if !deadline.IsZero() {
		payload["deadlineNs"] = deadline.UnixNano()
	}
	body, _ := json.Marshal(payload)
	id := ""
	unknown := func(why string, causes ...error) (cutAnswer, error) {
		if id != "" {
			why = "cut id " + id + ": " + why
		}
		cause := error(errors.New(why))
		if len(causes) == 1 {
			cause = fmt.Errorf("%s: %w", why, causes[0])
		}
		policy, detail := operatorAnswer(cause, answer.VolumeStop)
		if policy.Retry == answer.Recover {
			detail = fmt.Errorf("%w: it may have published", detail)
		}
		return cutAnswer{}, detail
	}
	client := *env.HTTP
	client.Timeout = timeout + slack
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	seen, last := uint64(0), time.Now()
	for {
		until := last.Add(timeout + slack)
		if !deadline.IsZero() && deadline.Before(until) {
			until = deadline
		}
		if !time.Now().Before(until) {
			return unknown("no progress within the window, or the deadline passed")
		}
		method, url := http.MethodPost, "http://"+status+"/chunk/cut"
		var reqBody io.Reader = bytes.NewReader(body)
		if id != "" {
			method, url, reqBody = http.MethodGet, url+"?volumeID="+volume+"&cutID="+id, nil
		}
		rctx, cancel := context.WithDeadline(ctx, until)
		req, err := http.NewRequestWithContext(rctx, method, url, reqBody)
		if err != nil {
			cancel()
			return cutAnswer{}, err
		}
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		phase := answer.Unsent
		if id != "" {
			phase = answer.PossiblyAdmitted
		}
		resp, err := answer.DoHTTP(&client, req, phase)
		if err != nil {
			cancel()
			if id == "" {
				return unknown("cut admission answer not received", err)
			}
			time.Sleep(min(env.Poll, time.Until(until)))
			continue
		}
		b, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		cancel()
		if err != nil {
			return unknown("cut answer unreadable", err)
		}
		// Every answer speaks this CLI's integer cut API version (this
		// CLI's or the one before). Only the first answer may lack it, as a
		// synchronous 200 without a cut id from an older holder.
		var proto struct {
			Version json.RawMessage `json:"apiVersion"`
		}
		if json.Unmarshal(b, &proto) != nil {
			return unknown("answer is not a cut answer")
		}
		legacy := len(proto.Version) == 0
		if legacy && (id != "" || resp.StatusCode != http.StatusOK) {
			return unknown("answer carries no cut API version")
		}
		if !legacy {
			var v int
			if strings.TrimSpace(string(proto.Version)) == "null" || json.Unmarshal(proto.Version, &v) != nil || v < max(0, chunkstore.CutAPIVersion-1) || v > chunkstore.CutAPIVersion {
				return unknown("unsupported or invalid cut API version")
			}
		}
		if resp.StatusCode == http.StatusAccepted {
			var p struct {
				Code     string `json:"code"`
				CutID    string `json:"cutID"`
				Sequence uint64 `json:"sequence"`
			}
			if json.Unmarshal(b, &p) != nil || p.Code != "in_progress" || p.CutID == "" || (id != "" && p.CutID != id) {
				return unknown("progress answer not this cut's")
			}
			id = p.CutID
			if p.Sequence > seen {
				seen, last = p.Sequence, time.Now()
			}
			time.Sleep(min(env.Poll, max(0, time.Until(until))))
			continue
		}
		if resp.StatusCode != http.StatusOK {
			var eb struct {
				Code, Message string
				CutID         string `json:"cutID"`
			}
			if json.Unmarshal(b, &eb) != nil || eb.Code == "" || eb.Code == "outcome_unknown" || eb.Code == "unknown_cut_id" || (id != "" && eb.CutID != id) {
				return unknown(fmt.Sprintf("http %d %s %s", resp.StatusCode, eb.Code, strings.TrimSpace(eb.Message)))
			}
			return cutAnswer{}, fmt.Errorf("the cut was refused: http %d %s %s", resp.StatusCode, eb.Code, eb.Message)
		}
		var a cutAnswer
		if err := json.Unmarshal(b, &a); err != nil {
			return unknown("answer not a cut: " + err.Error())
		}
		if a.VolumeID != volume {
			return unknown(fmt.Sprintf("answer names volume %q", a.VolumeID))
		}
		if id != "" && a.CutID != id {
			return unknown(fmt.Sprintf("answer is cut %q, not this stop's %q", a.CutID, id))
		}
		if legacy && a.CutID != "" {
			return unknown("an unversioned answer names a cut handle")
		}
		if a.CutLSN == nil || a.HeadGen == nil {
			return unknown("answer lacks cutLSN or headGen")
		}
		return a, nil
	}
}

// lastConfirmedCut says when the holder last confirmed a cut (in its
// memory: none after a restart). It is the last confirmed one, not proof
// that a cut since did not land.
func lastConfirmedCut(ctx context.Context, env verbEnv, status, volume string) string {
	var d struct {
		Volumes []struct {
			Chunk *struct{ Stats struct{ LastCutNs int64 } }
		}
	}
	if err := getJSON(ctx, env, "http://"+status+"/status/durable?volume="+volume, &d); err != nil || len(d.Volumes) == 0 || d.Volumes[0].Chunk == nil {
		return "the last confirmed cut could not be read"
	}
	ns := d.Volumes[0].Chunk.Stats.LastCutNs
	if ns == 0 {
		return "no cut confirmed since the holder's restart (age unknown (since restart))"
	}
	at := time.Unix(0, ns).UTC()
	return fmt.Sprintf("the last confirmed cut was at %s, %s ago", at.Format(time.RFC3339), env.Now().Sub(at).Round(time.Second))
}
