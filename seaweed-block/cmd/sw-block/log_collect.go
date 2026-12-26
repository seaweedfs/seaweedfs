package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const bundleSourceLimit = 4 << 20
const bundleTotalLimit = 32 << 20

type bundleStrings []string

func (v *bundleStrings) String() string     { return strings.Join(*v, ",") }
func (v *bundleStrings) Set(s string) error { *v = append(*v, s); return nil }

type bundleArtifact struct {
	Name  string `json:"name"`
	State string `json:"state"`
	Error string `json:"error,omitempty"`
	data  []byte
}
type logBundle struct {
	Version   int              `json:"version"`
	Since     time.Time        `json:"since"`
	Until     time.Time        `json:"until"`
	Artifacts []bundleArtifact `json:"artifacts"`
	// Redaction is "not_proven" when a declared source (-log-file, -unit,
	// -pid) was not read whole for credential discovery (cut by the time
	// budget, unreadable, over its bound, truncated); the bundle then holds
	// no artifact but this manifest, with fixed diagnostics only. Skipped
	// names those sources.
	Redaction string   `json:"redaction,omitempty"`
	Skipped   []string `json:"skipped,omitempty"`
	bytes     int
	redactor  *bundleRedactor
	ctx       context.Context // the collection's time budget
	// refusedEnv names, for the operator's stderr only, the environment
	// entries of a selected process whose credential cannot be masked.
	refusedEnv []bundleRefusedEnv
}

type bundleRefusedEnv struct{ pid, name string }

func (b *logBundle) discover(data []byte) {
	if b.redactor == nil {
		b.redactor = &bundleRedactor{secrets: map[string]bool{}}
	}
	if len(data) > bundleSourceLimit {
		b.redactor.overflow = true
		return
	}
	b.redactor.discover(data)
}

// discoverValues discovers the credentials in JSON the bundle built itself
// from credential values (the environment's), by structure alone. False:
// one cannot be masked everywhere, the JSON did not decode, or it exceeds
// the source bound (JSON escapes can make it larger than the values read);
// only its source is then unproven.
func (b *logBundle) discoverValues(data []byte) bool {
	if b.redactor == nil {
		b.redactor = &bundleRedactor{secrets: map[string]bool{}}
	}
	if len(data) > bundleSourceLimit {
		return false
	}
	return b.redactor.discoverValues(data)
}

// add adds a source the bundle collects on its own (the master's and the
// holders' status): one the time budget cut adds no bytes, and none of its
// own reach the bundle.
func (b *logBundle) add(name string, data []byte, err error) {
	b.addSource(name, data, err, true)
}

// addCommand adds a declared -unit's command output. The command's own
// failure (cut by the time budget, a nonzero exit, output truncated at its
// bound) left it not read whole, so its credentials are not all discovered;
// a command this host does not have read nothing, and is only unavailable.
// err is the artifact's error (the command's, or the time filter's after a
// whole read).
func (b *logBundle) addCommand(name string, data []byte, cmdErr, err error) {
	if cmdErr != nil && !errors.Is(cmdErr, exec.ErrNotFound) {
		b.unproven(name)
	}
	b.addSource(name, data, err, true)
}

// unproven records a declared source whose discovery did not complete.
func (b *logBundle) unproven(name string) { b.Skipped = append(b.Skipped, name) }

// addSource adds a source; discover says its bytes are still to be
// discovered (a log file's were, whole, as it was read).
func (b *logBundle) addSource(name string, data []byte, err error, discover bool) {
	// Even a source omitted by the aggregate artifact budget can identify a
	// credential repeated in a retained artifact. Keep only its bounded secrets.
	if discover {
		b.discover(data)
	}
	if err != nil {
		b.discover([]byte(err.Error()))
	}
	a := bundleArtifact{Name: name, State: "collected", data: data}
	if !utf8.Valid(data) {
		err = errors.New("source is not UTF-8 text")
		a.data = nil
	}
	if len(data) > bundleSourceLimit || b.bytes+len(data) > bundleTotalLimit {
		err = errors.New("collection byte bound exceeded")
		a.data = nil
	}
	if err != nil {
		a.State = "unavailable"
		a.Error = err.Error()
		if len(a.Error) > 2048 {
			a.Error = a.Error[:2048] + " (truncated)"
		}
	}
	b.bytes += len(a.data)
	b.Artifacts = append(b.Artifacts, a)
}
func (b *logBundle) write(dir string) error {
	// All discovery completes in memory. No raw artifact is ever staged on disk.
	b.discover(nil)
	r := b.redactor
	if r.overflow {
		return errors.New("redaction discovery bound exceeded")
	}
	// A source cut by the time budget may hold a credential repeated in
	// another artifact: no artifact is written whose redaction is not proven.
	// Every free-form error goes too: only fixed diagnostics remain.
	if len(b.Skipped) > 0 {
		b.Redaction = "not_proven"
		for i := range b.Artifacts {
			a := &b.Artifacts[i]
			if a.data != nil {
				a.State = "withheld"
			}
			a.data, a.Error = nil, "withheld: redaction not proven"
		}
	}
	outputBytes := 0
	for i := range b.Artifacts {
		a := &b.Artifacts[i]
		if a.data == nil {
			continue
		}
		clean, proven := r.redactChecked(a.data)
		if !proven {
			a.data, a.State, a.Error = nil, "withheld", "withheld: redaction not proven"
			continue
		}
		if len(clean) > bundleSourceLimit || outputBytes+len(clean) > bundleTotalLimit {
			a.data = nil
			a.State = "unavailable"
			a.Error = "sanitized output exceeds collection bound"
			continue
		}
		a.data = clean
		outputBytes += len(clean)
	}
	meta, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return err
	}
	meta, proven := r.redactChecked(meta)
	if !proven || len(meta) > bundleSourceLimit {
		return errors.New("manifest exceeds collection bound")
	}
	if err = os.Mkdir(dir, 0700); err != nil {
		return errors.New("cannot create a new bundle directory")
	}
	for _, a := range b.Artifacts {
		if a.data == nil {
			continue
		}
		if err = os.WriteFile(filepath.Join(dir, a.Name), a.data, 0600); err != nil {
			return errors.New("cannot write sanitized bundle artifact")
		}
	}
	return os.WriteFile(filepath.Join(dir, "manifest.json"), meta, 0600)
}
func (s inspectionShell) collectLogs(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("log.collect", flag.ContinueOnError)
	// Invalid input can itself contain a secret. Do not echo the parser's text.
	fs.SetOutput(io.Discard)
	var dir string
	var files, units, pids bundleStrings
	fs.StringVar(&dir, "out", "", "new bundle directory")
	since := fs.Duration("since", 15*time.Minute, "recent log window (at most 24h)")
	format := fs.String("o", "text", "text or json result")
	fs.Var(&files, "log-file", "local daemon log file; repeatable")
	fs.Var(&units, "unit", "local journal service unit; repeatable")
	fs.Var(&pids, "pid", "local process whose startup arguments to include; repeatable")
	if fs.Parse(args) != nil || fs.NArg() != 0 || dir == "" || *since <= 0 || *since > 24*time.Hour || len(files)+len(units)+len(pids) > 32 || !validBundleLocalSources(units, pids) || (*format != "text" && *format != "json") {
		fmt.Fprintln(stderr, "usage: log.collect -out NEW_DIR [-since 15m] [-log-file PATH ...] [-unit UNIT ...] [-pid PID ...]")
		return 2
	}
	if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintln(stderr, "bundle output must not exist")
		return 2
	}
	now := time.Now().UTC()
	b := logBundle{Version: 1, Since: now.Add(-*since), Until: now}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	b.ctx = ctx
	if len(files) == 0 && len(units) == 0 {
		discovered, err := defaultBundleUnits(ctx)
		units = discovered
		b.addJSON("unit-discovery.json", map[string]any{"units": discovered}, err)
	}
	// The declared sources first: the commands the time budget bounds (-unit,
	// -pid), then the log files, each read whole for discovery whatever time
	// is left (each is bounded at 4 MiB, at most 32 sources), so the budget
	// never cuts their discovery. The status reads, not declared, come last.
	b.collectLocal(ctx, units, pids)
	for i, p := range files {
		name, discovered := fmt.Sprintf("file-%03d.log", i+1), false
		data, err := readBundleLog(p, b.Since, b.Until, func(raw []byte) { b.discover(raw); discovered = true })
		if !discovered && !errors.Is(err, errBundleLogMissing) {
			b.unproven(name) // refused before discovery: not a regular file, changed, over 4 MiB, not text, unreadable
		}
		b.addSource(name, data, err, false)
	}
	b.collectStatus(ctx, s)
	if err := b.write(dir); err != nil {
		fmt.Fprintln(stderr, "cannot write bundle")
		return 1
	}
	// Each name is sanitized like the skipped list before it is quoted (an
	// escaped form would not match a learned value), then once more quoted.
	for i, e := range b.refusedEnv {
		if i == 8 {
			fmt.Fprintf(stderr, "and %d more environment entries cannot be masked\n", len(b.refusedEnv)-8)
			break
		}
		fmt.Fprintf(stderr, "process %s: environment entry %s cannot be masked; only manifest.json was written\n", e.pid, b.redactor.redactText(strconv.QuoteToASCII(b.redactor.redactText(e.name))))
	}
	if b.Redaction == "not_proven" {
		skipped := make([]string, len(b.Skipped)) // printed as sanitized as the manifest
		for i, name := range b.Skipped {
			skipped[i] = b.redactor.redactText(name)
		}
		if *format == "json" {
			_ = json.NewEncoder(stdout).Encode(map[string]any{"bundle_written": true, "complete": false, "redaction": "not_proven", "skipped": skipped, "manifest": "manifest.json"})
		} else {
			named := skipped
			if len(named) > 8 {
				named = append(append([]string(nil), named[:8]...), fmt.Sprintf("and %d more", len(skipped)-8))
			}
			fmt.Fprintf(stdout, "bundle written; incomplete: redaction not proven (not read in time: %s); only manifest.json was written\n", strings.Join(named, ", "))
		}
		return 3
	}
	complete := true
	for _, a := range b.Artifacts {
		if a.State != "collected" {
			complete = false
		}
	}
	if *format == "json" {
		_ = json.NewEncoder(stdout).Encode(map[string]any{"bundle_written": true, "complete": complete, "manifest": "manifest.json"})
	} else if complete {
		fmt.Fprintln(stdout, "bundle written; collection complete (not a health verdict)")
	} else {
		fmt.Fprintln(stdout, "bundle written; collection incomplete (see manifest.json)")
	}
	if !complete {
		return 3
	}
	return 0
}

// errBundleLogMissing: a declared log file that does not exist holds
// nothing to discover; it is unavailable, not unproven.
var errBundleLogMissing = errors.New("log file is unavailable")

func readBundleLog(path string, since, until time.Time, discover ...func([]byte)) ([]byte, error) {
	before, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, errBundleLogMissing
	}
	if err != nil {
		return nil, errors.New("log file is unavailable")
	}
	if !before.Mode().IsRegular() {
		return nil, errors.New("log source must be a regular file, not a link or pipe")
	}
	f, err := openBundleLog(path)
	if err != nil {
		return nil, errors.New("cannot open log file")
	}
	defer f.Close()
	after, err := f.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		return nil, errors.New("log source changed during open")
	}
	if after.Size() > bundleSourceLimit {
		return nil, errors.New("log file exceeds 4 MiB; use a bounded journal time window or rotate the log")
	}
	raw, err := io.ReadAll(io.LimitReader(f, bundleSourceLimit+1))
	if err != nil || len(raw) > bundleSourceLimit {
		return nil, errors.New("log exceeds read bound")
	}
	if !utf8.Valid(raw) {
		return nil, errors.New("log source is not UTF-8 text")
	}
	for _, observe := range discover {
		observe(raw)
	}
	return recentBundleLog(raw, since, until)
}
func recentBundleLog(raw []byte, since, until time.Time) ([]byte, error) {
	var out strings.Builder
	active := false
	seenStamp := false
	scan := bufio.NewScanner(strings.NewReader(string(raw)))
	scan.Buffer(make([]byte, 4096), 1<<20)
	for scan.Scan() {
		line := scan.Text()
		fields := strings.Fields(line)
		var at time.Time
		var err error
		if len(fields) >= 2 {
			at, err = time.ParseInLocation("2006/01/02 15:04:05.999999", fields[0]+" "+fields[1], time.UTC)
		}
		if at.IsZero() && len(fields) > 0 {
			at, err = time.Parse(time.RFC3339Nano, fields[0])
			if err != nil {
				at, err = time.Parse("2006-01-02T15:04:05.999999-0700", fields[0])
			}
		}
		if !at.IsZero() && err == nil {
			seenStamp = true
			active = !at.Before(since) && !at.After(until)
		}
		if active {
			out.WriteString(line)
			out.WriteByte('\n')
		}
	}
	if scan.Err() != nil {
		return nil, errors.New("log record exceeds line bound")
	}
	if len(raw) > 0 && !seenStamp {
		return nil, errors.New("no timestamped records; log window unavailable")
	}
	return []byte(out.String()), nil
}
