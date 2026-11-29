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
	"path/filepath"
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
	bytes     int
	redactor  *bundleRedactor
}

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
func (b *logBundle) add(name string, data []byte, err error) {
	// Even a source omitted by the aggregate artifact budget can identify a
	// credential repeated in a retained artifact. Keep only its bounded secrets.
	b.discover(data)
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
	outputBytes := 0
	for i := range b.Artifacts {
		a := &b.Artifacts[i]
		if a.data == nil {
			continue
		}
		clean := r.redact(a.data)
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
	meta = r.redact(meta)
	if len(meta) > bundleSourceLimit {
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
	if len(files) == 0 && len(units) == 0 {
		discovered, err := defaultBundleUnits(ctx)
		units = discovered
		b.addJSON("unit-discovery.json", map[string]any{"units": discovered}, err)
	}
	for i, p := range files {
		if ctx.Err() != nil {
			b.add(fmt.Sprintf("file-%03d.log", i+1), nil, ctx.Err())
			continue
		}
		data, err := readBundleLog(p, b.Since, b.Until, b.discover)
		b.add(fmt.Sprintf("file-%03d.log", i+1), data, err)
	}
	b.collectLocal(ctx, units, pids)
	b.collectStatus(ctx, s)
	if err := b.write(dir); err != nil {
		fmt.Fprintln(stderr, "cannot write bundle")
		return 1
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
func readBundleLog(path string, since, until time.Time, discover ...func([]byte)) ([]byte, error) {
	before, err := os.Lstat(path)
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
