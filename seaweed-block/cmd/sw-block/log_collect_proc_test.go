package main

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

// fakeBundleProc stands in a process table for readBundleProcess.
type fakeBundleProc struct {
	files map[string]string
	exe   string
	reads atomic.Int32
	// onRead runs after each read, before its result returns.
	onRead func(path string, f *fakeBundleProc)
}

func (f *fakeBundleProc) install(t *testing.T) {
	t.Helper()
	saved := bundleProc
	bundleProc.read = func(path string) ([]byte, error) {
		f.reads.Add(1)
		v, ok := f.files[path]
		if f.onRead != nil {
			f.onRead(path, f)
		}
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	}
	bundleProc.readlink = func(string) (string, error) {
		if f.exe == "" {
			return "", os.ErrNotExist
		}
		return f.exe, nil
	}
	t.Cleanup(func() { bundleProc = saved })
}

func fakeStat(start string) string {
	// pid (comm) state, then fields 4..21, then the start time (field 22).
	return "4242 (block volume) S " + strings.Repeat("0 ", 18) + start + " 0 0"
}

func productProc() *fakeBundleProc {
	return &fakeBundleProc{
		files: map[string]string{
			"/proc/4242/stat":    fakeStat("100"),
			"/proc/4242/cmdline": "/usr/bin/blockvolume\x00--api-token\x00tok-planted\x00",
			"/proc/4242/environ": "PATH=/bin\x00SW_BLOCK_ISCSI_CHAP_SECRET=chap-planted\x00",
		},
		exe: "/usr/bin/blockvolume",
	}
}

func TestReadBundleProcessReadsArgsAndEnvironmentSecrets(t *testing.T) {
	productProc().install(t)
	args, env, _, err := readBundleProcess(context.Background(), "4242")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(args), "tok-planted") || !strings.Contains(string(env), "chap-planted") || strings.Contains(string(env), "PATH") {
		t.Fatalf("args=%q env=%s", args, env)
	}
}

// A PID replaced between the reads (another start time, or an exec to
// another executable) refuses them.
func TestReadBundleProcessRefusesAChangedProcess(t *testing.T) {
	for name, change := range map[string]func(f *fakeBundleProc){
		"reused pid":   func(f *fakeBundleProc) { f.files["/proc/4242/stat"] = fakeStat("200") },
		"exec'd again": func(f *fakeBundleProc) { f.exe = "/bin/sh" },
	} {
		t.Run(name, func(t *testing.T) {
			f := productProc()
			f.onRead = func(path string, f *fakeBundleProc) {
				if path == "/proc/4242/environ" {
					change(f)
				}
			}
			f.install(t)
			if _, _, _, err := readBundleProcess(context.Background(), "4242"); !errors.Is(err, errBundleProcReplaced) {
				t.Fatalf("err=%v, want errBundleProcReplaced", err)
			}
		})
	}
}

// A process gone, or whose environment cannot be read, shows nothing.
func TestReadBundleProcessRefusesMissingSources(t *testing.T) {
	for _, path := range []string{"/proc/4242/stat", "/proc/4242/cmdline", "/proc/4242/environ"} {
		f := productProc()
		delete(f.files, path)
		f.install(t)
		if _, _, _, err := readBundleProcess(context.Background(), "4242"); err == nil {
			t.Fatalf("%s missing: read accepted", path)
		}
	}
	f := productProc()
	f.exe = "" // exe link unreadable (a zombie, another user's process)
	f.install(t)
	if _, _, _, err := readBundleProcess(context.Background(), "4242"); err == nil {
		t.Fatal("exe link missing: read accepted")
	}
}

// A read that completes after the collection's budget is refused, and a
// spent budget reads nothing.
func TestReadBundleProcessRefusesAfterTheBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := productProc()
	f.onRead = func(path string, _ *fakeBundleProc) {
		if path == "/proc/4242/environ" {
			cancel()
		}
	}
	f.install(t)
	if _, _, _, err := readBundleProcess(ctx, "4242"); !errors.Is(err, errBundleProcLate) {
		t.Fatalf("budget spent during the read: err=%v, want errBundleProcLate", err)
	}
	g := productProc()
	g.install(t)
	if _, _, _, err := readBundleProcess(ctx, "4242"); !errors.Is(err, errBundleProcLate) || g.reads.Load() != 0 {
		t.Fatalf("spent budget: err=%v reads=%d, want errBundleProcLate and no read", err, g.reads.Load())
	}
}

// An environment can hold one name twice; which value a program takes
// depends on how it reads it. Every value is discovered.
func TestReadBundleProcessDiscoversEveryValueOfARepeatedName(t *testing.T) {
	f := productProc()
	f.files["/proc/4242/environ"] = "SW_BLOCK_ISCSI_CHAP_SECRET=first-planted\x00SW_BLOCK_ISCSI_CHAP_SECRET=second-planted\x00"
	f.install(t)
	_, env, _, err := readBundleProcess(context.Background(), "4242")
	if err != nil {
		t.Fatal(err)
	}
	r := &bundleRedactor{secrets: map[string]bool{}}
	if !r.discoverValues(env) {
		t.Fatalf("discovery refused: %s", env)
	}
	out := r.redactText("first-planted second-planted")
	if strings.Contains(out, "first-planted") || strings.Contains(out, "second-planted") {
		t.Fatalf("a repeated name kept one value: %q", out)
	}
}

// Two credential names that are not UTF-8 share one JSON form; each
// value is still discovered.
func TestReadBundleProcessDiscoversValuesOfNonUTF8Names(t *testing.T) {
	f := productProc()
	f.files["/proc/4242/environ"] = "TOKEN_\xff=first-planted\x00TOKEN_\xfe=second-planted\x00"
	f.install(t)
	_, env, _, err := readBundleProcess(context.Background(), "4242")
	if err != nil {
		t.Fatal(err)
	}
	r := &bundleRedactor{secrets: map[string]bool{}}
	if !r.discoverValues(env) {
		t.Fatalf("discovery refused: %s", env)
	}
	out := r.redactText("first-planted second-planted")
	if strings.Contains(out, "first-planted") || strings.Contains(out, "second-planted") {
		t.Fatalf("a value was lost to a shared name: %q", out)
	}
}

// A discovered value's escapes are decoded as a double-quoted literal's
// body: both forms are masked. A value that does not decode (an unescaped
// quote, a malformed escape) is still masked as written.
func TestBundleRedactorDecodesEscapedValues(t *testing.T) {
	for _, c := range []struct{ text, decoded string }{
		{`token="ab\"cd"`, `ab"cd`},
		{`token="xy\u00e9z-w"`, "xyéz-w"},
		{`token="t\x41b"`, "tAb"},
	} {
		r := &bundleRedactor{secrets: map[string]bool{}}
		r.discoverText(c.text)
		if out := r.redactText(c.decoded); out != bundleRedacted {
			t.Fatalf("%s: decoded form %q not masked: %q", c.text, c.decoded, out)
		}
	}
	for _, c := range []struct{ text, raw string }{
		{`token='ab"cd'`, `ab"cd`},
		{`token=ab\qcd`, `ab\qcd`},
	} {
		r := &bundleRedactor{secrets: map[string]bool{}}
		r.discoverText(c.text)
		if out := r.redactText(c.raw); out != bundleRedacted {
			t.Fatalf("%s: raw value %q not masked: %q", c.text, c.raw, out)
		}
		if _, ok := bundleUnescape(c.raw); ok {
			t.Fatalf("%q decoded; want it skipped", c.raw)
		}
	}
}

// bundleUnescape agrees with strconv.Unquote on a double-quoted literal.
func TestBundleUnescapeMatchesUnquote(t *testing.T) {
	for _, body := range []string{``, `plain`, `a\"b`, `\\`, `\n\t`, `\x41\101`, `\u00e9\U0001F600`, `é`, `a"b`, `a\qb`, `trail\`, "a\nb", `\xff`} {
		want, werr := strconv.Unquote(`"` + body + `"`)
		got, ok := bundleUnescape(body)
		if ok != (werr == nil) || (ok && got != want) {
			t.Fatalf("%q: bundleUnescape=%q,%v; Unquote=%q,%v", body, got, ok, want, werr)
		}
	}
}

// Only the names of entries whose credential cannot be masked are refused,
// once each; a maskable value is discovered and its name is not refused.
func TestBundleEnvSecretsRefusesNamesOfUnmaskableValues(t *testing.T) {
	values, refused := bundleEnvSecrets([]byte("PATH=/bin\x00SW_BLOCK_TOKEN=Zq9planted7731value\x00SW_BLOCK_ISCSI_CHAP_SECRET=true\x00SW_BLOCK_ISCSI_CHAP_SECRET=86420\x00TOKEN_\xff=chap-\xff\x00"))
	// The maskable values beside a refused one are still learned, so a
	// refused name holding one of them is redacted on stderr.
	if !strings.Contains(string(values), "Zq9planted7731value") || strings.Contains(string(values), "chap-") {
		t.Fatalf("values beside a refused one: %s", values)
	}
	if got := strings.Join(refused, ","); got != "SW_BLOCK_ISCSI_CHAP_SECRET,TOKEN_\xff" {
		t.Fatalf("refused %q", refused)
	}
	values, refused = bundleEnvSecrets([]byte("SW_BLOCK_TOKEN=Zq9planted7731value\x00"))
	if refused != nil || !strings.Contains(string(values), "Zq9planted7731value") {
		t.Fatalf("values=%s refused=%q", values, refused)
	}
}
