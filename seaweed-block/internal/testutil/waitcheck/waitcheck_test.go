package waitcheck

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The scanner finds every kind, through an alias and a dot-import, in a
// method, a function literal and a package-level var; time.After as a
// select case is not flagged, nor waits.Absent, nor an address with a port.
func TestTheScannerFindsEveryKind(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("testdata", "raw.go.txt"))
	if err != nil {
		t.Fatal(err)
	}
	sites, importsWaits, err := scanSource(src, "x/raw_test.go")
	if err != nil {
		t.Fatal(err)
	}
	if !importsWaits {
		t.Error("the waits import was not seen")
	}
	var got []string
	for _, s := range sites {
		got = append(got, fmt.Sprintf("%s %s %d", s.Func, s.Kind, s.Line))
	}
	want := []string{
		"var addr0 13",
		"server.start sleep 18",
		"server.start addr0 19",
		"dotted sleep 23",
		"dotted after-recv 24",
		"waitsInSelect after-recv 34",
		"waitsInSelect sleep 35",
		"negative absent-long 40",
		"negative absent-long 41",
		"notAddresses addr0 47",
		"notAddresses addr0 47",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("sites:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Test code is every _test.go file plus the helper packages; the waits and
// waitcheck packages and testdata are not scanned; a non-test package that
// imports waits is reported.
func TestTheScanCoversTestCodeOnly(t *testing.T) {
	root := t.TempDir()
	write := func(rel, body string) {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sleepy := "package p\nimport \"time\"\nfunc f() { time.Sleep(1) }\n"
	write("core/a/a_test.go", sleepy)
	write("core/a/a.go", sleepy)
	write("internal/weedtest/hold.go", sleepy)
	write("core/c/testutil/fake.go", sleepy)
	write("internal/testutil/waits/waits.go", sleepy)
	write("internal/testutil/waitcheck/x_test.go", sleepy)
	write("core/a/testdata/t_test.go", sleepy)
	write("cmd/b/b.go", "package b\nimport _ \""+waitsPath+"\"\n")
	sites, misuses, err := scan(root)
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, s := range sites {
		paths = append(paths, s.Path)
	}
	if fmt.Sprint(paths) != "[core/a/a_test.go core/c/testutil/fake.go internal/weedtest/hold.go]" {
		t.Fatalf("scanned %v", paths)
	}
	if len(misuses) != 1 || misuses[0].Path != "cmd/b/b.go" {
		t.Fatalf("misuses %v", misuses)
	}
}

// A new site, or more than listed, fails naming its helper; fewer than
// listed, or a row with no site, fails asking to regenerate; an exact
// match passes, and the rendered list parses back to the scan.
func TestTheAllowlistOnlyShrinks(t *testing.T) {
	s := func(fn, kind string, line int) site {
		return site{Path: "core/a/a_test.go", Func: fn, Kind: kind, Line: line}
	}
	sites := []site{s("TestA", "sleep", 3), s("TestA", "sleep", 9), s("TestB", "addr0", 20)}
	allowed, err := parseAllowlist(render(sites))
	if err != nil {
		t.Fatal(err)
	}
	if p := check(sites, allowed, nil); len(p) != 0 {
		t.Fatalf("an exact match failed: %q", p)
	}
	cases := map[string]struct {
		sites []site
		want  string
	}{
		"new key":      {append(sites, s("TestC", "after-recv", 30)), "core/a/a_test.go:30: new after-recv in TestC: use waits.Recv"},
		"above listed": {append(sites, s("TestA", "sleep", 12)), "3 sleep sites in TestA, 2 listed: use waits.Poll"},
		"below listed": {sites[1:], "1 sleep sites in TestA, 2 listed: a site was removed; regenerate"},
		"row gone":     {sites[:2], "has no site now; regenerate"},
	}
	for name, c := range cases {
		p := check(c.sites, allowed, nil)
		if len(p) != 1 || !strings.Contains(p[0], c.want) {
			t.Errorf("%s: problems %q, want one containing %q", name, p, c.want)
		}
	}
	if p := check(sites, allowed, []misuse{{Path: "cmd/b/b.go"}}); len(p) != 1 || !strings.Contains(p[0], "non-test package imports") {
		t.Errorf("misuse: %q", p)
	}
	for _, bad := range []string{"", "path\tfunc\tkind\tn\na\tb\tsleep\t0\n", "path\tfunc\tkind\tn\na\tb\tnap\t1\n", "path\tfunc\tkind\tn\na\tb\tsleep\t1\na\tb\tsleep\t2\n"} {
		if _, err := parseAllowlist(bad); err == nil {
			t.Errorf("parsed a bad allowlist %q", bad)
		}
	}
}

// A checkout that writes CRLF line endings parses the same list.
func TestTheAllowlistParsesCRLF(t *testing.T) {
	text := render([]site{{Path: "core/a/a_test.go", Func: "TestA", Kind: "sleep", Line: 3}})
	lf, err := parseAllowlist(text)
	if err != nil {
		t.Fatal(err)
	}
	crlf, err := parseAllowlist(strings.ReplaceAll(text, "\n", "\r\n"))
	if err != nil || fmt.Sprint(crlf) != fmt.Sprint(lf) {
		t.Fatalf("CRLF list: %v, %v; want %v", crlf, err, lf)
	}
}
