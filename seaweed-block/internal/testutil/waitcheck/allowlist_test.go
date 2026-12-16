package waitcheck

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// The allowlist's file and its columns.
const (
	allowlistPath = "internal/testutil/waitcheck/sites.tsv"
	header        = "path\tfunc\tkind\tn"
)

// comments head a regenerated allowlist.
var comments = []string{
	"# Raw waits already in test code, by file, enclosing function and kind, with their",
	"# count; locations are scanned in CI, never committed. Kept by internal/testutil/waitcheck:",
	"# a new site, or more than listed, fails and names the waits helper to use. Rows only",
	"# shrink: regenerate with TEST_WAITS_UPDATE=1 go test ./internal/testutil/waitcheck after",
	"# removing sites; a pull request may not raise a (path, kind) total.",
	"# Kinds: sleep, after-recv (a receive from time.After outside a select), addr0 (a",
	"# port-zero loopback address literal), absent-long (waits.AbsentLong).",
}

// parseAllowlist reads the allowlist text: comment lines (#), the header,
// then one row per (path, func, kind) with its count. CRLF endings (a
// Windows checkout) read as LF.
func parseAllowlist(text string) (map[string]int, error) {
	text = strings.ReplaceAll(text, "\r\n", "\n")
	rows := map[string]int{}
	seenHeader := false
	for i, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !seenHeader {
			if line != header {
				return nil, fmt.Errorf("%s:%d: header %q, want %q", allowlistPath, i+1, line, header)
			}
			seenHeader = true
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 4 {
			return nil, fmt.Errorf("%s:%d: %d columns, want 4", allowlistPath, i+1, len(f))
		}
		if _, ok := kinds[f[2]]; !ok {
			return nil, fmt.Errorf("%s:%d: unknown kind %q", allowlistPath, i+1, f[2])
		}
		n, err := strconv.Atoi(f[3])
		if err != nil || n < 1 {
			return nil, fmt.Errorf("%s:%d: count %q is not a positive number", allowlistPath, i+1, f[3])
		}
		k := f[0] + "\t" + f[1] + "\t" + f[2]
		if _, dup := rows[k]; dup {
			return nil, fmt.Errorf("%s:%d: duplicate row %q", allowlistPath, i+1, k)
		}
		rows[k] = n
	}
	if !seenHeader {
		return nil, fmt.Errorf("%s: no header", allowlistPath)
	}
	return rows, nil
}

// check compares the scanned sites with the allowlist.
func check(sites []site, allowed map[string]int, misuses []misuse) []string {
	byKey := map[string][]site{}
	for _, s := range sites {
		byKey[s.key()] = append(byKey[s.key()], s)
	}
	var out []string
	for _, k := range sortedKeys(byKey) {
		got := byKey[k]
		s := got[0]
		lines := make([]string, len(got))
		for i, g := range got {
			lines[i] = strconv.Itoa(g.Line)
		}
		where := s.Path + ":" + strings.Join(lines, ",")
		switch n, ok := allowed[k]; {
		case !ok:
			out = append(out, fmt.Sprintf("%s: new %s in %s: use %s", where, s.Kind, s.Func, kinds[s.Kind]))
		case len(got) > n:
			out = append(out, fmt.Sprintf("%s: %d %s sites in %s, %d listed: use %s for the new one", where, len(got), s.Kind, s.Func, n, kinds[s.Kind]))
		case len(got) < n:
			out = append(out, fmt.Sprintf("%s: %d %s sites in %s, %d listed: a site was removed; regenerate with TEST_WAITS_UPDATE=1", where, len(got), s.Kind, s.Func, n))
		}
	}
	for _, k := range sortedKeys(allowed) {
		if _, ok := byKey[k]; !ok {
			out = append(out, fmt.Sprintf("%s: listed row %q has no site now; regenerate with TEST_WAITS_UPDATE=1", allowlistPath, k))
		}
	}
	for _, m := range misuses {
		out = append(out, fmt.Sprintf("%s: a non-test package imports %s; only test code may", m.Path, waitsPath))
	}
	return out
}

// render writes the allowlist for the scanned sites.
func render(sites []site) string {
	n := map[string]int{}
	for _, s := range sites {
		n[s.key()]++
	}
	var b strings.Builder
	for _, c := range comments {
		b.WriteString(c + "\n")
	}
	b.WriteString(header + "\n")
	for _, k := range sortedKeys(n) {
		b.WriteString(k + "\t" + strconv.Itoa(n[k]) + "\n")
	}
	return b.String()
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found above the test directory")
		}
		dir = parent
	}
}

// Every raw wait in test code is listed with its exact count, and only test
// code imports the waits package. TEST_WAITS_UPDATE=1 rewrites the list from
// the scan; review and the pull request ratchet keep it from growing.
func TestTestCodeAddsNoRawWaits(t *testing.T) {
	root := repoRoot(t)
	sites, misuses, err := scan(root)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, filepath.FromSlash(allowlistPath))
	if os.Getenv("TEST_WAITS_UPDATE") == "1" {
		if err := os.WriteFile(path, []byte(render(sites)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	allowed, err := parseAllowlist(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, s := range sites {
		counts[s.Kind]++
	}
	t.Logf("%d raw-wait sites in test code: %v", len(sites), counts)
	for _, p := range check(sites, allowed, misuses) {
		t.Error(p)
	}
}
