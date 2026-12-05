package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// masterStorePathsOutsideState lists every blockmaster store path under
// /var/lib that the docs, the README or the example env give (as
// --lifecycle-store, --authority-store or SWB_MASTER_AUTHORITY_STORE) and that
// is not inside the shipped unit's StateDirectory. ProtectSystem=strict makes
// every other /var/lib path read-only, so blockmaster would stop there.
func masterStorePathsOutsideState(root string) ([]string, error) {
	unit, err := os.ReadFile(filepath.Join(root, "deploy", "systemd", "sw-blockmaster.service"))
	if err != nil {
		return nil, err
	}
	m := regexp.MustCompile(`(?m)^StateDirectory=([^ ]+?)[ ]*$`).FindSubmatch([]byte(strings.ReplaceAll(string(unit), string(rune(13)), "")))
	if m == nil {
		return nil, os.ErrNotExist
	}
	state := "/var/lib/" + strings.TrimSpace(string(m[1]))
	paths := regexp.MustCompile("(?:--(?:lifecycle|authority)-store[ =]+|SWB_MASTER_AUTHORITY_STORE=)(/var/lib/[^ \"'`,)]+)")
	var bad []string
	check := func(path string) error {
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, p := range paths.FindAllStringSubmatch(string(raw), -1) {
			got := strings.TrimRight(strings.TrimSpace(p[1]), ".;:")
			if got != state && !strings.HasPrefix(got, state+"/") {
				rel, _ := filepath.Rel(root, path)
				bad = append(bad, filepath.ToSlash(rel)+": "+got)
			}
		}
		return nil
	}
	for _, dir := range []string{"docs", filepath.Join("deploy", "config")} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !(strings.HasSuffix(path, ".md") || strings.HasSuffix(path, ".env")) {
				return err
			}
			return check(path)
		})
		if err != nil {
			return nil, err
		}
	}
	if err := check(filepath.Join(root, "README.md")); err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	return bad, nil
}

// The documented blockmaster store paths and the shipped unit agree: each
// one under /var/lib is inside the unit's only writable state directory.
func TestMasterStorePathsInTheDocsAreWritableUnderTheShippedUnit(t *testing.T) {
	bad, err := masterStorePathsOutsideState(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) > 0 {
		t.Fatalf("store paths outside the shipped unit's writable state directory: %v", bad)
	}
}

// The guard finds a documented store path outside the unit's state directory.
func TestMasterStorePathGuardFindsAPathOutsideTheUnitState(t *testing.T) {
	root := t.TempDir()
	for name, body := range map[string]string{
		"deploy/systemd/sw-blockmaster.service": "[Service]\nStateDirectory=sw-block-master\n",
		"deploy/config/blockmaster.env":         "SWB_MASTER_AUTHORITY_STORE=/var/lib/sw-block-master/authority\n",
		"docs/manual.md":                        "blockmaster --lifecycle-store /var/lib/sw-block/lifecycle --workspace-rpc\n",
	} {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	bad, err := masterStorePathsOutsideState(root)
	if err != nil || len(bad) != 1 || bad[0] != "docs/manual.md: /var/lib/sw-block/lifecycle" {
		t.Fatalf("guard over a wrong path: %v %v, want the manual's path", bad, err)
	}
}
