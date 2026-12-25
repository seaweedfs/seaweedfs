package storage

// The metadata-factory allowance: the
// production build never enrolls a factory store, so a factory CREATE
// refuses before any file or callback. A factory-hook test fixture sets the
// unexported WALStoreOptions.unenrolledFactoryForTest on ITS OWN options, so
// the allowance is scoped to that one store and cannot leak to a parallel
// test. Those fixtures cover the hook only and are NO evidence for the
// intent-cell, fence or open rules.

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// With the allowance unset (production), a factory CREATE refuses with the
// typed error, before the file exists and before the factory runs.
func TestFactoryStoreCreateRefusesInProduction(t *testing.T) {
	t.Parallel() // the allowance is per store: a parallel fixture cannot change this outcome
	path := filepath.Join(t.TempDir(), "store")
	called := false
	opts := WALStoreOptions{MetadataFactory: func(BlockMetadataFile, BlockMetadataLayout) (BlockMetadataBinding, error) {
		called = true
		return BlockMetadataBinding{}, nil
	}}
	s, err := CreateWALStoreWithOptions(path, 16, 4096, opts)
	if err == nil {
		_ = s.Close()
	}
	if !errors.Is(err, errIntentCellFactory) {
		t.Fatalf("factory create: %v; want errIntentCellFactory", err)
	}
	if called {
		t.Fatal("the factory callback ran before the refusal")
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("the refused create left a file: %v", statErr)
	}
}

// No non-test file in the package sets the allowance (a composite-literal
// key or an assignment); only its declaration and reads may appear.
func TestFactorySeamIsSetOnlyInTests(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	set := regexp.MustCompile(`unenrolledFactoryForTest\s*(:[^=]|=[^=])`)
	decl := regexp.MustCompile(`^unenrolledFactoryForTest\s+bool\b`)
	seen := false
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			l := strings.TrimSpace(line)
			if strings.HasPrefix(l, "//") {
				continue
			}
			if decl.MatchString(l) {
				seen = true
				continue
			}
			if set.MatchString(l) {
				t.Fatalf("%s sets the factory allowance outside a test: %q", f, l)
			}
		}
	}
	if !seen {
		t.Fatal("the guard found no declaration of the allowance: the check is not looking at the right files")
	}
}
