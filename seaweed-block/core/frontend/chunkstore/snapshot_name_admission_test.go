package chunkstore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestNewSnapshotNameOperationRefusedBeforeStore(t *testing.T) {
	for _, name := range []string{"", "bad/name", "../x", strings.Repeat("n", 300), ".", ".."} {
		var s *LayoutStore
		_, _, err := s.CreateSnapshotOperation(context.Background(), "r1", "create", name, strings.Repeat("a", 64))
		var ce *CatalogError
		if !errors.As(err, &ce) || ce.Code != CodeInvalidName {
			t.Fatalf("%q: %v", name, err)
		}
	}
}

func TestNewSnapshotNameGrammar(t *testing.T) {
	for _, name := range []string{"a", "Z-9_..", strings.Repeat("n", 64)} {
		if err := ValidateNewSnapshotName(name); err != nil {
			t.Fatalf("valid %q: %v", name, err)
		}
	}
	for _, name := range []string{"", ".", "..", "a b", "a\\b", "a/b", "a\n", "é", strings.Repeat("n", 65)} {
		if err := ValidateNewSnapshotName(name); err == nil {
			t.Fatalf("invalid %q accepted", name)
		}
	}
}
