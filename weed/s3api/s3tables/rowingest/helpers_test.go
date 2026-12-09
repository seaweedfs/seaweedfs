package rowingest

import (
	"errors"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
)

func mustValidator(t *testing.T, schema *iceberg.Schema) *Validator {
	t.Helper()
	v, err := NewValidator(schema)
	if err != nil {
		t.Fatalf("NewValidator: %v", err)
	}
	return v
}

// wantError checks a rejection's row, path and reason.
func wantError(t *testing.T, err error, row int, path, reason string) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("got %v, want an *Error", err)
	}
	if e.Row != row || e.Path != path || !strings.Contains(e.Reason, reason) {
		t.Fatalf("got row %d path %q reason %q, want row %d path %q reason containing %q", e.Row, e.Path, e.Reason, row, path, reason)
	}
}
