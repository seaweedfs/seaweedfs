package filer_pb

import (
	"context"
	"errors"
	"testing"
)

// The refusal of an exclusive create must match ErrEntryAlreadyExists whichever
// way the filer sends it: a mount answers a mkdir with EEXIST for it, and with
// EIO for any other error.
func TestCreateEntryWithResponseRecognizesAnExistingEntry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		resp   *CreateEntryResponse
		exists bool
	}{
		{"coded response", &CreateEntryResponse{Error: "/buckets/b/dir: entry already exists", ErrorCode: FilerError_ENTRY_ALREADY_EXISTS}, true},
		// Filers before the error codes.
		{"text alone", &CreateEntryResponse{Error: "EEXIST: entry /buckets/b/dir already exists"}, true},
		{"another error, of a path with these words", &CreateEntryResponse{Error: "insert entry /buckets/EEXIST: b/dir already exists: store unavailable"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := CreateEntryWithResponse(context.Background(), &createEntryAnswer{resp: tc.resp}, &CreateEntryRequest{
				Directory: "/buckets/b",
				Entry:     &Entry{Name: "dir", IsDirectory: true},
				OExcl:     true,
			})
			if err == nil {
				t.Fatal("err = nil, want the filer's refusal")
			}
			if got := errors.Is(err, ErrEntryAlreadyExists); got != tc.exists {
				t.Errorf("errors.Is(%v, ErrEntryAlreadyExists) = %v, want %v", err, got, tc.exists)
			}
		})
	}
}
