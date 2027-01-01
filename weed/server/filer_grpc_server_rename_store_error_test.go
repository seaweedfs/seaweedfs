package weed_server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// sourceReadFailStore fails every read of /src.txt from the failFrom-th on,
// counting from 1, with err.
type sourceReadFailStore struct {
	*renameTestStore
	failFrom int
	reads    int
	err      error
}

func (s *sourceReadFailStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	if p == "/src.txt" {
		s.mu.Lock()
		s.reads++
		failed := s.reads >= s.failFrom
		s.mu.Unlock()
		if failed {
			return nil, s.err
		}
	}
	return s.renameTestStore.FindEntry(ctx, p)
}

// A source the store could not read is a store failure, not a source that is
// gone: rename(2) callers take ENOENT for the latter. The rename does not
// call the failure "not found", the text clients match, and a store error
// that says so itself, as TiKV's client does for a region it could not
// locate, does not make the errno ENOENT either.
func TestRenameOfASourceTheStoreCannotReadIsNotENOENT(t *testing.T) {
	storeErrs := []error{
		errors.New(`region not found for key "src.txt"`),
		context.DeadlineExceeded,
	}
	renames := map[string]func(*FilerServer) error{
		"stream": func(fs *FilerServer) error {
			return fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{OldDirectory: "/", OldName: "src.txt", NewDirectory: "/", NewName: "dst.txt"}, &renameTestStream{})
		},
		"atomic": func(fs *FilerServer) error {
			_, err := fs.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{OldDirectory: "/", OldName: "src.txt", NewDirectory: "/", NewName: "dst.txt"})
			return err
		},
	}
	for kind, rename := range renames {
		for _, tc := range []struct {
			name     string
			failFrom int
			byTxRead bool // the failed read is the transaction's, which names the source
		}{
			{"while checking the rename", 1, false},
			{"inside the rename's transaction", 2, true},
		} {
			for _, storeErr := range storeErrs {
				t.Run(kind+" "+tc.name+" "+storeErr.Error(), func(t *testing.T) {
					store := &sourceReadFailStore{renameTestStore: newRenameTestStore(), failFrom: tc.failFrom, err: storeErr}
					store.entries["/src.txt"] = newFileEntry("/src.txt", 101)
					fs := &FilerServer{filer: newRenameTestFiler(t, store), entryLockTable: util.NewLockTable[util.FullPath]()}

					err := rename(fs)
					if err == nil {
						t.Fatal("rename succeeded over a failed read of its source")
					}
					if !errors.Is(err, storeErr) {
						t.Errorf("error %q does not carry the store's error", err)
					}
					if got := strings.Contains(err.Error(), "look up /src.txt: "); got != tc.byTxRead {
						t.Errorf("error %q: from the transaction's read of the source = %v, want %v", err, got, tc.byTxRead)
					}
					if got := renameErrno(err); got != int32(syscall.EIO) {
						t.Errorf("errno %d for %q, want EIO", got, err)
					}
					if strings.Contains(err.Error(), filer_pb.ErrNotFound.Error()) {
						t.Errorf("error %q reads as a missing source to a client that only gets the text", err)
					}
					if !strings.Contains(storeErr.Error(), "not found") && strings.Contains(err.Error(), "not found") {
						t.Errorf("error %q calls a store failure not found", err)
					}
					store.mu.Lock()
					_, found := store.entries["/src.txt"]
					store.mu.Unlock()
					if !found {
						t.Error("the source is gone")
					}
				})
			}
		}
	}
}

// A missing entry is ENOENT, whether the error carries the sentinel or, as
// relayed from an owner filer over gRPC, only its text. A store error that says
// "not found" on its own is not.
func TestRenameErrnoTellsAMissingEntryFromAStoreError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want syscall.Errno
	}{
		{"missing", renameSourceLookupError("/a", filer_pb.ErrNotFound), syscall.ENOENT},
		{"missing, relayed", status.Error(codes.Unknown, fmt.Sprintf("/a not found: %v", filer_pb.ErrNotFound)), syscall.ENOENT},
		{"store error", renameSourceLookupError("/a", errors.New(`region not found for key "a"`)), syscall.EIO},
		{"store error, relayed", status.Error(codes.Unknown, `look up /a: region not found for key "a"`), syscall.EIO},
		{"not empty", errors.New("/d is not empty"), syscall.ENOTEMPTY},
		{"not directory", errors.New("/d is not directory"), syscall.ENOTDIR},
		{"write-once", status.Errorf(codes.PermissionDenied, "/d: %v", ErrWormEnforced), syscall.EPERM},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := renameErrno(tc.err); got != int32(tc.want) {
				t.Fatalf("renameErrno(%q) = %d, want %d", tc.err, got, tc.want)
			}
		})
	}
}
