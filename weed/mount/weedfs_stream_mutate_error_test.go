package mount

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The filer reports a failed create twice: a generic errno at the top level and
// a structured code in the nested CreateEntryResponse. doUnary must not consume
// the response on the generic one, or the sentinel never reaches Mkdir and a
// lost create race surfaces as EIO instead of EEXIST.
func TestHasCreateResponse(t *testing.T) {
	cases := []struct {
		name string
		resp *filer_pb.StreamMutateEntryResponse
		want bool
	}{
		{
			name: "create carrying a nested response",
			resp: &filer_pb.StreamMutateEntryResponse{
				Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{
					CreateResponse: &filer_pb.CreateEntryResponse{
						Error:     "entry already exists",
						ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS,
					},
				},
			},
			want: true,
		},
		{
			name: "create wrapper with no nested response",
			resp: &filer_pb.StreamMutateEntryResponse{
				Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{},
			},
			want: false,
		},
		{
			name: "a different mutation",
			resp: &filer_pb.StreamMutateEntryResponse{
				Response: &filer_pb.StreamMutateEntryResponse_DeleteResponse{
					DeleteResponse: &filer_pb.DeleteEntryResponse{Error: "boom"},
				},
			},
			want: false,
		},
		{
			name: "no response at all",
			resp: &filer_pb.StreamMutateEntryResponse{},
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasCreateResponse(tc.resp); got != tc.want {
				t.Fatalf("hasCreateResponse = %v, want %v", got, tc.want)
			}
		})
	}
}

// CreateEntry turns the nested code into the sentinel Mkdir matches on.
func TestStreamMutateCreateEntryUnwrapsAlreadyExists(t *testing.T) {
	resp := &filer_pb.StreamMutateEntryResponse{
		Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{
			CreateResponse: &filer_pb.CreateEntryResponse{
				Error:     "/dir/name: entry already exists",
				ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS,
			},
		},
	}
	_, err := createEntryFromResponse(resp, &filer_pb.CreateEntryRequest{
		Directory: "/dir",
		Entry:     &filer_pb.Entry{Name: "name"},
	})
	if !errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		t.Fatalf("err = %v, want it to wrap ErrEntryAlreadyExists", err)
	}
}

// A read-only verdict must reach Mkdir as ErrReadOnly (EDQUOT), both coded and
// as the bare text an older filer sends.
func TestStreamMutateCreateEntryUnwrapsReadOnly(t *testing.T) {
	const msg = "read only: /buckets/b/ (e.g. bucket over quota)"
	for name, cr := range map[string]*filer_pb.CreateEntryResponse{
		"coded":  {Error: msg, ErrorCode: filer_pb.FilerError_READ_ONLY},
		"legacy": {Error: msg},
	} {
		t.Run(name, func(t *testing.T) {
			resp := &filer_pb.StreamMutateEntryResponse{
				Error:    msg,
				Errno:    int32(syscall.EIO),
				Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{CreateResponse: cr},
			}
			_, err := createEntryFromResponse(resp, &filer_pb.CreateEntryRequest{
				Directory: "/buckets/b",
				Entry:     &filer_pb.Entry{Name: "d"},
			})
			if !errors.Is(err, filer_pb.ErrReadOnly) {
				t.Fatalf("err = %v, want it to wrap ErrReadOnly", err)
			}
		})
	}
}

// Any other create failure keeps the generic errno rather than inventing one.
func TestStreamMutateCreateEntryKeepsGenericFailure(t *testing.T) {
	resp := &filer_pb.StreamMutateEntryResponse{
		Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{
			CreateResponse: &filer_pb.CreateEntryResponse{Error: "store unavailable"},
		},
	}
	_, err := createEntryFromResponse(resp, &filer_pb.CreateEntryRequest{
		Directory: "/dir",
		Entry:     &filer_pb.Entry{Name: "name"},
	})
	var sme *streamMutateError
	if !errors.As(err, &sme) || sme.Errno() != syscall.EIO {
		t.Fatalf("err = %v, want a streamMutateError with EIO", err)
	}
}

// A create wrapper whose nested response is missing must be reported, not
// dereferenced. Nothing our filer sends looks like this, but the mount is
// reading off the wire and a panic here takes the whole mount down.
func TestStreamMutateCreateEntryRejectsMissingNestedResponse(t *testing.T) {
	_, err := createEntryFromResponse(&filer_pb.StreamMutateEntryResponse{
		Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{},
	}, &filer_pb.CreateEntryRequest{
		Directory: "/dir",
		Entry:     &filer_pb.Entry{Name: "name"},
	})
	var sme *streamMutateError
	if !errors.As(err, &sme) || sme.Errno() != syscall.EIO {
		t.Fatalf("err = %v, want a streamMutateError with EIO", err)
	}
}

// A top-level failure the nested response does not explain must not read as
// success just because the nested fields happen to be empty.
func TestStreamMutateCreateEntryKeepsUnexplainedTopLevelError(t *testing.T) {
	_, err := createEntryFromResponse(&filer_pb.StreamMutateEntryResponse{
		Error: "filer went away mid-create",
		Errno: int32(syscall.EAGAIN),
		Response: &filer_pb.StreamMutateEntryResponse_CreateResponse{
			CreateResponse: &filer_pb.CreateEntryResponse{},
		},
	}, &filer_pb.CreateEntryRequest{
		Directory: "/dir",
		Entry:     &filer_pb.Entry{Name: "name"},
	})
	var sme *streamMutateError
	if !errors.As(err, &sme) {
		t.Fatalf("err = %v, want a streamMutateError", err)
	}
	if sme.Errno() != syscall.EAGAIN {
		t.Fatalf("errno = %v, want the top-level EAGAIN", sme.Errno())
	}
}

// answeringMux returns a mux on a stream that answers each request with
// answer's response, as a filer would. Nothing goes over the network.
func answeringMux(t *testing.T, wfs *WFS, answer func(*filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse) *streamMutateMux {
	t.Helper()
	m := newStreamMutateMux(wfs)
	stream := newFakeMutateClientStream("")
	close(stream.unblock)
	stream.answer = answer
	m.mu.Lock()
	m.startLocked(stream, "", time.Time{})
	m.cancel = stream.cancel
	m.mu.Unlock()
	t.Cleanup(m.Close)
	return m
}

// updateAnswer is the filer's stream answer to an UpdateEntry: accepted when
// text is empty, else failed with text and EIO, whatever status the error had.
func updateAnswer(text string) *filer_pb.StreamMutateEntryResponse {
	resp := &filer_pb.StreamMutateEntryResponse{
		IsLast:   true,
		Response: &filer_pb.StreamMutateEntryResponse_UpdateResponse{UpdateResponse: &filer_pb.UpdateEntryResponse{}},
	}
	if text != "" {
		resp.Error, resp.Errno = text, int32(syscall.EIO)
	}
	return resp
}

// A refusal the filer rendered into the stream's error text keeps its gRPC
// code, so it is classified like the same refusal over the unary RPC. Text
// that is not such a rendering from its first byte stays as it was.
func TestStreamMutateErrorKeepsRenderedStatus(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	render := func(code codes.Code) string {
		return status.Error(code, "not found /d/f: filer: no entry is found in filer store").Error()
	}
	cases := []struct {
		name      string
		text      string
		code      codes.Code
		retryable bool
		status    fuse.Status
	}{
		{"NotFound", render(codes.NotFound), codes.NotFound, false, fuse.ENOENT},
		{"FailedPrecondition", render(codes.FailedPrecondition), codes.FailedPrecondition, false, fuse.EIO},
		{"AlreadyExists", render(codes.AlreadyExists), codes.AlreadyExists, false, fuse.Status(syscall.EEXIST)},
		{"PermissionDenied", render(codes.PermissionDenied), codes.PermissionDenied, false, fuse.Status(syscall.EACCES)},
		{"Unavailable", render(codes.Unavailable), codes.Unavailable, true, fuse.Status(syscall.EAGAIN)},
		{"plain text", "not found /d/f: some store error", codes.Unknown, true, fuse.EIO},
		{"rendering in the middle", "x: rpc error: code = NotFound desc = y", codes.Unknown, true, fuse.EIO},
		{"unknown code number", render(codes.Code(99)), codes.Unknown, true, fuse.EIO},
		{"unknown code name", "rpc error: code = NoSuchCode desc = y", codes.Unknown, true, fuse.EIO},
		{"code OK", "rpc error: code = OK desc = y", codes.Unknown, true, fuse.EIO},
		{"no description", "rpc error: code = NotFound", codes.Unknown, true, fuse.EIO},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := answeringMux(t, wfs, func(*filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse {
				return updateAnswer(tc.text)
			})
			_, err := m.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/d", Entry: &filer_pb.Entry{Name: "f"}})
			var sme *streamMutateError
			if !errors.As(err, &sme) || sme.Errno() != syscall.EIO || err.Error() != tc.text || errors.Is(err, ErrStreamTransport) {
				t.Fatalf("err = %v, want a streamMutateError with the filer's text and EIO", err)
			}
			for _, e := range []error{err, fmt.Errorf("UpdateEntry dir /d/f: %w", err)} {
				if got := status.Code(e); got != tc.code {
					t.Errorf("status.Code(%v) = %v, want %v", e, got, tc.code)
				}
				// An error without a status must not read as one, least of all as OK.
				if _, ok := status.FromError(e); ok != (tc.code != codes.Unknown) {
					t.Errorf("status.FromError(%v) found a status: %v", e, ok)
				}
				if got := isRetryableFilerError(e); got != tc.retryable {
					t.Errorf("isRetryableFilerError(%v) = %v, want %v", e, got, tc.retryable)
				}
				if got := grpcErrorToFuseStatus(e); got != tc.status {
					t.Errorf("grpcErrorToFuseStatus(%v) = %v, want %v", e, got, tc.status)
				}
			}
		})
	}
}

// Every error the mux builds from the filer's text keeps a rendered status:
// a create's nested and top-level errors, a delete's, and a rename's last.
func TestStreamMutateEveryFilerErrorKeepsRenderedStatus(t *testing.T) {
	wfs := newInvalidateTestWFS(t)
	ctx := context.Background()
	text := status.Error(codes.PermissionDenied, "refused /d/f").Error()
	eio := int32(syscall.EIO)
	create := func(m *streamMutateMux) error {
		_, err := m.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/d", Entry: &filer_pb.Entry{Name: "f"}})
		return err
	}
	remove := func(m *streamMutateMux) error {
		_, err := m.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: "/d", Name: "f"})
		return err
	}
	rename := func(m *streamMutateMux) error {
		return m.Rename(ctx, &filer_pb.StreamRenameEntryRequest{OldDirectory: "/d", OldName: "f", NewDirectory: "/d", NewName: "g"},
			func(*filer_pb.StreamRenameEntryResponse) error { return nil })
	}
	createResponse := func(cr *filer_pb.CreateEntryResponse) *filer_pb.StreamMutateEntryResponse_CreateResponse {
		return &filer_pb.StreamMutateEntryResponse_CreateResponse{CreateResponse: cr}
	}
	deleteResponse := &filer_pb.StreamMutateEntryResponse_DeleteResponse{DeleteResponse: &filer_pb.DeleteEntryResponse{Error: text}}
	cases := []struct {
		name string
		call func(*streamMutateMux) error
		resp *filer_pb.StreamMutateEntryResponse
	}{
		{"create, nested error", create, &filer_pb.StreamMutateEntryResponse{Error: text, Errno: eio,
			Response: createResponse(&filer_pb.CreateEntryResponse{Error: text})}},
		{"create, nested error under a code without a sentinel", create, &filer_pb.StreamMutateEntryResponse{Error: text, Errno: eio,
			Response: createResponse(&filer_pb.CreateEntryResponse{Error: text, ErrorCode: filer_pb.FilerError(9999)})}},
		{"create, top-level error only", create, &filer_pb.StreamMutateEntryResponse{Error: text, Errno: eio,
			Response: createResponse(&filer_pb.CreateEntryResponse{})}},
		{"delete, top-level error", remove, &filer_pb.StreamMutateEntryResponse{Error: text, Errno: eio, Response: deleteResponse}},
		{"delete, nested error only", remove, &filer_pb.StreamMutateEntryResponse{Response: deleteResponse}},
		{"rename, last error", rename, &filer_pb.StreamMutateEntryResponse{IsLast: true, Error: text, Errno: eio,
			Response: &filer_pb.StreamMutateEntryResponse_RenameResponse{RenameResponse: &filer_pb.StreamRenameEntryResponse{}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := answeringMux(t, wfs, func(*filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse { return tc.resp })
			err := tc.call(m)
			if err == nil || err.Error() != text {
				t.Fatalf("err = %v, want the filer's text", err)
			}
			if got := status.Code(err); got != codes.PermissionDenied {
				t.Fatalf("status.Code(%v) = %v, want PermissionDenied", err, got)
			}
		})
	}
}

// saveEntry of a file another client removed: the filer's NotFound over the
// stream is final. A resent update would be accepted once the name is created
// again, replacing the new file's entry with the one the mount remembered.
func TestSaveEntryStopsOnStreamNotFound(t *testing.T) {
	oldSleep := metadataFlushSleep
	metadataFlushSleep = func(context.Context, time.Duration) {}
	t.Cleanup(func() { metadataFlushSleep = oldSleep })
	notFound := status.Errorf(codes.NotFound, "not found /d/f: %v", filer_pb.ErrNotFound).Error()
	for _, tc := range []struct {
		name      string
		recreated bool // the filer accepts every update after the first
	}{
		{"entry stays gone", false},
		{"name created again", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			var updates atomic.Int32
			wfs.streamMutate = answeringMux(t, wfs, func(req *filer_pb.StreamMutateEntryRequest) *filer_pb.StreamMutateEntryResponse {
				if req.GetUpdateRequest() == nil {
					t.Errorf("stream received %T, want an update", req.Request)
				}
				if updates.Add(1) > 1 && tc.recreated {
					return updateAnswer("")
				}
				return updateAnswer(notFound)
			})
			entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileSize: 100}}
			code := wfs.saveEntry("/d/f", entry, false)
			if n := updates.Load(); code != fuse.ENOENT || n != 1 {
				t.Fatalf("saveEntry = %v after %d UpdateEntry, want ENOENT after 1", code, n)
			}
		})
	}
}
