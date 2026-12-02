package s3api

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// reassignCopyFiler hands out the destination volumes in turn, one per
// assignment (the last one again once they run out), and serves every source
// volume from src.
type reassignCopyFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	src  string
	mu   sync.Mutex
	dsts []*copyVolume
	fids []string
}

func (f *reassignCopyFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dst := f.dsts[min(len(f.fids), len(f.dsts)-1)]
	fid := fmt.Sprintf("%d,01637037d6", 3+len(f.fids))
	f.fids = append(f.fids, fid)
	return &filer_pb.AssignVolumeResponse{FileId: fid, Location: &filer_pb.Location{Url: dst.host()}}, nil
}

func (f *reassignCopyFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locations := map[string]*filer_pb.Locations{}
	for _, vid := range req.VolumeIds {
		locations[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.src}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locations}, nil
}

func (f *reassignCopyFiler) assigned() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.fids...)
}

// copyVolume is a destination volume server that answers every upload with
// status, or drops the connection when status is 0, and records the fids it
// was sent and asked to delete.
type copyVolume struct {
	status  int
	server  *httptest.Server
	mu      sync.Mutex
	uploads []string
	deletes []string
}

func newCopyVolume(t *testing.T, status int) *copyVolume {
	v := &copyVolume{status: status}
	v.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fid := strings.TrimPrefix(r.URL.Path, "/")
		if r.Method == http.MethodDelete {
			v.mu.Lock()
			v.deletes = append(v.deletes, fid)
			v.mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			return
		}
		body, _ := io.ReadAll(r.Body)
		v.mu.Lock()
		v.uploads = append(v.uploads, fid)
		v.mu.Unlock()
		switch v.status {
		case 0:
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
		case http.StatusCreated:
			w.WriteHeader(http.StatusCreated)
			fmt.Fprintf(w, `{"size":%d}`, len(body))
		default:
			http.Error(w, "refused", v.status)
		}
	}))
	t.Cleanup(v.server.Close)
	return v
}

func (v *copyVolume) host() string { return strings.TrimPrefix(v.server.URL, "http://") }

func (v *copyVolume) got() (uploads, deletes []string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]string(nil), v.uploads...), append([]string(nil), v.deletes...)
}

// sourceCutMidway makes the source send half of the chunk, then drop the
// connection.
const sourceCutMidway = -1

// newReassignCopyServer serves data as the source chunk (with ranges), or
// fails it with srcStatus, and assigns the copies to dsts in turn.
func newReassignCopyServer(t *testing.T, data []byte, srcStatus int, dsts ...*copyVolume) (*S3ApiServer, *reassignCopyFiler) {
	t.Helper()
	util_http.InitGlobalHttpClient()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case srcStatus == sourceCutMidway:
			// promise the whole chunk, send half of it, drop the connection
			w.Header().Set("Content-Length", fmt.Sprint(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data[:len(data)/2])
			w.(http.Flusher).Flush()
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				conn.Close()
			}
		case srcStatus != 0:
			http.Error(w, "source refused", srcStatus)
		default:
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
		}
	}))
	t.Cleanup(src.Close)
	filer := &reassignCopyFiler{src: strings.TrimPrefix(src.URL, "http://"), dsts: dsts}
	return newPutTestServer(t, startFakeFiler(t, filer)), filer
}

// A copied chunk whose volume fails the write goes to another volume, as a
// PutObject chunk does, on every copy path, and the failed write's fid is
// deleted: the copy used to fail on the first such volume.
func TestCopyChunkGoesToAnotherVolumeWhenItsVolumeFails(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), 4096)
	const dstPath = "/buckets/b/k"
	plain := &filer_pb.FileChunk{FileId: "7,01637037d6", Size: uint64(len(data))}
	key := util.GenCipherKey()
	ciphertext, err := util.Encrypt(data, key)
	if err != nil {
		t.Fatal(err)
	}
	cipher := &filer_pb.FileChunk{FileId: "7,01637037d6", Size: uint64(len(data)), CipherKey: key}
	rangeChunk := &filer_pb.FileChunk{Offset: 0, Size: 1000}
	rangeMd5 := md5.Sum(data[100:1100])

	cases := []struct {
		name   string
		status int // how the first volume fails
		copy   func(s3a *S3ApiServer) (*filer_pb.FileChunk, error)
		etag   string
		src    []byte // the source chunk's stored bytes, data unless set
	}{
		{"streamed chunk, volume error", http.StatusInternalServerError, func(s3a *S3ApiServer) (*filer_pb.FileChunk, error) {
			return s3a.copySingleChunk(plain, dstPath)
		}, "", nil},
		{"streamed chunk, connection lost", 0, func(s3a *S3ApiServer) (*filer_pb.FileChunk, error) {
			return s3a.copySingleChunk(plain, dstPath)
		}, "", nil},
		{"streamed range", http.StatusInternalServerError, func(s3a *S3ApiServer) (*filer_pb.FileChunk, error) {
			return s3a.copySingleChunkForRange(plain, rangeChunk, 100, 1099, dstPath)
		}, base64.StdEncoding.EncodeToString(rangeMd5[:]), nil},
		{"buffered chunk", http.StatusInternalServerError, func(s3a *S3ApiServer) (*filer_pb.FileChunk, error) {
			return s3a.copySingleChunk(cipher, dstPath)
		}, "", ciphertext},
		{"re-encrypted chunk", http.StatusInternalServerError, func(s3a *S3ApiServer) (*filer_pb.FileChunk, error) {
			chunk, _, err := s3a.copyMultipartSSECChunk(plain, nil, nil, dstPath)
			return chunk, err
		}, "", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			bad, good := newCopyVolume(t, c.status), newCopyVolume(t, http.StatusCreated)
			src := data
			if c.src != nil {
				src = c.src
			}
			s3a, filer := newReassignCopyServer(t, src, 0, bad, good)
			dst, err := c.copy(s3a)
			if err != nil {
				t.Fatalf("copy: %v", err)
			}
			fids := filer.assigned()
			if len(fids) != 2 {
				t.Fatalf("assigned %v, want a second volume after the first failed", fids)
			}
			if dst.GetFileIdString() != fids[1] {
				t.Errorf("the copied chunk names %s, want the volume it landed on, %s", dst.GetFileIdString(), fids[1])
			}
			if uploads, _ := good.got(); len(uploads) != 1 || uploads[0] != fids[1] {
				t.Errorf("the second volume got %v, want [%s]", uploads, fids[1])
			}
			if _, deletes := bad.got(); len(deletes) != 1 || deletes[0] != fids[0] {
				t.Errorf("the failed volume was asked to delete %v, want [%s]", deletes, fids[0])
			}
			if c.etag != "" && dst.ETag != c.etag {
				t.Errorf("ETag %s, want %s: the retry must digest only the bytes it wrote", dst.ETag, c.etag)
			}
		})
	}
}

// Only a failure of the destination volume is worth another one: a refusal
// another volume would repeat, or a source that cannot be read, fails the
// copy after the first volume.
func TestCopyChunkStaysOnItsVolumeWhenAnotherWouldNotHelp(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 1000)
	plain := &filer_pb.FileChunk{FileId: "7,01637037d6", Size: uint64(len(data))}
	cases := []struct {
		name      string
		dstStatus int
		srcStatus int
		deletes   int // a write that reached the volume is deleted; nothing else is
	}{
		{"volume refuses the request", http.StatusBadRequest, 0, 1},
		{"source unreadable", http.StatusCreated, http.StatusInternalServerError, 0},
		{"source cut while streaming", http.StatusCreated, sourceCutMidway, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			first, second := newCopyVolume(t, c.dstStatus), newCopyVolume(t, http.StatusCreated)
			s3a, filer := newReassignCopyServer(t, data, c.srcStatus, first, second)
			if _, err := s3a.copySingleChunk(plain, "/buckets/b/k"); err == nil {
				t.Fatal("copy succeeded")
			}
			if fids := filer.assigned(); len(fids) != 1 {
				t.Errorf("assigned %v, want one volume", fids)
			}
			if _, deletes := first.got(); len(deletes) != c.deletes {
				t.Errorf("the volume was asked to delete %v, want %d", deletes, c.deletes)
			}
		})
	}
}

// A chunk is offered to copyChunkAssignAttempts volumes at most, and to a
// second one only when the first was overloaded.
func TestCopyChunkReassignsBoundedTimes(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 1000)
	plain := &filer_pb.FileChunk{FileId: "7,01637037d6", Size: uint64(len(data))}
	cases := []struct {
		name   string
		status int
		want   int
	}{
		{"failing volumes", http.StatusInternalServerError, copyChunkAssignAttempts},
		{"overloaded volumes", http.StatusTooManyRequests, 2},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s3a, filer := newReassignCopyServer(t, data, 0, newCopyVolume(t, c.status))
			if _, err := s3a.copySingleChunk(plain, "/buckets/b/k"); err == nil {
				t.Fatal("copy succeeded")
			}
			if fids := filer.assigned(); len(fids) != c.want {
				t.Errorf("assigned %d volumes %v, want %d", len(fids), fids, c.want)
			}
		})
	}
}
