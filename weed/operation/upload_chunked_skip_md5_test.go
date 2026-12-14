package operation

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"math/rand"
	"runtime"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// teeSpyReader notes whether it is read through an io.TeeReader, which is how
// uploadReaderInChunks feeds the body to the content digest.
type teeSpyReader struct {
	io.Reader
	teed bool
}

func (r *teeSpyReader) Read(p []byte) (int, error) {
	pcs := make([]uintptr, 16)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for {
		frame, more := frames.Next()
		if frame.Function == "io.(*teeReader).Read" {
			r.teed = true
		}
		if !more {
			break
		}
	}
	return r.Reader.Read(p)
}

// TestUploadReaderInChunksSkipMd5Hash checks that SkipMd5Hash leaves the body
// unhashed and Md5Hash nil without changing the chunks, their digests or the
// sizes, and that the content digest is still computed without it.
func TestUploadReaderInChunksSkipMd5Hash(t *testing.T) {
	const chunkSize = 64 * 1024
	payload := make([]byte, 3*chunkSize+1234)
	rand.New(rand.NewSource(1)).Read(payload)

	for _, c := range []struct {
		name       string
		payload    []byte
		saveInline bool
		wantChunks int
	}{
		{"chunked", payload, false, 4},
		{"inline", payload[:1234], true, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			upload := func(skip bool) (*ChunkedUploadResult, bool) {
				body := &teeSpyReader{Reader: bytes.NewReader(c.payload)}
				result, err := UploadReaderInChunks(context.Background(), body, &ChunkedUploadOption{
					ChunkSize:       chunkSize,
					SmallFileLimit:  chunkSize,
					SaveSmallInline: c.saveInline,
					SkipMd5Hash:     skip,
					AssignFunc: func(context.Context, int, uint64) (*VolumeAssignRequest, *AssignResult, error) {
						return nil, &AssignResult{Fid: "3,01637037d6", Url: "unused"}, nil
					},
					UploadFunc: func(_ context.Context, data []byte, opt *UploadOption) (*UploadResult, error) {
						return &UploadResult{Size: uint32(len(data)), ContentMd5: opt.Md5}, nil
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				return result, body.teed
			}

			hashed, teed := upload(false)
			if !teed {
				t.Fatal("the body was not teed into the content digest by default")
			}
			if hashed.Md5Hash == nil || !bytes.Equal(hashed.Md5Hash.Sum(nil), util.Md5(c.payload)) {
				t.Errorf("default content digest is not the digest of the body")
			}

			skipped, teed := upload(true)
			if teed {
				t.Error("SkipMd5Hash still tees the body into a hash")
			}
			if skipped.Md5Hash != nil {
				t.Error("SkipMd5Hash returned a non-nil Md5Hash")
			}
			if skipped.TotalSize != int64(len(c.payload)) || skipped.TotalSize != hashed.TotalSize {
				t.Errorf("TotalSize %d with SkipMd5Hash, %d without, want %d", skipped.TotalSize, hashed.TotalSize, len(c.payload))
			}
			if !bytes.Equal(skipped.SmallContent, hashed.SmallContent) {
				t.Error("SkipMd5Hash changed the inline content")
			}
			if len(skipped.FileChunks) != c.wantChunks || len(hashed.FileChunks) != c.wantChunks {
				t.Fatalf("%d chunks with SkipMd5Hash, %d without, want %d", len(skipped.FileChunks), len(hashed.FileChunks), c.wantChunks)
			}
			for i, chunk := range skipped.FileChunks {
				want := hashed.FileChunks[i]
				if chunk.FileId != want.FileId || chunk.Offset != want.Offset || chunk.Size != want.Size || chunk.ETag != want.ETag {
					t.Errorf("chunk %d: %s offset %d size %d etag %s with SkipMd5Hash, %s offset %d size %d etag %s without",
						i, chunk.FileId, chunk.Offset, chunk.Size, chunk.ETag, want.FileId, want.Offset, want.Size, want.ETag)
				}
				data := c.payload[chunk.Offset : chunk.Offset+int64(chunk.Size)]
				if wantETag := base64.StdEncoding.EncodeToString(util.Md5(data)); chunk.ETag != wantETag {
					t.Errorf("chunk %d: digest %s, want %s", i, chunk.ETag, wantETag)
				}
			}
		})
	}
}

// BenchmarkUploadReaderInChunksMd5Hash measures a chunked upload with and
// without the content digest; the chunk writes are no-ops.
func BenchmarkUploadReaderInChunksMd5Hash(b *testing.B) {
	const size, chunkSize = 64 << 20, 8 << 20
	payload := make([]byte, size)
	rand.New(rand.NewSource(1)).Read(payload)

	for _, c := range []struct {
		name string
		skip bool
	}{
		{"digest", false},
		{"skip", true},
	} {
		b.Run(c.name, func(b *testing.B) {
			opt := &ChunkedUploadOption{
				ChunkSize:   chunkSize,
				SkipMd5Hash: c.skip,
				AssignFunc: func(context.Context, int, uint64) (*VolumeAssignRequest, *AssignResult, error) {
					return nil, &AssignResult{Fid: "3,01637037d6", Url: "unused"}, nil
				},
				UploadFunc: func(_ context.Context, data []byte, _ *UploadOption) (*UploadResult, error) {
					return &UploadResult{Size: uint32(len(data))}, nil
				},
			}
			prepare := func([]byte, *UploadOption) (*preparedUpload, error) { return nil, nil }
			b.SetBytes(size)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				result, err := uploadReaderInChunks(context.Background(), bytes.NewReader(payload), opt, prepare)
				if err != nil {
					b.Fatal(err)
				}
				if result.TotalSize != size || (result.Md5Hash == nil) != c.skip {
					b.Fatalf("size %d, Md5Hash nil %v", result.TotalSize, result.Md5Hash == nil)
				}
			}
		})
	}
}
