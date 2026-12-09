package weed_server

import (
	"bytes"
	"context"
	"hash"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A truncate or setstat can change an inline file's size without rewriting
// its content. An HTTP append starts at that size: content past it is cut
// off, and a gap after the content reads as zeros.
func TestFilerInlineAppendStartsAtFileSize(t *testing.T) {
	const (
		filePath = "/append.txt"
		limit    = int64(16)
	)
	small := []byte("XY")
	large := bytes.Repeat([]byte("B"), 20)
	for _, tc := range []struct {
		name     string
		size     uint64
		data     []byte
		buffered bool // hand saveMetaData the buffered append directly
		want     string
		inline   bool // the result fits the limit and stays in the entry
		wantErr  bool
		same     bool // too large to read back: the append must leave it as it was
	}{
		{name: "shrunk, small append", size: 3, data: small, want: "hello"[:3] + "XY", inline: true},
		// Fits the limit only from the file's size, not from the content's.
		{name: "shrunk, append up to limit", size: 3, data: large[:12], want: "hello"[:3] + string(large[:12]), inline: true},
		{name: "shrunk, chunked append", size: 3, data: large, want: "hello"[:3] + string(large)},
		{name: "shrunk, empty append", size: 3, data: []byte{}, want: "hello"[:3]},
		{name: "cut to zero, small append", size: 0, data: small, want: "XY", inline: true},
		{name: "grown, small append", size: 9, data: small, want: "hello\x00\x00\x00\x00XY", inline: true},
		{name: "grown, chunked append", size: 9, data: large, want: "hello\x00\x00\x00\x00" + string(large)},
		{name: "grown, empty append", size: 9, data: []byte{}, want: "hello\x00\x00\x00\x00"},
		{name: "grown past limit, empty append", size: 1 << 40, data: []byte{}, same: true},
		{name: "near int64 limit, chunked append", size: math.MaxInt64 - 1, data: large, wantErr: true},
		{name: "size past int64", size: math.MaxInt64 + 1, data: small, wantErr: true},
		{name: "size past int64, buffered append", size: math.MaxInt64 + 1, data: small, buffered: true, wantErr: true},
		// The upload chose inline buffering, but the file is past the limit by
		// the time the entry is built.
		{name: "grown past limit, buffered append", size: 30, data: small, buffered: true, want: "hello" + string(make([]byte, 25)) + "XY"},
		{name: "shrunk, buffered append past limit", size: 3, data: large[:15], buffered: true, want: "hello"[:3] + string(large[:15])},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store := newRenameTestStore()
			f := newRenameTestFiler(t, store)
			// An empty append keeps the MD5 of a file whose content and size differ.
			var storedMd5 []byte
			if len(tc.data) == 0 && !tc.same {
				storedMd5 = util.Md5([]byte(tc.want))
			}
			if err := store.InsertEntry(ctx, &filer.Entry{
				FullPath: util.FullPath(filePath),
				Attr:     filer.Attr{Mtime: time.Unix(1, 0), Crtime: time.Unix(1, 0), Mode: 0640, FileSize: tc.size, Md5: storedMd5},
				Content:  []byte("hello"),
				Extended: s3DigestsForTest(),
			}); err != nil {
				t.Fatalf("insert inline entry: %v", err)
			}
			fs, uploaded := newInlineAppendUploadServer(t, f, limit, 4)
			so := &operation.StorageOption{}
			r := httptest.NewRequest(http.MethodPut, filePath+"?op=append", bytes.NewReader(tc.data))
			r.ContentLength = -1

			fileChunks, chunkOffset, smallContent := []*filer_pb.FileChunk(nil), int64(len(tc.data)), tc.data
			var md5 []byte
			var err error
			if !tc.buffered {
				var md5Hash hash.Hash
				fileChunks, md5Hash, chunkOffset, err, smallContent = fs.uploadRequestToChunks(ctx, httptest.NewRecorder(), r, r.Body, 4, "append.txt", "", -1, so)
				if err == nil {
					md5 = md5Hash.Sum(nil)
				} else if !tc.wantErr {
					t.Fatalf("prepare append: %v", err)
				}
			}
			var result *FilerPostResult
			var cleanup []*filer_pb.FileChunk
			if err == nil {
				result, err, cleanup = fs.saveMetaData(ctx, r, "append.txt", "", so, 4, md5, fileChunks, chunkOffset, smallContent)
			}
			if tc.wantErr {
				if err == nil {
					t.Fatal("append succeeded, want an error")
				}
				if tc.size > math.MaxInt64 && uploaded.count() != 0 {
					t.Fatalf("refused append uploaded %d chunks first", uploaded.count())
				}
				fs.filer.DeleteUncommittedChunks(ctx, cleanup)
				unchanged, findErr := f.FindEntry(ctx, util.FullPath(filePath))
				if findErr != nil || unchanged.FileSize != tc.size || string(unchanged.Content) != "hello" || len(unchanged.Chunks) != 0 {
					t.Fatalf("refused append changed the entry: %v %+v", findErr, unchanged)
				}
				return
			}
			if err != nil {
				t.Fatalf("append: %v", err)
			}
			if len(cleanup) != 0 {
				t.Fatalf("successful append returned %d uncommitted chunks", len(cleanup))
			}

			updated, err := f.FindEntry(ctx, util.FullPath(filePath))
			if err != nil {
				t.Fatalf("find updated entry: %v", err)
			}
			if tc.same {
				if updated.FileSize != tc.size || string(updated.Content) != "hello" || len(updated.Chunks) != 0 {
					t.Fatalf("empty append changed the file: size=%d content=%q chunks=%d", updated.FileSize, updated.Content, len(updated.Chunks))
				}
				return
			}
			if result.Size != int64(len(tc.want)) || updated.FileSize != uint64(len(tc.want)) {
				t.Fatalf("size: result=%d entry=%d, want %d", result.Size, updated.FileSize, len(tc.want))
			}
			if tc.inline && len(updated.Chunks) != 0 {
				t.Fatalf("append within the limit stored %d chunks, want inline content", len(updated.Chunks))
			}
			got := make([]byte, updated.FileSize)
			copy(got, updated.Content)
			var end int64
			for _, chunk := range updated.Chunks {
				// Chunks follow each other: no cut-off bytes are stored under the append.
				if chunk.Offset < end {
					t.Fatalf("chunk %s at %d overlaps the chunk before, which ends at %d", chunk.GetFileIdString(), chunk.Offset, end)
				}
				end = chunk.Offset + int64(chunk.Size)
				data, found := uploaded.get(chunk.GetFileIdString())
				if !found || uint64(len(data)) != chunk.Size {
					t.Fatalf("chunk %s: uploaded %d bytes (found %v), metadata size %d", chunk.GetFileIdString(), len(data), found, chunk.Size)
				}
				copy(got[chunk.Offset:], data)
			}
			if string(got) != tc.want {
				t.Fatalf("file reads %q, want %q", got, tc.want)
			}
			// An append that adds bytes drops the stored S3 digests; an empty one keeps them.
			for _, key := range filer_pb.S3ContentDigestKeys {
				if _, kept := updated.Extended[key]; kept != (len(tc.data) == 0) {
					t.Fatalf("S3 digest %s kept=%v after a %d-byte append", key, kept, len(tc.data))
				}
			}
			if storedMd5 != nil && !bytes.Equal(updated.Md5, storedMd5) {
				t.Fatalf("empty append changed the stored MD5 to %x", updated.Md5)
			}
			if updated.Md5 != nil && !bytes.Equal(updated.Md5, util.Md5(got)) {
				t.Fatalf("stored MD5 %x is not the file's %x", updated.Md5, util.Md5(got))
			}
		})
	}
}

func s3DigestsForTest() map[string][]byte {
	extended := map[string][]byte{}
	for _, key := range filer_pb.S3ContentDigestKeys {
		extended[key] = []byte("stored")
	}
	return extended
}
