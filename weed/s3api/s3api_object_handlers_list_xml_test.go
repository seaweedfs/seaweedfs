package s3api

import (
	"encoding/xml"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// Without metadata the elements of a listed object are written directly, and they
// are the ones that encoding/xml writes. It writes them if there is metadata, and
// nothing for metadata without a field.
func TestListEntryElementsAreThoseOfEncodingXML(t *testing.T) {
	modified := time.Date(2026, 3, 4, 5, 6, 7, 80_000_000, time.UTC)
	owner := &CanonicalUser{ID: "1234", DisplayName: "someone"}
	entries := map[string]ListEntry{
		"object":              {Key: "a/b.txt", LastModified: modified, ETag: `"0123456789abcdef"`, Size: 5 << 40, StorageClass: "STANDARD"},
		"with its owner":      {Key: "a/b.txt", LastModified: modified, ETag: `"0123456789abcdef"`, Owner: owner, StorageClass: "GLACIER"},
		"owner without name":  {Key: "a/b.txt", LastModified: modified, Owner: &CanonicalUser{ID: "1234"}, StorageClass: "STANDARD"},
		"owner without ID":    {Key: "a/b.txt", LastModified: modified, Owner: &CanonicalUser{}, StorageClass: "STANDARD"},
		"nothing set":         {},
		"another time zone":   {Key: "a", LastModified: modified.In(time.FixedZone("", 8*3600))},
		"before 1970":         {Key: "a", LastModified: time.Unix(-1, 0)},
		"negative size":       {Key: "a", Size: -1},
		"markup":              {Key: `<a href="x">&amp;'</a>]]>`, ETag: `"<&>"`, Owner: &CanonicalUser{ID: "<", DisplayName: "&"}, StorageClass: "<x/>"},
		"white space":         {Key: " a\tb\nc\r\nd ", LastModified: modified},
		"other alphabets":     {Key: "目录/文件 é \U0001f600", LastModified: modified},
		"not allowed in XML":  {Key: "a\x00b\x01c\x7f\ufffe", LastModified: modified},
		"not UTF-8":           {Key: "a\xffb\xc3", LastModified: modified},
		"the replacement one": {Key: "a\ufffdb", LastModified: modified},
	}
	for name, entry := range entries {
		t.Run(name, func(t *testing.T) {
			reflected := entry
			reflected.UserMetadata = &ListUserMetadata{}
			want := s3err.EncodeXMLResponse(ListBucketResultV2{Name: "b", Contents: []ListEntry{reflected, reflected}})
			got := s3err.EncodeXMLResponse(ListBucketResultV2{Name: "b", Contents: []ListEntry{entry, entry}})
			require.Contains(t, string(want), "</Contents><Contents>")
			require.Equal(t, string(want), string(got))
			require.NoError(t, xml.Unmarshal(got, &ListBucketResultV2{}))
		})
	}
}

// listedEntry is an entry as the filer lists it for an object that was put.
func listedEntry(name string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			FileSize: 4096, Mtime: 1767000000, MtimeNs: 123456789, Crtime: 1767000000, CrtimeNs: 123456789,
			FileMode: 0o660, Uid: 1000, Gid: 1000, Mime: "application/octet-stream", Md5: make([]byte, 16), Inode: 1 << 60,
		},
		Extended: map[string][]byte{
			s3_constants.ExtETagKey:                 []byte("0123456789abcdef0123456789abcdef"),
			s3_constants.ExtAmzOwnerKey:             []byte("0123456789abcdef0123456789abcdef"),
			s3_constants.AmzStorageClass:            []byte("STANDARD"),
			s3_constants.AmzUserMetaPrefix + "Team": []byte("storage"),
		},
	}
}

// The limits of a read-ahead are for the bytes of the messages.
func TestListedSizeIsAboutTheSizeOfTheMessage(t *testing.T) {
	bare := listedEntry("bare.txt")
	bare.Extended = nil
	inline := listedEntry("inline.txt")
	inline.Content = make([]byte, 100_000)
	tagged := listedEntry("tagged.txt")
	for i := range 50 {
		tagged.Extended[fmt.Sprintf("%s%d", s3_constants.AmzUserMetaPrefix, i)] = []byte(strings.Repeat("v", i))
	}
	chunked := listedEntry("chunked.bin")
	for i := range 1000 {
		chunked.Chunks = append(chunked.Chunks, &filer_pb.FileChunk{
			Fid: &filer_pb.FileId{VolumeId: 1234, FileKey: 1 << 40, Cookie: 1 << 31}, Offset: int64(i) << 22, Size: 1 << 22,
			ModifiedTsNs: 1767000000123456789, ETag: "MDEyMzQ1Njc4OWFiY2RlZg==",
		})
	}
	longType := listedEntry("long content type")
	longType.Attributes.Mime = strings.Repeat("t", 100_000)
	link := &filer_pb.Entry{Name: "link", Attributes: &filer_pb.FuseAttributes{Mtime: 1767000000, SymlinkTarget: strings.Repeat("../", 1000)}}
	directory := &filer_pb.Entry{Name: "directory", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1767000000, FileMode: 0o770}}
	for _, entry := range []*filer_pb.Entry{listedEntry("a/b.txt"), bare, inline, tagged, chunked, longType, link, directory, listedEntry(strings.Repeat("k", 1000))} {
		size := proto.Size(entry)
		assert.InDelta(t, size, listedSize(entry), max(80, float64(size)/3), entry.Name[:min(20, len(entry.Name))])
	}
}

func BenchmarkListedSize(b *testing.B) {
	entry := listedEntry("k/0001234")
	b.ReportAllocs()
	for b.Loop() {
		listedSize(entry)
	}
}

func BenchmarkEncodeListing(b *testing.B) {
	response := ListBucketResultV2{Name: "b", MaxKeys: 1000, KeyCount: 1000}
	for i := range 1000 {
		response.Contents = append(response.Contents, ListEntry{
			Key: fmt.Sprintf("k/%07d", i), LastModified: time.Unix(1767000000, 0).UTC(), ETag: `"0123456789abcdef0123456789abcdef"`, Size: 4096, StorageClass: "STANDARD",
		})
	}
	b.ReportAllocs()
	for b.Loop() {
		b.SetBytes(int64(len(s3err.EncodeXMLResponse(response))))
	}
}
