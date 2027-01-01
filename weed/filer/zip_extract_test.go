package filer

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func zipFile(t *testing.T, name string, mode os.FileMode) *zip.File {
	t.Helper()
	h := &zip.FileHeader{Name: name, Method: zip.Store, Modified: time.Unix(1700000000, 0)}
	h.SetMode(mode)
	return &zip.File{FileHeader: *h}
}

func TestSanitizeZipMemberName(t *testing.T) {
	tests := []struct {
		name string
		mode os.FileMode
		want string
		ok   bool
	}{
		{"a.png", 0644, "a.png", true},
		{"dir/b.txt", 0644, "dir/b.txt", true},
		{"dir\\b.txt", 0644, "dir/b.txt", true},
		{"dir/", os.ModeDir | 0755, "dir", true},
		{"../escape.txt", 0644, "", false},
		{"a/../b.txt", 0644, "", false},
		{"./dot.txt", 0644, "", false},
		{"/abs.txt", 0644, "", false},
		{"a//b.txt", 0644, "", false},
		{"", 0644, "", false},
		{"link.txt", os.ModeSymlink | 0777, "", false},
		{"dev", os.ModeDevice | 0666, "", false},
	}
	for _, tt := range tests {
		got, ok := SanitizeZipMemberName(zipFile(t, tt.name, tt.mode))
		if ok != tt.ok || got != tt.want {
			t.Errorf("SanitizeZipMemberName(%q, %v) = (%q, %v), want (%q, %v)", tt.name, tt.mode, got, ok, tt.want, tt.ok)
		}
	}
}

// smallZipSpoolLimit drops the in-memory spool threshold to 1 KiB for the
// duration of a test. Crossing the real 32 MiB threshold needs buffers that
// are too large for the 32-bit test binary's address space.
func smallZipSpoolLimit(t *testing.T) {
	t.Helper()
	old := zipSpoolMemoryLimit
	zipSpoolMemoryLimit = 1024
	t.Cleanup(func() { zipSpoolMemoryLimit = old })
}

func TestSpoolZipReaderMemory(t *testing.T) {
	data := []byte(strings.Repeat("x", 1024))
	ra, n, cleanup, err := SpoolZipReader(bytes.NewReader(data), 0)
	if err != nil {
		t.Fatalf("spool: %v", err)
	}
	defer cleanup()
	if n != int64(len(data)) {
		t.Fatalf("size = %d, want %d", n, len(data))
	}
	if _, isFile := ra.(*os.File); isFile {
		t.Fatal("small archive should spool to memory")
	}
	buf := make([]byte, 4)
	if _, err := ra.ReadAt(buf, 0); err != nil || string(buf) != "xxxx" {
		t.Fatalf("ReadAt = %q, %v", buf, err)
	}
}

func TestSpoolZipReaderTempFile(t *testing.T) {
	smallZipSpoolLimit(t)
	data := bytes.Repeat([]byte("y"), int(zipSpoolMemoryLimit)+1)
	ra, n, cleanup, err := SpoolZipReader(bytes.NewReader(data), 0)
	if err != nil {
		t.Fatalf("spool: %v", err)
	}
	f, isFile := ra.(*os.File)
	if !isFile {
		cleanup()
		t.Fatal("large archive should spool to a temp file")
	}
	name := f.Name()
	cleanup()
	if _, err := os.Stat(name); !os.IsNotExist(err) {
		t.Fatalf("temp file %s still exists after cleanup: %v", name, err)
	}
	if n != int64(len(data)) {
		t.Fatalf("size = %d, want %d", n, len(data))
	}
}

func TestSpoolZipReaderLimit(t *testing.T) {
	smallZipSpoolLimit(t)
	data := []byte(strings.Repeat("x", 2048))
	if _, _, _, err := SpoolZipReader(bytes.NewReader(data), 1024); err == nil {
		t.Fatal("expected limit error for in-memory archive")
	}
	if _, _, cleanup, err := SpoolZipReader(bytes.NewReader(bytes.Repeat([]byte("y"), int(zipSpoolMemoryLimit)+1024)), zipSpoolMemoryLimit+512); err == nil {
		t.Fatal("expected limit error for spooled archive")
	} else {
		cleanup()
	}
}

func TestCheckZipLimits(t *testing.T) {
	over := &zip.Reader{File: make([]*zip.File, ZipExtractMaxMembers+1)}
	for i := range over.File {
		over.File[i] = &zip.File{}
	}
	if err := CheckZipLimits(over, 0); err == nil {
		t.Fatal("expected member count limit error")
	}

	big := &zip.Reader{File: []*zip.File{{}}}
	big.File[0].UncompressedSize64 = uint64(ZipExtractMaxBytes) + 1
	if err := CheckZipLimits(big, 0); err == nil {
		t.Fatal("expected total size limit error")
	}

	overflow := &zip.Reader{File: []*zip.File{{}, {}}}
	overflow.File[0].UncompressedSize64 = math.MaxUint64
	overflow.File[1].UncompressedSize64 = math.MaxUint64
	if err := CheckZipLimits(overflow, 0); err == nil {
		t.Fatal("expected total size overflow error")
	}

	ok := &zip.Reader{File: []*zip.File{{}, {}}}
	ok.File[0].CompressedSize64 = 40
	ok.File[1].CompressedSize64 = 60
	if err := CheckZipLimits(ok, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := CheckZipLimits(ok, 99); err == nil {
		t.Fatal("expected an error for members larger than the archive")
	}
}

// A directory of few members can be large too. What is read after it is not
// counted.
func TestOpenZipLimitsTheDirectory(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for range archiveMaxDirectoryBytes/math.MaxUint16 + 2 {
		if _, err := zw.CreateRaw(&zip.FileHeader{Name: "a", Comment: strings.Repeat("c", math.MaxUint16)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenZip(bytes.NewReader(buf.Bytes()), int64(buf.Len())); err == nil {
		t.Error("opened a zip with a large directory")
	}

	content := make([]byte, archiveMaxDirectoryBytes+1)
	archive := zipOf(t, zip.Store, testMember{"large", string(content)})
	zr, err := OpenZip(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		t.Fatal(err)
	}
	member, err := zr.File[0].Open()
	if err != nil {
		t.Fatal(err)
	}
	if n, err := io.Copy(io.Discard, member); err != nil || n != int64(len(content)) {
		t.Errorf("read %d bytes of %d: %v", n, len(content), err)
	}
}

// Members that share their data would be read from it again and again.
func TestOpenZipRefusesMembersOnTheSameData(t *testing.T) {
	content := make([]byte, 1<<20)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}
	archive := zipOf(t, zip.Store, testMember{"a", string(content)})
	_, start, _, err := findZipDirectory(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		t.Fatal(err)
	}
	for copies := 1; copies <= 2; copies++ {
		end := int64(len(archive)) - zipEndLen
		repeated := slices.Concat(archive[:start], bytes.Repeat(archive[start:end], copies), archive[end:])
		record := repeated[len(repeated)-zipEndLen:]
		binary.LittleEndian.PutUint16(record[8:], uint16(copies))
		binary.LittleEndian.PutUint16(record[10:], uint16(copies))
		binary.LittleEndian.PutUint32(record[12:], uint32(int64(copies)*(end-start)))
		zr, err := OpenZip(bytes.NewReader(repeated), int64(len(repeated)))
		if copies == 1 && (err != nil || len(zr.File) != 1) {
			t.Errorf("a member of its own: %v", err)
		}
		if copies > 1 && err == nil {
			t.Errorf("opened a zip with %d members on the same data", len(zr.File))
		}
	}
}

func TestSpoolZipReaderRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, _ := zw.Create("a/b.txt")
	w.Write([]byte("hello"))
	zw.Close()

	ra, n, cleanup, err := SpoolZipReader(bytes.NewReader(buf.Bytes()), 0)
	if err != nil {
		t.Fatalf("spool: %v", err)
	}
	defer cleanup()
	zr, err := OpenZip(ra, n)
	if err != nil {
		t.Fatalf("open zip: %v", err)
	}
	rc, err := zr.File[0].Open()
	if err != nil {
		t.Fatalf("open member: %v", err)
	}
	defer rc.Close()
	data, _ := io.ReadAll(rc)
	if string(data) != "hello" {
		t.Fatalf("member content = %q", data)
	}
}

func TestCheckTarLimitsMemberCount(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for i := 0; i <= ZipExtractMaxMembers; i++ {
		if err := tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeReg, Format: tar.FormatUSTAR}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CheckTarLimits(context.Background(), &buf); err == nil || !strings.Contains(err.Error(), "members") {
		t.Fatalf("CheckTarLimits = %v, want the member cap", err)
	}
}

// The holes of a sparse member are not read from the archive.
func TestCheckTarLimitsStopsInsideAMember(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := tw.WriteHeader(&tar.Header{Name: "f", Typeflag: tar.TypeReg, Size: 1}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := CheckTarLimits(ctx, &buf); err != context.Canceled {
		t.Fatalf("CheckTarLimits = %v, want %v", err, context.Canceled)
	}
}

// The size of a member does not count its extension records, and a directory
// has no data for the size it declares.
func TestCheckTarLimitsCountsExtensionRecords(t *testing.T) {
	limit := tarMaxOverheadBytes
	t.Cleanup(func() { tarMaxOverheadBytes = limit })

	archive := func(dirSize int64, size, count int) []byte {
		var buf bytes.Buffer
		if dirSize > 0 {
			header := tarHeaderWithSize(t, tar.TypeDir, "d/", dirSize)
			buf.Write(header)
		}
		tw := tar.NewWriter(&buf)
		for range count {
			header := &tar.Header{Name: "f", Typeflag: tar.TypeReg, Size: int64(size), Format: tar.FormatPAX,
				PAXRecords: map[string]string{"comment": strings.Repeat("x", 200<<10)}}
			if err := tw.WriteHeader(header); err != nil {
				t.Fatal(err)
			}
			if _, err := tw.Write(make([]byte, size)); err != nil {
				t.Fatal(err)
			}
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	data := archive(0, 3<<20, 1)
	for _, tt := range []struct {
		name    string
		archive []byte
		limit   int64
		ok      bool
	}{
		{"data", data, 1 << 20, true},
		{"overhead at the limit", data, int64(len(data)) - 3<<20, true},
		{"overhead past the limit", data, int64(len(data)) - 3<<20 - 1, false},
		{"records", archive(0, 0, 10), 1 << 20, false},
		{"records behind a directory", archive(1<<30, 0, 10), 1 << 20, false},
	} {
		tarMaxOverheadBytes = tt.limit
		if err := CheckTarLimits(context.Background(), bytes.NewReader(tt.archive)); (err == nil) != tt.ok {
			t.Errorf("%s: CheckTarLimits = %v", tt.name, err)
		}
	}

	// The search for the first member stops at the limit too.
	tarMaxOverheadBytes = 100 << 10
	if IsTarArchive(context.Background(), bytes.NewReader(data), int64(len(data))) {
		t.Error("IsTarArchive read past the limit")
	}
}

// tarHeaderWithSize returns a header block that declares size, which the
// writer refuses for a directory.
func tarHeaderWithSize(t *testing.T, typeflag byte, name string, size int64) []byte {
	block := make([]byte, 512)
	copy(block, name)
	copy(block[100:], "0000755\x000000000\x000000000\x00")
	copy(block[124:], fmt.Sprintf("%011o\x00%011o\x00", size, 0))
	copy(block[148:], "        ")
	block[156] = typeflag
	copy(block[257:], "ustar\x0000")
	sum := 0
	for _, b := range block {
		sum += int(b)
	}
	copy(block[148:], fmt.Sprintf("%06o\x00 ", sum))
	header, err := tar.NewReader(bytes.NewReader(block)).Next()
	if err != nil || header.Size != size {
		t.Fatalf("header %+v, %v", header, err)
	}
	return block
}

func TestIsTarArchive(t *testing.T) {
	var zipped bytes.Buffer
	zw := zip.NewWriter(&zipped)
	if _, err := zw.Create("a"); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		archive []byte
		want    bool
	}{
		"empty body":           {nil, false},
		"empty tar":            {make([]byte, 1024), true},
		"zip":                  {zipped.Bytes(), false},
		"zip behind zeros":     {append(make([]byte, 1024), zipped.Bytes()...), false},
		"damaged zip":          {append(make([]byte, 1024), zipped.Bytes()[zipped.Len()-zipEndLen:]...), false},
		"something else":       {bytes.Repeat([]byte("text"), 500), false},
		"gzip, tar or nothing": {[]byte{0x1f, 0x8b, 8, 0}, true},
	} {
		if got := IsTarArchive(context.Background(), bytes.NewReader(tt.archive), int64(len(tt.archive))); got != tt.want {
			t.Errorf("%s: IsTarArchive = %v, want %v", name, got, tt.want)
		}
	}
}

func TestZipExtractUploadCharge(t *testing.T) {
	const chunk, spool = 4 << 20, 32 << 20
	for _, tc := range []struct{ declared, limit, want int64 }{
		{0, 0, chunk},
		{100, 1 << 30, 100 + chunk},
		{12 << 20, 1 << 30, 24 << 20},
		{1 << 40, 1 << 30, spool + 4*chunk},
		{-1, 1 << 30, spool + chunk},
		{100, 4 << 20, 2 << 20},
		{100, 1, 1},
	} {
		if got := ZipExtractUploadCharge(tc.declared, chunk, tc.limit); got != tc.want {
			t.Errorf("ZipExtractUploadCharge(%d, %d, %d) = %d, want %d", tc.declared, chunk, tc.limit, got, tc.want)
		}
	}
}

// A spool in memory takes its size of the charge, one in a temp file nothing,
// whatever length the request declared.
func TestWithZipMemberCharge(t *testing.T) {
	const chunk, spool = 4 << 20, 32 << 20
	for _, tc := range []struct {
		name           string
		declared, size int64
		limit          int64
		wantBuffers    int
	}{
		{"small", 1000, 1000, 1 << 30, 1},
		{"in memory", 24 << 20, 24 << 20, 1 << 30, 4},
		{"in memory, capped charge", 24 << 20, 24 << 20, 64 << 20, 2},
		{"in a temp file", 1 << 30, 1 << 30, 1 << 30, 4},
		{"in a temp file, capped charge", 1 << 30, 1 << 30, 64 << 20, 4},
		{"in memory, in a longer body", spool + 1000, spool - 1000, 64 << 20, 1},
		{"unknown length, in memory", -1, spool, 1 << 30, 1},
		{"unknown length, in a temp file", -1, 1 << 30, 1 << 30, 4},
	} {
		ctx := util.WithUploadCharge(context.Background(), ZipExtractUploadCharge(tc.declared, chunk, tc.limit))
		if got := util.ChunkBuffers(WithZipMemberCharge(ctx, tc.size), chunk); got != tc.wantBuffers {
			t.Errorf("%s: %d chunk buffers, want %d", tc.name, got, tc.wantBuffers)
		}
	}
	if got := util.ChunkBuffers(WithZipMemberCharge(context.Background(), 1000), chunk); got != util.MaxChunkBuffers {
		t.Errorf("without a budget: %d chunk buffers, want %d", got, util.MaxChunkBuffers)
	}
}
