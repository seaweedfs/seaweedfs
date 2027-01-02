package filer

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
)

type testMember struct{ name, content string }

func zipOf(t *testing.T, method uint16, members ...testMember) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, m := range members {
		w, err := zw.CreateHeader(&zip.FileHeader{Name: m.name, Method: method})
		if err == nil {
			_, err = io.WriteString(w, m.content)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readMember(t *testing.T, x *ArchiveIndex, archive []byte, name string, offset, length int64) (string, error) {
	t.Helper()
	m := x.Find(name)
	if m == nil {
		t.Fatalf("no member %q", name)
	}
	if length < 0 {
		length = m.Size
	}
	section := func(offset, size int64) io.Reader {
		return io.NewSectionReader(bytes.NewReader(archive), offset, size)
	}
	r, err := x.Open(context.Background(), m, section, offset, length)
	if err != nil {
		return "", err
	}
	data, err := io.ReadAll(r)
	return string(data), err
}

func indexOf(t *testing.T, format ArchiveFormat, archive []byte) *ArchiveIndex {
	t.Helper()
	x, err := NewArchiveIndex(context.Background(), format, bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		t.Fatal(err)
	}
	return x
}

var archiveTestMembers = []testMember{
	{"z.txt", "first"},
	{"dir/", ""},
	{"dir/b.bin", strings.Repeat("0123456789", 20000)},
	{"empty", ""},
	{"../escape", "x"},
	{"/absolute", "x"},
	{"z.txt", "second"},
}

func checkArchiveMembers(t *testing.T, x *ArchiveIndex, archive []byte) {
	t.Helper()
	var names []string
	for _, m := range x.Members {
		names = append(names, m.Name)
	}
	if got := strings.Join(names, " "); got != "dir/b.bin empty z.txt" {
		t.Fatalf("members = %q", got)
	}
	big := archiveTestMembers[2].content
	for _, tc := range []struct {
		name           string
		offset, length int64
		want           string
	}{
		{"z.txt", 0, -1, "second"}, // the last of two
		{"empty", 0, -1, ""},
		{"dir/b.bin", 0, -1, big},
		{"dir/b.bin", 123457, 11, big[123457 : 123457+11]},
		{"dir/b.bin", int64(len(big)) - 3, 3, "789"},
	} {
		got, err := readMember(t, x, archive, tc.name, tc.offset, tc.length)
		if err != nil || got != tc.want {
			t.Fatalf("%s [%d,+%d]: %d bytes, err %v; want %d bytes", tc.name, tc.offset, tc.length, len(got), err, len(tc.want))
		}
	}
	if x.Find("dir") != nil || x.Find("escape") != nil {
		t.Fatal("a directory or an unsafe name was found")
	}
}

func TestArchiveIndexZip(t *testing.T) {
	for _, method := range []uint16{zip.Store, zip.Deflate} {
		archive := zipOf(t, method, archiveTestMembers...)
		checkArchiveMembers(t, indexOf(t, ArchiveZip, archive), archive)
	}
}

func TestArchiveIndexZipDamagedMember(t *testing.T) {
	archive := zipOf(t, zip.Store, testMember{"a", "hello world"})
	archive[bytes.Index(archive, []byte("hello"))] = 'j'
	x := indexOf(t, ArchiveZip, archive)
	if got, err := readMember(t, x, archive, "a", 0, -1); !errors.Is(err, zip.ErrChecksum) || got != "" {
		t.Fatalf("got %q, %v; want a checksum error and no data", got, err)
	}
}

func TestArchiveIndexZipUnsupportedMember(t *testing.T) {
	archive := zipOf(t, zip.Store, testMember{"a", "hello"}, testMember{"empty", ""})
	for name, change := range map[string]func(m *ArchiveMember){
		"encrypted": func(m *ArchiveMember) { m.flags |= 1 },
		"method":    func(m *ArchiveMember) { m.method = 93 },
	} {
		x := indexOf(t, ArchiveZip, archive)
		for _, m := range x.Members {
			change(m)
			if _, err := readMember(t, x, archive, m.Name, 0, -1); !errors.Is(err, ErrArchiveMemberUnsupported) {
				t.Errorf("%s %s: err = %v", name, m.Name, err)
			}
		}
	}
}

type failingReaderAt struct{}

func (failingReaderAt) ReadAt([]byte, int64) (int, error) { return 0, errors.New("volume down") }

// A damaged archive stays damaged; a failed read says nothing about it.
func TestArchiveIndexErrors(t *testing.T) {
	junk := []byte(strings.Repeat("not an archive ", 100))
	if _, err := NewArchiveIndex(context.Background(), ArchiveZip, bytes.NewReader(junk), int64(len(junk))); !errors.Is(err, ErrBadArchive) {
		t.Fatalf("err = %v, want ErrBadArchive", err)
	}
	if _, err := NewArchiveIndex(context.Background(), ArchiveZip, failingReaderAt{}, 1000); err == nil || errors.Is(err, ErrBadArchive) {
		t.Fatalf("err = %v, want the read error", err)
	}
}

func TestArchiveFormatOf(t *testing.T) {
	for name, want := range map[string]ArchiveFormat{
		"a.zip": ArchiveZip, "A.ZIP": ArchiveZip, ".zip": ArchiveNone, "zip": ArchiveNone, "a.zipx": ArchiveNone,
		"a.zip.gz": ArchiveNone, "a.tar": ArchiveNone,
	} {
		if got := ArchiveFormatOf(name); got != want {
			t.Errorf("ArchiveFormatOf(%q) = %d, want %d", name, got, want)
		}
	}
}

func TestArchiveIndexInvalidRange(t *testing.T) {
	archive := zipOf(t, zip.Store, testMember{"a", "hello"})
	x := indexOf(t, ArchiveZip, archive)
	for _, span := range [][2]int64{{-1, 1}, {0, -1}, {4, 2}, {6, 0}, {1, 1<<63 - 1}} {
		_, err := x.Open(context.Background(), x.Find("a"), func(offset, size int64) io.Reader {
			t.Errorf("invalid range %v requested a section", span)
			return nil
		}, span[0], span[1])
		if err == nil {
			t.Errorf("accepted invalid range %v", span)
		}
	}
}

func TestArchiveIndexCompressedSizeOutsideArchive(t *testing.T) {
	archive := zipOf(t, zip.Deflate, testMember{"a", "hello"})
	x := indexOf(t, ArchiveZip, archive)
	for _, size := range []uint64{uint64(len(archive)), 1<<64 - 1} {
		x.Find("a").compressed = size
		if _, err := readMember(t, x, archive, "a", 0, -1); !errors.Is(err, ErrBadArchive) {
			t.Errorf("compressed size %d: got %v, want ErrBadArchive", size, err)
		}
	}
}

// The index must not keep what it leaves out: its size would not count it.
func TestArchiveIndexDropsSkippedEntries(t *testing.T) {
	members := []testMember{{"a", "hello"}}
	for i := range 20000 {
		members = append(members, testMember{fmt.Sprintf("%s%d/", strings.Repeat("d", 300), i), ""})
	}
	archive := zipOf(t, zip.Store, members...)
	heap := func() int64 {
		var stats runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	before := heap()
	x := indexOf(t, ArchiveZip, archive)
	kept := heap() - before
	if len(x.Members) != 1 || kept > x.MemoryBytes()+4<<20 {
		t.Errorf("%d members keep %d bytes, counted as %d", len(x.Members), kept, x.MemoryBytes())
	}
	runtime.KeepAlive(archive)
	runtime.KeepAlive(members)
}

// The directory is read here, not by archive/zip, and has to say the same.
func TestZipDirectoryMatchesArchiveZip(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for i := range 70000 { // more than 16 bits count, so with a zip64 record
		header := &zip.FileHeader{Name: fmt.Sprintf("d%d/%d", i%7, i), Method: zip.Deflate, Comment: strings.Repeat("c", i%5), Extra: make([]byte, 4*(i%3))}
		if i%100 == 0 {
			header.SetMode(os.ModeSymlink)
		}
		w, err := zw.CreateRaw(header)
		if i == 9 {
			w, err = zw.CreateRaw(&zip.FileHeader{Name: "zip64", CompressedSize64: 5 << 30, UncompressedSize64: 5 << 30})
		}
		if err != nil || w == nil {
			t.Fatal(err)
		}
	}
	if err := zw.SetComment("a comment"); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	many := buf.Bytes()
	few := zipOf(t, zip.Deflate, archiveTestMembers...)
	for name, archive := range map[string][]byte{
		"few": few, "none": zipOf(t, zip.Store), "many": many,
		"behind other data": append([]byte("#!/bin/sh\n"), few...),
	} {
		checkZipDirectory(t, name, archive)
	}
}

func TestZipDirectoryWithSeveralZip64Fields(t *testing.T) {
	plain := zipOf(t, zip.Store, testMember{name: "a", content: "hello"})
	entry := bytes.Index(plain, binary.LittleEndian.AppendUint32(nil, zipEntrySignature))
	end := len(plain) - zipEndLen
	field := func(values ...uint64) []byte {
		b := binary.LittleEndian.AppendUint16(nil, zip64ExtraID)
		b = binary.LittleEndian.AppendUint16(b, uint16(8*len(values)))
		for _, v := range values {
			b = binary.LittleEndian.AppendUint64(b, v)
		}
		return b
	}
	for name, tc := range map[string]struct {
		wide   []int // the values of the entry that do not fit
		fields [][]byte
	}{
		"offset, then none":    {[]int{42}, [][]byte{field(0), field()}},
		"two offsets":          {[]int{42}, [][]byte{field(0), field(1)}},
		"sizes twice":          {[]int{24, 20}, [][]byte{field(1, 1), field(5, 5)}},
		"sizes and the offset": {[]int{24, 20, 42}, [][]byte{field(1, 1, 0), field(5, 5)}},
	} {
		extra := slices.Concat(tc.fields...)
		archive := slices.Concat(plain[:end], extra, plain[end:])
		for _, at := range tc.wide {
			binary.LittleEndian.PutUint32(archive[entry+at:], math.MaxUint32)
		}
		binary.LittleEndian.PutUint16(archive[entry+30:], uint16(len(extra)))
		binary.LittleEndian.PutUint32(archive[end+len(extra)+12:], uint32(end+len(extra)-entry))
		checkZipDirectory(t, name, archive)
	}
}

func checkZipDirectory(t *testing.T, name string, archive []byte) {
	t.Helper()
	zr, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	members, err := readZipDirectory(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	for _, f := range zr.File {
		clean, ok := SanitizeZipMemberName(f)
		if !ok || f.FileInfo().IsDir() || f.UncompressedSize64 > uint64(ZipExtractMaxBytes) {
			continue
		}
		if len(members) == 0 {
			t.Fatalf("%s: %s is missing", name, f.Name)
		}
		m := members[0]
		members = members[1:]
		if m.Name != clean || uint64(m.Size) != f.UncompressedSize64 || m.compressed != f.CompressedSize64 || m.crc32 != f.CRC32 || m.method != f.Method || m.flags != f.Flags {
			t.Fatalf("%s: %+v, want %+v", name, m, f.FileHeader)
		}
		want, wantErr := f.DataOffset()
		got, err := m.zipDataOffset(context.Background(), func(offset, size int64) io.Reader {
			return io.NewSectionReader(bytes.NewReader(archive), offset, size)
		}, int64(len(archive)))
		if got != want || (err == nil) != (wantErr == nil) {
			t.Fatalf("%s: data of %s at %d, %v; want %d, %v", name, m.Name, got, err, want, wantErr)
		}
	}
	if len(members) != 0 {
		t.Fatalf("%s: %d members too many", name, len(members))
	}
}

// An archive that has or claims too many members must not cost the memory of
// them.
func TestArchiveIndexTooManyMembers(t *testing.T) {
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for range 400000 {
		if _, err := zw.CreateRaw(&zip.FileHeader{Name: "a"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	has := buf.Bytes()
	claimsFewer := bytes.Clone(has)
	end := bytes.LastIndex(claimsFewer, []byte("PK\x06\x06"))
	binary.LittleEndian.PutUint64(claimsFewer[end+32:], 400000&0xffff)
	claimsMore := bytes.Clone(has)
	binary.LittleEndian.PutUint64(claimsMore[end+32:], uint64(len(has)/31))

	// These two name another directory, one that archive/zip does not take.
	entry := make([]byte, zipEntryLen)
	binary.LittleEndian.PutUint32(entry, zipEntrySignature)
	zipEnd := func(records uint16, length, offset int) []byte {
		b := binary.LittleEndian.AppendUint32(nil, zipEndSignature)
		b = binary.LittleEndian.AppendUint32(b, 0) // disks
		b = binary.LittleEndian.AppendUint16(b, records)
		b = binary.LittleEndian.AppendUint16(b, records)
		b = binary.LittleEndian.AppendUint32(b, uint32(length))
		b = binary.LittleEndian.AppendUint32(b, uint32(offset))
		return append(b, 0, 0)
	}
	directory := bytes.Repeat(entry, 6<<16+math.MaxUint16)
	zip64 := make([]byte, zip64EndLen+zip64LocatorLen)
	binary.LittleEndian.PutUint32(zip64, zip64EndSignature)
	binary.LittleEndian.PutUint64(zip64[48:], uint64(len(directory)))
	locator := zip64[zip64EndLen:]
	binary.LittleEndian.PutUint32(locator, zip64LocatorSignature)
	binary.LittleEndian.PutUint64(locator[8:], uint64(len(directory)))
	binary.LittleEndian.PutUint32(locator[16:], 2)
	// The directory is where its length says, counted from the end record.
	severalDisks := slices.Concat(directory, zip64, zipEnd(math.MaxUint16, len(directory)+len(zip64), 0))

	directory = bytes.Repeat(entry, 6<<16+1)
	damaged := bytes.Clone(entry)
	binary.LittleEndian.PutUint32(damaged[20:], math.MaxUint32)
	damaged[30] = 4 // an extra field for the size that is empty
	damaged = append(damaged, zip64ExtraID, 0, 0, 0)
	damaged = append(damaged, "no entry"...)
	damagedEntry := slices.Concat(damaged, directory, zipEnd(1, len(directory), 0))

	for name, archive := range map[string][]byte{"has": has, "claims fewer": claimsFewer, "claims more": claimsMore, "several disks": severalDisks, "damaged entry": damagedEntry} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := NewArchiveIndex(context.Background(), ArchiveZip, bytes.NewReader(archive), int64(len(archive)))
		_, openErr := OpenZip(bytes.NewReader(archive), int64(len(archive)))
		runtime.ReadMemStats(&after)
		if !errors.Is(err, ErrBadArchive) || openErr == nil {
			t.Errorf("%s: err = %v, %v", name, err, openErr)
		}
		if used := after.TotalAlloc - before.TotalAlloc; used > 40<<20 {
			t.Errorf("%s: allocated %d bytes", name, used)
		}
	}
}

func TestArchiveIndexOpenStopsWithRequest(t *testing.T) {
	archive := zipOf(t, zip.Store, testMember{"a", "hello"})
	x := indexOf(t, ArchiveZip, archive)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := x.Open(ctx, x.Find("a"), func(offset, size int64) io.Reader {
		return io.NewSectionReader(bytes.NewReader(archive), offset, size)
	}, 0, 5)
	if err != context.Canceled {
		t.Errorf("err = %v", err)
	}
}
