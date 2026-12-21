package needle

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// sameAsStoredByReadData is the comparison a write of an existing file id
// made before CompareStored: the whole record through ReadData.
func sameAsStoredByReadData(n *Needle, r backend.BackendStorageFile, offset int64, size Size, version Version) bool {
	old := new(Needle)
	if err := old.ReadData(r, offset, size, version); err != nil {
		return false
	}
	return old.Cookie == n.Cookie && old.Checksum == n.Checksum && bytes.Equal(old.Data, n.Data)
}

func storedNeedle(rnd *rand.Rand, id uint64, dataSize int) *Needle {
	n := &Needle{Id: Uint64ToNeedleId(id), Cookie: Cookie(rnd.Uint32())}
	n.Data = make([]byte, dataSize)
	rnd.Read(n.Data)
	n.Checksum = NewCRC(n.Data)
	if rnd.Intn(2) == 0 {
		n.Name = []byte(fmt.Sprintf("file-%d.bin", id))
		n.NameSize = uint8(len(n.Name))
		n.SetHasName()
	}
	if rnd.Intn(2) == 0 {
		n.Mime = []byte("application/octet-stream")
		n.MimeSize = uint8(len(n.Mime))
		n.SetHasMime()
	}
	if rnd.Intn(2) == 0 {
		n.LastModified = uint64(1700000000 + id)
		n.SetHasLastModifiedDate()
	}
	if rnd.Intn(2) == 0 {
		n.Ttl, _ = ReadTTL("3d")
		n.SetHasTtl()
	}
	if rnd.Intn(2) == 0 {
		n.Pairs = []byte(`{"k":"v"}`)
		n.PairsSize = uint16(len(n.Pairs))
		n.SetHasPairs()
	}
	return n
}

// The write that arrives: same id, and the same or other cookie and data.
func arrivingNeedle(rnd *rand.Rand, stored *Needle, variant int) *Needle {
	n := &Needle{Id: stored.Id, Cookie: stored.Cookie, Data: append([]byte(nil), stored.Data...)}
	switch variant {
	case 1:
		n.Cookie++
	case 2:
		if len(n.Data) > 0 {
			n.Data[rnd.Intn(len(n.Data))] ^= 0x40
		}
	case 3:
		n.Data = append(n.Data, 'x')
	case 4:
		if len(n.Data) > 0 {
			n.Data = n.Data[:len(n.Data)-1]
		}
	}
	n.Checksum = NewCRC(n.Data)
	return n
}

// CompareStored answers as the ReadData comparison does for every record
// shape and every kind of difference, including stored records whose data,
// checksum or trailing fields are damaged, while reading the data through a
// buffer smaller than it.
func TestCompareStoredAnswersAsReadData(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	for _, version := range []Version{Version2, Version3} {
		f, err := os.CreateTemp(t.TempDir(), "dat")
		if err != nil {
			t.Fatal(err)
		}
		file := backend.NewDiskFile(f)
		buf := make([]byte, 1000)
		for i := 0; i < 400; i++ {
			sizes := []int{0, 1, 999, 1000, 1001, 5000}
			stored := storedNeedle(rnd, uint64(i+1), sizes[i%len(sizes)])
			offset, _, _, err := stored.Append(file, version)
			if err != nil {
				t.Fatalf("append: %v", err)
			}
			size := stored.Size // the record's size, as the needle map holds it
			damage := i % 7
			switch damage {
			case 1: // a data byte
				if len(stored.Data) > 0 {
					corrupt(t, f, int64(offset)+NeedleHeaderSize+DataSizeSize+int64(rnd.Intn(len(stored.Data))))
				}
			case 2: // the checksum
				corrupt(t, f, int64(offset)+NeedleHeaderSize+int64(size))
			case 3: // the flags after the data, which can make the trailing fields overrun
				corrupt(t, f, int64(offset)+NeedleHeaderSize+DataSizeSize+int64(len(stored.Data)))
			}
			for variant := 0; variant <= 4; variant++ {
				n := arrivingNeedle(rnd, stored, variant)
				want := sameAsStoredByReadData(n, file, int64(offset), size, version)
				header, got, err := n.CompareStored(f, int64(offset), size, version, buf)
				if size < DataSizeSize {
					// an empty record with no fields after it holds no data size to read
					if !errors.Is(err, ErrNotComparable) {
						t.Fatalf("v%d record %d of size %d: %v, want ErrNotComparable", version, i, size, err)
					}
					continue
				}
				if err != nil {
					t.Fatalf("v%d record %d damage %d variant %d: %v", version, i, damage, variant, err)
				}
				if got != want {
					t.Fatalf("v%d record %d (%d bytes) damage %d variant %d: CompareStored says %v, ReadData comparison %v",
						version, i, len(stored.Data), damage, variant, got, want)
				}
				if header.Id != stored.Id || header.Size != size || header.Cookie != stored.Cookie {
					t.Fatalf("v%d record %d: header %+v, want id %v size %d cookie %v", version, i, header, stored.Id, size, stored.Cookie)
				}
			}
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func corrupt(t *testing.T, f *os.File, at int64) {
	t.Helper()
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, at); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b, at); err != nil {
		t.Fatal(err)
	}
}

// Where the offset holds another record, or the record cannot be read, the
// caller has to decide: CompareStored says so instead of answering.
func TestCompareStoredRefusesWhatItCannotCompare(t *testing.T) {
	rnd := rand.New(rand.NewSource(2))
	f, err := os.CreateTemp(t.TempDir(), "dat")
	if err != nil {
		t.Fatal(err)
	}
	file := backend.NewDiskFile(f)
	defer file.Close()
	stored := storedNeedle(rnd, 7, 300)
	offset, _, _, err := stored.Append(file, Version3)
	if err != nil {
		t.Fatal(err)
	}
	size := stored.Size
	buf := make([]byte, 64)
	n := arrivingNeedle(rnd, stored, 0)

	other := &Needle{Id: stored.Id + 1, Data: n.Data, Checksum: n.Checksum, Cookie: n.Cookie}
	cases := map[string]func() (*Needle, bool, error){
		"another id":   func() (*Needle, bool, error) { return other.CompareStored(f, int64(offset), size, Version3, buf) },
		"another size": func() (*Needle, bool, error) { return n.CompareStored(f, int64(offset), size+1, Version3, buf) },
		"version 1":    func() (*Needle, bool, error) { return n.CompareStored(f, int64(offset), size, Version1, buf) },
		"past the end": func() (*Needle, bool, error) { return n.CompareStored(f, int64(offset)+1<<20, size, Version3, buf) },
		"no buffer":    func() (*Needle, bool, error) { return n.CompareStored(f, int64(offset), size, Version3, nil) },
		"a closed file": func() (*Needle, bool, error) {
			return n.CompareStored(closedFile(t), int64(offset), size, Version3, buf)
		},
	}
	for name, compare := range cases {
		header, same, err := compare()
		if !errors.Is(err, ErrNotComparable) || same || header != nil {
			t.Errorf("%s: header %v same %v err %v, want ErrNotComparable", name, header, same, err)
		}
	}
	if _, same, err := n.CompareStored(f, int64(offset), size, Version3, buf); err != nil || !same {
		t.Fatalf("the record itself: same %v err %v", same, err)
	}

	// StoredHeader, for a write that is appended whatever the record holds,
	// refuses the same records and reads only the header of this one.
	headers := map[string]func() (*Needle, error){
		"another id":    func() (*Needle, error) { return other.StoredHeader(f, int64(offset), size) },
		"another size":  func() (*Needle, error) { return n.StoredHeader(f, int64(offset), size+1) },
		"past the end":  func() (*Needle, error) { return n.StoredHeader(f, int64(offset)+1<<20, size) },
		"a closed file": func() (*Needle, error) { return n.StoredHeader(closedFile(t), int64(offset), size) },
	}
	for name, read := range headers {
		if header, err := read(); !errors.Is(err, ErrNotComparable) || header != nil {
			t.Errorf("%s header: %v err %v, want ErrNotComparable", name, header, err)
		}
	}
	if header, err := n.StoredHeader(f, int64(offset), size); err != nil ||
		header.Cookie != stored.Cookie || header.Id != stored.Id || header.Size != size {
		t.Fatalf("the record's header: %+v err %v", header, err)
	}

	// A record whose last bytes (timestamp, padding) are missing cannot be
	// read by ReadData, so it is not the same, however its data compares.
	if err := f.Truncate(int64(offset) + GetActualSize(size, Version3) - 1); err != nil {
		t.Fatal(err)
	}
	if _, readErr := ReadNeedleBlob(file, int64(offset), size, Version3); readErr == nil {
		t.Fatal("ReadNeedleBlob read the torn record")
	}
	if header, same, err := n.CompareStored(f, int64(offset), size, Version3, buf); same || !errors.Is(err, ErrNotComparable) || header != nil {
		t.Fatalf("a torn record: header %v same %v err %v, want ErrNotComparable", header, same, err)
	}
}

type readAt struct {
	offset int64
	length int
}

type recordingReader struct {
	r     io.ReaderAt
	reads []readAt
}

func (rr *recordingReader) ReadAt(p []byte, offset int64) (int, error) {
	rr.reads = append(rr.reads, readAt{offset, len(p)})
	return rr.r.ReadAt(p, offset)
}

// A write with another cookie is refused under the locks whatever the
// record holds, so only the record's header is read for it.
func TestCompareStoredReadsOnlyTheHeaderForAnotherCookie(t *testing.T) {
	rnd := rand.New(rand.NewSource(3))
	f, err := os.CreateTemp(t.TempDir(), "dat")
	if err != nil {
		t.Fatal(err)
	}
	file := backend.NewDiskFile(f)
	defer file.Close()
	stored := storedNeedle(rnd, 9, 4096)
	offset, _, _, err := stored.Append(file, Version3)
	if err != nil {
		t.Fatal(err)
	}
	n := arrivingNeedle(rnd, stored, 1)
	r := &recordingReader{r: f}
	header, same, err := n.CompareStored(r, int64(offset), stored.Size, Version3, make([]byte, 1024))
	if err != nil || same {
		t.Fatalf("same %v err %v, want not the same", same, err)
	}
	if header.Cookie != stored.Cookie {
		t.Fatalf("header cookie %v, want %v", header.Cookie, stored.Cookie)
	}
	want := []readAt{{int64(offset), NeedleHeaderSize + DataSizeSize}}
	if !reflect.DeepEqual(r.reads, want) {
		t.Fatalf("reads of a record with another cookie: %v, want %v", r.reads, want)
	}
}

func closedFile(t *testing.T) *os.File {
	f, err := os.CreateTemp(t.TempDir(), "closed")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return f
}
