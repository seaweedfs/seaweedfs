package needle

import (
	"bytes"
	"math"
	"os"
	"strconv"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestAppend(t *testing.T) {
	n := &Needle{

		Cookie:       types.Cookie(123),   // Cookie Cookie   `comment:"random number to mitigate brute force lookups"`
		Id:           types.NeedleId(123), // Id     NeedleId `comment:"needle id"`
		Size:         8,                   // Size   uint32   `comment:"sum of DataSize,Data,NameSize,Name,MimeSize,Mime"`
		DataSize:     4,                   // DataSize     uint32 `comment:"Data size"` //version2
		Data:         []byte("abcd"),      // Data         []byte `comment:"The actual file data"`
		Flags:        0,                   // Flags        byte   `comment:"boolean flags"`          //version2
		NameSize:     0,                   // NameSize     uint8                                     //version2
		Name:         nil,                 // Name         []byte `comment:"maximum 256 characters"` //version2
		MimeSize:     0,                   // MimeSize     uint8                                     //version2
		Mime:         nil,                 // Mime         []byte `comment:"maximum 256 characters"` //version2
		PairsSize:    0,                   // PairsSize    uint16                                    //version2
		Pairs:        nil,                 // Pairs        []byte `comment:"additional name value pairs, json format, maximum 6
		LastModified: 123,                 // LastModified uint64 //only store LastModifiedBytesLength bytes, which is 5 bytes
		Ttl:          nil,                 // Ttl          *TTL
		Checksum:     123,                 // Checksum   CRC    `comment:"CRC32 to check integrity"`
		AppendAtNs:   123,                 // AppendAtNs uint64 `comment:"append timestamp in nano seconds"` //version3
		Padding:      nil,                 // Padding    []byte `comment:"Aligned to 8 bytes"`
	}

	tempFile, err := os.CreateTemp("", ".dat")
	if err != nil {
		t.Errorf("Fail TempFile. %v", err)
		return
	}

	/*
		uint8  : 0 to 255
		uint16 : 0 to 65535
		uint32 : 0 to 4294967295
		uint64 : 0 to 18446744073709551615
		int8   : -128 to 127
		int16  : -32768 to 32767
		int32  : -2147483648 to 2147483647
		int64  : -9223372036854775808 to 9223372036854775807
	*/

	fileSize := int64(4294967296) + 10000
	tempFile.Truncate(fileSize)
	defer func() {
		tempFile.Close()
		os.Remove(tempFile.Name())
	}()

	datBackend := backend.NewDiskFile(tempFile)
	defer datBackend.Close()

	offset, _, _, _ := n.Append(datBackend, GetCurrentVersion())
	if offset != uint64(fileSize) {
		t.Errorf("Fail to Append Needle.")
	}
}

func versionString(v Version) string {
	switch v {
	case Version1:
		return "Version1"
	case Version2:
		return "Version2"
	case Version3:
		return "Version3"
	default:
		return "UnknownVersion"
	}
}

func TestWriteNeedle_CompatibilityWithLegacy(t *testing.T) {
	versions := []Version{Version1, Version2, Version3}
	for _, version := range versions {
		t.Run(versionString(version), func(t *testing.T) {
			n := &Needle{
				Cookie:       0x12345678,
				Id:           0x1122334455667788,
				Data:         []byte("hello world"),
				Flags:        0xFF,
				Name:         []byte("filename.txt"),
				Mime:         []byte("text/plain"),
				LastModified: 0x1234567890,
				Ttl:          nil, // Add TTL if needed
				Pairs:        []byte("key=value"),
				PairsSize:    9,
				Checksum:     0xCAFEBABE,
				AppendAtNs:   0xDEADBEEF,
			}

			// Legacy
			legacyBuf := &bytes.Buffer{}
			_, _, err := n.LegacyPrepareWriteBuffer(version, legacyBuf)
			if err != nil {
				t.Fatalf("LegacyPrepareWriteBuffer failed: %v", err)
			}

			// New
			newBuf := &bytes.Buffer{}
			offset := uint64(0)
			switch version {
			case Version1:
				_, _, err = writeNeedleV1(n, offset, newBuf)
			case Version2:
				_, _, err = writeNeedleV2(n, offset, newBuf)
			case Version3:
				_, _, err = writeNeedleV3(n, offset, newBuf)
			}
			if err != nil {
				t.Fatalf("writeNeedleV%d failed: %v", version, err)
			}

			if !bytes.Equal(legacyBuf.Bytes(), newBuf.Bytes()) {
				t.Errorf("Data layout mismatch for version %d\nLegacy: %x\nNew:    %x", version, legacyBuf.Bytes(), newBuf.Bytes())
			}
		})
	}
}

func TestAppendRefusesDataOverMaxNeedleDataSize(t *testing.T) {
	largestFields := 4 + 1 + (1 + math.MaxUint8) + (1 + math.MaxUint8) + LastModifiedBytesLength + TtlBytesLength + (2 + math.MaxUint16)
	if MaxNeedleDataSize+largestFields > math.MaxInt32-types.NeedleHeaderSize-NeedleChecksumSize-types.TimestampSize {
		t.Fatalf("a record of %d data bytes can overflow PaddingLength", MaxNeedleDataSize)
	}
	if strconv.IntSize < 64 {
		t.Skip("needs a slice near 2 GiB")
	}
	big := make([]byte, math.MaxInt32)
	n := &Needle{Id: 7, Cookie: 9, Mime: []byte("application/octet-stream"), LastModified: 1}
	n.SetHasName()
	n.SetHasMime()
	n.SetHasLastModifiedDate()

	n.Data = big[:MaxNeedleDataSize]
	if err := n.checkDataSize(); err != nil {
		t.Fatalf("checkDataSize at the limit: %v", err)
	}
	n.Data = big[:MaxNeedleDataSize+1]
	if err := n.checkDataSize(); err == nil {
		t.Fatalf("checkDataSize accepted %d data bytes", len(n.Data))
	}

	// Records already stored over the upload limit still fit, so compaction
	// and tail replay can copy them. Past the largest record the Size wraps
	// negative, or PaddingLength overflows into a padding wider than the
	// footer buffer.
	fields := 4 + 1 + (1 + len(n.Name)) + (1 + len(n.Mime)) + LastModifiedBytesLength
	for _, version := range []Version{Version2, Version3} {
		largestRecord := math.MaxInt32 - types.NeedleHeaderSize - NeedleChecksumSize - fields
		if version == Version3 {
			largestRecord -= types.TimestampSize
		}
		n.Size = types.Size(largestRecord + fields)
		if err := n.checkRecordSize(version); err != nil {
			t.Fatalf("%s checkRecordSize of %d data bytes: %v", versionString(version), largestRecord, err)
		}
		for _, dataSize := range []int{largestRecord + 1, math.MaxInt32 - 20, math.MaxInt32} {
			n.Data = big[:dataSize]
			datBackend := backend.NewDiskFile(createTempDat(t))
			if _, _, _, err := n.Append(datBackend, version); err == nil {
				t.Fatalf("%s Append accepted %d data bytes", versionString(version), dataSize)
			}
			end, _, statErr := datBackend.GetStat()
			datBackend.Close()
			if statErr != nil || end != 0 {
				t.Fatalf("%s Append of %d data bytes left %d bytes (%v)", versionString(version), dataSize, end, statErr)
			}
		}
	}
}

func createTempDat(t *testing.T) *os.File {
	f, err := os.CreateTemp(t.TempDir(), "*.dat")
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestWriteNeedleSizesBufferToRecord(t *testing.T) {
	n := &Needle{
		Cookie:       types.Cookie(1),
		Id:           types.NeedleId(1),
		Data:         bytes.Repeat([]byte{'a'}, 4*1024*1024),
		Name:         []byte("chunk"),
		Mime:         []byte("application/octet-stream"),
		Pairs:        []byte(`{"Seaweed-Content-Location":"/buckets/b/o"}`),
		LastModified: 123,
		AppendAtNs:   123,
	}
	n.SetHasName()
	n.SetHasMime()
	n.SetHasLastModifiedDate()
	n.SetHasPairs()
	n.PairsSize = uint16(len(n.Pairs))
	for _, version := range []Version{Version2, Version3} {
		var buf bytes.Buffer
		_, actualSize, err := writeNeedleByVersion(version, n, 0, &buf)
		if err != nil {
			t.Fatalf("version %d: %v", version, err)
		}
		if int64(buf.Len()) != actualSize {
			t.Fatalf("version %d: wrote %d bytes, record is %d", version, buf.Len(), actualSize)
		}
		if slack := int64(buf.Cap()) - actualSize; slack > 64*1024 {
			t.Fatalf("version %d: buffer cap %d for a %d byte record", version, buf.Cap(), actualSize)
		}
	}
}
