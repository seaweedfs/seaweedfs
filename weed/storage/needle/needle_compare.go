package needle

import (
	"bytes"
	"errors"
	"io"

	. "github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ErrNotComparable says CompareStored could not tell: the offset holds
// another record, the read failed or the record is version 1. The caller then
// compares the way it would without CompareStored.
var ErrNotComparable = errors.New("stored record not comparable")

// CompareStored reports whether the record of the given size at offset holds
// this needle's cookie, checksum and data: the answer of reading it with
// ReadData and comparing Cookie, Checksum and Data, as a write of an existing
// file id does, while holding at most len(buf) bytes of the data at a time. It
// reads the whole record, as ReadData does. It also returns the stored
// header (cookie, id and size) for the write's cookie check and, when the
// record could be read to its checksum, its flags (whether it has a TTL).
// A record with another cookie is not the same, and its data is not read.
//
// A record that fails ReadData's checks (sizes out of range, a CRC that does
// not match its data) is reported as not the same, as ReadData's error is.
func (n *Needle) CompareStored(r io.ReaderAt, offset int64, size Size, version Version, buf []byte) (stored *Needle, same bool, err error) {
	if version == Version1 || size < DataSizeSize || len(buf) == 0 {
		return nil, false, ErrNotComparable
	}
	head := make([]byte, NeedleHeaderSize+DataSizeSize)
	stored, err = n.readStoredHeader(r, offset, size, head)
	if err != nil {
		return nil, false, err
	}
	if stored.Cookie != n.Cookie {
		return stored, false, nil
	}
	dataSize := util.BytesToUint32(head[NeedleHeaderSize:])
	if uint64(dataSize)+DataSizeSize > uint64(size) || int(dataSize) != len(n.Data) {
		return stored, false, nil
	}

	crc := CRC(0)
	dataStart := offset + NeedleHeaderSize + DataSizeSize
	for done := 0; done < int(dataSize); {
		chunk := buf
		if rest := int(dataSize) - done; rest < len(chunk) {
			chunk = chunk[:rest]
		}
		if err := readAtFull(r, chunk, dataStart+int64(done)); err != nil {
			return nil, false, ErrNotComparable
		}
		if !bytes.Equal(chunk, n.Data[done:done+len(chunk)]) {
			return stored, false, nil
		}
		crc = crc.Update(chunk)
		done += len(chunk)
	}

	// The fields after the data, the checksum, and the rest of the record
	// (timestamp, padding): ReadData reads the whole record, so a record cut
	// short anywhere is not answered as the same.
	nonDataSize := int(size) - DataSizeSize - int(dataSize)
	tail := make([]byte, GetActualSize(size, version)-NeedleHeaderSize-DataSizeSize-int64(dataSize))
	if err := readAtFull(r, tail, dataStart+int64(dataSize)); err != nil {
		return nil, false, ErrNotComparable
	}
	nonData := new(Needle)
	if _, err := nonData.readNeedleDataVersion2NonData(tail[:nonDataSize]); err != nil {
		return stored, false, nil
	}
	stored.Flags = nonData.Flags
	checksum := CRC(util.BytesToUint32(tail[nonDataSize : nonDataSize+NeedleChecksumSize]))
	if dataSize > 0 {
		if checksum != crc && uint32(checksum) != crc.Value() {
			return stored, false, nil
		}
		checksum = crc
	}
	return stored, stored.Cookie == n.Cookie && checksum == n.Checksum, nil
}

// StoredHeader reads only the header (cookie, id and size) of the record of
// the given size at offset, for a write that must be appended whatever the
// record holds but still checks its cookie against it. It returns
// ErrNotComparable as CompareStored does when the offset holds another record
// or the read fails.
func (n *Needle) StoredHeader(r io.ReaderAt, offset int64, size Size) (*Needle, error) {
	return n.readStoredHeader(r, offset, size, make([]byte, NeedleHeaderSize))
}

// readStoredHeader reads head (the header, and the data size when head has
// room for it) at offset and parses the header, which must be this needle's
// record of the given size.
func (n *Needle) readStoredHeader(r io.ReaderAt, offset int64, size Size, head []byte) (*Needle, error) {
	if err := readAtFull(r, head, offset); err != nil {
		return nil, ErrNotComparable
	}
	stored := new(Needle)
	stored.ParseNeedleHeader(head)
	if stored.Id != n.Id || stored.Size != size {
		return nil, ErrNotComparable
	}
	return stored, nil
}

func readAtFull(r io.ReaderAt, p []byte, offset int64) error {
	count, err := r.ReadAt(p, offset)
	if count == len(p) {
		return nil
	}
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	return err
}
