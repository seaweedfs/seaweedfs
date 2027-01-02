package needle

import (
	"fmt"
	"io"

	"hash/crc32"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

var table = crc32.MakeTable(crc32.Castagnoli)

type CRC uint32

func NewCRC(b []byte) CRC {
	return CRC(0).Update(b)
}

func (c CRC) Update(b []byte) CRC {
	return CRC(crc32.Update(uint32(c), table, b))
}

// Value Deprecated. Just use the raw uint32 value to compare.
func (c CRC) Value() uint32 {
	return uint32(c>>15|c<<17) + 0xa282ead8
}

// TombstoneChecksum is the checksum in the record that a delete appends. Nobody
// checks that of a record without data, and the record of an empty file has the
// one of no data, so the two can be told apart.
const TombstoneChecksum CRC = 0xffffffff

// IsTombstone reports whether the record, which was read with its checksum, is
// that of a delete. Older Go servers wrote the checksum of the deleted data into
// it. Where they did not know that one, and in older Rust servers, it is the
// same as the record of an empty file, and this is false.
func (n *Needle) IsTombstone() bool {
	noData := NewCRC(nil)
	return n.Size == 0 && n.Checksum != noData && uint32(n.Checksum) != noData.Value()
}

func (n *Needle) Etag() string {
	bits := make([]byte, 4)
	util.Uint32toBytes(bits, uint32(n.Checksum))
	return fmt.Sprintf("%x", bits)
}

type CRCwriter struct {
	crc CRC
	w   io.Writer
}
