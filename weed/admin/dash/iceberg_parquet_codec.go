package dash

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress"
	"github.com/parquet-go/parquet-go/format"
	"github.com/pierrec/lz4/v4"
)

// parquetPreviewCodec decompresses into the space that the page header asks
// for, and never more.
type parquetPreviewCodec struct {
	compress.Codec
	decode func(dst, src []byte) (int, error)
}

func (c parquetPreviewCodec) Decode(dst, src []byte) ([]byte, error) {
	n, err := c.decode(dst, src)
	if err != nil {
		return nil, fmt.Errorf("%w: %s page: %v", errParquetPreviewCorrupt, c, err)
	}
	return dst[:n], nil
}

var parquetPreviewCodecs = []compress.Codec{
	parquetPreviewCodec{&parquet.Snappy, func(dst, src []byte) (int, error) {
		if n, err := snappy.DecodedLen(src); err != nil {
			return 0, err
		} else if n > len(dst) {
			return 0, io.ErrShortBuffer
		}
		decoded, err := snappy.Decode(dst, src)
		return len(decoded), err
	}},
	parquetPreviewCodec{&parquet.Gzip, func(dst, src []byte) (int, error) {
		reader, err := gzip.NewReader(bytes.NewReader(src))
		if err != nil {
			return 0, err
		}
		return readAllInto(dst, reader)
	}},
	parquetPreviewCodec{&parquet.Brotli, func(dst, src []byte) (int, error) {
		return readAllInto(dst, brotli.NewReader(bytes.NewReader(src)))
	}},
	parquetPreviewCodec{&parquet.Zstd, func(dst, src []byte) (int, error) {
		reader, err := zstd.NewReader(bytes.NewReader(src), zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true),
			zstd.WithDecoderMaxWindow(parquetPreviewMaxPage))
		if err != nil {
			return 0, err
		}
		defer reader.Close()
		return readAllInto(dst, reader)
	}},
	parquetPreviewCodec{&parquet.Lz4Raw, func(dst, src []byte) (int, error) {
		return lz4.UncompressBlock(src, dst)
	}},
	parquetPreviewCodec{parquet.LookupCompressionCodec(format.Lz4), decodeLegacyLz4},
}

func readAllInto(dst []byte, reader io.Reader) (int, error) {
	n, err := io.ReadFull(reader, dst)
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return n, nil
	}
	if err != nil {
		return 0, err
	}
	if extra, err := io.CopyN(io.Discard, reader, 1); extra > 0 {
		return 0, io.ErrShortBuffer
	} else if err != io.EOF {
		return 0, err
	}
	return n, nil
}

// decodeLegacyLz4 reads the frames of Hadoop, each with its two sizes, or else
// a plain block: writers never agreed on this format.
func decodeLegacyLz4(dst, src []byte) (int, error) {
	total, rest := 0, src
	for len(rest) >= 8 {
		size, compressed := uint64(binary.BigEndian.Uint32(rest)), uint64(binary.BigEndian.Uint32(rest[4:]))
		if rest = rest[8:]; compressed > uint64(len(rest)) || size > uint64(len(dst)-total) {
			break
		}
		end := total + int(size)
		if size > 0 {
			if n, err := lz4.UncompressBlock(rest[:compressed], dst[total:end:end]); err != nil || n != int(size) {
				break
			}
		}
		total, rest = end, rest[compressed:]
		if len(rest) == 0 {
			return total, nil
		}
	}
	return lz4.UncompressBlock(src, dst)
}
