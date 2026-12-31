package s3api

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// copyChecksum is the checksum that a CopyObject names with
// x-amz-checksum-algorithm. Without the header the copy keeps the checksum of
// its source.
type copyChecksum struct {
	algorithm  ChecksumAlgorithm
	headerName string
	source     *filer_pb.Entry // what value was computed from
	value      string
}

// requestedCopyChecksum reads the header alone: a copy has no body, so the
// other checksum headers would not be about the object.
func requestedCopyChecksum(r *http.Request) (*copyChecksum, s3err.ErrorCode) {
	name := lookupHeaderOrQuery(r, parseRequestQuery(r), s3_constants.AmzChecksumAlgorithm)
	if name == "" {
		return &copyChecksum{}, s3err.ErrNone
	}
	requested, ok := checksumAlgorithmMapping[strings.ToUpper(name)]
	if !ok {
		glog.V(2).Infof("CopyObjectHandler: unsupported checksum algorithm %q", name)
		return nil, s3err.ErrInvalidRequest
	}
	if requested.alg.refusedByFips140() {
		return nil, s3err.ErrNotImplemented
	}
	return &copyChecksum{algorithm: requested.alg, headerName: requested.name}, s3err.ErrNone
}

// changes reports whether the copy needs another checksum than the one stored
// with its source.
func (c *copyChecksum) changes(source *filer_pb.Entry) bool {
	if c.algorithm == ChecksumAlgorithmNone {
		return false
	}
	return string(source.Extended[s3_constants.ExtChecksumAlgorithm]) != c.headerName ||
		len(source.Extended[s3_constants.ExtChecksumValue]) == 0 ||
		string(source.Extended[s3_constants.ExtChecksumType]) != s3_constants.ChecksumTypeFullObject
}

// compute reads source for its checksum, unless that is stored with it or was
// computed from the same data before.
func (c *copyChecksum) compute(s3a *S3ApiServer, r *http.Request, source *filer_pb.Entry) error {
	if c.algorithm == ChecksumAlgorithmNone {
		return nil
	}
	if !c.changes(source) {
		c.source, c.value = source, string(source.Extended[s3_constants.ExtChecksumValue])
		return nil
	}
	if c.source != nil && bytes.Equal(c.source.Content, source.Content) && filer.FileSize(c.source) == filer.FileSize(source) &&
		slices.EqualFunc(c.source.GetChunks(), source.GetChunks(), func(a, b *filer_pb.FileChunk) bool { return proto.Equal(a, b) }) {
		return nil
	}
	hash := getCheckSumWriter(c.algorithm)
	if err := s3a.readCopySource(r, source, hash); err != nil {
		return err
	}
	c.source, c.value = source, base64.StdEncoding.EncodeToString(hash.Sum(nil))
	return nil
}

// apply stores the computed checksum with copied, which has the metadata of
// its source.
func (c *copyChecksum) apply(copied *filer_pb.Entry) {
	if !c.changes(copied) {
		return
	}
	copied.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(c.headerName)
	copied.Extended[s3_constants.ExtChecksumValue] = []byte(c.value)
	copied.Extended[s3_constants.ExtChecksumType] = []byte(s3_constants.ChecksumTypeFullObject)

	// The checksums of the parts would be answered as ones of the new algorithm.
	var parts []PartBoundaryInfo
	if json.Unmarshal(copied.Extended[s3_constants.SeaweedFSMultipartPartBoundaries], &parts) != nil {
		return
	}
	for i := range parts {
		parts[i].Checksum = ""
	}
	if boundaries, err := json.Marshal(parts); err == nil {
		copied.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = boundaries
	}
}
