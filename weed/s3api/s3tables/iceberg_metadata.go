package s3tables

import (
	"fmt"

	"github.com/apache/iceberg-go/table"
)

// ParseTableMetadata parses table metadata a client stored. iceberg-go panics
// on some malformed documents, such as a null partition field; here that is
// invalid metadata like any other.
func ParseTableMetadata(data []byte) (metadata table.Metadata, err error) {
	defer func() {
		if r := recover(); r != nil {
			metadata, err = nil, fmt.Errorf("%w: panic: %v", table.ErrInvalidMetadata, r)
		}
	}()
	return table.ParseMetadataBytes(data)
}
