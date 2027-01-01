package s3tables

import (
	"errors"
	"testing"

	"github.com/apache/iceberg-go/table"
)

func TestParseTableMetadataNullPartitionField(t *testing.T) {
	for _, doc := range []string{
		`{"format-version":2,"last-updated-ms":1,"partition-specs":[{"spec-id":0,"fields":[null]}]}`,
		`{"format-version":1,"last-updated-ms":1,"partition-spec":[null]}`,
	} {
		metadata, err := ParseTableMetadata([]byte(doc))
		if metadata != nil || !errors.Is(err, table.ErrInvalidMetadata) {
			t.Errorf("%s: metadata = %v, err = %v, want invalid metadata", doc, metadata, err)
		}
	}
}
