package engine

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/query/sqltypes"
)

// A boolean prints as 1 or 0 and keeps a type that tells it from a number.
func TestBooleanValuesKeepTheirType(t *testing.T) {
	for _, b := range []bool{true, false} {
		value := convertSchemaValueToSQL(&schema_pb.Value{Kind: &schema_pb.Value_BoolValue{BoolValue: b}})
		if want := map[bool]string{true: "1", false: "0"}[b]; value.Type() != sqltypes.Bit || value.ToString() != want {
			t.Errorf("%v reads as %v %q, want Bit %q", b, value.Type(), value.ToString(), want)
		}
	}
}
