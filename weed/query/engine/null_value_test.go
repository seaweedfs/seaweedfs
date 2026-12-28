package engine

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// A value with no kind set is how a null field is stored.
func TestUnsetValuesAreNull(t *testing.T) {
	engine := &SQLEngine{}
	row := func(v *schema_pb.Value) HybridScanResult {
		return HybridScanResult{Values: map[string]*schema_pb.Value{"n": v}}
	}
	number := func(n int64) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: n}}
	}
	rows := []HybridScanResult{row(&schema_pb.Value{}), row(number(5)), row(&schema_pb.Value{}), row(number(3))}

	if got := convertSchemaValueToSQL(rows[0].Values["n"]); !got.IsNull() {
		t.Errorf("an unset value reads as %q, want NULL", got.ToString())
	}
	if engine.canUseParquetStatsForAggregation(AggregationSpec{Function: FuncCOUNT, Column: "n"}) {
		t.Error("COUNT(n) would be answered from row counts, which include NULLs")
	}
	// a union's value is stored as a record, which is not a null
	union := &schema_pb.Value{Kind: &schema_pb.Value_RecordValue{RecordValue: &schema_pb.RecordValue{
		Fields: map[string]*schema_pb.Value{"long": number(1)}}}}
	if !engine.isValueNull(rows[0].Values["n"]) || engine.isValueNull(union) {
		t.Error("IS NULL must hold for the unset value and not for a union's value")
	}
	results := engine.computeAggregations(rows, []AggregationSpec{
		{Function: FuncMIN, Column: "n"}, {Function: FuncMAX, Column: "n"}, {Function: FuncCOUNT, Column: "n"}, {Function: FuncAVG, Column: "n"},
	})
	if results[0].Min != int64(3) || results[1].Max != int64(5) || results[2].Count != 2 || results[3].Sum != 4 {
		t.Errorf("min %v max %v count %d avg %v, want 3 5 2 4", results[0].Min, results[1].Max, results[2].Count, results[3].Sum)
	}
}
