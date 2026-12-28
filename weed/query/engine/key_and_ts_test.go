package engine

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// _key is stored as bytes and compares as the text it holds.
func TestWhereComparesKeysAsText(t *testing.T) {
	engine := &SQLEngine{}
	record := &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		SW_COLUMN_NAME_KEY: {Kind: &schema_pb.Value_BytesValue{BytesValue: []byte("user-7")}},
	}}
	for where, want := range map[string]bool{
		"_key = 'user-7'":              true,
		"_key = 'user-8'":              false,
		"_key != 'user-7'":             false,
		"_key < 'user-8'":              true,
		"_key >= 'user-7'":             true,
		"_key LIKE 'user-%'":           true,
		"_key LIKE 'user.7'":           false,
		"_key LIKE 'user_7'":           true,
		`_key LIKE 'user\_7'`:          false,
		`_key LIKE 'user\-7'`:          true,
		"_key IN ('a', 'user-7')":      true,
		"_key BETWEEN 'u' AND 'v'":     true,
		"_key NOT BETWEEN 'u' AND 'v'": false,
	} {
		stmt, err := ParseSQL("SELECT * FROM t WHERE " + where)
		if err != nil {
			t.Fatalf("%s: %v", where, err)
		}
		predicate, err := engine.buildPredicate(stmt.(*SelectStatement).Where.Expr)
		if err != nil {
			t.Fatalf("%s: %v", where, err)
		}
		if got := predicate(record); got != want {
			t.Errorf("WHERE %s = %v, want %v", where, got, want)
		}
	}
}

// In LIKE only % and _ are special.
func TestLikeTakesOtherCharactersAsTheyAre(t *testing.T) {
	engine := &SQLEngine{}
	for _, tc := range []struct {
		value, pattern string
		want           bool
	}{
		{"50% (net)", "50% (net)", true},
		{"a.b", "a.b", true},
		{"axb", "a.b", false},
		{"[x]", "[x]", true},
		{"x", "[x]", false},
		{"1+1", "1+_", true},
		{"first\nsecond", "first%second", true},
		{"100%", `100\%`, true},
		{"1000", `100\%`, false},
		{"a_b", `a\_b`, true},
		{"axb", `a\_b`, false},
		{`a\b`, `a\\b`, true},
		{`a\`, `a\`, true},
	} {
		value := &schema_pb.Value{Kind: &schema_pb.Value_StringValue{StringValue: tc.value}}
		if got := engine.valueLike(value, tc.pattern); got != tc.want {
			t.Errorf("%q LIKE %q = %v, want %v", tc.value, tc.pattern, got, tc.want)
		}
	}
}

// _ts is the display name of _ts_ns: the statistics the fast path reads do not have it.
func TestMinAndMaxOfTsScanTheRows(t *testing.T) {
	engine := &SQLEngine{}
	for _, function := range []string{FuncMIN, FuncMAX} {
		if engine.canUseParquetStatsForAggregation(AggregationSpec{Function: function, Column: "_ts"}) {
			t.Errorf("%s(_ts) would be answered from statistics that do not hold it", function)
		}
	}
	rows := []HybridScanResult{{Timestamp: 2000000000}, {Timestamp: 1000000000}, {Timestamp: 3000000000}}
	results := engine.computeAggregations(rows, []AggregationSpec{{Function: FuncMIN, Column: "_ts"}, {Function: FuncMAX, Column: "_ts"}})
	if results[0].Min != "1970-01-01T00:00:01.000000000Z" || results[1].Max != "1970-01-01T00:00:03.000000000Z" {
		t.Errorf("MIN(_ts) = %v, MAX(_ts) = %v", results[0].Min, results[1].Max)
	}
}
