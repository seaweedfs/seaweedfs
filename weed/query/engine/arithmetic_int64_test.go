package engine

import (
	"context"
	"math"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// TestIntegerArithmeticIsExact checks that integer operands are not rounded
// through float64, which holds integers exactly only up to 2^53.
func TestIntegerArithmeticIsExact(t *testing.T) {
	engine := NewTestSQLEngine()
	i64 := func(v int64) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: v}}
	}

	tests := []struct {
		name        string
		left, right int64
		op          ArithmeticOperator
		want        int64
	}{
		{"add above 2^53", 9007199254740993, 1, OpAdd, 9007199254740994},
		{"subtract from a nanosecond timestamp", 1703980800123456789, 1, OpSub, 1703980800123456788},
		{"multiply near MaxInt64", 3037000499, 3037000499, OpMul, 9223372030926249001},
		{"modulo above 2^53", 9007199254740993, 2, OpMod, 1},
		{"modulo of a negative dividend", -7, 3, OpMod, -1},
		{"MinInt64 modulo -1", math.MinInt64, -1, OpMod, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := engine.EvaluateArithmeticExpression(i64(tt.left), i64(tt.right), tt.op)
			if err != nil {
				t.Fatalf("%d %s %d failed: %v", tt.left, tt.op, tt.right, err)
			}
			v, ok := result.Kind.(*schema_pb.Value_Int64Value)
			if !ok {
				t.Fatalf("%d %s %d returned %T, want an integer", tt.left, tt.op, tt.right, result.Kind)
			}
			if v.Int64Value != tt.want {
				t.Errorf("%d %s %d = %d, want %d", tt.left, tt.op, tt.right, v.Int64Value, tt.want)
			}
		})
	}
}

// TestInt32ArithmeticIsExact checks that int32 operands are widened to int64.
func TestInt32ArithmeticIsExact(t *testing.T) {
	engine := NewTestSQLEngine()
	i32 := &schema_pb.Value{Kind: &schema_pb.Value_Int32Value{Int32Value: math.MaxInt32}}
	result, err := engine.EvaluateArithmeticExpression(i32, i32, OpMul)
	if err != nil {
		t.Fatalf("MaxInt32 * MaxInt32 failed: %v", err)
	}
	if got, want := result.GetInt64Value(), int64(math.MaxInt32)*math.MaxInt32; got != want {
		t.Errorf("MaxInt32 * MaxInt32 = %d, want %d", got, want)
	}
}

// TestIntegerArithmeticOverflow checks that int64 overflow is reported rather
// than wrapping around.
func TestIntegerArithmeticOverflow(t *testing.T) {
	engine := NewTestSQLEngine()
	i64 := func(v int64) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: v}}
	}

	tests := []struct {
		name        string
		left, right int64
		op          ArithmeticOperator
	}{
		{"add past MaxInt64", math.MaxInt64, 1, OpAdd},
		{"add past MinInt64", math.MinInt64, -1, OpAdd},
		{"subtract past MinInt64", math.MinInt64, 1, OpSub},
		{"subtract past MaxInt64", math.MaxInt64, -1, OpSub},
		{"multiply past MaxInt64", math.MaxInt64, 2, OpMul},
		{"negate MinInt64 by multiplication", -1, math.MinInt64, OpMul},
		{"multiply MinInt64 by -1", math.MinInt64, -1, OpMul},
		{"modulo by zero", 5, 0, OpMod},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := engine.EvaluateArithmeticExpression(i64(tt.left), i64(tt.right), tt.op)
			if err == nil {
				t.Errorf("%d %s %d = %v, want an error", tt.left, tt.op, tt.right, result)
			}
		})
	}
}

// TestIntegerArithmeticInSQL checks the same through a query.
func TestIntegerArithmeticInSQL(t *testing.T) {
	engine := NewTestSQLEngine()
	result, err := engine.ExecuteSQL(context.Background(), "SELECT 9007199254740993 + 1 AS v FROM user_events LIMIT 1")
	if err != nil {
		t.Fatalf("ExecuteSQL failed: %v", err)
	}
	if result.Error != nil {
		t.Fatalf("query error: %v", result.Error)
	}
	if len(result.Rows) == 0 || len(result.Rows[0]) == 0 {
		t.Fatalf("no rows returned")
	}
	if got := result.Rows[0][0].ToString(); got != "9007199254740994" {
		t.Errorf("9007199254740993 + 1 = %s, want 9007199254740994", got)
	}
}
