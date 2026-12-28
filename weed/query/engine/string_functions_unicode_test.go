package engine

import (
	"context"
	"math"
	"math/rand"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// TestStringFunctionsCountCharacters checks that the string functions work in
// characters, like REVERSE already does, and never split a multi-byte one.
func TestStringFunctionsCountCharacters(t *testing.T) {
	engine := NewTestSQLEngine()
	str := &schema_pb.Value{Kind: &schema_pb.Value_StringValue{StringValue: "naïve café"}}
	num := func(n int64) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: n}}
	}
	text := func(s string) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_StringValue{StringValue: s}}
	}

	t.Run("LENGTH", func(t *testing.T) {
		result, err := engine.Length(str)
		if err != nil {
			t.Fatalf("LENGTH failed: %v", err)
		}
		if got := result.GetInt64Value(); got != 10 {
			t.Errorf("LENGTH = %d, want 10", got)
		}
	})

	t.Run("POSITION", func(t *testing.T) {
		result, err := engine.Position(text("café"), str)
		if err != nil {
			t.Fatalf("POSITION failed: %v", err)
		}
		if got := result.GetInt64Value(); got != 7 {
			t.Errorf("POSITION = %d, want 7", got)
		}
	})

	stringCases := []struct {
		name string
		call func() (*schema_pb.Value, error)
		want string
	}{
		{"SUBSTRING with length", func() (*schema_pb.Value, error) { return engine.Substring(str, num(7), num(4)) }, "café"},
		{"SUBSTRING of one character", func() (*schema_pb.Value, error) { return engine.Substring(str, num(3), num(1)) }, "ï"},
		{"SUBSTRING to the end", func() (*schema_pb.Value, error) { return engine.Substring(str, num(10)) }, "é"},
		{"SUBSTRING past the end", func() (*schema_pb.Value, error) { return engine.Substring(str, num(11)) }, ""},
		{"LEFT", func() (*schema_pb.Value, error) { return engine.Left(str, num(3)) }, "naï"},
		{"RIGHT", func() (*schema_pb.Value, error) { return engine.Right(str, num(4)) }, "café"},
	}
	for _, tc := range stringCases {
		t.Run(tc.name, func(t *testing.T) {
			result, err := tc.call()
			if err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
			got := result.GetStringValue()
			if !utf8.ValidString(got) {
				t.Fatalf("%s returned invalid UTF-8 %q", tc.name, got)
			}
			if got != tc.want {
				t.Errorf("%s = %q, want %q", tc.name, got, tc.want)
			}
		})
	}

	t.Run("bytes values count bytes", func(t *testing.T) {
		raw := &schema_pb.Value{Kind: &schema_pb.Value_BytesValue{BytesValue: []byte("café")}}
		result, err := engine.Length(raw)
		if err != nil {
			t.Fatalf("LENGTH failed: %v", err)
		}
		if got := result.GetInt64Value(); got != 5 {
			t.Errorf("LENGTH of bytes = %d, want 5", got)
		}
		result, err = engine.Left(raw, num(4))
		if err != nil {
			t.Fatalf("LEFT failed: %v", err)
		}
		if got, want := result.GetStringValue(), string(raw.GetBytesValue()[:4]); got != want {
			t.Errorf("LEFT of bytes = %q, want %q", got, want)
		}
	})

	t.Run("invalid UTF-8 is kept as is", func(t *testing.T) {
		result, err := engine.Substring(text("\xff\xfea"), num(1))
		if err != nil {
			t.Fatalf("SUBSTRING failed: %v", err)
		}
		if got := result.GetStringValue(); got != "\xff\xfea" {
			t.Errorf("SUBSTRING = %q, want %q", got, "\xff\xfea")
		}
	})

	t.Run("POSITION does not match inside a character", func(t *testing.T) {
		for _, tc := range []struct {
			needle, haystack string
			want             int64
		}{
			{"\xa9", "é", 0},
			{"\xa9", "éé\xa9", 3},
			{"", "é", 1},
			{"é", "aé", 2},
			{"é\xc3", "éé", 0},
			{"é\xc3", "éé\xc3", 2},
			{"\xc3", "é", 0},
			{"\xc3", "aé", 0},
			{"\xa9é", "éé", 0},
			{"\xa9é", "é\xa9é", 2},
		} {
			result, err := engine.Position(text(tc.needle), text(tc.haystack))
			if err != nil {
				t.Fatalf("POSITION failed: %v", err)
			}
			if got := result.GetInt64Value(); got != tc.want {
				t.Errorf("POSITION(%q IN %q) = %d, want %d", tc.needle, tc.haystack, got, tc.want)
			}
		}
	})

	t.Run("POSITION matches a boundary-by-boundary search", func(t *testing.T) {
		pieces := []string{"a", "é", "\xc3", "\xa9", "\xe2\x82", "€"}
		rng := rand.New(rand.NewSource(1))
		randomText := func(n int) string {
			var b strings.Builder
			for range n {
				b.WriteString(pieces[rng.Intn(len(pieces))])
			}
			return b.String()
		}
		for range 2000 {
			haystack, needle := randomText(rng.Intn(8)), randomText(rng.Intn(3))
			want := int64(0)
			for at, i := 0, int64(1); ; i++ {
				if rest := haystack[at:]; strings.HasPrefix(rest, needle) {
					end := 0
					for end < len(needle) {
						_, size := utf8.DecodeRuneInString(rest[end:])
						end += size
					}
					if end == len(needle) {
						want = i
						break
					}
				}
				if at == len(haystack) {
					break
				}
				_, size := utf8.DecodeRuneInString(haystack[at:])
				at += size
			}
			result, err := engine.Position(text(needle), text(haystack))
			if err != nil {
				t.Fatalf("POSITION failed: %v", err)
			}
			if got := result.GetInt64Value(); got != want {
				t.Fatalf("POSITION(%q IN %q) = %d, want %d", needle, haystack, got, want)
			}
		}
	})

	t.Run("SUBSTRING with a huge length", func(t *testing.T) {
		result, err := engine.Substring(str, num(7), num(math.MaxInt64))
		if err != nil {
			t.Fatalf("SUBSTRING failed: %v", err)
		}
		if got := result.GetStringValue(); got != "café" {
			t.Errorf("SUBSTRING = %q, want %q", got, "café")
		}
	})

	t.Run("LENGTH through SQL", func(t *testing.T) {
		result, err := engine.ExecuteSQL(context.Background(), "SELECT LENGTH('naïve café') AS length_value FROM user_events LIMIT 1")
		if err != nil {
			t.Fatalf("ExecuteSQL failed: %v", err)
		}
		if result.Error != nil {
			t.Fatalf("query error: %v", result.Error)
		}
		if len(result.Rows) == 0 || len(result.Rows[0]) == 0 {
			t.Fatalf("no rows returned")
		}
		if got := result.Rows[0][0].ToString(); got != "10" {
			t.Errorf("LENGTH('naïve café') = %s, want 10", got)
		}
	})
}
