package rowingest

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/iceberg-go"
	"github.com/google/uuid"
)

// A value of a primitive field is held, between parsing and appending, as
// bool, int32 (int, date), int64 (long, time, timestamps), float32, float64,
// decimal128.Num, string, [16]byte (uuid) or []byte (binary, fixed).

// textKind tells how a value was written in JSON: a string, a number or a
// boolean literal.
type textKind byte

const (
	textString textKind = '"'
	textNumber textKind = '0'
	textTrue   textKind = 't'
	textFalse  textKind = 'f'
)

const maxSafeJSONInteger = 1<<53 - 1

// parseText converts a JSON scalar to the value of a field of type t.
func parseText(t iceberg.Type, kind textKind, text string) (any, error) {
	switch t := t.(type) {
	case iceberg.BooleanType:
		switch {
		case kind == textTrue || kind == textString && text == "true":
			return true, nil
		case kind == textFalse || kind == textString && text == "false":
			return false, nil
		}
		return nil, errors.New("expects true or false")
	case iceberg.Int32Type, iceberg.Int64Type:
		if kind != textNumber && kind != textString {
			return nil, fmt.Errorf("expects an integer for %s", t)
		}
		return parseInteger(text, t)
	case iceberg.Float32Type, iceberg.Float64Type:
		if kind != textNumber && kind != textString {
			return nil, fmt.Errorf("expects a number for %s", t)
		}
		bits := 64
		if _, ok := t.(iceberg.Float32Type); ok {
			bits = 32
		}
		f, err := parseFloat(text, kind == textString, bits)
		if err != nil {
			return nil, err
		}
		if bits == 32 {
			return float32(f), nil
		}
		return f, nil
	case iceberg.DecimalType:
		if kind != textNumber && kind != textString {
			return nil, fmt.Errorf("expects a number for %s", t)
		}
		return parseDecimal(text, t.Precision(), t.Scale())
	}
	if kind != textString {
		return nil, fmt.Errorf("expects a string for %s", t)
	}
	return parseString(t, text)
}

// parseString converts the string form of a value of type t, which is also
// how JSON writes a map key.
func parseString(t iceberg.Type, text string) (any, error) {
	switch t := t.(type) {
	case iceberg.StringType:
		return text, nil
	case iceberg.DateType:
		return parseDate(text)
	case iceberg.TimeType:
		return parseTimeOfDay(text)
	case iceberg.TimestampType:
		return parseTimestamp(text, false)
	case iceberg.TimestampTzType:
		return parseTimestamp(text, true)
	case iceberg.UUIDType:
		return parseUUID(text)
	case iceberg.BinaryType:
		return decodeBase64(text)
	case iceberg.FixedType:
		b, err := decodeBase64(text)
		if err != nil {
			return nil, err
		}
		if len(b) != t.Len() {
			return nil, fmt.Errorf("holds %d bytes, not the %d of %s", len(b), t.Len(), t)
		}
		return b, nil
	case iceberg.BooleanType, iceberg.Int32Type, iceberg.Int64Type, iceberg.Float32Type, iceberg.Float64Type, iceberg.DecimalType:
		return parseText(t, textString, text)
	}
	return nil, fmt.Errorf("type %s is not supported", t)
}

// numberLexeme splits a JSON number into its sign and a value of
// digits * 10^exp, digits without leading zeros. fractional reports a
// fraction or an exponent.
func numberLexeme(s string) (neg bool, digits string, exp int64, fractional bool, ok bool) {
	i := 0
	if i < len(s) && s[i] == '-' {
		neg = true
		i++
	}
	start := i
	for i < len(s) && isDigit(s[i]) {
		i++
	}
	intPart := s[start:i]
	if intPart == "" || len(intPart) > 1 && intPart[0] == '0' {
		return
	}
	var fracPart string
	if i < len(s) && s[i] == '.' {
		i++
		start = i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		if fracPart = s[start:i]; fracPart == "" {
			return
		}
		fractional = true
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		expNeg := false
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			expNeg = s[i] == '-'
			i++
		}
		start = i
		for i < len(s) && isDigit(s[i]) {
			if exp < 1e12 {
				exp = exp*10 + int64(s[i]-'0')
			}
			i++
		}
		if start == i {
			return
		}
		if expNeg {
			exp = -exp
		}
		fractional = true
	}
	if i != len(s) {
		return
	}
	digits = strings.TrimLeft(intPart+fracPart, "0")
	return neg, digits, exp - int64(len(fracPart)), fractional, true
}

func isDigit(c byte) bool { return '0' <= c && c <= '9' }

// shiftDigits scales digits by 10^shift exactly, failing when that drops a
// nonzero digit or makes more than maxDigits digits.
func shiftDigits(digits string, shift int64, maxDigits int) (string, error) {
	if digits == "" {
		return "", nil
	}
	if shift < 0 {
		trimmed := strings.TrimRight(digits, "0")
		if int64(len(digits)-len(trimmed)) < -shift {
			return "", errLosesDigits
		}
		digits = digits[:int64(len(digits))+shift]
	} else if shift > 0 {
		if int64(len(digits))+shift > int64(maxDigits) {
			return "", errTooManyDigits
		}
		digits += strings.Repeat("0", int(shift))
	}
	if len(digits) > maxDigits {
		return "", errTooManyDigits
	}
	return digits, nil
}

var (
	errLosesDigits   = errors.New("loses digits")
	errTooManyDigits = errors.New("too many digits")
)

func parseInteger(text string, t iceberg.Type) (any, error) {
	neg, digits, exp, fractional, ok := numberLexeme(text)
	if !ok {
		return nil, fmt.Errorf("is not an integer for %s", t)
	}
	if neg && strings.Trim(digits, "0") == "" {
		return nil, errors.New("negative zero is not an integer")
	}
	digits, err := shiftDigits(digits, exp, 19)
	if err == errLosesDigits {
		return nil, errors.New("is not a whole number")
	}
	if err != nil {
		return nil, fmt.Errorf("is out of range for %s", t)
	}
	var magnitude uint64
	if digits != "" {
		if magnitude, err = strconv.ParseUint(digits, 10, 64); err != nil {
			return nil, fmt.Errorf("is out of range for %s", t)
		}
	}
	limit := uint64(math.MaxInt64)
	if _, ok := t.(iceberg.Int32Type); ok {
		limit = math.MaxInt32
	}
	if neg {
		limit++
	}
	if fractional {
		limit = min(limit, maxSafeJSONInteger)
	}
	if magnitude > limit {
		if fractional {
			return nil, fmt.Errorf("is out of range for %s; write an integer beyond 2^53-1 without a fraction or exponent", t)
		}
		return nil, fmt.Errorf("is out of range for %s", t)
	}
	n := int64(magnitude)
	if neg {
		n = -int64(magnitude-1) - 1
	}
	if _, ok := t.(iceberg.Int32Type); ok {
		return int32(n), nil
	}
	return n, nil
}

func parseFloat(text string, quoted bool, bits int) (float64, error) {
	if quoted {
		switch text {
		case "NaN":
			return math.NaN(), nil
		case "Infinity":
			return math.Inf(1), nil
		case "-Infinity":
			return math.Inf(-1), nil
		}
	}
	if _, _, _, _, ok := numberLexeme(text); !ok {
		return 0, errors.New("is not a number")
	}
	f, err := strconv.ParseFloat(text, bits)
	if err != nil {
		return 0, fmt.Errorf("is out of range for a %d-bit float", bits)
	}
	return f, nil
}

func parseDecimal(text string, precision, scale int) (decimal128.Num, error) {
	neg, digits, exp, _, ok := numberLexeme(text)
	if !ok {
		return decimal128.Num{}, fmt.Errorf("is not a decimal for decimal(%d, %d)", precision, scale)
	}
	digits, err := shiftDigits(digits, exp+int64(scale), precision)
	switch err {
	case errLosesDigits:
		return decimal128.Num{}, fmt.Errorf("has nonzero digits beyond scale %d", scale)
	case errTooManyDigits:
		return decimal128.Num{}, fmt.Errorf("has more than %d digits at scale %d", precision, scale)
	}
	n := new(big.Int)
	if digits != "" {
		n.SetString(digits, 10)
	}
	if neg {
		n.Neg(n)
	}
	return decimal128.FromBigInt(n), nil
}

// rescaleDecimal moves an unscaled value at scale from to the column's scale
// and precision without losing a digit.
func rescaleDecimal(n *big.Int, from, precision, scale int) (decimal128.Num, error) {
	if from > scale {
		var rem big.Int
		n, _ = new(big.Int).QuoRem(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(from-scale)), nil), &rem)
		if rem.Sign() != 0 {
			return decimal128.Num{}, fmt.Errorf("has nonzero digits beyond scale %d", scale)
		}
	}
	if from < scale {
		n = new(big.Int).Mul(n, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale-from)), nil))
	}
	if n.CmpAbs(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(precision)), nil)) >= 0 {
		return decimal128.Num{}, fmt.Errorf("has more than %d digits at scale %d", precision, scale)
	}
	return decimal128.FromBigInt(n), nil
}

// parseDate reads YYYY-MM-DD, a four-digit year of the proleptic Gregorian
// calendar, as days from 1970-01-01.
func parseDate(s string) (int32, error) {
	days, ok := dateDays(s)
	if !ok {
		return 0, errors.New("is not a date of the form YYYY-MM-DD")
	}
	return int32(days), nil
}

func dateDays(s string) (int64, bool) {
	if len(s) != 10 || s[4] != '-' || s[7] != '-' {
		return 0, false
	}
	year, ok1 := digitsValue(s[0:4])
	month, ok2 := digitsValue(s[5:7])
	day, ok3 := digitsValue(s[8:10])
	if !ok1 || !ok2 || !ok3 || month < 1 || month > 12 || day < 1 {
		return 0, false
	}
	t := time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC)
	if t.Day() != day {
		return 0, false
	}
	return t.Unix() / 86400, true
}

func digitsValue(s string) (int, bool) {
	n := 0
	for i := 0; i < len(s); i++ {
		if !isDigit(s[i]) {
			return 0, false
		}
		n = n*10 + int(s[i]-'0')
	}
	return n, true
}

const microsPerDay = 86400 * 1_000_000

// parseTimeOfDay reads HH:MM:SS with up to six fractional digits as
// microseconds from midnight.
func parseTimeOfDay(s string) (int64, error) {
	micros, rest, err := timeMicros(s)
	if err != nil {
		return 0, err
	}
	if rest != "" {
		return 0, errors.New("is not a time of the form HH:MM:SS[.ffffff]")
	}
	return micros, nil
}

func timeMicros(s string) (int64, string, error) {
	bad := errors.New("is not a time of the form HH:MM:SS[.ffffff]")
	if len(s) < 8 || s[2] != ':' || s[5] != ':' {
		return 0, "", bad
	}
	hour, ok1 := digitsValue(s[0:2])
	minute, ok2 := digitsValue(s[3:5])
	second, ok3 := digitsValue(s[6:8])
	if !ok1 || !ok2 || !ok3 || hour > 23 || minute > 59 || second > 59 {
		return 0, "", bad
	}
	micros := (int64(hour)*3600 + int64(minute)*60 + int64(second)) * 1_000_000
	rest := s[8:]
	if rest != "" && rest[0] == '.' {
		i := 1
		for i < len(rest) && isDigit(rest[i]) {
			i++
		}
		frac := rest[1:i]
		switch {
		case frac == "":
			return 0, "", bad
		case len(frac) > 6:
			return 0, "", errors.New("has more than 6 fractional digits of a second")
		}
		f, _ := digitsValue(frac + strings.Repeat("0", 6-len(frac)))
		micros += int64(f)
		rest = rest[i:]
	}
	return micros, rest, nil
}

// parseTimestamp reads <date>T<time>, followed by Z or a UTC offset exactly
// when withZone, as microseconds from the epoch in UTC.
func parseTimestamp(s string, withZone bool) (int64, error) {
	if len(s) < 11 || s[10] != 'T' {
		return 0, errors.New("is not a timestamp of the form YYYY-MM-DDTHH:MM:SS[.ffffff]")
	}
	days, ok := dateDays(s[:10])
	if !ok {
		return 0, errors.New("is not a timestamp of the form YYYY-MM-DDTHH:MM:SS[.ffffff]")
	}
	micros, zone, err := timeMicros(s[11:])
	if err != nil {
		return 0, err
	}
	var offset int64
	switch {
	case zone == "" && withZone:
		return 0, errors.New("needs Z or a UTC offset for a timestamp with time zone")
	case zone != "" && !withZone:
		return 0, errors.New("carries a time zone, which a timestamp without time zone does not take")
	case zone == "Z":
	case zone != "":
		hour, ok1 := digitsValue(zone[1:min(3, len(zone))])
		minute, ok2 := digitsValue(zone[min(4, len(zone)):])
		if len(zone) != 6 || zone[0] != '+' && zone[0] != '-' || zone[3] != ':' || !ok1 || !ok2 || hour > 23 || minute > 59 {
			return 0, errors.New("has a malformed UTC offset")
		}
		offset = (int64(hour)*60 + int64(minute)) * 60 * 1_000_000
		if zone[0] == '-' {
			offset = -offset
		}
	}
	return days*microsPerDay + micros - offset, nil
}

func parseUUID(s string) ([16]byte, error) {
	var out [16]byte
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return out, errors.New("is not a hyphenated UUID")
	}
	if _, err := hex.Decode(out[:], []byte(s[0:8]+s[9:13]+s[14:18]+s[19:23]+s[24:36])); err != nil {
		return out, errors.New("is not a hyphenated UUID")
	}
	return out, nil
}

func decodeBase64(s string) ([]byte, error) {
	b, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, errors.New("is not standard padded base64")
	}
	return b, nil
}

// appendValue appends a parsed value to the builder of its field.
func appendValue(b array.Builder, v any) {
	switch b := b.(type) {
	case *array.BooleanBuilder:
		b.Append(v.(bool))
	case *array.Int32Builder:
		b.Append(v.(int32))
	case *array.Int64Builder:
		b.Append(v.(int64))
	case *array.Float32Builder:
		b.Append(v.(float32))
	case *array.Float64Builder:
		b.Append(v.(float64))
	case *array.Decimal128Builder:
		b.Append(v.(decimal128.Num))
	case *array.Date32Builder:
		b.Append(arrow.Date32(v.(int32)))
	case *array.Time64Builder:
		b.Append(arrow.Time64(v.(int64)))
	case *array.TimestampBuilder:
		b.Append(arrow.Timestamp(v.(int64)))
	case *array.StringBuilder:
		b.Append(v.(string))
	case *extensions.UUIDBuilder:
		b.AppendBytes(v.([16]byte))
	case *array.FixedSizeBinaryBuilder:
		b.Append(v.([]byte))
	case *array.BinaryBuilder:
		b.Append(v.([]byte))
	default:
		panic(fmt.Sprintf("rowingest: no append for %T", b))
	}
}

// keyIdentity is a map key compared by value: -0 equals 0 and every NaN
// equals every other.
func keyIdentity(v any) any {
	switch v := v.(type) {
	case []byte:
		return string(v)
	case float64:
		if v == 0 {
			return float64(0)
		}
		if math.IsNaN(v) {
			return "NaN"
		}
	case float32:
		if v == 0 {
			return float32(0)
		}
		if v != v {
			return "NaN"
		}
	}
	return v
}

// defaultAppender compiles a field's write-default, as metadata JSON or as
// an iceberg-go value, into what appends it.
func defaultAppender(f *field, def any) (func(array.Builder), int64, error) {
	if !isPrimitive(f.typ) {
		return nil, 0, fmt.Errorf("a default for %s is not supported", f.typ)
	}
	v, err := defaultValue(f.typ, def)
	if err != nil {
		return nil, 0, err
	}
	return func(b array.Builder) { appendValue(b, v) }, valueBytes(f, v), nil
}

func defaultValue(t iceberg.Type, def any) (any, error) {
	switch d := def.(type) {
	case bool:
		if d {
			return parseText(t, textTrue, "true")
		}
		return parseText(t, textFalse, "false")
	case float64:
		if _, ok := t.(iceberg.Int64Type); ok && math.Abs(d) > maxSafeJSONInteger {
			return nil, errors.New("is beyond 2^53-1, where decoding the table metadata may have rounded it")
		}
		return parseText(t, textNumber, strconv.FormatFloat(d, 'f', -1, 64))
	case float32:
		return parseText(t, textNumber, strconv.FormatFloat(float64(d), 'f', -1, 32))
	case json.Number:
		return parseText(t, textNumber, d.String())
	case int:
		return parseText(t, textNumber, strconv.Itoa(d))
	case int32:
		return parseText(t, textNumber, strconv.FormatInt(int64(d), 10))
	case int64:
		return parseText(t, textNumber, strconv.FormatInt(d, 10))
	case iceberg.Date:
		if _, ok := t.(iceberg.DateType); ok {
			return int32(d), nil
		}
	case iceberg.Time:
		if _, ok := t.(iceberg.TimeType); ok {
			return int64(d), nil
		}
	case iceberg.Timestamp:
		switch t.(type) {
		case iceberg.TimestampType, iceberg.TimestampTzType:
			return int64(d), nil
		}
	case uuid.UUID:
		if _, ok := t.(iceberg.UUIDType); ok {
			return [16]byte(d), nil
		}
	case iceberg.Decimal:
		if dt, ok := t.(iceberg.DecimalType); ok {
			return rescaleDecimal(d.Val.BigInt(), d.Scale, dt.Precision(), dt.Scale())
		}
	case []byte, iceberg.BinaryLiteral, iceberg.FixedLiteral:
		return defaultBytes(t, bytesOf(d))
	case string:
		switch t.(type) {
		case iceberg.BinaryType, iceberg.FixedType:
			b, err := hex.DecodeString(d)
			if err != nil {
				return nil, errors.New("is not hex")
			}
			return defaultBytes(t, b)
		}
		return parseString(t, d)
	}
	return nil, fmt.Errorf("a %T default does not fit %s", def, t)
}

func bytesOf(v any) []byte {
	switch v := v.(type) {
	case iceberg.BinaryLiteral:
		return v
	case iceberg.FixedLiteral:
		return v
	}
	return v.([]byte)
}

func defaultBytes(t iceberg.Type, raw []byte) (any, error) {
	switch t := t.(type) {
	case iceberg.BinaryType:
		return raw, nil
	case iceberg.FixedType:
		if len(raw) != t.Len() {
			return nil, fmt.Errorf("holds %d bytes, not the %d of %s", len(raw), t.Len(), t)
		}
		return raw, nil
	}
	return nil, fmt.Errorf("bytes do not fit %s", t)
}
