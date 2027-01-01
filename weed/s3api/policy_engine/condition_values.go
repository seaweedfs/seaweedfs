package policy_engine

import (
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"
)

// dateForms are those of ISO 8601 that AWS takes, and two without a time zone, which are in UTC.
var dateForms = []string{
	time.RFC3339, "2006-01-02T15:04Z07:00", "2006-01-02", "2006-01", "2006",
	"2006-01-02T15:04:05", "2006-01-02 15:04:05",
}

// ParseDate reads a date of a policy or a request: an ISO 8601 date, or the seconds since 1970.
func ParseDate(value string) (time.Time, error) {
	for _, form := range dateForms {
		if t, err := time.Parse(form, value); err == nil {
			return t, nil
		}
	}
	// 20260131 is more likely a date than a time in 1970, and a later year than 9999 is in milliseconds.
	seconds, err := strconv.ParseFloat(value, 64)
	isDay := len(value) == 8 && strings.Trim(value, "0123456789") == ""
	if err != nil || isDay || strings.Trim(value, "+-.eE0123456789") != "" || math.Abs(seconds) > 253402300799 {
		return time.Time{}, fmt.Errorf("%q is not a date such as 2006-01-02T15:04:05Z, or the seconds since 1970", value)
	}
	// A float64 has the microseconds of these times, not their nanoseconds.
	return time.UnixMicro(int64(math.Round(seconds * 1e6))).UTC(), nil
}

// ParseBool reads true or false in any case.
func ParseBool(value string) (bool, error) {
	return strconv.ParseBool(strings.ToLower(value))
}

// ParseNumber reads a number.
func ParseNumber(value string) (float64, error) {
	number, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(number) || math.IsInf(number, 0) {
		return 0, fmt.Errorf("%q is not a number", value)
	}
	return number, nil
}

// ParseIPRange reads an IP address, or a range of them.
func ParseIPRange(value string) (*net.IPNet, error) {
	if _, ipNet, err := net.ParseCIDR(value); err == nil {
		return ipNet, nil
	}
	ip := net.ParseIP(value)
	if ip == nil {
		return nil, fmt.Errorf("%q is not an IP address or a range of them", value)
	}
	if ip4 := ip.To4(); ip4 != nil {
		ip = ip4
	}
	return &net.IPNet{IP: ip, Mask: net.CIDRMask(8*len(ip), 8*len(ip))}, nil
}

// CheckConditionValue returns an error for a value that an operator cannot compare with. The
// value of a policy variable is not known here.
func CheckConditionValue(operator, value string) error {
	if PolicyVariableRegex.MatchString(value) {
		return nil
	}
	if err := readConditionValue(operator, value); err != nil {
		return fmt.Errorf("condition %s: %w", operator, err)
	}
	return nil
}

func readConditionValue(operator, value string) (err error) {
	base, _ := CutIfExists(operator)
	base = base[strings.Index(base, ":")+1:]
	switch {
	case strings.HasPrefix(base, "Numeric"):
		_, err = ParseNumber(value)
	case strings.HasPrefix(base, "Date"):
		_, err = ParseDate(value)
	case base == "Bool", base == "Null":
		if _, err = ParseBool(value); err != nil {
			err = fmt.Errorf("%q is neither true nor false", value)
		}
	case strings.HasSuffix(base, "IpAddress"):
		_, err = ParseIPRange(value)
	}
	return err
}

// UnusableValueDecides reports whether a value that cannot be compared decides the condition: left
// out, it would make a Deny apply to less, and an Allow with a negated operator to more.
func UnusableValueDecides(operator string, deny bool) bool {
	return strings.Contains(operator, "Not") != deny
}

func hasUnreadable(operator string, values []string) bool {
	return slices.ContainsFunc(values, func(value string) bool { return readConditionValue(operator, value) != nil })
}
