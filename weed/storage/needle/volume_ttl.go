package needle

import (
	"fmt"
	"math"
	"strconv"
)

const (
	// stored unit types
	Empty byte = iota
	Minute
	Hour
	Day
	Week
	Month
	Year
)

type TTL struct {
	Count byte
	Unit  byte
}

var EMPTY_TTL = &TTL{}

// translate a readable ttl to internal ttl
// Supports format example:
// 3m: 3 minutes
// 4h: 4 hours
// 5d: 5 days
// 6w: 6 weeks
// 7M: 7 months
// 8y: 8 years
func ReadTTL(ttlString string) (*TTL, error) {
	count, unit, err := parseTTL(ttlString)
	return fitTtlCount(count, unit), err
}

// ReadTTLSeconds parses a filer TTL that must fit in signed 32-bit seconds.
func ReadTTLSeconds(ttlString string) (int32, error) {
	count, unit, err := parseTTL(ttlString)
	if err != nil {
		return 0, err
	}
	if ttlString != "" && unit == Empty {
		return 0, fmt.Errorf("unknown ttl unit")
	}
	if count < 0 {
		return 0, fmt.Errorf("negative ttl count")
	}
	// Check before multiplication and before fitTtlCount can round down or
	// turn an unrepresentable duration into an empty TTL.
	if scale := ToSeconds(1, unit); scale != 0 && uint64(count) > math.MaxInt32/scale {
		return 0, fmt.Errorf("exceeds maximum of %d seconds", math.MaxInt32)
	}
	return int32(fitTtlCount(count, unit).ToSeconds()), nil
}

func parseTTL(ttlString string) (int, byte, error) {
	if ttlString == "" {
		return 0, Empty, nil
	}
	unit := ttlString[len(ttlString)-1]
	if '0' <= unit && unit <= '9' {
		unit = 'm'
	} else {
		ttlString = ttlString[:len(ttlString)-1]
	}
	count, err := strconv.Atoi(ttlString)
	return count, toStoredByte(unit), err
}

func fitTtlCount(count int, unit byte) *TTL {
	seconds := ToSeconds(count, unit)
	if seconds == 0 {
		return EMPTY_TTL
	}
	if seconds%(3600*24*365) == 0 && seconds/(3600*24*365) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24 * 365)), Unit: Year}
	}
	if seconds%(3600*24*30) == 0 && seconds/(3600*24*30) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24 * 30)), Unit: Month}
	}
	if seconds%(3600*24*7) == 0 && seconds/(3600*24*7) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24 * 7)), Unit: Week}
	}
	if seconds%(3600*24) == 0 && seconds/(3600*24) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24)), Unit: Day}
	}
	if seconds%(3600) == 0 && seconds/(3600) < 256 {
		return &TTL{Count: byte(seconds / (3600)), Unit: Hour}
	}
	if seconds/60 < 256 {
		return &TTL{Count: byte(seconds / 60), Unit: Minute}
	}
	if seconds/(3600) < 256 {
		return &TTL{Count: byte(seconds / (3600)), Unit: Hour}
	}
	if seconds/(3600*24) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24)), Unit: Day}
	}
	if seconds/(3600*24*7) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24 * 7)), Unit: Week}
	}
	if seconds/(3600*24*30) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24 * 30)), Unit: Month}
	}
	if seconds/(3600*24*365) < 256 {
		return &TTL{Count: byte(seconds / (3600 * 24 * 365)), Unit: Year}
	}
	return EMPTY_TTL
}

// storedTTLs interns every count paired with a defined unit. The master decodes
// one per volume in every heartbeat and keeps it for the volume's lifetime, so
// sharing spares a cluster with millions of volume replicas a distinct two-byte
// object for each.
//
// Entries are immutable. Callers must not write through the returned pointer.
var storedTTLs = func() (table [256][Year + 1]TTL) {
	for count := range table {
		for unit := range table[count] {
			table[count][unit] = TTL{Count: byte(count), Unit: byte(unit)}
		}
	}
	return table
}()

func loadTTL(count, unit byte) *TTL {
	if count == 0 && unit == 0 {
		return EMPTY_TTL
	}
	if unit <= Year {
		return &storedTTLs[count][unit]
	}
	return &TTL{Count: count, Unit: unit}
}

// read stored bytes to a ttl
func LoadTTLFromBytes(input []byte) (t *TTL) {
	return loadTTL(input[0], input[1])
}

// read stored bytes to a ttl
func LoadTTLFromUint32(ttl uint32) (t *TTL) {
	return loadTTL(byte(ttl>>8), byte(ttl))
}

// save stored bytes to an output with 2 bytes
func (t *TTL) ToBytes(output []byte) {
	output[0] = t.Count
	output[1] = t.Unit
}

func (t *TTL) ToUint32() (output uint32) {
	if t == nil || t.Count == 0 {
		return 0
	}
	output = uint32(t.Count) << 8
	output += uint32(t.Unit)
	return output
}

func (t *TTL) String() string {
	if t == nil || t.Count == 0 {
		return ""
	}
	if t.Unit == Empty {
		return ""
	}
	countString := strconv.Itoa(int(t.Count))
	switch t.Unit {
	case Minute:
		return countString + "m"
	case Hour:
		return countString + "h"
	case Day:
		return countString + "d"
	case Week:
		return countString + "w"
	case Month:
		return countString + "M"
	case Year:
		return countString + "y"
	}
	return ""
}

func (t *TTL) ToSeconds() uint64 {
	return ToSeconds(int(t.Count), t.Unit)
}

func ToSeconds(count int, unit byte) uint64 {
	switch unit {
	case Empty:
		return 0
	case Minute:
		return uint64(count) * 60
	case Hour:
		return uint64(count) * 60 * 60
	case Day:
		return uint64(count) * 60 * 24 * 60
	case Week:
		return uint64(count) * 60 * 24 * 7 * 60
	case Month:
		return uint64(count) * 60 * 24 * 30 * 60
	case Year:
		return uint64(count) * 60 * 24 * 365 * 60
	}
	return 0
}

func toStoredByte(readableUnitByte byte) byte {
	switch readableUnitByte {
	case 'm':
		return Minute
	case 'h':
		return Hour
	case 'd':
		return Day
	case 'w':
		return Week
	case 'M':
		return Month
	case 'y':
		return Year
	}
	return 0
}

func (t TTL) Minutes() uint32 {
	switch t.Unit {
	case Empty:
		return 0
	case Minute:
		return uint32(t.Count)
	case Hour:
		return uint32(t.Count) * 60
	case Day:
		return uint32(t.Count) * 60 * 24
	case Week:
		return uint32(t.Count) * 60 * 24 * 7
	case Month:
		return uint32(t.Count) * 60 * 24 * 30
	case Year:
		return uint32(t.Count) * 60 * 24 * 365
	}
	return 0
}

func SecondsToTTL(seconds int32) string {
	if seconds == 0 {
		return ""
	}
	if seconds%(3600*24*365) == 0 && seconds/(3600*24*365) < 256 {
		return fmt.Sprintf("%dy", seconds/(3600*24*365))
	}
	if seconds%(3600*24*30) == 0 && seconds/(3600*24*30) < 256 {
		return fmt.Sprintf("%dM", seconds/(3600*24*30))
	}
	if seconds%(3600*24*7) == 0 && seconds/(3600*24*7) < 256 {
		return fmt.Sprintf("%dw", seconds/(3600*24*7))
	}
	if seconds%(3600*24) == 0 && seconds/(3600*24) < 256 {
		return fmt.Sprintf("%dd", seconds/(3600*24))
	}
	if seconds%(3600) == 0 && seconds/(3600) < 256 {
		return fmt.Sprintf("%dh", seconds/(3600))
	}
	if seconds/60 < 256 {
		return fmt.Sprintf("%dm", seconds/60)
	}
	if seconds/(3600) < 256 {
		return fmt.Sprintf("%dh", seconds/(3600))
	}
	if seconds/(3600*24) < 256 {
		return fmt.Sprintf("%dd", seconds/(3600*24))
	}
	if seconds/(3600*24*7) < 256 {
		return fmt.Sprintf("%dw", seconds/(3600*24*7))
	}
	if seconds/(3600*24*30) < 256 {
		return fmt.Sprintf("%dM", seconds/(3600*24*30))
	}
	if seconds/(3600*24*365) < 256 {
		return fmt.Sprintf("%dy", seconds/(3600*24*365))
	}
	return ""
}
