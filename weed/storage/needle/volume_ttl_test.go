package needle

import (
	"math"
	"testing"
)

func TestTTLReadWrite(t *testing.T) {
	ttl, _ := ReadTTL("")
	if ttl.Minutes() != 0 {
		t.Errorf("empty ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("9")
	if ttl.Minutes() != 9 {
		t.Errorf("9 ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("8m")
	if ttl.Minutes() != 8 {
		t.Errorf("8m ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("5h")
	if ttl.Minutes() != 300 {
		t.Errorf("5h ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("5d")
	if ttl.Minutes() != 5*24*60 {
		t.Errorf("5d ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("50d")
	if ttl.Minutes() != 50*24*60 {
		t.Errorf("50d ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("365d")
	if ttl.Minutes() != 365*24*60 {
		t.Errorf("365d ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("730d")
	if ttl.Minutes() != 730*24*60 {
		t.Errorf("730d ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("5w")
	if ttl.Minutes() != 5*7*24*60 {
		t.Errorf("5w ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("5M")
	if ttl.Minutes() != 5*30*24*60 {
		t.Errorf("5M ttl:%v", ttl)
	}

	ttl, _ = ReadTTL("5y")
	if ttl.Minutes() != 5*365*24*60 {
		t.Errorf("5y ttl:%v", ttl)
	}

	output := make([]byte, 2)
	ttl.ToBytes(output)
	ttl2 := LoadTTLFromBytes(output)
	if ttl.Minutes() != ttl2.Minutes() {
		t.Errorf("ttl:%v ttl2:%v", ttl, ttl2)
	}

	ttl3 := LoadTTLFromUint32(ttl.ToUint32())
	if ttl.Minutes() != ttl3.Minutes() {
		t.Errorf("ttl:%v ttl3:%v", ttl, ttl3)
	}

}

func TestLoadTTLIsInterned(t *testing.T) {
	for count := 0; count < 256; count++ {
		for unit := 0; unit < 256; unit++ {
			got := LoadTTLFromBytes([]byte{byte(count), byte(unit)})
			if got.Count != byte(count) || got.Unit != byte(unit) {
				if count == 0 && unit == 0 {
					continue
				}
				t.Fatalf("count %d unit %d: got %+v", count, unit, got)
			}
			if fromUint32 := LoadTTLFromUint32(got.ToUint32()); count != 0 && *fromUint32 != *got {
				t.Fatalf("count %d unit %d: uint32 round trip gave %+v", count, unit, fromUint32)
			}
		}
	}
	if LoadTTLFromBytes([]byte{3, Day}) != LoadTTLFromBytes([]byte{3, Day}) {
		t.Error("expected repeated loads of the same stored ttl to share one value")
	}
	if LoadTTLFromBytes([]byte{0, 0}) != EMPTY_TTL {
		t.Error("expected a zero ttl to stay EMPTY_TTL")
	}
}

func TestReadTTLRefusesAnUnknownUnit(t *testing.T) {
	for _, input := range []string{"90s", "3D", "4H", "1Y"} {
		if ttl, err := ReadTTL(input); err == nil {
			t.Errorf("ReadTTL(%q) = %q, want an error", input, ttl)
		}
	}
}

func TestReadTTLRefusesANegativeCount(t *testing.T) {
	for _, input := range []string{"-3d", "-5"} {
		if ttl, err := ReadTTL(input); err == nil {
			t.Errorf("ReadTTL(%q) = %q, want an error", input, ttl)
		}
	}
}

func TestReadTTLSeconds(t *testing.T) {
	for input, want := range map[string]int32{
		"": 0, "0y": 0, "5": 300, "257m": 4 * 3600,
		"35791394m": 68 * 365 * 24 * 3600, // largest whole-minute int32 duration, rounded down
	} {
		if got, err := ReadTTLSeconds(input); err != nil || got != want {
			t.Errorf("ReadTTLSeconds(%q) = %d, %v, want %d", input, got, err, want)
		}
	}
	for _, input := range []string{
		"-1", "100Y", "35791395m", "69y", "100y", "256y",
		"4611686018427387904m", // multiplying by 60 wraps uint64 to zero
		"999999999999999999999999y",
	} {
		if got, err := ReadTTLSeconds(input); err == nil {
			t.Errorf("ReadTTLSeconds(%q) = %d, want error", input, got)
		}
	}
}

// The TTL of a volume lasts as long as that of a file, or a little longer.
func TestSecondsToTTLDoesNotEndEarly(t *testing.T) {
	for seconds, want := range map[int32]string{
		0: "", -1: "", 1: "1m", 59: "1m", 60: "1m", 61: "2m", 5400: "90m", 3600: "1h", 255 * 60: "255m", 255*60 + 1: "5h",
		100000: "28h", 86400: "1d", 1000000: "12d", 7 * 86400: "1w", 30 * 86400: "1M", 365 * 86400: "1y", 366 * 86400: "53w", 269*86400 + 1: "9M", math.MaxInt32: "69y",
	} {
		got := SecondsToTTL(seconds)
		if got != want {
			t.Errorf("%d seconds: %q, want %q", seconds, got, want)
		}
		if ttl, err := ReadTTL(got); err != nil || int64(ttl.ToSeconds()) < int64(seconds) {
			t.Errorf("%d seconds: %q lasts %d (%v)", seconds, got, ttl.ToSeconds(), err)
		}
	}
}
