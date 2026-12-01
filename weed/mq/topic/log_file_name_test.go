package topic

import (
	"sort"
	"testing"
	"time"
)

func TestLogFileNamesSortByTimeThenOffset(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	if got, want := LogFileName(second, 200), "2026-11-30-10-00-05.00000000000000000200"; got != want {
		t.Fatalf("LogFileName = %q, want %q", got, want)
	}
	ordered := []string{
		PartitionFenceName,
		"2026-11-30-10-00-04",
		LogFileName(second.Add(-time.Second), 9999),
		"2026-11-30-10-00-05",
		LogFileName(second, 9),
		LogFileName(second, 10),
		LogFileName(second, 100000000000),
		LogFileName(second.Add(time.Second), 0),
	}
	names := append([]string(nil), ordered...)
	sort.Sort(sort.Reverse(sort.StringSlice(names)))
	sort.Strings(names)
	for i := range ordered {
		if names[i] != ordered[i] {
			t.Fatalf("sorted %v, want %v", names, ordered)
		}
	}
}

func TestParseLogFileTimeAcceptsBothNamings(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	for _, name := range []string{"2026-11-30-10-00-05", LogFileName(second, 0), LogFileName(second, 123456)} {
		got, err := ParseLogFileTime(name)
		if err != nil || !got.Equal(second) {
			t.Errorf("ParseLogFileTime(%q) = %v, %v", name, got, err)
		}
		if prefix := LogFileTimePrefix(name); prefix != "2026-11-30-10-00-05" {
			t.Errorf("LogFileTimePrefix(%q) = %q", name, prefix)
		}
	}
	for _, name := range []string{PartitionFenceName, "checkpoint.offset", "2026-11-30-10-00-05.parquet", "2026-11-30-10-00-05.", "2026-11-30-10-00-05x1", "2026-11-30-10-00"} {
		if _, err := ParseLogFileTime(name); err == nil {
			t.Errorf("ParseLogFileTime(%q) parsed a non-log file", name)
		}
	}
}
