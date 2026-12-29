package util

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestGetNextDayTsNanoAcrossDST(t *testing.T) {
	// Set TZ before startup. Assigning time.Local here would race with
	// background goroutines that call time.Now.
	if os.Getenv("TZ") != "America/New_York" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "TZ=America/New_York")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("testing in America/New_York: %v\n%s", err, out)
		}
		return
	}

	for _, tc := range []struct {
		cursor time.Time
		want   time.Time
	}{
		{time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC), time.Date(2026, 3, 9, 0, 0, 0, 0, time.UTC)},
		{time.Date(2026, 10, 31, 23, 30, 0, 0, time.UTC), time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)},
	} {
		got := time.Unix(0, GetNextDayTsNano(tc.cursor.UnixNano())).UTC()
		if !got.Equal(tc.want) {
			t.Errorf("next log day after %v = %v, want %v", tc.cursor, got, tc.want)
		}
	}
}
