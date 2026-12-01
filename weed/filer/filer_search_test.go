package filer

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// A page that lost entries to expiry is filled again from its last name. When
// that refill lists nothing, the page still ends at the last name it listed: a
// caller resuming from an empty name would list the directory again.
func TestStreamListKeepsTheLastNameWhenARefillListsNothing(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	putSweepTestEntry(t, store, "/dir", true, 0, time.Now())
	for i := 0; i < 20; i++ {
		crtime := time.Now()
		if i < 5 {
			crtime = crtime.Add(-time.Hour)
		}
		putSweepTestEntry(t, store, fmt.Sprintf("/dir/f%02d", i), false, 60, crtime)
	}

	listed := 0
	last, err := f.StreamListDirectoryEntries(context.Background(), "/dir", "", false, 100, "", "", "", func(*Entry) (bool, error) {
		listed++
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if listed != 15 || last != "f19" {
		t.Fatalf("listed %d entries ending at %q, want 15 ending at f19", listed, last)
	}
}
