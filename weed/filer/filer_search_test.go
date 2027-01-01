package filer

import (
	"context"
	"fmt"
	"slices"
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

func TestStreamListStopsBeforeExpiryAndPatternRefills(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	now := time.Now()
	putSweepTestEntry(t, store, "/dir", true, 0, now)
	putSweepTestEntry(t, store, "/dir/a", false, 60, now.Add(-time.Hour))
	for _, name := range []string{"b", "c", "d", "e"} {
		putSweepTestEntry(t, store, "/dir/"+name, false, 0, now)
	}

	// Both the expired a and the excluded b would normally trigger a refill.
	listed := 0
	last, err := f.StreamListDirectoryEntries(t.Context(), "/dir", "", false, 5, "", "", "b", func(*Entry) (bool, error) {
		listed++
		return false, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if listed != 1 || last != "c" {
		t.Fatalf("listed %d entries ending at %q, want one ending at c", listed, last)
	}
	if store.getEntry("/dir/a") != nil {
		t.Fatal("stopping the listing skipped cleanup of the expired entry")
	}
}

func TestListDirectoryEntriesMatchesTheWholeNamePattern(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	putSweepTestEntry(t, store, "/dir", true, 0, time.Now())
	for _, name := range []string{"a.txt", "log1.txt", "log2.gz", "log2.txt", "log2.txt.bak"} {
		putSweepTestEntry(t, store, "/dir/"+name, false, 0, time.Now())
	}
	for pattern, want := range map[string][]string{
		"log2.txt": {"log2.txt"},
		"log?.t*":  {"log1.txt", "log2.txt", "log2.txt.bak"},
		"log*.tx?": {"log1.txt", "log2.txt"},
		"?.txt":    {"a.txt"},
		"none":     nil,
	} {
		entries, _, err := f.ListDirectoryEntries(t.Context(), "/dir", "", false, 100, "", pattern, "")
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, entry := range entries {
			got = append(got, entry.Name())
		}
		if !slices.Equal(got, want) {
			t.Errorf("pattern %q lists %v, want %v", pattern, got, want)
		}
	}
}
