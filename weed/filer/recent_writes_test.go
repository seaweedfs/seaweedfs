package filer

import (
	"testing"
	"time"
)

func TestRecentWritesAreKeptForAWhile(t *testing.T) {
	now := time.Unix(1000, 0)
	r := NewRecentWrites()
	r.now, r.turned = func() time.Time { return now }, now
	r.Note("a")
	now = now.Add(recentWritesKept - time.Second)
	r.Note("b")
	now = now.Add(2 * time.Second)
	r.Note("c")
	if !r.Has("a", now) || !r.Has("b", now) || !r.Has("c", now) || r.Has("d", now) {
		t.Fatal("a write of a moment ago is forgotten, or one never made is there")
	}
	now = now.Add(recentWritesKept - 3*time.Second)
	if !r.Has("b", now) {
		t.Fatalf("b is forgotten before %v", recentWritesKept)
	}
	now = now.Add(3 * recentWritesKept)
	for _, key := range []string{"a", "b", "c"} {
		if r.Has(key, now) {
			t.Fatalf("%s is still there", key)
		}
	}
	r.Note("d")
	if r.Has("c", now) || !r.Has("d", now) {
		t.Fatal("the turn after a quiet time")
	}
	if len(r.current) != 1 || len(r.previous) != 0 {
		t.Fatalf("%d and %d writes held", len(r.current), len(r.previous))
	}
	asked := now
	now = now.Add(recentWritesKept)
	if r.Has("e", now) || !r.Has("e", asked) {
		t.Fatal("a read out for as long as writes are kept is trusted")
	}

	var none *RecentWrites
	none.Note("a")
	if none.Has("a", time.Now()) {
		t.Fatal("a store without replicas notes writes")
	}
}
