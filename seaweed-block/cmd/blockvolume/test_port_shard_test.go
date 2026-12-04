package main_test

import (
	"strconv"
	"testing"
)

func TestWeedPairSlicesNeverMeetAcrossShards(t *testing.T) {
	t.Setenv("SWBLOCK_TEST_PORT_SHARDS", "4")
	for _, eph := range []int{28000, 32768, 40000, 50000, 61000} {
		type span struct{ k, lo, hi int }
		var spans []span
		for k := 1; k <= 4; k++ {
			t.Setenv("SWBLOCK_TEST_PORT_SHARD", strconv.Itoa(k))
			lo, hi := testPortSpan(weedPairRange(eph))
			spans = append(spans, span{k, lo, hi}, span{k, lo + 10000, hi + 10000}) // HTTP, gRPC
		}
		for i, a := range spans {
			for _, b := range spans[i+1:] {
				if a.k != b.k && a.lo < b.hi && b.lo < a.hi {
					t.Fatalf("ephemeral from %d: shard %d [%d, %d) meets shard %d [%d, %d)", eph, a.k, a.lo, a.hi, b.k, b.lo, b.hi)
				}
			}
		}
	}
}

func TestTestPortSpanGivesEachShardItsOwnSlice(t *testing.T) {
	t.Setenv("SWBLOCK_TEST_PORT_SHARDS", "")
	if lo, hi := testPortSpan(10000, 20000); lo != 10000 || hi != 20000 {
		t.Fatalf("unsharded: [%d, %d)", lo, hi)
	}
	t.Setenv("SWBLOCK_TEST_PORT_SHARDS", "4")
	prev := 10000
	for k := 1; k <= 4; k++ {
		t.Setenv("SWBLOCK_TEST_PORT_SHARD", strconv.Itoa(k))
		lo, hi := testPortSpan(10000, 20000)
		if lo != prev || hi-lo != 2500 {
			t.Fatalf("shard %d of 4: [%d, %d); want [%d, %d)", k, lo, hi, prev, prev+2500)
		}
		prev = hi
	}
	for _, bad := range []string{"0", "5", "x"} {
		t.Setenv("SWBLOCK_TEST_PORT_SHARD", bad)
		if lo, hi := testPortSpan(10000, 20000); lo != 10000 || hi != 20000 {
			t.Fatalf("shard %q of 4: [%d, %d); want the whole range", bad, lo, hi)
		}
	}
}
