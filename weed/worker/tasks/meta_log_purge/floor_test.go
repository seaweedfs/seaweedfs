package meta_log_purge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/dirusage"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
)

func TestKeepFromUsesRetentionDayStart(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 15, 30, 0, 0, time.UTC)
	from, byCursor := keepFrom(runNow, 7*day, 0)
	if want := time.Date(2026, 3, 13, 0, 0, 0, 0, time.UTC); !from.Equal(want) || byCursor {
		t.Fatalf("keepFrom = %v %v, want %v false", from, byCursor, want)
	}
}

func TestKeepFromHonorsOlderCursor(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 15, 30, 0, 0, time.UTC)
	cursor := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC).UnixNano()
	from, byCursor := keepFrom(runNow, 7*day, cursor)
	if want := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC); !from.Equal(want) || !byCursor {
		t.Fatalf("keepFrom = %v %v, want %v true", from, byCursor, want)
	}
	newer := time.Date(2026, 3, 19, 0, 0, 0, 0, time.UTC).UnixNano()
	if from, byCursor = keepFrom(runNow, 7*day, newer); byCursor || !from.Equal(time.Date(2026, 3, 13, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("a newer cursor moved the floor to %v", from)
	}
}

func TestKeepFromKeepsDayOfFileHoldingCursor(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 15, 30, 0, 0, time.UTC)
	cursor := time.Date(2026, 3, 1, 0, 0, 10, 0, time.UTC).UnixNano()
	from, _ := keepFrom(runNow, 7*day, cursor)
	if want := time.Date(2026, 2, 28, 0, 0, 0, 0, time.UTC); !from.Equal(want) {
		t.Fatalf("keepFrom = %v, want %v: a file flushed from before midnight holds events after the cursor", from, want)
	}
}

func TestPurgeableDaysKeepsFloorDayAndSkipsOtherNames(t *testing.T) {
	from := time.Date(2026, 3, 13, 0, 0, 0, 0, time.UTC)
	names := []string{"2026-03-11", "2026-03-12", "2026-03-13", "2026-03-14", "notes", "2026-3-1"}
	got := purgeableDays(names, from)
	if want := []string{"2026-03-11", "2026-03-12"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("purgeableDays = %v, want %v", got, want)
	}
}

func TestMaxPathTTL(t *testing.T) {
	fc := filer.NewFilerConf()
	for _, rule := range []*filer_pb.FilerConf_PathConf{
		{LocationPrefix: "/a/", Ttl: "3d"},
		{LocationPrefix: "/b/", Ttl: "2w"},
		{LocationPrefix: "/c/", Replication: "001"},
	} {
		if err := fc.SetLocationConf(rule); err != nil {
			t.Fatal(err)
		}
	}
	if got := maxPathTTL(fc); got != 14*day {
		t.Fatalf("maxPathTTL = %v, want %v", got, 14*day)
	}
}

func TestRetentionTakesLongest(t *testing.T) {
	r := retention{duration: 7 * day, reason: "min_retention_days"}
	r.atLeast(3*day, "short")
	r.atLeast(31*day, "lifecycle")
	r.atLeast(15*day, "ttl")
	if r.duration != 31*day || r.reason != "lifecycle" {
		t.Fatalf("retention = %+v", r)
	}
}

func TestFailingRegisteredFloorStopsRun(t *testing.T) {
	saved := retentionFloors
	t.Cleanup(func() { retentionFloors = saved })
	retentionFloors = nil
	RegisterRetentionFloor("long", func(ctx context.Context, client filer_pb.SeaweedFilerClient) (time.Duration, error) {
		_, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		return 90 * day, err
	})
	newFakeFiler(t).withClient(t, func(client filer_pb.SeaweedFilerClient) {
		r, err := storeRetention(context.Background(), client, filer.NewFilerConf(), 7*day)
		if err != nil || r.duration != 90*day || r.reason != "long" {
			t.Fatalf("storeRetention = %+v, %v", r, err)
		}
		RegisterRetentionFloor("broken", func(ctx context.Context, client filer_pb.SeaweedFilerClient) (time.Duration, error) {
			return 0, errors.New("unavailable")
		})
		if _, err := storeRetention(context.Background(), client, filer.NewFilerConf(), 7*day); err == nil {
			t.Fatal("a failing floor did not stop the run")
		}
	})
}

func TestOldestLiveCursorIgnoresStaleFiles(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	f := newFakeFiler(t)
	live := time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC).UnixNano()
	stale := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	older := time.Date(2026, 2, 25, 0, 0, 0, 0, time.UTC).UnixNano()
	f.put(cursorDirs[0], "cursors-1.json", runNow.Add(-day), `{"rules":{"/a/":{"ts_ns":`+itoa(live)+`},"/b/":{"ts_ns":0},"/idle/":{"ts_ns":`+itoa(stale)+`,"read_ns":`+itoa(live)+`}}}`)
	f.put(cursorDirs[0], "cursors-2.json", runNow.Add(-30*day), `{"rules":{"/a/":{"ts_ns":`+itoa(stale)+`}}}`)
	f.put(cursorDirs[1], "shard-03.json", runNow.Add(-2*day), shardCursor(3, older))
	f.put(cursorDirs[1], "full-pass.json", runNow.Add(-day), `{"version":1,"started_at_ns":1}`)
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		got, err := oldestLiveCursorNs(context.Background(), client, runNow, 0)
		if err != nil || got != older {
			t.Fatalf("oldestLiveCursorNs = %d, %v, want %d", got, err, older)
		}
	})
}

func TestOldestLiveCursorCountsSyncPositions(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	f := newFakeFiler(t)
	synced := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).UnixNano()
	cursor, err := json.Marshal(filer.SyncCursor{
		TsNs:          synced,
		SavedNs:       runNow.Add(-time.Hour).UnixNano(),
		Checkpointed:  true,
		ProcessedTsNs: synced + int64(time.Hour),
		SourcePath:    "/buckets",
		SyncStartedNs: runNow.Add(-2 * time.Hour).UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}
	f.put(filer.SyncCursorDir, "0000000a-0000000000000001.json", runNow.Add(-time.Hour), string(cursor))
	f.put(filer.SyncCursorDir, "0000000b-0000000000000001.json", runNow.Add(-8*day), `{"ts_ns":1}`)
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		got, err := oldestLiveCursorNs(context.Background(), client, runNow, 30*day)
		if err != nil || got != synced {
			t.Fatalf("oldestLiveCursorNs = %d, %v, want %d", got, err, synced)
		}
	})
}

func TestOldestLiveCursorCountsDirUsageCursor(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	f := newFakeFiler(t)
	replayed := time.Date(2026, 3, 10, 0, 0, 0, 0, time.UTC).UnixNano()
	f.put(dirusage.Dir, "cursor-1.json", runNow.Add(-time.Hour), `{"ts_ns":`+itoa(replayed)+`}`)
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		got, err := oldestLiveCursorNs(context.Background(), client, runNow, 0)
		if err != nil || got != replayed {
			t.Fatalf("oldestLiveCursorNs = %d, %v, want %d", got, err, replayed)
		}
	})
}

func shardCursor(id int, tsNs int64) string {
	zero := `"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="`
	return fmt.Sprintf(`{"version":1,"shard_id":%d,"ts_ns":%d,"rule_set_hash":%s,"promoted_hash":%s}`, id, tsNs, zero, zero)
}

func TestOldestLiveCursorRefusesShardReplayRefuses(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	f := newFakeFiler(t)
	f.put(cursorDirs[1], "shard-00.json", runNow, `{}`)
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		if got, err := oldestLiveCursorNs(context.Background(), client, runNow, 0); err == nil {
			t.Fatalf("oldestLiveCursorNs = %d with a shard cursor the replay rejects", got)
		}
	})
}

func TestOldestLiveCursorHoldsWalkStart(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	started := runNow.Add(-3 * day)
	finished := runNow.Add(-2 * day)
	f := newFakeFiler(t)
	f.put(cursorDirs[1], "shard-03.json", runNow.Add(-time.Hour), shardCursor(3, runNow.Add(-time.Hour).UnixNano()))
	f.put(cursorDirs[1], "walk-00-15.json", runNow.Add(-time.Hour), `{"version":1,"shards":[0,15],"done":["b1"],"started_ns":`+itoa(started.UnixNano())+`}`)
	f.put(cursorDirs[1], "walk-16-31.json", runNow.Add(-time.Minute), `{"version":1,"shards":[16,31],"started_ns":`+itoa(finished.UnixNano())+`}`)
	f.put(cursorDirs[1], "walk-32-47.json", runNow.Add(-30*day), `{"version":1,"shards":[32,47],"done":["b1"],"started_ns":`+itoa(runNow.Add(-90*day).UnixNano())+`}`)
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		got, err := oldestLiveCursorNs(context.Background(), client, runNow, 30*day)
		if want := started.Add(-30 * day).UnixNano(); err != nil || got != want {
			t.Fatalf("oldestLiveCursorNs = %v, %v, want %v", time.Unix(0, got).UTC(), err, time.Unix(0, want).UTC())
		}
	})
	f.put(cursorDirs[1], "walk-00-15.json", runNow.Add(-time.Minute), `{"version":1,"shards":[0,15],"started_ns":`+itoa(runNow.Add(-time.Hour).UnixNano())+`}`)
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		got, err := oldestLiveCursorNs(context.Background(), client, runNow, 30*day)
		if want := finished.Add(-30 * day).UnixNano(); err != nil || got != want {
			t.Fatalf("a cleared checkpoint released its hold: %v, %v, want %v", time.Unix(0, got).UTC(), err, time.Unix(0, want).UTC())
		}
	})
}

func TestOldestLiveCursorHoldsWalkPastHugeTTL(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	f := newFakeFiler(t)
	f.put(cursorDirs[1], "walk-00-15.json", runNow, `{"version":1,"shards":[0,15],"done":["b1"],"started_ns":`+itoa(runNow.Add(-day).UnixNano())+`}`)
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		if got, err := oldestLiveCursorNs(context.Background(), client, runNow, math.MaxInt64); err != nil || got != 1 {
			t.Fatalf("oldestLiveCursorNs = %d, %v, want the oldest position", got, err)
		}
	})
}

func TestOldestLiveCursorSeesRewindOrHold(t *testing.T) {
	runNow := time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC)
	started := runNow.Add(-3 * day)
	rewind := started.Add(-30 * day)
	shard := func(tsNs int64) string { return shardCursor(3, tsNs) }
	walk := func(done string, started time.Time) string {
		return `{"version":1,"shards":[0,15],` + done + `"started_ns":` + itoa(started.UnixNano()) + `}`
	}
	f := newFakeFiler(t)
	f.put(cursorDirs[1], "shard-03.json", runNow.Add(-time.Hour), shard(runNow.Add(-time.Hour).UnixNano()))
	f.put(cursorDirs[1], "walk-00-15.json", runNow.Add(-time.Hour), walk(`"done":["b1"],`, started))
	f.afterLookup = func() {
		f.put(cursorDirs[1], "walk-00-15.json", runNow, walk("", started))
		f.put(cursorDirs[1], "shard-03.json", runNow, shard(rewind.UnixNano()))
		f.put(cursorDirs[1], "walk-00-15.json", runNow, walk(`"done":["b1"],`, runNow.Add(-time.Minute)))
	}
	f.withClient(t, func(client filer_pb.SeaweedFilerClient) {
		got, err := oldestLiveCursorNs(context.Background(), client, runNow, 30*day)
		if err != nil || got != rewind.UnixNano() {
			t.Fatalf("oldestLiveCursorNs = %v, %v, want the rewind %v", time.Unix(0, got).UTC(), err, rewind)
		}
	})
}

func TestMinRetentionClampsLargeValues(t *testing.T) {
	for days, want := range map[int64]time.Duration{0: 7 * day, 30: 30 * day, 1 << 62: maxMinRetentionDays * day} {
		got := minRetention(map[string]*plugin_pb.ConfigValue{minRetentionDaysKey: {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: days}}})
		if got != want {
			t.Errorf("minRetention(%d) = %v, want %v", days, got, want)
		}
	}
}
