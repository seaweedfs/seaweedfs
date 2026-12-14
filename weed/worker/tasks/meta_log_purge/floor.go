package meta_log_purge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/dirusage"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/dailyrun"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/dispatcher"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/scheduler"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

const (
	logDayLayout = "2006-01-02"
	day          = 24 * time.Hour
	// CursorStaleAfter: a cursor not saved for this long belongs to a job
	// that is not running, so it does not hold the log back.
	CursorStaleAfter = 7 * day
)

// cursorDirs hold the saved positions of the jobs that replay the metadata log.
var cursorDirs = []string{
	filer.DirectoryEtcSeaweedFS + "/filer_ttl",
	dailyrun.CursorDir,
	filer.SyncCursorDir,
	dirusage.Dir,
}

// RetentionFloor reports how long the metadata log of the store behind client
// must be kept for a feature the job does not know about.
type RetentionFloor func(ctx context.Context, client filer_pb.SeaweedFilerClient) (time.Duration, error)

var (
	retentionFloorsLock sync.Mutex
	retentionFloors     []namedFloor
)

type namedFloor struct {
	name  string
	floor RetentionFloor
}

// RegisterRetentionFloor adds a minimum retention every run honors. A floor
// that returns an error stops the run before anything is purged.
func RegisterRetentionFloor(name string, floor RetentionFloor) {
	retentionFloorsLock.Lock()
	defer retentionFloorsLock.Unlock()
	retentionFloors = append(retentionFloors, namedFloor{name: name, floor: floor})
}

type retention struct {
	duration     time.Duration
	reason       string
	lifecycleTTL time.Duration
}

func (r *retention) atLeast(d time.Duration, reason string) {
	if d > r.duration {
		r.duration, r.reason = d, reason
	}
}

// storeRetention is the longest time the store's metadata log must reach back.
func storeRetention(ctx context.Context, client filer_pb.SeaweedFilerClient, fc *filer.FilerConf, minRetention time.Duration) (retention, error) {
	r := retention{duration: minRetention, reason: "min_retention_days"}
	if minRetention <= 0 {
		r.reason = "the log being written"
	}
	if ttl := maxPathTTL(fc); ttl > 0 {
		r.atLeast(plusDay(ttl), "filer.conf TTL")
	}
	lifecycleTTL, err := maxLifecycleTTL(ctx, client)
	if err != nil {
		return r, err
	}
	if lifecycleTTL > 0 {
		r.lifecycleTTL = lifecycleTTL
		r.atLeast(plusDay(lifecycleTTL), "S3 lifecycle rules")
	}
	retentionFloorsLock.Lock()
	floors := append([]namedFloor(nil), retentionFloors...)
	retentionFloorsLock.Unlock()
	for _, f := range floors {
		d, err := f.floor(ctx, client)
		if err != nil {
			return r, fmt.Errorf("%s: %w", f.name, err)
		}
		r.atLeast(d, f.name)
	}
	return r, nil
}

// plusDay is d plus a day, held at the largest duration instead of wrapping.
func plusDay(d time.Duration) time.Duration {
	if d > math.MaxInt64-day {
		return math.MaxInt64
	}
	return d + day
}

func maxPathTTL(fc *filer.FilerConf) time.Duration {
	var longest time.Duration
	for _, location := range fc.ToProto().Locations {
		ttl, err := needle.ReadTTL(location.GetTtl())
		if err != nil {
			continue
		}
		if d := time.Duration(ttl.ToSeconds()) * time.Second; d > longest {
			longest = d
		}
	}
	return longest
}

func maxLifecycleTTL(ctx context.Context, client filer_pb.SeaweedFilerClient) (time.Duration, error) {
	conf, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		return 0, fmt.Errorf("filer configuration: %w", err)
	}
	bucketsPath := conf.GetDirBuckets()
	if bucketsPath == "" {
		bucketsPath = "/buckets"
	}
	inputs, parseErrors, err := scheduler.LoadCompileInputs(ctx, client, bucketsPath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("load lifecycle rules: %w", err)
	}
	if len(parseErrors) > 0 {
		return 0, fmt.Errorf("lifecycle configuration of bucket %s: %w", parseErrors[0].Bucket, parseErrors[0].Err)
	}
	// AllActivePriorStates activates disabled rules too.
	enabled := inputs[:0]
	for _, in := range inputs {
		var rules []*s3lifecycle.Rule
		for _, rule := range in.Rules {
			if rule != nil && rule.Status == s3lifecycle.StatusEnabled {
				rules = append(rules, rule)
			}
		}
		if len(rules) > 0 {
			in.Rules = rules
			enabled = append(enabled, in)
		}
	}
	inputs = enabled
	if len(inputs) == 0 {
		return 0, nil
	}
	eng := engine.New()
	eng.Compile(inputs, engine.CompileOptions{PriorStates: scheduler.AllActivePriorStates(inputs)})
	return engine.MaxEffectiveTTL(eng.Snapshot()), nil
}

type savedCursor struct {
	TsNs      int64 `json:"ts_ns"`
	StartedNs int64 `json:"started_ns"`
	Rules     map[string]struct {
		TsNs   int64 `json:"ts_ns"`
		ReadNs int64 `json:"read_ns"`
	} `json:"rules"`
}

// oldestLiveCursorNs is the oldest position a running replay job still has
// to read from, or 0 when there is none. A lifecycle walk replays from its
// start minus lifecycleTTL once it completes, and it clears its checkpoint
// before its shards save that rewind, so a finished checkpoint holds too.
// Checkpoints are read before the shard cursors: a later walk replaces a
// checkpoint only after the rewind it held for is saved.
func oldestLiveCursorNs(ctx context.Context, client filer_pb.SeaweedFilerClient, runNow time.Time, lifecycleTTL time.Duration) (int64, error) {
	var oldest int64
	note := func(tsNs int64) {
		if tsNs > 0 && (oldest == 0 || tsNs < oldest) {
			oldest = tsNs
		}
	}
	shardCursors := &dailyrun.FilerCursorPersister{Store: dispatcher.NewFilerStoreClient(client)}
	for _, dir := range cursorDirs {
		var walks, names []string
		err := filer_pb.SeaweedList(ctx, client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
			if entry.IsDirectory || runNow.Sub(time.Unix(entry.GetAttributes().GetMtime(), 0)) > CursorStaleAfter {
				return nil
			}
			if strings.HasPrefix(entry.Name, dailyrun.WalkCheckpointPrefix) {
				walks = append(walks, entry.Name)
			} else {
				names = append(names, entry.Name)
			}
			return nil
		}, "", false, math.MaxInt32)
		if errors.Is(err, filer_pb.ErrNotFound) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("list %s: %w", dir, err)
		}
		for _, name := range append(walks, names...) {
			if shardID, ok := shardCursorID(dir, name); ok {
				c, found, err := shardCursors.Load(ctx, shardID)
				if err != nil {
					return 0, err
				}
				if found {
					note(c.TsNs)
				}
				continue
			}
			content, err := filer.ReadInsideFiler(ctx, client, dir, name)
			if errors.Is(err, filer_pb.ErrNotFound) {
				continue
			}
			if err != nil {
				return 0, fmt.Errorf("read %s/%s: %w", dir, name, err)
			}
			var c savedCursor
			if err := json.Unmarshal(content, &c); err != nil {
				return 0, fmt.Errorf("decode %s/%s: %w", dir, name, err)
			}
			note(c.TsNs)
			if c.StartedNs > 0 {
				note(max(c.StartedNs-int64(lifecycleTTL), 1))
			}
			for _, rule := range c.Rules {
				note(max(rule.TsNs, rule.ReadNs))
			}
		}
	}
	return oldest, nil
}

// shardCursorID is the shard of a daily-replay cursor file, read with the
// replay's own loader so the purge refuses what the replay refuses.
func shardCursorID(dir, name string) (int, bool) {
	var id int
	if dir != dailyrun.CursorDir {
		return 0, false
	}
	if _, err := fmt.Sscanf(name, "shard-%d.json", &id); err != nil || fmt.Sprintf("shard-%02d.json", id) != name {
		return 0, false
	}
	return id, true
}

// SafeKeepFrom is the start of the oldest log day the store behind client
// must keep, and what holds it there. Every input is read before it returns,
// so an error means nothing may be purged.
func SafeKeepFrom(ctx context.Context, client filer_pb.FilerClient, lookup wdclient.HasLookupFileIdFunction, minRetention time.Duration, runNow time.Time) (time.Time, string, error) {
	fc, err := filer.ReadFilerConfFromClient(ctx, client, lookup)
	if err != nil {
		return time.Time{}, "", fmt.Errorf("read filer.conf: %w", err)
	}
	var from time.Time
	var reason string
	err = client.WithFilerClient(false, func(c filer_pb.SeaweedFilerClient) error {
		r, err := storeRetention(ctx, c, fc, minRetention)
		if err != nil {
			return err
		}
		cursorNs, err := oldestLiveCursorNs(ctx, c, runNow, r.lifecycleTTL)
		if err != nil {
			return err
		}
		var byCursor bool
		from, byCursor = keepFrom(runNow, r.duration, cursorNs)
		reason = r.reason
		if byCursor {
			reason = "replay cursor"
		}
		return nil
	})
	if err != nil {
		return time.Time{}, "", err
	}
	return from, reason, nil
}

// keepFrom is the start of the oldest log day to keep: the day of the first
// file a read from runNow-retention, or from an older live cursor, lists.
func keepFrom(runNow time.Time, retention time.Duration, oldestCursorNs int64) (time.Time, bool) {
	from := runNow.UTC().Add(-retention)
	byCursor := false
	if oldestCursorNs > 0 {
		if cursor := time.Unix(0, oldestCursorNs).UTC(); cursor.Before(from) {
			from, byCursor = cursor, true
		}
	}
	return time.Unix(0, filer.PersistedLogScanStartTsNs(from)).UTC().Truncate(day), byCursor
}

// purgeableDays are the log day names whose whole day ends before from.
func purgeableDays(names []string, from time.Time) []string {
	var days []string
	for _, name := range names {
		t, err := time.Parse(logDayLayout, name)
		if err != nil {
			continue
		}
		if !t.Add(day).After(from) {
			days = append(days, name)
		}
	}
	return days
}
