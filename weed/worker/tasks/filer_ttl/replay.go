package filer_ttl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lifecycle_xml"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/scheduler"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	cursorDir      = filer.DirectoryEtcSeaweedFS + "/filer_ttl"
	cursorSaveWait = 5 * time.Second
	// cursorTTL is given to the cursors when a TTL rule covers them, so the
	// rule's TTL, which the filer applies to an entry without one, does not
	// drop them between runs.
	cursorTTL = 365 * 24 * time.Hour
)

type ttlRule struct {
	prefix string
	ttlSec int32
}

// ruleCursor is how far a TTL rule's events are done: no event at or before
// TsNs names an entry that is still waiting for its TTL. ReadNs is how far
// the last replay read with no entry left waiting, so the events up to it
// are no longer needed. WalkAtNs, when set, is when the rule is listed again,
// for a live entry the last listing met whose event the replay does not reach.
// Lifecycle is the signature of the fast-path rules the rule's events were
// read under.
type ruleCursor struct {
	TtlSec    int32 `json:"ttl_sec"`
	TsNs      int64 `json:"ts_ns"`
	ReadNs    int64 `json:"read_ns,omitempty"`
	WalkAtNs  int64 `json:"walk_at_ns,omitempty"`
	Lifecycle int64 `json:"lifecycle,omitempty"`
}

type savedCursors struct {
	Rules map[string]ruleCursor `json:"rules"`
}

type runStats struct {
	directories int64
	entries     int64
	events      int64
	expired     int64
	pending     int64
}

// ttlRules returns the filer.conf location rules that set a TTL.
func ttlRules(fc *filer.FilerConf) []ttlRule {
	var rules []ttlRule
	for _, location := range fc.ToProto().Locations {
		ttl, err := needle.ReadTTL(location.GetTtl())
		if err != nil || ttl.ToSeconds() == 0 {
			continue
		}
		rules = append(rules, ttlRule{prefix: location.LocationPrefix, ttlSec: int32(ttl.ToSeconds())})
	}
	sort.Slice(rules, func(i, j int) bool { return rules[i].prefix < rules[j].prefix })
	return rules
}

// outermost drops the prefixes another one in the sorted list encloses.
func outermost(prefixes []string) []string {
	var outer []string
	for _, prefix := range prefixes {
		if n := len(outer); n > 0 && strings.HasPrefix(prefix, outer[n-1]) {
			continue
		}
		outer = append(outer, prefix)
	}
	return outer
}

// owner is the longest TTL rule prefix of path, the rule whose TTL the filer
// stamps on entries written there.
func owner(rules []ttlRule, path string) string {
	found := ""
	for _, rule := range rules {
		if len(rule.prefix) > len(found) && strings.HasPrefix(path, rule.prefix) {
			found = rule.prefix
		}
	}
	return found
}

// lifecycleBuckets holds each bucket's lifecycle rules that stamp object TTLs
// at write time, the opt-in fast path. Any other TTL came from a path rule.
type lifecycleBuckets struct {
	dir   string // the buckets directory, ending in a slash
	rules map[string][]*s3lifecycle.Rule
}

func loadLifecycleBuckets(ctx context.Context, client filer_pb.SeaweedFilerClient, dirBuckets string) (*lifecycleBuckets, error) {
	found := &lifecycleBuckets{dir: strings.TrimSuffix(dirBuckets, "/") + "/", rules: map[string][]*s3lifecycle.Rule{}}
	if dirBuckets == "" {
		return found, nil
	}
	const pageSize = 1024
	for startFrom := ""; ; {
		count := 0
		err := filer_pb.SeaweedList(ctx, client, dirBuckets, "", func(entry *filer_pb.Entry, isLast bool) error {
			count++
			startFrom = entry.Name
			if entry.IsDirectory && string(entry.Extended[s3_constants.ExtLifecycleTtlFastPathKey]) == "true" {
				if rules := stampingRules(entry.Extended[scheduler.BucketLifecycleConfigurationXMLKey]); len(rules) > 0 {
					found.rules[entry.Name] = rules
				}
			}
			return nil
		}, startFrom, false, pageSize)
		if err != nil {
			return nil, fmt.Errorf("lifecycle buckets: %w", err)
		}
		if count < pageSize {
			return found, nil
		}
	}
}

const secondsPerDay = 24 * 60 * 60

// stampingRules are the rules of a lifecycle configuration the fast path
// stamps on writes: enabled, expiring after days that fit a TTL, with no tag
// filter.
func stampingRules(lifecycleXML []byte) (stamping []*s3lifecycle.Rule) {
	rules, err := lifecycle_xml.ParseCanonical(lifecycleXML)
	if err != nil {
		return nil
	}
	for _, r := range rules {
		if r != nil && r.Status == s3lifecycle.StatusEnabled && r.ExpirationDays > 0 &&
			int64(r.ExpirationDays)*secondsPerDay <= math.MaxInt32 && len(r.FilterTags) == 0 {
			stamping = append(stamping, r)
		}
	}
	return stamping
}

// expires reports whether entry is left to the s3_lifecycle job: its TTL is
// the one the fast path stamps on its key and size, the shortest of the
// matching rules. The filer puts the S3 expiry flag on every S3 object it
// gives a TTL, and a path rule's TTL is also on the objects the fast path
// leaves alone, multipart uploads and those written before the rule.
func (l *lifecycleBuckets) expires(entry *filer.Entry) bool {
	if !entry.IsExpireS3Enabled() {
		return false
	}
	rest, under := strings.CutPrefix(string(entry.FullPath), l.dir)
	if !under {
		return false
	}
	bucket, key, _ := strings.Cut(rest, "/")
	size := int64(entry.Size())
	var days int64
	for _, r := range l.rules[bucket] {
		if strings.HasPrefix(key, r.Prefix) &&
			(r.FilterSizeGreaterThan <= 0 || size > r.FilterSizeGreaterThan) &&
			(!r.FilterSizeGreaterThanZero || size > 0) &&
			(r.FilterSizeLessThan <= 0 || size < r.FilterSizeLessThan) &&
			(days == 0 || int64(r.ExpirationDays) < days) {
			days = int64(r.ExpirationDays)
		}
	}
	return days > 0 && int64(entry.TtlSec) == days*secondsPerDay
}

// signature identifies the fast-path rules of the buckets prefix covers, and
// is 0 without any.
func (l *lifecycleBuckets) signature(prefix string) int64 {
	var buckets []string
	for bucket := range l.rules {
		dir := l.dir + bucket + "/"
		if strings.HasPrefix(dir, prefix) || strings.HasPrefix(prefix, dir) {
			buckets = append(buckets, bucket)
		}
	}
	if len(buckets) == 0 {
		return 0
	}
	sort.Strings(buckets)
	var b strings.Builder
	for _, bucket := range buckets {
		fmt.Fprintf(&b, "%q\n", bucket)
		for _, r := range l.rules[bucket] {
			fmt.Fprintf(&b, "%q %d %d %d\n", r.Prefix, r.ExpirationDays, r.FilterSizeGreaterThan, r.FilterSizeLessThan)
			if r.FilterSizeGreaterThanZero {
				b.WriteString("nonempty\n")
			}
		}
	}
	return util.HashStringToLong(b.String())
}

// expiresAt is when the filer's lookups and listings start treating entry as
// gone; ok is false for an entry they never expire, and for one the
// s3_lifecycle job expires.
func expiresAt(entry *filer.Entry, lifecycle *lifecycleBuckets) (deadline time.Time, ok bool) {
	if lifecycle.expires(entry) {
		return time.Time{}, false
	}
	return entry.ExpiresAt()
}

// cursorName is keyed by the store signature, so cursors that filer.sync
// copies into another cluster's store are never read there. The cursors
// saved before v2 had moved past the S3 objects the replay then skipped;
// under the new name every rule is listed once as new.
func cursorName(signature int32) string {
	return fmt.Sprintf("cursors-v2-%d.json", signature)
}

func loadCursors(ctx context.Context, client filer_pb.SeaweedFilerClient, name string) (map[string]ruleCursor, error) {
	content, err := filer.ReadInsideFiler(ctx, client, cursorDir, name)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return map[string]ruleCursor{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read cursors: %w", err)
	}
	var saved savedCursors
	if err := json.Unmarshal(content, &saved); err != nil {
		glog.Warningf("filer_ttl: decode cursors: %v; starting every rule over", err)
	}
	if saved.Rules == nil {
		saved.Rules = map[string]ruleCursor{}
	}
	return saved.Rules, nil
}

// saveCursors runs on its own context, so a run its deadline stopped still
// keeps what it finished.
func saveCursors(client filer_pb.SeaweedFilerClient, rules []ttlRule, name string, cursors map[string]ruleCursor) error {
	content, err := json.Marshal(savedCursors{Rules: cursors})
	if err != nil {
		return err
	}
	var ttlSec int32
	if owner(rules, cursorDir+"/"+name) != "" {
		ttlSec = int32(cursorTTL / time.Second)
	}
	ctx, cancel := context.WithTimeout(context.Background(), cursorSaveWait)
	defer cancel()
	now := time.Now().Unix()
	if err := filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
		Directory: cursorDir,
		Entry: &filer_pb.Entry{
			Name:    name,
			Content: content,
			Attributes: &filer_pb.FuseAttributes{
				Mtime:    now,
				Crtime:   now,
				FileMode: 0644,
				FileSize: uint64(len(content)),
				Md5:      util.Md5(content),
				TtlSec:   ttlSec,
			},
		},
	}); err != nil {
		return fmt.Errorf("save cursors: %w", err)
	}
	return nil
}

// expireByEvents replays each TTL rule's metadata events from its cursor and
// has the filer remove every entry whose TTL has passed. A rule without a
// cursor, or whose TTL changed, is listed first: rows written before its
// replay window are only reached that way, and so are the rows of a rule
// whose unfinished events the filer no longer keeps. A live entry such a
// listing meets that was last written before the window, for example one an
// enclosing rule stamped with its longer TTL, has the rule listed again at
// its deadline. A rule is also listed when the fast-path rules of the buckets
// it covers change, for the objects its replay left to s3_lifecycle.
func expireByEvents(ctx context.Context, client filer_pb.SeaweedFilerClient, rules []ttlRule, stats *runStats) error {
	conf, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		return fmt.Errorf("filer configuration: %w", err)
	}
	name := cursorName(conf.Signature)
	saved, err := loadCursors(ctx, client, name)
	if err != nil {
		return err
	}
	lifecycle, err := loadLifecycleBuckets(ctx, client, conf.DirBuckets)
	if err != nil {
		return err
	}

	runNow := time.Now()
	logStart, err := treewalk.LogStartTsNs(ctx, client)
	if err != nil {
		return fmt.Errorf("metadata log start: %w", err)
	}
	if logStart == 0 {
		// no log kept: the events before now are gone
		logStart = runNow.UnixNano()
	}
	cursors := make(map[string]ruleCursor, len(rules))
	var walk []string
	for _, rule := range rules {
		c, found := saved[rule.prefix]
		stamped := lifecycle.signature(rule.prefix)
		switch {
		case !found || c.TtlSec != rule.ttlSec:
			window := time.Duration(max(rule.ttlSec, c.TtlSec)) * time.Second
			c = ruleCursor{TtlSec: rule.ttlSec, TsNs: runNow.Add(-window).UnixNano()}
		case max(c.TsNs, c.ReadNs) < logStart:
			c = ruleCursor{TtlSec: c.TtlSec, TsNs: logStart - 1}
		case c.WalkAtNs != 0 && c.WalkAtNs <= runNow.UnixNano():
			c.WalkAtNs = 0
		case c.Lifecycle != stamped:
		default:
			cursors[rule.prefix] = c
			continue
		}
		c.Lifecycle = stamped
		cursors[rule.prefix] = c
		walk = append(walk, rule.prefix)
	}
	// The entries of a removed rule now belong to the rule enclosing it,
	// which takes over what that rule's replay had not finished.
	for prefix, c := range saved {
		enclosing := owner(rules, prefix)
		if _, current := cursors[prefix]; current || enclosing == "" {
			continue
		}
		e := cursors[enclosing]
		e.TsNs, e.ReadNs = min(e.TsNs, c.TsNs), min(e.ReadNs, c.ReadNs)
		if c.WalkAtNs != 0 && (e.WalkAtNs == 0 || c.WalkAtNs < e.WalkAtNs) {
			e.WalkAtNs = c.WalkAtNs
		}
		cursors[enclosing] = e
	}
	walking := map[string]bool{}
	for _, prefix := range walk {
		walking[prefix] = true
	}
	recordUnreplayed := func(dir util.FullPath, entry *filer_pb.Entry) {
		prefix := owner(rules, string(dir.Child(entry.Name)))
		if !walking[prefix] {
			return
		}
		deadline, ok := expiresAt(filer.FromPbEntry(string(dir), entry), lifecycle)
		if !ok || !deadline.After(runNow) {
			return
		}
		written := entry.GetAttributes().GetMtime()
		if written == 0 {
			written = entry.GetAttributes().GetCrtime()
		}
		c := cursors[prefix]
		if time.Unix(written, 0).UnixNano() > c.TsNs {
			return
		}
		if c.WalkAtNs == 0 || deadline.UnixNano() < c.WalkAtNs {
			c.WalkAtNs = deadline.UnixNano()
			cursors[prefix] = c
		}
	}

	var failed []string
	unwalked := map[string]bool{}
	for _, prefix := range outermost(walk) {
		if err := walkLocationPrefix(ctx, client, prefix, stats, recordUnreplayed); err != nil {
			failed = append(failed, fmt.Sprintf("walk %s: %v", prefix, err))
			for _, p := range walk {
				if strings.HasPrefix(p, prefix) {
					unwalked[p] = true
				}
			}
		}
	}

	for prefix, c := range saved {
		if _, current := cursors[prefix]; !current && unwalked[owner(rules, prefix)] {
			cursors[prefix] = c
		}
	}
	for _, rule := range rules {
		if unwalked[rule.prefix] {
			if c, found := saved[rule.prefix]; found {
				cursors[rule.prefix] = c
			} else {
				delete(cursors, rule.prefix)
			}
			continue
		}
		c := cursors[rule.prefix]
		tsNs, readNs, err := replayRule(ctx, client, rules, lifecycle, rule.prefix, c.TsNs, runNow, stats)
		c.TsNs, c.ReadNs = tsNs, readNs
		cursors[rule.prefix] = c
		if err != nil {
			failed = append(failed, fmt.Sprintf("replay %s: %v", rule.prefix, err))
		}
	}

	if err := saveCursors(client, rules, name, cursors); err != nil {
		failed = append(failed, err.Error())
	}
	if len(failed) > 0 {
		return errors.New(strings.Join(failed, "; "))
	}
	return nil
}

// replayRule reads the events under prefix after startTsNs up to runNow and
// looks up every entry the rule owns whose TTL has passed; the lookup is what
// makes the filer remove the expired row. It returns how far the events are
// done: the first entry not yet due holds the cursor, so a later run replays
// its event once the TTL has passed. readNs is runNow when the replay read
// to it with no entry left waiting, and 0 otherwise.
func replayRule(ctx context.Context, client filer_pb.SeaweedFilerClient, rules []ttlRule, lifecycle *lifecycleBuckets, prefix string, startTsNs int64, runNow time.Time, stats *runStats) (done, readNs int64, err error) {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	untilNs := runNow.UnixNano()
	stream, err := client.SubscribeMetadata(streamCtx, &filer_pb.SubscribeMetadataRequest{
		ClientName:             "filer_ttl",
		PathPrefix:             prefix,
		SinceNs:                startTsNs,
		UntilNs:                untilNs,
		ClientId:               util.RandomInt32(),
		ClientSupportsBatching: true,
	})
	if err != nil {
		return startTsNs, 0, fmt.Errorf("subscribe: %w", err)
	}

	done, held := startTsNs, false
	finished := func() (int64, int64, error) {
		if held {
			return done, 0, nil
		}
		return done, untilNs, nil
	}
	handle := func(event *filer_pb.SubscribeMetadataResponse) error {
		if event.EventNotification == nil || event.TsNs <= startTsNs {
			return nil
		}
		stats.events++
		waiting, err := expireEventEntry(streamCtx, client, rules, lifecycle, prefix, event, runNow, stats)
		if (waiting || err != nil) && !held {
			held = true
			if done == event.TsNs {
				done--
			}
		}
		if !held {
			done = event.TsNs
		}
		return err
	}
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return finished()
		}
		if err != nil {
			return done, 0, err
		}
		for _, event := range append([]*filer_pb.SubscribeMetadataResponse{resp}, resp.Events...) {
			if event.TsNs > untilNs {
				return finished()
			}
			if err := handle(event); err != nil {
				return done, 0, err
			}
		}
	}
}

// expireEventEntry reports whether the entry an event wrote is still waiting
// for its TTL, after looking it up if the TTL has passed.
func expireEventEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, rules []ttlRule, lifecycle *lifecycleBuckets, prefix string, event *filer_pb.SubscribeMetadataResponse, runNow time.Time, stats *runStats) (waiting bool, err error) {
	notification := event.EventNotification
	if notification.NewEntry == nil {
		return false, nil
	}
	dir := notification.NewParentPath
	if dir == "" {
		dir = event.Directory
	}
	if owner(rules, string(util.NewFullPath(dir, notification.NewEntry.Name))) != prefix {
		return false, nil
	}
	deadline, ok := expiresAt(filer.FromPbEntry(dir, notification.NewEntry), lifecycle)
	if !ok {
		return false, nil
	}
	if deadline.After(runNow) {
		stats.pending++
		return true, nil
	}
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: notification.NewEntry.Name})
	if errors.Is(err, filer_pb.ErrNotFound) {
		stats.expired++
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("lookup %s/%s: %w", dir, notification.NewEntry.Name, err)
	}
	// The filer, whose clock may trail this one, still serves it. A later
	// write that moved its deadline has its own event.
	if live, ok := expiresAt(filer.FromPbEntry(dir, resp.Entry), lifecycle); ok && !live.After(deadline) {
		stats.pending++
		return true, nil
	}
	return false, nil
}
