package dailyrun

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_lifecycle_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/bootstrap"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// scriptedSubscribeStream replays a fixed list, then EOFs like a filer
// honoring UntilNs.
type scriptedSubscribeStream struct {
	grpc.ClientStream
	responses []*filer_pb.SubscribeMetadataResponse
	next      int
}

func (s *scriptedSubscribeStream) Recv() (*filer_pb.SubscribeMetadataResponse, error) {
	if s.next >= len(s.responses) {
		return nil, io.EOF
	}
	resp := s.responses[s.next]
	s.next++
	return resp, nil
}

type scriptedSubscribeClient struct {
	filer_pb.SeaweedFilerClient
	responses []*filer_pb.SubscribeMetadataResponse
}

func (c *scriptedSubscribeClient) SubscribeMetadata(_ context.Context, _ *filer_pb.SubscribeMetadataRequest, _ ...grpc.CallOption) (filer_pb.SeaweedFiler_SubscribeMetadataClient, error) {
	return &scriptedSubscribeStream{responses: c.responses}, nil
}

func subscribeResponse(bucket, key string, mtime time.Time, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{
		TsNs: tsNs,
		EventNotification: &filer_pb.EventNotification{
			NewParentPath: "/buckets/" + bucket,
			NewEntry: &filer_pb.Entry{
				Name:       key,
				Attributes: &filer_pb.FuseAttributes{Mtime: mtime.Unix(), FileSize: 1},
			},
		},
	}
}

// keyForShard finds an object key in bucket that hashes to shardID.
func keyForShard(t *testing.T, bucket string, shardID int) string {
	t.Helper()
	for i := 0; i < 10000; i++ {
		key := "k" + strconv.Itoa(i)
		if s3lifecycle.ShardID(bucket, key) == shardID {
			return key
		}
	}
	t.Fatalf("no key hashes to shard %d", shardID)
	return ""
}

// replayConfig has a 1-day expiration rule, and cursors for the shards that
// are older than the events in responses.
func replayConfig(t *testing.T, bucket string, runNow time.Time, client LifecycleClient, responses []*filer_pb.SubscribeMetadataResponse, shards ...int) (Config, Cursor) {
	t.Helper()
	rule := &s3lifecycle.Rule{ID: "r", Status: s3lifecycle.StatusEnabled, ExpirationDays: 1}
	prior := map[s3lifecycle.ActionKey]engine.PriorState{}
	ruleHash := s3lifecycle.RuleHash(rule)
	for _, k := range s3lifecycle.RuleActionKinds(rule) {
		prior[s3lifecycle.ActionKey{Bucket: bucket, RuleHash: ruleHash, ActionKind: k}] = engine.PriorState{
			BootstrapComplete: true,
			Mode:              engine.ModeEventDriven,
		}
	}
	e := engine.New()
	snap := e.Compile([]engine.CompileInput{{Bucket: bucket, Rules: []*s3lifecycle.Rule{rule}}},
		engine.CompileOptions{PriorStates: prior})

	// Resume from before the events; the cold-start floor would skip them.
	// Hashes must match or runShard takes the recovery branch instead.
	persister := newMemPersister()
	seeded := Cursor{
		TsNs:         runNow.Add(-72 * time.Hour).UnixNano(),
		RuleSetHash:  engine.ReplayContentHash(snap),
		PromotedHash: engine.PromotedHash(snap, engine.MaxEffectiveTTL(snap)),
	}
	for _, sh := range shards {
		require.NoError(t, persister.Save(context.Background(), sh, seeded))
	}
	return Config{
		Shards:      shards,
		BucketsPath: "/buckets",
		Engine:      e,
		FilerClient: &scriptedSubscribeClient{responses: responses},
		Client:      client,
		Persister:   persister,
		Lister:      stubSiblingLister{},
		Now:         func() time.Time { return runNow },
		Stats:       &RunStats{},
	}, seeded
}

func cursorOf(t *testing.T, cfg Config, shard int) Cursor {
	t.Helper()
	c, found, err := cfg.Persister.Load(context.Background(), shard)
	require.NoError(t, err)
	require.True(t, found)
	return c
}

// The second wedge: a drain stopped by a failed dispatch does not read
// its channel any more, the fan-out blocks once the 256 buffer fills, and
// every other shard starves behind it.
func TestRun_StoppedShardDoesNotStarveOthers(t *testing.T) {
	const bucket = "bk"
	stoppedShard, starvedShard := 0, 1
	stoppedKey := keyForShard(t, bucket, stoppedShard)
	starvedKey := keyForShard(t, bucket, starvedShard)

	runNow := time.Now().UTC()
	evTime := runNow.Add(-48 * time.Hour) // past the 1-day expiration
	// Past the 256 buffer, so the fan-out blocks on the stopped shard
	// before reaching the starved shard's event.
	var responses []*filer_pb.SubscribeMetadataResponse
	for i := 0; i < 300; i++ {
		responses = append(responses, subscribeResponse(bucket, stoppedKey, evTime, evTime.UnixNano()+int64(i)))
	}
	responses = append(responses, subscribeResponse(bucket, starvedKey, evTime, runNow.Add(-time.Hour).UnixNano()))

	// Pinned per object, not call index: the shards dispatch concurrently.
	client := &recordingClient{failObject: stoppedKey}
	cfg, seeded := replayConfig(t, bucket, runNow, client, responses, stoppedShard, starvedShard)
	require.Error(t, Run(context.Background(), cfg))

	// Returning isn't enough: dropping the starved shard's events would
	// return just as cleanly.
	assert.Contains(t, client.seenObjects(), starvedKey,
		"the shard behind the stopped one must still get its events")
	assert.Greater(t, cursorOf(t, cfg, starvedShard).TsNs, seeded.TsNs, "starved shard's cursor must advance")
	assert.Equal(t, seeded.TsNs, cursorOf(t, cfg, stoppedShard).TsNs)

	sum := cfg.Stats.Summary()
	assert.Equal(t, PhaseReplay, sum.Phase)
	assert.Equal(t, int64(2), sum.EventsScanned, "the stopped shard stops at its first event")
	assert.Equal(t, map[string]int64{"RPC_ERROR": 1, "DONE": 1}, sum.Outcomes)
	assert.Equal(t, 1, sum.ShardErrors)
}

// An object that cannot be removed keeps the cursor before its event, and the
// objects after it are removed.
func TestRun_UnremovableObjectDoesNotHoldUpItsShard(t *testing.T) {
	const bucket = "bk"
	runNow := time.Now().UTC()
	evTime := runNow.Add(-48 * time.Hour)
	keys := make([]string, 0, 3)
	var responses []*filer_pb.SubscribeMetadataResponse
	for i, e := range fixedShardEntries(t, bucket, 0, 3) {
		keys = append(keys, e.Path)
		responses = append(responses, subscribeResponse(bucket, e.Path, evTime, evTime.UnixNano()+int64(i)))
	}
	client := &recordingClient{outcomeByObject: map[string]s3_lifecycle_pb.LifecycleDeleteOutcome{
		keys[1]: s3_lifecycle_pb.LifecycleDeleteOutcome_RETRY_LATER,
	}}
	cfg, _ := replayConfig(t, bucket, runNow, client, responses, 0)
	require.NoError(t, Run(context.Background(), cfg))
	assert.Equal(t, keys, client.seenObjects())
	assert.Equal(t, evTime.UnixNano(), cursorOf(t, cfg, 0).TsNs, "the cursor waits before the event")
	assert.Equal(t, 1, cfg.Stats.Summary().ShardsHalted)

	// It counts as well if a later delete ends the replay.
	client.failObject = keys[2]
	cfg.FilerClient, cfg.Stats = &scriptedSubscribeClient{responses: responses}, &RunStats{}
	require.Error(t, Run(context.Background(), cfg))
	assert.Equal(t, 1, cfg.Stats.Summary().ShardsHalted)

	// The next run tries again, and moves on.
	client = &recordingClient{}
	cfg.Client = client
	cfg.FilerClient = &scriptedSubscribeClient{responses: responses}
	require.NoError(t, Run(context.Background(), cfg))
	assert.Equal(t, keys[1:], client.seenObjects())
	assert.Equal(t, evTime.UnixNano()+2, cursorOf(t, cfg, 0).TsNs)
}

// The replay has objects of its own to remove when the walk of a pass fails.
func TestRun_FailedWalkDoesNotHoldUpTheReplay(t *testing.T) {
	const bucket = "bk"
	for name, tc := range map[string]struct {
		err    error
		walked bool
	}{
		"filer error":         {errors.New("filer flake"), false},
		"objects left behind": {fmt.Errorf("%w: a", bootstrap.ErrUnresolved), true},
	} {
		t.Run(name, func(t *testing.T) {
			runNow := time.Now().UTC()
			evTime := runNow.Add(-48 * time.Hour)
			key := keyForShard(t, bucket, 0)
			client := &recordingClient{}
			cfg, seeded := replayConfig(t, bucket, runNow, client,
				[]*filer_pb.SubscribeMetadataResponse{subscribeResponse(bucket, key, evTime, evTime.UnixNano())}, 0)
			// A second rule that only a walk serves.
			rules := []*s3lifecycle.Rule{
				{ID: "r", Status: s3lifecycle.StatusEnabled, ExpirationDays: 1},
				{ID: "date", Status: s3lifecycle.StatusEnabled, ExpirationDate: runNow.Add(-time.Hour)},
			}
			snap := cfg.Engine.Compile([]engine.CompileInput{{Bucket: bucket, Rules: rules}}, engine.CompileOptions{})
			for _, a := range snap.AllActions() {
				snap.MarkActive(a.Key)
			}
			seeded.RuleSetHash = engine.ReplayContentHash(snap)
			seeded.PromotedHash = engine.PromotedHash(snap, engine.MaxEffectiveTTL(snap))
			require.NoError(t, cfg.Persister.Save(context.Background(), 0, seeded))
			cfg.Walker = func(context.Context, *engine.Snapshot, []int) (time.Time, error) { return runNow, tc.err }

			require.ErrorIs(t, Run(context.Background(), cfg), tc.err)
			assert.Equal(t, []string{key}, client.seenObjects())
			got := cursorOf(t, cfg, 0)
			assert.Equal(t, evTime.UnixNano(), got.TsNs)
			assert.Equal(t, tc.walked, got.LastWalkedNs == runNow.UnixNano(), "last walked %d", got.LastWalkedNs)
		})
	}
}

// flooredSubscribeClient serves only the events past the request's
// SinceNs, as the filer does, and records each floor it was asked for.
type flooredSubscribeClient struct {
	filer_pb.SeaweedFilerClient
	mu        sync.Mutex
	responses []*filer_pb.SubscribeMetadataResponse
	floors    []int64
}

func (c *flooredSubscribeClient) SubscribeMetadata(_ context.Context, req *filer_pb.SubscribeMetadataRequest, _ ...grpc.CallOption) (filer_pb.SeaweedFiler_SubscribeMetadataClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.floors = append(c.floors, req.SinceNs)
	var served []*filer_pb.SubscribeMetadataResponse
	for _, r := range c.responses {
		if r.TsNs > req.SinceNs {
			served = append(served, r)
		}
	}
	return &scriptedSubscribeStream{responses: served}, nil
}

func TestRun_ColdStartResumedWalkReplaysOlderEventNextPass(t *testing.T) {
	const bucket = "bk"
	const shard = 2
	rule := &s3lifecycle.Rule{ID: "r", Status: s3lifecycle.StatusEnabled, ExpirationDays: 1}
	prior := map[s3lifecycle.ActionKey]engine.PriorState{}
	ruleHash := s3lifecycle.RuleHash(rule)
	for _, k := range s3lifecycle.RuleActionKinds(rule) {
		prior[s3lifecycle.ActionKey{Bucket: bucket, RuleHash: ruleHash, ActionKind: k}] = engine.PriorState{
			BootstrapComplete: true,
			Mode:              engine.ModeEventDriven,
		}
	}
	e := engine.New()
	snap := e.Compile([]engine.CompileInput{{Bucket: bucket, Rules: []*s3lifecycle.Rule{rule}}},
		engine.CompileOptions{PriorStates: prior})
	maxTTL := engine.MaxEffectiveTTL(snap)

	runNow := time.Now().UTC()
	walkedFrom := runNow.Add(-3 * maxTTL)
	evTime := runNow.Add(-2 * maxTTL)
	key := keyForShard(t, bucket, shard)
	laterKey := ""
	for i := 0; laterKey == ""; i++ {
		if k := "later" + strconv.Itoa(i); s3lifecycle.ShardID(bucket, k) == shard {
			laterKey = k
		}
	}
	// The later event is inside the cold-start window; draining it in the
	// first pass would move the cursor past the older one for good.
	filer := &flooredSubscribeClient{responses: []*filer_pb.SubscribeMetadataResponse{
		subscribeResponse(bucket, key, evTime, evTime.UnixNano()),
		subscribeResponse(bucket, laterKey, evTime, runNow.Add(-maxTTL/2).UnixNano()),
	}}
	client := &recordingClient{}
	var walks atomic.Int32
	cfg := Config{
		Shards:      []int{shard},
		BucketsPath: "/buckets",
		Engine:      e,
		FilerClient: filer,
		Client:      client,
		Persister:   newMemPersister(),
		Lister:      stubSiblingLister{},
		Walker: func(context.Context, *engine.Snapshot, []int) (time.Time, error) {
			if walks.Add(1) == 1 {
				return walkedFrom, nil
			}
			return time.Time{}, nil
		},
	}

	cfg.Now = func() time.Time { return runNow }
	require.NoError(t, Run(context.Background(), cfg))
	assert.Empty(t, client.seenObjects(), "a cold start that resumed a walk leaves its window to the next pass")

	cfg.Now = func() time.Time { return runNow.Add(time.Minute) }
	require.NoError(t, Run(context.Background(), cfg))
	require.Len(t, filer.floors, 2)
	assert.Equal(t, runNow.Add(-maxTTL).UnixNano(), filer.floors[0])
	assert.Equal(t, walkedFrom.Add(-maxTTL).UnixNano(), filer.floors[1],
		"the next pass subscribes from the resumed walk start")
	assert.Contains(t, client.seenObjects(), key,
		"the event older than the cold-start floor is replayed on the next pass")
}
