package dailyrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/bootstrap"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3lifecycle/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type scriptedDispatcher struct {
	calls []string
	fail  map[string]bool
	// left is an object that cannot be removed.
	left string
}

func (d *scriptedDispatcher) Delete(_ context.Context, a *engine.CompiledAction, e *bootstrap.Entry) error {
	k := a.Bucket + "/" + e.Path + "@" + e.VersionID
	d.calls = append(d.calls, k)
	if d.fail[k] {
		return errors.New("delete failed")
	}
	if d.left == k {
		return fmt.Errorf("%s: %w", k, bootstrap.ErrUnresolved)
	}
	return nil
}

type savingStore struct {
	*fakeStore
	saves     [][]byte
	attempts  int
	failAll   bool
	lostReply bool
}

func (s *savingStore) Read(ctx context.Context, dir, name string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.fakeStore.Read(ctx, dir, name)
}

func (s *savingStore) Save(ctx context.Context, dir, name string, content []byte) error {
	s.attempts++
	if s.failAll {
		return errors.New("filer down")
	}
	s.saves = append(s.saves, content)
	if err := s.fakeStore.Save(ctx, dir, name, content); err != nil {
		return err
	}
	if s.lostReply {
		return errors.New("response lost")
	}
	return nil
}

func checkpointTestView(t *testing.T, prefix string) *engine.Snapshot {
	t.Helper()
	rules := func() []*s3lifecycle.Rule {
		return []*s3lifecycle.Rule{{ID: "r", Status: s3lifecycle.StatusEnabled, Prefix: prefix, ExpirationDays: 1, NoncurrentVersionExpirationDays: 1}}
	}
	e := engine.New()
	e.Compile([]engine.CompileInput{
		{Bucket: "a", Rules: rules()},
		{Bucket: "b", Versioned: true, Rules: rules()},
		{Bucket: "c", Rules: rules()},
	}, engine.CompileOptions{})
	snap := e.Snapshot()
	for _, a := range snap.AllActions() {
		snap.MarkActive(a.Key)
	}
	return snap
}

func checkpointTestFiler() *fakeFiler {
	t1 := time.Now().Add(-30 * 24 * time.Hour)
	t2, t3 := t1.Add(time.Hour), t1.Add(2*time.Hour)
	ver := func(id string, mtime time.Time) *filer_pb.Entry {
		return fileWithExt("v_"+id, mtime, 1, map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)})
	}
	vs := s3_constants.VersionsFolder
	return &fakeFiler{tree: map[string][]*filer_pb.Entry{
		"/buckets/a":          {file("a1", t1, 1), file("a2", t1, 1)},
		"/buckets/b":          {file("b0", t1, 1), versionsDir("k1"+vs, ""), versionsDir("obj"+vs, ""), file("z", t1, 1)},
		"/buckets/b/k1" + vs:  {ver("k1a", t1), ver("k1b", t2)},
		"/buckets/b/obj" + vs: {ver("v1", t1), ver("v2", t2), ver("v3", t3)},
		"/buckets/c":          {file("c1", t1, 1)},
	}}
}

var fullWalk = []string{
	"a/a1@", "a/a2@",
	"b/k1@k1b", "b/k1@k1a", "b/obj@v3", "b/obj@v2", "b/obj@v1", "b/b0@", "b/z@",
	"c/c1@",
}

type checkpointHarness struct {
	t      *testing.T
	client *fakeFiler
	store  *savingStore
	p      *FilerCursorPersister
	stats  *RunStats
	left   string
}

func newCheckpointHarness(t *testing.T) *checkpointHarness {
	store := &savingStore{fakeStore: newFakeStore()}
	return &checkpointHarness{t: t, client: checkpointTestFiler(), store: store, p: &FilerCursorPersister{Store: store}}
}

func (h *checkpointHarness) walk(ctx context.Context, view *engine.Snapshot, shards []int, fail ...string) ([]string, error) {
	d := &scriptedDispatcher{fail: map[string]bool{}, left: h.left}
	for _, f := range fail {
		d.fail[f] = true
	}
	_, err := WalkBuckets(ctx, view, shards, []string{"a", "b", "c"}, FilerListFunc(h.client, "/buckets", view), d, h.stats, h.p)
	return d.calls, err
}

func (h *checkpointHarness) saved(shards []int) WalkCheckpoint {
	cp, found, err := h.p.LoadWalk(context.Background(), shards)
	require.NoError(h.t, err)
	require.True(h.t, found)
	return cp
}

func TestWalkBuckets_ResumedWalkCountsEarlierBucketsAsWalked(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	_, err := h.walk(context.Background(), view, allShards(), "b/obj@v1")
	require.Error(t, err)

	h.stats = &RunStats{}
	_, err = h.walk(context.Background(), view, allShards())
	require.NoError(t, err)
	s := h.stats.Summary()
	assert.Equal(t, 3, s.BucketsWalked)
	assert.Zero(t, s.BucketsFailed)
	assert.Equal(t, int64(5), s.EntriesVisited, "only the rest of b is visited")
}

func TestWalkBuckets_ResumesAfterFailureInsideVersionGroup(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")

	calls, err := h.walk(context.Background(), view, allShards(), "b/obj@v1")
	require.Error(t, err)
	assert.Equal(t, append(fullWalk[:7:7], "c/c1@"), calls, "a failed bucket does not stop the others")
	cp := h.saved(allShards())
	assert.Equal(t, []string{"a", "c"}, cp.Done)
	assert.Equal(t, map[string]string{"b": "1:k1.versions"}, cp.Resume, "the position stays before the unfinished group")
	assert.Equal(t, engine.WalkContentHash(view), cp.ViewHash)

	calls, err = h.walk(context.Background(), view, allShards())
	require.NoError(t, err)
	assert.Equal(t, []string{"b/obj@v3", "b/obj@v2", "b/obj@v1", "b/b0@", "b/z@"}, calls)
	cp = h.saved(allShards())
	assert.Empty(t, cp.Done)
	assert.Empty(t, cp.Resume)

	calls, err = h.walk(context.Background(), view, allShards())
	require.NoError(t, err)
	assert.Equal(t, fullWalk, calls, "after a completed walk the next one is full")
}

// The walk passes an object that cannot be removed and completes. It says so,
// also when it was interrupted after the object.
func TestWalkBuckets_PassesObjectsThatCannotBeRemoved(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	h.stats = &RunStats{}
	h.left = "b/k1@k1b"
	calls, err := h.walk(context.Background(), view, allShards())
	require.ErrorIs(t, err, bootstrap.ErrUnresolved)
	assert.ErrorContains(t, err, h.left)
	assert.Equal(t, fullWalk, calls)
	s := h.stats.Summary()
	assert.Equal(t, 2, s.BucketsWalked)
	assert.Equal(t, 1, s.BucketsFailed)

	calls, err = h.walk(context.Background(), view, allShards(), "b/obj@v1")
	require.Error(t, err)
	require.NotErrorIs(t, err, bootstrap.ErrUnresolved)
	assert.Equal(t, append(fullWalk[:7:7], "c/c1@"), calls, "the walk before was complete")

	calls, err = h.walk(context.Background(), view, allShards())
	require.ErrorIs(t, err, bootstrap.ErrUnresolved, "the object was passed before the interruption")
	assert.NotContains(t, calls, h.left)

	h.left = ""
	calls, err = h.walk(context.Background(), view, allShards())
	require.NoError(t, err)
	assert.Equal(t, fullWalk, calls)
}

func TestWalkBuckets_ResumedWalkReportsTheRecordStart(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	walk := func(fail ...string) (time.Time, error) {
		d := &scriptedDispatcher{fail: map[string]bool{}}
		for _, f := range fail {
			d.fail[f] = true
		}
		return WalkBuckets(context.Background(), view, allShards(), []string{"a", "b", "c"}, FilerListFunc(h.client, "/buckets", view), d, nil, h.p)
	}

	before := time.Now()
	since, err := walk("b/obj@v1")
	require.Error(t, err)
	assert.False(t, since.Before(before))
	assert.Equal(t, since.UnixNano(), h.saved(allShards()).StartedAt.UnixNano())

	name := CursorDir + "/walk-00-15.json"
	var f walkCheckpointFile
	require.NoError(t, json.Unmarshal(h.store.files[name], &f))
	started := time.Now().Add(-48 * time.Hour)
	f.StartedNs = started.UnixNano()
	h.store.files[name], _ = json.Marshal(f)
	since, err = walk()
	require.NoError(t, err)
	assert.Equal(t, started.UnixNano(), since.UnixNano(), "a resumed walk dates from the walk that listed its earlier buckets")

	before = time.Now()
	since, err = walk()
	require.NoError(t, err)
	assert.False(t, since.Before(before), "a full walk dates from its own start")

	_, err = walk("b/obj@v1")
	require.Error(t, err)
	require.NoError(t, json.Unmarshal(h.store.files[name], &f))
	f.StartedNs = 0
	h.store.files[name], _ = json.Marshal(f)
	before = time.Now()
	since, err = walk()
	require.NoError(t, err)
	assert.False(t, since.Before(before), "a record without a start is not resumed")
}

func TestWalkBuckets_CheckpointBoundToViewAndShards(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	_, err := h.walk(context.Background(), view, allShards(), "b/obj@v1")
	require.Error(t, err)

	calls, err := h.walk(context.Background(), checkpointTestView(t, "o"), allShards())
	require.NoError(t, err)
	assert.Equal(t, []string{"b/obj@v3", "b/obj@v2", "b/obj@v1"}, calls, "another rule set walks from the start")

	_, err = h.walk(context.Background(), view, allShards(), "b/obj@v1")
	require.Error(t, err)
	var some []int
	for _, sh := range allShards() {
		if sh != 3 {
			some = append(some, sh)
		}
	}
	calls, err = h.walk(context.Background(), view, some)
	require.NoError(t, err)
	assert.Contains(t, calls, "b/k1@k1b", "another shard set walks from the start")
	assert.Equal(t, map[string]string{"b": "1:k1.versions"}, h.saved(allShards()).Resume, "and keeps its own record")
	assert.Contains(t, h.store.files, CursorDir+"/walk-00-15.json")

	var f walkCheckpointFile
	require.NoError(t, json.Unmarshal(h.store.files[CursorDir+"/walk-00-15.json"], &f))
	f.SavedNs = time.Now().Add(-walkCheckpointMaxAge - time.Hour).UnixNano()
	h.store.files[CursorDir+"/walk-00-15.json"], _ = json.Marshal(f)
	calls, err = h.walk(context.Background(), view, allShards())
	require.NoError(t, err)
	assert.Equal(t, fullWalk, calls, "a record nobody saved for too long is not resumed")
}

func TestWalkBuckets_StuckResumeStartsOver(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	_, err := h.walk(context.Background(), view, allShards(), "b/obj@v2")
	require.Error(t, err)
	before := h.saved(allShards())

	calls, err := h.walk(context.Background(), view, allShards(), "b/obj@v2")
	require.Error(t, err)
	assert.Equal(t, []string{"b/obj@v3", "b/obj@v2"}, calls)
	assert.Equal(t, before, h.saved(allShards()), "a recent record survives a resume without progress")

	var f walkCheckpointFile
	require.NoError(t, json.Unmarshal(h.store.files[CursorDir+"/walk-00-15.json"], &f))
	f.SavedNs = time.Now().Add(-walkCheckpointStallLimit - time.Hour).UnixNano()
	h.store.files[CursorDir+"/walk-00-15.json"], _ = json.Marshal(f)
	calls, err = h.walk(context.Background(), view, allShards(), "b/obj@v2")
	require.Error(t, err)
	assert.Equal(t, []string{"b/obj@v3", "b/obj@v2"}, calls)
	assert.Empty(t, h.saved(allShards()).Done, "a resume stuck for too long is dropped")

	calls, err = h.walk(context.Background(), view, allShards(), "b/obj@v2")
	require.Error(t, err)
	assert.Equal(t, fullWalk[:6], calls[:6], "so the finished buckets get walked again")
}

func TestWalkBuckets_CanceledResumeKeepsCheckpoint(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	_, err := h.walk(context.Background(), view, allShards(), "b/obj@v1")
	require.Error(t, err)
	before := h.saved(allShards())

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = h.walk(ctx, view, allShards())
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, before, h.saved(allShards()), "a walk that could not read the record leaves it alone")
}

func TestWalkBuckets_ClearFailureFailsTheWalk(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	_, err := h.walk(context.Background(), view, allShards(), "b/obj@v1")
	require.Error(t, err)

	h.store.failAll = true
	_, err = h.walk(context.Background(), view, allShards())
	require.Error(t, err, "a record left behind would skip buckets on the next walk")

	h.store.failAll = false
	calls, err := h.walk(context.Background(), view, allShards())
	require.NoError(t, err)
	assert.Equal(t, []string{"b/obj@v3", "b/obj@v2", "b/obj@v1", "b/b0@", "b/z@"}, calls)
}

func TestWalkBuckets_ResumesFromPeriodicSave(t *testing.T) {
	prev := walkCheckpointInterval.Load()
	walkCheckpointInterval.Store(0)
	defer walkCheckpointInterval.Store(prev)

	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	calls, err := h.walk(context.Background(), view, allShards())
	require.NoError(t, err)
	require.Equal(t, fullWalk, calls)

	// Replay a crash right after each periodic save.
	saves := h.store.saves
	require.Greater(t, len(saves), 5)
	left := len(fullWalk)
	for _, content := range saves[:len(saves)-1] {
		var f walkCheckpointFile
		require.NoError(t, json.Unmarshal(content, &f))
		h.store.files[CursorDir+"/walk-00-15.json"] = content
		calls, err := h.walk(context.Background(), view, allShards())
		require.NoError(t, err)
		require.LessOrEqual(t, len(calls), left, "resume after %s", content)
		left = len(calls)
		assert.Equal(t, append([]string(nil), fullWalk[len(fullWalk)-left:]...), calls, "resume after %s", content)
	}
	assert.Zero(t, left)
}

func TestWalkProgress_FreshWalkSavesAtFirstProgress(t *testing.T) {
	h := newCheckpointHarness(t)
	view := checkpointTestView(t, "")
	w := loadWalkProgress(context.Background(), h.p, view, allShards(), []string{"a", "b"})
	w.bucketDone(context.Background(), "a")
	require.Len(t, h.store.saves, 1, "a walk that stalls after its first bucket must already hold the log")
	w.bucketDone(context.Background(), "b")
	assert.Len(t, h.store.saves, 1, "later saves wait for the interval")

	resumed := loadWalkProgress(context.Background(), h.p, view, allShards(), []string{"a", "b", "c"})
	require.True(t, resumed.resumed)
	resumed.bucketDone(context.Background(), "c")
	assert.Len(t, h.store.saves, 1, "a resumed walk already has its record on disk")
}

func TestWalkProgress_FailedPeriodicSaveWaitsForTheInterval(t *testing.T) {
	h := newCheckpointHarness(t)
	h.store.failAll = true
	w := loadWalkProgress(context.Background(), h.p, checkpointTestView(t, ""), allShards(), []string{"a"})
	w.savedAt = time.Now().Add(-time.Hour)
	w.bucketDone(context.Background(), "a")
	w.bucketDone(context.Background(), "a")
	assert.Equal(t, 1, h.store.attempts, "a failed save is retried a full interval later, not on the next entry")
}

func TestWalkProgress_SaveWithLostReplyIsClearedOnCompletion(t *testing.T) {
	h := newCheckpointHarness(t)
	h.store.lostReply = true
	w := loadWalkProgress(context.Background(), h.p, checkpointTestView(t, ""), allShards(), []string{"a", "b"})
	w.savedAt = time.Now().Add(-time.Hour)
	w.bucketDone(context.Background(), "a")
	require.Equal(t, []string{"a"}, h.saved(allShards()).Done)

	h.store.lostReply = false
	w.bucketDone(context.Background(), "b")
	require.NoError(t, w.finish(context.Background(), nil))
	cp := h.saved(allShards())
	assert.Empty(t, cp.Done, "the completed walk clears the record its failed save wrote")
	assert.Empty(t, cp.Resume)
}
