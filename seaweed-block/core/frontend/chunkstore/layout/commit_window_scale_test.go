package layout

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// oneTiBChunks is the chunk count of a 1 TiB volume (4 MiB chunks).
const oneTiBChunks = 262144

// firstCommitNoObjects is a first commit of n new chunks of volume v1 whose
// object check passed (ObjectsChecked): no object is stored, because none is
// looked up.
func firstCommitNoObjects(n int, session string) (*memHead, CommitRequest) {
	next := make(map[uint64]Ref, n)
	for i := 0; i < n; i++ {
		next[uint64(i)] = ref("v1", uint64(i), fmt.Sprintf("c%d", i))
	}
	h := Head{Gen: 1, Epoch: 3, Holder: "srv-a", ClaimID: "k-a", VolumeID: idFor("v1"), Activity: Activity{Kind: ActSnap, Session: session}}
	return &memHead{h: &h}, CommitRequest{Session: session, Next: next, Position: 10, ObjectsChecked: true}
}

// The conditional HEAD update's step does no work that grows with the chunk
// count: everything computed from the request is planned before the HEAD
// read. A 1 TiB commit's update step spent 2.47 s re-deriving the base root
// and re-scanning the manifests inside the 2 s budget, and its retry did it
// again. The test changes both manifests after the HEAD read and before the
// update: a step that reads them again sees a different base (refused); a
// planned step is unaffected. It also bounds the time between the read and
// the update at this size.
func TestCommitUpdateStepDoesNotRereadTheManifests(t *testing.T) {
	st, req := firstCommitNoObjects(oneTiBChunks, "s1")
	var readAt, updateAt time.Time
	st.afterRead = func() {
		readAt = time.Now()
		req.Prev[1<<40] = ref("v1", 1<<40, "planted after the HEAD read") // Prev was empty when planned
		for i := range req.Next {
			delete(req.Next, i)
		}
	}
	st.hook = func() { updateAt = time.Now() }
	req.Prev = map[uint64]Ref{}
	got, err := RunCommit(context.Background(), st, nil, "v1", me, req, CauseCommit)
	if err != nil {
		t.Fatalf("commit whose manifests changed after the HEAD read: %v (the update step re-read them)", err)
	}
	if got.Current == nil {
		t.Fatal("commit applied no root")
	}
	if window := updateAt.Sub(readAt); updateAt.IsZero() || window > 250*time.Millisecond {
		t.Fatalf("update step of a %d-chunk commit took %v between the HEAD read and the update, want under 250ms", oneTiBChunks, window)
	}
}

// unknownOnce applies the first HEAD update and then reports an unknown
// outcome, as a write whose reply is lost.
type unknownOnce struct {
	*memHead
	mu   sync.Mutex
	done bool
}

var errUnknownOutcome = errors.New("update outcome unknown: reply lost")

func (u *unknownOnce) UpdateHead(ctx context.Context, gen uint64, next Head, cause HeadWriteCause) error {
	if err := u.memHead.UpdateHead(ctx, gen, next, cause); err != nil {
		return err
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.done {
		u.done = true
		return errUnknownOutcome
	}
	return nil
}

// countingObjects counts every lookup.
type countingObjects struct {
	*memObjects
	mu    sync.Mutex
	stats int
}

func (c *countingObjects) Stat(ctx context.Context, rel string) (ObjectMeta, bool, error) {
	c.mu.Lock()
	c.stats++
	c.mu.Unlock()
	return c.memObjects.Stat(ctx, rel)
}

// An unknown outcome of a 1 TiB commit is resolved by reading HEAD, never by
// object lookups: the retry finds the commit applied and returns, even when
// it no longer carries the passed check.
func TestUnknownCommitOutcomeAtOneTiBResolvesWithoutLookups(t *testing.T) {
	mh, req := firstCommitNoObjects(oneTiBChunks, "s1")
	st := &unknownOnce{memHead: mh}
	objs := &countingObjects{memObjects: newMemObjects(volRoot)}
	ctx := context.Background()
	if _, err := RunCommit(ctx, st, objs, "v1", me, req, CauseCommit); !errors.Is(err, errUnknownOutcome) {
		t.Fatalf("first attempt: %v, want the unknown outcome", err)
	}
	req.ObjectsChecked = false // the retry may have lost the check
	start := time.Now()
	got, err := RunCommit(ctx, st, objs, "v1", me, req, CauseCommit)
	if err != nil {
		t.Fatalf("retry after the unknown outcome: %v", err)
	}
	if objs.stats != 0 {
		t.Fatalf("retry of an applied commit ran %d object lookups, want 0", objs.stats)
	}
	if got.Current == nil || got.Activity.Kind != ActIdle {
		t.Fatalf("retry returned HEAD %+v, want the applied commit", got)
	}
	t.Logf("retry of a %d-chunk applied commit took %v", oneTiBChunks, time.Since(start).Round(time.Millisecond))
}

// The foreign-reference check reports the smallest changed index held by
// another volume, also among many distinct owners, with the volume's own
// owner first or not; it looks at no more than the first two owners, which
// are ordered by their smallest changed index.
func TestForeignReferenceRefusalAmongManyOwnersNamesTheSmallestIndex(t *testing.T) {
	for _, ownFirst := range []bool{true, false} {
		next := map[uint64]Ref{}
		const owners = 5000
		for i := uint64(0); i < owners; i++ {
			name := fmt.Sprintf("src%04d", i)
			next[100+i] = Ref{Owner: name, OwnerID: idFor(name), Chunk: NameChunk(100+i, []byte(name))}
		}
		if ownFirst {
			next[7] = ref("v1", 7, "own") // the volume's own chunk at a smaller index
		}
		plan, err := PlanCommit("v1", CommitRequest{Session: "s1", Next: next}, false)
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.owners) < owners {
			t.Fatalf("setup: %d changed owners, want at least %d", len(plan.owners), owners)
		}
		at, ok := plan.foreignAt("v1", idFor("v1"))
		if !ok || at != 100 {
			t.Fatalf("own first=%v: foreign reference at %d (found %v), want index 100, the smallest foreign one", ownFirst, at, ok)
		}
	}
	// Control: only the volume's own chunks changed: no foreign reference.
	plan, err := PlanCommit("v1", CommitRequest{Session: "s1", Next: manifest(ref("v1", 1, "a"), ref("v1", 2, "b"))}, false)
	if err != nil {
		t.Fatal(err)
	}
	if at, ok := plan.foreignAt("v1", idFor("v1")); ok {
		t.Fatalf("own chunks only: a foreign reference at %d", at)
	}
}
