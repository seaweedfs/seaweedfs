package durable_test

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A LIVE renewal writes NO
// record. A holder restarted on its record with the master down (its one
// opening write) keeps serving when the master returns with the same line:
// no further record write, ever, for a host with 100 volumes as for one.
func TestBlock12LiveRenewalWritesNoRecord(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	root := t.TempDir()
	boundHolder(t, root, fixture)
	// The birth decides the path: an old-birth volume starts with the master
	// (its restart write on the master's line); then the master goes away and
	// returns while the holder lives.
	view := masterDown()
	view.set(v1View().Projection())
	p := recordProvider(t, root, fixture, view)
	openRecovered(t, p)
	opened := layoutHead(t, fixture) // after the one opening (restart) write
	b := openServing(t, p)
	ctx := context.Background()
	view.set(masterDown().Projection()) // the master goes away
	// A volume without a name keeps the public line's stop: with the master
	// away it is not served (a named volume, record-bound, is: its record).
	if _, err := b.Write(ctx, 0, block(0x31)); err == nil {
		t.Fatal("a volume without a name was served with the master away; want refused")
	}
	view.set(v1View().Projection()) // the master returns: the same line (epoch 3, this replica)
	wctx, cancel := waits.Deadline(t, ctx, 10*time.Second)
	defer cancel()
	if err := waits.Absent(wctx, "a record write after the master returned to a live holder", time.Second, func() bool {
		return layoutHead(t, fixture).Gen != opened.Gen
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Write(ctx, 4096, block(0x32)); err != nil {
		t.Fatalf("the holder stopped serving when the master returned: %v", err)
	}
}
