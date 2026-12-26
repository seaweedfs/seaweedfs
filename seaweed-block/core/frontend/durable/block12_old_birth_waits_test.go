package durable_test

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The birth decides the path: a volume born before 1.2 (an old-birth record,
// no birth) starts only with the master. Restarted on its own record with the
// master away, the holder writes NO record and admits no I/O; when the master
// returns it attaches at the assigned level and serves.
func TestBlock12OldBirthRestartWaitsForTheMaster(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	root := t.TempDir()
	before := boundHolder(t, root, fixture)
	view := masterDown()
	p := recordProvider(t, root, fixture, view)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := p.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := waits.Deadline(t, ctx, 10*time.Second)
	defer cancel()
	if err := waits.Absent(wctx, "an old-birth restart writes its record with the master away", time.Second, func() bool {
		return layoutHead(t, fixture).Gen != before.Gen
	}); err != nil {
		t.Fatal(err)
	}
	if b := p.Backend("v1"); b != nil && b.AdmitsIO() == nil {
		t.Fatal("the old-birth holder admits I/O with the master away")
	}
	view.set(v1View().Projection()) // the master returns
	b := openServing(t, p)
	if _, err := b.Write(ctx, 0, block(0x41)); err != nil {
		t.Fatalf("the holder does not serve after the master returned: %v", err)
	}
}
