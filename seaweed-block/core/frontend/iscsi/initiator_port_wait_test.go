package iscsi_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A login does not wait for the earlier session without end. It is refused, the
// earlier session keeps the port while its write runs, and a login after that
// write gets in.
func TestALoginIsRefusedWhileAWriteOfTheEarlierSessionStays(t *testing.T) {
	_, addr, b, ctx := startFirstWriteTarget(t, false, func(c *iscsi.TargetConfig) { c.SessionEndWait = 100 * time.Millisecond })
	block := func(fill byte) []byte { return bytes.Repeat([]byte{fill}, 512) }
	old := dialAndLoginOpts(t, addr, onePort)
	sendWrite(t, old, 0, block('o'))
	if err := b.gate.Arrived(ctx, "the write reaches the backend"); err != nil {
		t.Fatal(err)
	}
	second := dialAndRequestLogin(t, addr, onePort)
	wantCutOff(t, old, "the session")
	wantTryLater(t, second, "a login while the write runs")
	// The refused login has no place: the next one still finds the old session.
	wantTryLater(t, dialAndRequestLogin(t, addr, onePort), "another login while the write runs")

	b.gate.Release()
	if err := waits.Poll(ctx, "the write leaves the backend", time.Millisecond, func(context.Context) (bool, error) { return b.left.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	next := dialAndLoginOpts(t, addr, onePort)
	status, _ := next.scsiCmd(t, writeCDB10(0, 1), block('n'), 0)
	expectGood(t, status, "a write of the next session")
	status, got := next.scsiCmd(t, readCDB10(0, 1), nil, 512)
	expectGood(t, status, "a read")
	if !bytes.Equal(got, block('n')) {
		t.Errorf("block 0 reads %.4q, the acknowledged write was %.4q", got, block('n'))
	}
	next.logout(t)
}
