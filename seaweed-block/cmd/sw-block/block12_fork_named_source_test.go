package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// THE FORK AT THE COMMAND's ENTRY, FOR A NAMED SOURCE (the test the trace
// owed, for the OLD restore only): 'ops chunk restore' is the fork of the
// older form (a target that reads a source's snapshot). The command forwards
// to the master once and decides nothing itself. The master refuses a named
// source in one of two ways, and the command is given each here:
//
//	RESTORE_SOURCE_NAMED      a named volume THE MASTER KNOWS (it has a
//	                          master record whose VOLUME object says named):
//	                          refused before anything exists for the target
//	                          (TestBlock12RestoreFromANamedSourceRefusedBeforeTheTarget).
//	RESTORE_SOURCE_NOT_READY  a volume the master does NOT know: a 1.2 named
//	                          volume born at names/ only (named-create calls
//	                          no master) is such a source; it does not get
//	                          the reason above.
//
// For both the command asks the master ONCE (no retry), never opens the store
// itself, and answers the operator exit 1, code not_admitted, the master's
// typed reason, not retryable.
//
// A new volume from a named volume's image is NOT this command: it is the
// separate entry named-start-from (TestNamedStartFromAtTheCommand), credited
// by text and tests, not a signed action of the model.
func TestBlock12TheForkCommandOnANamedSourceIsRefusedWithItsReason(t *testing.T) {
	assumeSingleFilerFixture(t)
	for _, reason := range []string{lifecycleclient.ReasonRestoreSourceNamed, lifecycleclient.ReasonRestoreSourceNotReady} {
		t.Run(reason, func(t *testing.T) {
			var asked, dials int
			var got *control.CreateVolumeRequest
			prevDial, prevRestore := dialChunkFiler, restoreCreateRPC
			t.Cleanup(func() { dialChunkFiler, restoreCreateRPC = prevDial, prevRestore })
			dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
				dials++
				return nil, nil, errors.New("the fork command opened the store")
			}
			restoreCreateRPC = func(_ context.Context, _ string, req *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
				asked++
				got = req
				return nil, lifecycleclient.WithReason(status.Newf(codes.FailedPrecondition, "restore source %q is refused", req.GetSourceVolume()), reason).Err()
			}
			code, out, _ := runChunkWithin(t, 30*time.Second, "restore", "--master", "master:9333", "--source", "img", "--target", "t", "--snapshot", "s1")
			e := chunkErrorOut(t, out)
			t.Logf("the operator sees: exit %d, code %q, reason %q, retryable %t", code, e.Code, e.Reason, e.Retryable)
			if code != 1 || e.Code != "not_admitted" || e.Reason != reason || e.Retryable {
				t.Fatalf("the fork of a named source: exit %d, answer %+v; want exit 1, code not_admitted, reason %s, not retryable", code, e, reason)
			}
			if asked != 1 || dials != 0 {
				t.Fatalf("the fork of a named source: the master was asked %d times, the store opened %d times; want one ask (no retry) and the store never opened by the command", asked, dials)
			}
			if got.GetSourceVolume() != "img" || got.GetVolumeId() != "t" || got.GetSourceSnapshot() != "s1" {
				t.Fatalf("the one ask named source %q, target %q, snapshot %q", got.GetSourceVolume(), got.GetVolumeId(), got.GetSourceSnapshot())
			}
		})
	}
}
