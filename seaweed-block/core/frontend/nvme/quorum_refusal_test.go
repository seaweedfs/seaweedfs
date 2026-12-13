package nvme

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A replication refusal (sync_quorum quorum not met, sync_all barrier not
// acknowledged) answers namespace not ready with DNR clear on
// a write, a flush and a FUA write, as the durable backend surfaces it (a
// write wraps it in the acknowledgement sentinel, a sync returns it as is);
// joined with a media fault it keeps DNR set.
func TestQuorumRefusalClearsWireDNR(t *testing.T) {
	quorum := fmt.Errorf("%w: write acknowledgements 1/2: %w", replication.ErrDurabilityQuorumLost, errors.New("peer r2 unreachable"))
	ackRefusal := fmt.Errorf("%w: %w", durable.ErrReplicationAckUnavailable, quorum)
	barrier := fmt.Errorf("%w: write acknowledgements 2/3: %w", replication.ErrDurabilityBarrierFailed, errors.New("peer r2 unreachable"))
	for _, tc := range []struct {
		name    string
		err     error
		dnr     bool
		cmd     IOCommand
		onWrite bool // the error comes back from Write (else from Sync)
	}{
		{name: "write", err: ackRefusal, cmd: IOCommand{Opcode: ioWrite, NSID: 1, NLB: 1, Data: make([]byte, 512)}, onWrite: true},
		{name: "flush", err: quorum, cmd: IOCommand{Opcode: ioFlush, NSID: 1}},
		{name: "fua-write", err: quorum, cmd: IOCommand{Opcode: ioWrite, NSID: 1, NLB: 1, FUA: true, Data: make([]byte, 512)}},
		{name: "sync-all-write", err: fmt.Errorf("%w: %w", durable.ErrReplicationAckUnavailable, barrier), cmd: IOCommand{Opcode: ioWrite, NSID: 1, NLB: 1, Data: make([]byte, 512)}, onWrite: true},
		{name: "sync-all-flush", err: barrier, cmd: IOCommand{Opcode: ioFlush, NSID: 1}},
		{name: "sync-all-flush-with-media-fault", err: errors.Join(barrier, storage.ErrFsyncFailed), dnr: true, cmd: IOCommand{Opcode: ioFlush, NSID: 1}},
		{name: "write-with-media-fault", err: errors.Join(ackRefusal, storage.ErrAppendFailed), dnr: true, cmd: IOCommand{Opcode: ioWrite, NSID: 1, NLB: 1, Data: make([]byte, 512)}, onWrite: true},
		{name: "flush-with-media-fault", err: errors.Join(quorum, storage.ErrFsyncFailed), dnr: true, cmd: IOCommand{Opcode: ioFlush, NSID: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v"})
			var be frontend.Backend = &durabilityClassBackend{Backend: base, err: tc.err}
			if tc.onWrite {
				be = retryClassBackend{Backend: base, err: tc.err}
			}
			r := NewIOHandler(HandlerConfig{Backend: be}).Handle(context.Background(), tc.cmd)
			if r.AsError() == nil {
				t.Fatalf("a refused command answered success")
			}
			if dnr := r.completionStatus()&(1<<15) != 0; dnr != tc.dnr {
				t.Fatalf("DNR=%t want %t, result=%+v", dnr, tc.dnr, r)
			}
			if !tc.dnr && (r.SCT != SCTGeneric || r.SC != SCNamespaceNotReady) {
				t.Fatalf("status %#x/%#x, want namespace not ready: %+v", r.SCT, r.SC, r)
			}
		})
	}
}
