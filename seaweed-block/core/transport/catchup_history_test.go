package transport

import (
	"slices"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/engine"
)

// The replica was the primary of epoch 1 and wrote 4 and 5, which nobody else
// has. This primary took over after 3: its 4 and 5 are its own, on other
// blocks. Both end at 5, so the length says that the replica lacks 6 and 7
// only. A catch-up from 6 would leave it Healthy with its own 4 and 5 and
// without this primary's: it must fail before the replica is touched, as
// diverged, which only a rebuild ends.
func TestCatchUpRefusesAReplicaWithAnotherHistory(t *testing.T) {
	for _, tc := range []struct {
		name string
		own  []EpochRow
	}{
		{"the same epoch, cut before its end", []EpochRow{{Epoch: 1, FirstLSN: 1}, {Epoch: 2, FirstLSN: 4}}},
		{"no row of its epoch", []EpochRow{{Epoch: 2, FirstLSN: 6}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary, replica, listener, table := catchUpStores(t, 3)
			for lba, lsn := uint32(20), uint64(4); lsn <= 5; lba, lsn = lba+1, lsn+1 {
				if err := replica.ApplyEntry(lba, makeData(0xEE), lsn); err != nil {
					t.Fatal(err)
				}
			}
			for lba := uint32(5); lba < 7; lba++ {
				if _, err := primary.Write(lba, makeData(byte(lba))); err != nil {
					t.Fatal(err)
				}
			}
			own, _ := LoadEpochTable("", "v1")
			if err := own.Replace(tc.own); err != nil {
				t.Fatal(err)
			}
			exec := NewBlockExecutor(primary, listener.Addr())
			exec.SetEpochTable(own)
			before := table.Rows()

			r := runCatchUpFrom(t, exec, 6, 7)

			if r.Success || r.FailureKind != engine.RecoveryFailureDiverged {
				t.Errorf("catch-up of a replica with another history: %+v; want a failure of kind %s", r, engine.RecoveryFailureDiverged)
			}
			if end, err := replica.Sync(); err != nil || end != 5 {
				t.Errorf("replica ends at %d (%v); want 5, untouched", end, err)
			}
			if table.Invalid() || !slices.Equal(table.Rows(), before) {
				t.Errorf("the replica's rows are %v (invalid %t); want %v, untouched", table.Rows(), table.Invalid(), before)
			}
		})
	}
}
