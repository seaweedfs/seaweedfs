package main

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/host/hold"
)

// A start under the manager looks for a hold before it opens anything, the store
// too. It is refused for good while one is there. Where nobody can say if there
// is one, it may try again later.
func TestAHeldVolumeIsNotOpened(t *testing.T) {
	const (
		none = iota
		there
		away
	)
	for _, c := range []struct {
		name   string
		hold   int
		reason string
		code   int
	}{
		{"a hold", there, "held", 78},
		{"the place of the holds is away", away, "hold_unknown", 75},
		{"no hold", none, "named_store_unavailable", 75},
	} {
		t.Run(c.name, func(t *testing.T) {
			real := holdDir
			holdDir = t.TempDir()
			t.Cleanup(func() { holdDir = real })
			f, err := parseFlags([]string{"--wish", wishFile(t, namedWishArgs(t)...), "--wish-number", "3"})
			if err != nil {
				t.Fatal(err)
			}
			f.volumeLockDirTestOnly, f.hold = t.TempDir(), new(durable.HostHold)
			defer f.hold.End()
			switch c.hold {
			case there:
				if err := hold.Write(holdDir, hold.Record{Format: 1, Volume: wishVolume, Time: time.Unix(1, 0), Operation: "sync", Error: "EIO"}); err != nil {
					t.Fatal(err)
				}
			case away:
				holdDir = filepath.Join(holdDir, "away")
			}
			dialled := false
			_, out := startNamedVolume(context.Background(), &f, func(chunkFlags) (chunkWiring, error) {
				dialled = true
				return chunkWiring{}, errors.New("the control: the store is away")
			})
			if out == nil || out.reason != c.reason || out.code != c.code || dialled != (c.hold == none) {
				t.Fatalf("the exit %+v, the store was dialled: %t; want %d %s, %t", out, dialled, c.code, c.reason, c.hold == none)
			}
			rootIsEmpty(t, f.durableRoot)
		})
	}
}
