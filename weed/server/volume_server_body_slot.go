package weed_server

import (
	"os"
	"strconv"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

var (
	bodySlotsPerVolume, _ = strconv.Atoi(os.Getenv("WEED_PROTO_BODY_SLOTS"))
	bodySlots             sync.Map
)

// acquireBodySlot models a streaming append: a volume receives at most
// bodySlotsPerVolume upload bodies at a time, so a waiting upload holds no buffer.
func acquireBodySlot(vid needle.VolumeId) func() {
	if bodySlotsPerVolume <= 0 {
		return func() {}
	}
	ch, _ := bodySlots.LoadOrStore(vid, make(chan struct{}, bodySlotsPerVolume))
	slot := ch.(chan struct{})
	slot <- struct{}{}
	return func() { <-slot }
}
