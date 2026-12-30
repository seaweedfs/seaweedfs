package mount

import (
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A process that takes a mount over follows the metadata log from the position
// it is handed. From an older build that is maxHandoverReplay back at most: a
// position before that is one the mount had no event since, not one it is
// behind. In case it was behind after all, the kernel gives up the listings it
// kept, which only an event would drop.
func TestTakeoverFollowsTheLogFromAFewMinutesBackAtMost(t *testing.T) {
	for _, tc := range []struct {
		name string
		back time.Duration // of the position handed over, 0 for a mount that takes nothing over
		// the predecessor says that its stream would resume there
		streamPosition bool
		want           time.Duration
	}{
		{"a mount that starts", 0, false, 0},
		{"from a predecessor with recent events", maxHandoverReplay - time.Minute, false, maxHandoverReplay - time.Minute},
		{"from a predecessor without events for days", 72 * time.Hour, false, maxHandoverReplay},
		{"from a predecessor that is behind", time.Hour, true, time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs, _ := newMetaSubscriberMount(t)
			notifies := recordKernelNotifies(t)
			wfs.fuseServer = &fuse.Server{}
			fake := &tokenSubscriberFiler{subscribed: make(chan subscription, 4)}
			wfs.option.FilerAddresses = []pb.ServerAddress{listenFiler(t, fake)}
			dirs := []uint64{
				1,
				wfs.inodeToPath.Lookup("/dir", 1, true, false, 0, true),
				wfs.inodeToPath.Lookup("/dir/sub", 1, true, false, 0, true),
			}
			wfs.inodeToPath.Lookup("/dir/file", 1, false, false, 0, true)

			before := time.Now()
			if tc.back > 0 {
				wfs.handoverMetaTsNs = before.Add(-tc.back).UnixNano()
				wfs.handoverMetaIsStreamPosition = tc.streamPosition
				wfs.metaCache.NoteSubscribedTsNs(wfs.handoverMetaTsNs) // as the import does
			}
			startTime, skipped := wfs.metadataFollowStart()
			wfs.startMetadataFollow(startTime, skipped, &meta_cache.MetadataFollower{
				PathPrefixToWatch: "/etc/seaweedfs/",
				ProcessEventFn:    func(*filer_pb.SubscribeMetadataResponse) error { return nil },
			})
			t.Cleanup(func() {
				wfs.stopMetadataFollow()
				wfs.metaCache.Shutdown()
			})

			got := nextSubscription(t, fake.subscribed).sinceNs
			if earliest, latest := before.Add(-tc.want).UnixNano(), time.Now().Add(-tc.want).UnixNano(); got < earliest || got > latest {
				t.Errorf("subscribed from %v back, want %v", before.Sub(time.Unix(0, got)), tc.want)
			}
			if position := wfs.metaCache.SubscribedTsNs(); position != got {
				t.Errorf("a handover now would pass on position %d, want the start %d", position, got)
			}
			dropped := notifies.since(0)
			slices.Sort(dropped)
			slices.Sort(dirs)
			if tc.back == tc.want {
				dirs = nil
			}
			if !slices.Equal(dropped, dirs) {
				t.Errorf("the kernel dropped the listings of the inodes %v, want %v", dropped, dirs)
			}
		})
	}
}
