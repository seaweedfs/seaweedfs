package weed_server

import (
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

func TestLastEventsOfADeadOwnerAreSentAgain(t *testing.T) {
	t.Run("clocks right", func(t *testing.T) { testLastEventsOfADeadOwner(t, 0) })
	t.Run("clocks ahead", func(t *testing.T) { testLastEventsOfADeadOwner(t, 140*time.Second) })
}

// testLastEventsOfADeadOwner has the hosts' clocks off by hostsAhead, as the masters
// see it.
func testLastEventsOfADeadOwner(t *testing.T, hostsAhead time.Duration) {
	master := &shardMaster{leaseMs: 60_000}
	address := startFakeMasterServerForLeaderLookup(t, master)
	filers := make([]*FilerServer, 3)
	for i := range filers {
		fs := newShardTestFilerOn(t, address, newLevelDB3Store(t))
		fs.option.Host = pb.ServerAddress(strings.Replace(string(fs.option.Host), ":1.", fmt.Sprintf(":%d.", i+1), 1))
		if hostsAhead != 0 {
			masters := fs.filer.MasterClient
			setTimeOfMost(t, fs.filer, -hostsAhead)
			fs.filer.MasterClient = masters
		}
		fs.filer.MetaAggregator = filer.NewMetaAggregator(fs.filer, fs.option.Host, fs.grpcDialOption)
		filers[i], master.filers = fs, append(master.filers, string(fs.option.Host))
	}
	first, next, third := filers[0], filers[1], filers[2]
	create := func(fs *FilerServer, name string) {
		t.Helper()
		_, err := fs.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/buckets/b", SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: name, Attributes: raceFileAttributes()}})
		require.NoError(t, err)
	}
	events := func(fs *FilerServer) (names []string) {
		_, _, err := fs.filer.LocalMetaLogBuffer.LoopProcessLogData("test", log_buffer.NewMessagePosition(1, gapResumeCursorOffset), math.MaxInt64, func() bool { return false }, func(logEntry *filer_pb.LogEntry) (bool, error) {
			event := &filer_pb.SubscribeMetadataResponse{}
			require.NoError(t, proto.Unmarshal(logEntry.Data, event))
			if entry := event.EventNotification.NewEntry; entry != nil {
				names = append(names, entry.Name)
			} else {
				names = append(names, "-"+event.EventNotification.OldEntry.Name)
			}
			return false, nil
		})
		require.NoError(t, err)
		return names
	}
	isRepeated := func(fs *FilerServer) bool { return len(fs.bucketCopies.toRepeat()) == 0 }
	master.move(first.option.Host, next.option.Host)
	for _, fs := range filers[:2] {
		fs.startBucketLease(fs.masterCtx)
		go fs.followBucketOwners(fs.masterCtx)
		go fs.keepBucketCopies(fs.masterCtx)
		go fs.repeatBucketEvents(fs.masterCtx)
	}
	create(first, "one")
	require.Eventually(t, func() bool { return master.isUpToDate(next) }, 20*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return isRepeated(first) }, 5*time.Second, 20*time.Millisecond)

	require.NoError(t, first.handOver(t.Context(), "b", next.option.Host, ""))
	require.NoError(t, next.renewBucketLease(t.Context()))
	require.Eventually(t, func() bool { return isRepeated(next) }, 5*time.Second, 20*time.Millisecond)
	require.Empty(t, events(next), "the owner before has sent them")
	require.Equal(t, []string{"one"}, events(first))

	create(next, "two")
	create(next, "three")
	_, err := next.DeleteEntry(t.Context(), &filer_pb.DeleteEntryRequest{Directory: "/buckets/b", Name: "two"})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return master.isUpToDate(first) }, 20*time.Second, 20*time.Millisecond)
	require.Eventually(t, func() bool { return maps.Equal(bucketContents(t, first), bucketContents(t, next)) }, 5*time.Second, 20*time.Millisecond)
	for fs, name := range map[*FilerServer]string{first: "lost", third: "lost elsewhere"} {
		heard, err := proto.Marshal(&filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: name}, NewParentPath: "/buckets/b"}, TsNs: fs.filer.Now().UnixNano()})
		require.NoError(t, err)
		require.NoError(t, fs.filer.MetaAggregator.MetaLogBuffer.AddDataToBuffer([]byte("/buckets/b"), heard, fs.filer.Now().UnixNano()))
	}
	master.move(first.option.Host, next.option.Host)
	require.NoError(t, first.renewBucketLease(t.Context()))
	require.Eventually(t, func() bool { return isRepeated(first) }, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, []string{"one", "-lost", "-lost elsewhere", "three", "-two"}, events(first))
}
