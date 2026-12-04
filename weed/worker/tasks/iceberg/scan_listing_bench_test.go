package iceberg

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
)

// This benchmark measures the catalog listing of a maintenance scan against
// the in-memory filer, whose calls cost no network round trip. The rtt cases
// add a fixed delay to every ListEntries call to stand in for one; they model
// a filer on another host, not a measured deployment. No table needs work and
// none reads a manifest, so the time is the listing alone, not a whole scan.
// lists/op is an exact count and does not depend on the machine.

// simulatedListRTT is the delay the rtt cases add to each ListEntries call.
const simulatedListRTT = 200 * time.Microsecond

// listRTTClient counts ListEntries calls and delays each by delay.
type listRTTClient struct {
	filer_pb.SeaweedFilerClient
	lists atomic.Int64
	delay time.Duration
}

func (c *listRTTClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.lists.Add(1)
	if c.delay > 0 {
		// spin: time.Sleep overshoots a delay this short several times over
		for start := time.Now(); time.Since(start) < c.delay; {
		}
	}
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

func BenchmarkScanTablesForMaintenance(b *testing.B) {
	// One fresh snapshot under a long retention: every table is read and
	// checked against the catalog roots, and none needs expiring.
	config := Config{Operations: "expire_snapshots", SnapshotRetentionMs: hoursToMs(24 * 365), MaxSnapshotsToKeep: 10, MaxCommitRetries: 3}
	for _, size := range []struct{ namespaces, tables int }{{2, 5}, {10, 10}, {10, 100}} {
		fs, client := startFakeFiler(b)
		now := time.Now().UnixMilli()
		for n := range size.namespaces {
			for t := range size.tables {
				populateTable(b, fs, tableSetup{
					BucketName: "bench-bucket",
					Namespace:  fmt.Sprintf("ns%02d", n),
					TableName:  fmt.Sprintf("t%03d", t),
					Snapshots:  []table.Snapshot{{SnapshotID: 1, TimestampMs: now, ManifestList: "metadata/snap-1.avro"}},
				})
			}
		}
		for _, rtt := range []time.Duration{0, simulatedListRTT} {
			b.Run(fmt.Sprintf("tables=%d/rtt=%s", size.namespaces*size.tables, rtt), func(b *testing.B) {
				counting := &listRTTClient{SeaweedFilerClient: client, delay: rtt}
				handler := NewHandler(nil)
				// one scan outside the timer, to check it reads every table and schedules none
				if tables, err := handler.scanTablesForMaintenance(context.Background(), counting, config, "", "", "", 0); err != nil || len(tables) != 0 {
					b.Fatalf("scan: %d tables, err %v; want none scheduled", len(tables), err)
				}
				counting.lists.Store(0)
				ops := 0
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					if _, err := handler.scanTablesForMaintenance(context.Background(), counting, config, "", "", "", 0); err != nil {
						b.Fatalf("scan: %v", err)
					}
					ops++
				}
				b.StopTimer()
				b.ReportMetric(float64(counting.lists.Load())/float64(ops), "lists/op")
			})
		}
	}
}
