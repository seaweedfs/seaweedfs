package s3tables

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// BenchmarkTableReads times the namespace and table reads against the
// in-memory filer. The rtt cases add a fixed delay to every filer lookup to
// stand in for a filer on another host; they model no measured deployment.
// lookups/op is an exact count and does not depend on the machine.
func BenchmarkTableReads(b *testing.B) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	fs := s3tablestest.Start(b)
	put := func(dir, name string, metadata interface{}, extra map[string][]byte) {
		data, err := json.Marshal(metadata)
		if err != nil {
			b.Fatal(err)
		}
		extended := map[string][]byte{ExtendedKeyMetadata: data}
		for k, v := range extra {
			extended[k] = v
		}
		fs.Put(dir, name, extended)
	}
	put(TablesPath, renameTestBucket, tableBucketMetadata{Name: renameTestBucket, OwnerAccountID: DefaultAccountID},
		map[string][]byte{
			ExtendedKeyTableBucket: []byte("{}"),
			ExtendedKeyPolicy:      []byte(allowAll),
			ExtendedKeyTags:        []byte(`{"team":"data"}`),
		})
	put(GetTableBucketPath(renameTestBucket), "ns", namespaceMetadata{Namespace: []string{"ns"}, OwnerAccountID: DefaultAccountID}, nil)
	put(GetNamespacePath(renameTestBucket, "ns"), "t", tableMetadataInternal{Name: "t", Namespace: "ns", Format: "ICEBERG",
		CreatedAt: time.Now(), OwnerAccountID: DefaultAccountID, MetadataVersion: 1,
		MetadataLocation: "s3://" + renameTestBucket + "/ns/t/metadata/v1.metadata.json"},
		map[string][]byte{
			ExtendedKeyMetadataVersion: []byte("1"),
			ExtendedKeyPolicy:          []byte(allowAll),
			ExtendedKeyTags:            []byte(`{"tier":"gold"}`),
			ExtendedKeyMaintenance:     []byte(`{"icebergCompaction":{"status":"enabled"}}`),
		})
	m := NewManager()
	m.SetTrusted(true)
	arn, err := BuildBucketARN(DefaultRegion, DefaultAccountID, renameTestBucket)
	if err != nil {
		b.Fatal(err)
	}

	var lookups, delay atomic.Int64
	fs.OnLookup = func(string, string) {
		lookups.Add(1)
		if d := time.Duration(delay.Load()); d > 0 {
			// spin: time.Sleep overshoots a delay this short several times over
			for start := time.Now(); time.Since(start) < d; {
			}
		}
	}
	b.Cleanup(func() { fs.OnLookup = nil })

	ns := []string{"ns"}
	requests := []struct {
		operation string
		input     interface{}
	}{
		{"GetNamespace", &GetNamespaceRequest{TableBucketARN: arn, Namespace: ns}},
		{"ListTables", &ListTablesRequest{TableBucketARN: arn, Namespace: ns}},
		{"GetTable", &GetTableRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}},
		{"GetTablePolicy", &GetTablePolicyRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}},
		{"GetTableMaintenanceConfiguration", &GetTableMaintenanceConfigurationRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}},
		{"GetTableMaintenanceJobStatus", &GetTableMaintenanceJobStatusRequest{TableBucketARN: arn, Namespace: ns, Name: "t"}},
	}
	for _, req := range requests {
		body, err := json.Marshal(req.input)
		if err != nil {
			b.Fatal(err)
		}
		for _, rtt := range []time.Duration{0, 200 * time.Microsecond} {
			b.Run(fmt.Sprintf("%s/rtt=%s", req.operation, rtt), func(b *testing.B) {
				delay.Store(int64(rtt))
				defer delay.Store(0)
				lookups.Store(0)
				ops := 0
				b.ReportAllocs()
				for b.Loop() {
					r, err := newManagerRequest(assignedCtx(), req.operation, body, "admin")
					if err != nil {
						b.Fatal(err)
					}
					w := httptest.NewRecorder()
					m.handler.HandleRequest(w, r, NewManagerClient(fs.Client))
					if w.Code != http.StatusOK {
						b.Fatalf("%s = %d %s", req.operation, w.Code, w.Body.String())
					}
					ops++
				}
				b.ReportMetric(float64(lookups.Load())/float64(ops), "lookups/op")
			})
		}
	}
}
