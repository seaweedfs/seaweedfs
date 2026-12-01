package logstore

import (
	"encoding/binary"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
)

// A window starting in an already compacted second is compacted unless a parquet
// file lists it as a source.
func TestCompactionSelectsWindowsBySourceName(t *testing.T) {
	second := time.Date(2026, 11, 30, 10, 0, 5, 0, time.UTC)
	compactedLog := "2026-11-30-10-00-05.00000000000000000100"
	sources, _ := json.Marshal([]string{compactedLog})
	log := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Crtime: 1}}
	}
	filer := &listingFiler{entries: []*filer_pb.Entry{
		log("2026-11-30-10-00-04"),
		log(compactedLog),
		{Name: compactedLog + ".parquet", Attributes: &filer_pb.FuseAttributes{Crtime: 1}, Extended: map[string][]byte{
			mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(second.Add(200*time.Millisecond).UnixNano())),
			mq.ExtendedAttrSources:      sources,
		}},
		log("2026-11-30-10-00-05.00000000000000000200"),
	}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, filer)
	go server.Serve(listener)
	defer server.Stop()
	client := listingFilerClient{address: pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)}

	maxTsNs, compacted, err := readAllParquetFiles(client, "/topics/test/t/v1/0000-2520")
	if err != nil {
		t.Fatal(err)
	}
	logFiles, err := readAllLogFiles(client, "/topics/test/t/v1/0000-2520", 0, maxTsNs, compacted)
	if err != nil {
		t.Fatal(err)
	}
	if len(logFiles) != 1 || logFiles[0].Name != "2026-11-30-10-00-05.00000000000000000200" {
		var names []string
		for _, f := range logFiles {
			names = append(names, f.Name)
		}
		t.Fatalf("selected %v, want only the window not yet compacted", names)
	}
}
