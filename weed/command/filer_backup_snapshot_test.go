package command

import (
	"net"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"google.golang.org/grpc"
)

type snapshotListFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	dirs map[string][]*filer_pb.Entry
}

func (f *snapshotListFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	for _, entry := range f.dirs[req.Directory] {
		if req.StartFromFileName != "" && (entry.Name < req.StartFromFileName || entry.Name == req.StartFromFileName && !req.InclusiveStartFrom) {
			continue
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func TestInitialSnapshotSkipsSyncCursors(t *testing.T) {
	dir := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	}
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	fake := &snapshotListFiler{dirs: map[string][]*filer_pb.Entry{
		"/":                 {dir("data"), dir("etc")},
		"/data":             {file("a.txt")},
		"/etc":              {dir("seaweedfs")},
		"/etc/seaweedfs":    {file("filer.conf"), dir("filer_sync")},
		filer.SyncCursorDir: {file("0000000a-0000000000000001.json")},
	}}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, fake)
	go server.Serve(lis)
	defer server.Stop()

	filerSource := &source.FilerSource{}
	if err := filerSource.DoInitialize("localhost:1", lis.Addr().String(), "/", false); err != nil {
		t.Fatal(err)
	}
	sink := &recordSink{created: map[string]*filer_pb.Entry{}}
	if _, err := runInitialSnapshot(lis.Addr().String(), filerSource, "/", "/", nil, nil, nil, nil, sink, false, nil); err != nil {
		t.Fatal(err)
	}

	var created []string
	for key := range sink.created {
		created = append(created, key)
	}
	sort.Strings(created)
	want := []string{"/data", "/data/a.txt", "/etc", "/etc/seaweedfs", "/etc/seaweedfs/filer.conf"}
	if strings.Join(created, ",") != strings.Join(want, ",") {
		t.Fatalf("seeded %v, want %v", created, want)
	}
}
