package command

import (
	"io"
	"net"
	"os"
	"strings"
	"testing"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type metaTailTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	events []*filer_pb.SubscribeMetadataResponse
}

func (f *metaTailTestFiler) SubscribeMetadata(_ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	for _, event := range f.events {
		if err := stream.Send(event); err != nil {
			return err
		}
	}
	return nil
}

func TestFilerMetaTailPathPattern(t *testing.T) {
	created := func(dir, name string) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{
			Directory: dir,
			EventNotification: &filer_pb.EventNotification{
				NewEntry:      &filer_pb.Entry{Name: name},
				NewParentPath: dir,
			},
		}
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, &metaTailTestFiler{events: []*filer_pb.SubscribeMetadataResponse{
		created("/", "root.txt"), created("/docs", "nested.txt"),
	}})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	savedFiler, savedPattern, savedStdout := *tailFiler, *tailPattern, os.Stdout
	t.Cleanup(func() { *tailFiler, *tailPattern, os.Stdout = savedFiler, savedPattern, savedStdout })
	*tailFiler = string(pb.NewServerAddress("127.0.0.1", 1, lis.Addr().(*net.TCPAddr).Port))

	for _, tc := range []struct{ pattern, want, unwanted string }{
		{"/*.txt", "root.txt", "nested.txt"},
		{"/docs/*.txt", "nested.txt", "root.txt"},
	} {
		t.Run(tc.pattern, func(t *testing.T) {
			*tailPattern = tc.pattern
			out, err := os.CreateTemp(t.TempDir(), "stdout")
			if err != nil {
				t.Fatal(err)
			}
			defer out.Close()
			os.Stdout = out
			runFilerMetaTail(cmdFilerMetaTail, nil)
			os.Stdout = savedStdout

			if _, err := out.Seek(0, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			printed, err := io.ReadAll(out)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(printed), tc.want) || strings.Contains(string(printed), tc.unwanted) {
				t.Errorf("-pattern=%s printed %q, want only %s", tc.pattern, printed, tc.want)
			}
		})
	}
}
