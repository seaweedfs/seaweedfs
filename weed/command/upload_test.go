package command

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
)

type uploadTestMaster struct {
	master_pb.UnimplementedSeaweedServer
}

func (*uploadTestMaster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{}, nil
}

func TestUploadDirectoryInclude(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, &uploadTestMaster{})
	go server.Serve(lis)
	t.Cleanup(server.Stop)

	old := upload
	t.Cleanup(func() { upload = old })
	port := lis.Addr().(*net.TCPAddr).Port
	upload.master = new(fmt.Sprintf("127.0.0.1:%d.%d", port, port))
	upload.replication = new(string)
	upload.dir = new(t.TempDir())
	t.Run("invalid pattern on empty directory", func(t *testing.T) {
		stderr, err := os.CreateTemp(t.TempDir(), "stderr")
		if err != nil {
			t.Fatal(err)
		}
		defer stderr.Close()
		oldStderr := os.Stderr
		os.Stderr = stderr
		defer func() { os.Stderr = oldStderr }()

		upload.include = new("sample*[")
		if runUpload(cmdUpload, nil) {
			t.Fatal("invalid include pattern succeeded")
		}
		got, err := os.ReadFile(stderr.Name())
		if err != nil {
			t.Fatal(err)
		}
		want := `invalid -include pattern "sample*[": ` + filepath.ErrBadPattern.Error()
		if !strings.Contains(string(got), want) {
			t.Errorf("stderr = %q, want it to contain %q", got, want)
		}
	})

	if err := os.WriteFile(filepath.Join(*upload.dir, "sample.txt"), []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	upload.include = new("*.png")
	if !runUpload(cmdUpload, nil) {
		t.Error("valid include pattern with no matches failed")
	}
}

func TestCheckIncludePattern(t *testing.T) {
	for pattern, valid := range map[string]bool{
		"":         true,
		"*.txt":    true,
		"[*]":      true,
		"ab?d.txt": true,
		"[":        false,
		"sample*[": false,
		"a*b[":     false,
		`a*\`:      false,
	} {
		if err := checkIncludePattern(pattern); (err == nil) != valid {
			t.Errorf("checkIncludePattern(%q) = %v, want valid %v", pattern, err, valid)
		}
	}
}
