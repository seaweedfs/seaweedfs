package weed_server

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func TestReceiveFile_RefusesLiveFilesOfMountedVolume(t *testing.T) {
	storeDir := t.TempDir()
	vs := &VolumeServer{store: newTraversalTestStore(storeDir)}
	t.Cleanup(vs.store.Close)
	if err := vs.store.AddVolume(7, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	if dat, err := os.ReadFile(filepath.Join(storeDir, "7.dat")); err != nil || len(dat) == 0 {
		t.Fatalf("mounted volume has no data file: %d bytes, %v", len(dat), err)
	}

	for _, ext := range []string{
		".dat", ".idx", ".vif", ".sdx", ".ldb", ".rdb",
		".cpd", ".cpx", ".cpc", ".cpldb",
		".note", ".unavailable", ".ecx", ".ec00", ".DAT",
	} {
		// a DiskType asks for a staged new volume, which this one is not
		for _, diskType := range []string{"", "hdd"} {
			t.Run(strings.TrimSpace(ext+" "+diskType), func(t *testing.T) {
				path := filepath.Join(storeDir, "7"+ext)
				before, beforeErr := os.ReadFile(path)

				stream := &fakeReceiveFileStream{reqs: []*volume_server_pb.ReceiveFileRequest{
					infoReq(&volume_server_pb.ReceiveFileInfo{VolumeId: 7, Ext: ext, DiskType: diskType}),
					contentReq([]byte("overwritten")),
				}}
				if err := vs.ReceiveFile(stream); err != nil {
					t.Fatalf("ReceiveFile: %v", err)
				}
				if stream.resp == nil || !strings.Contains(stream.resp.Error, "volume 7 is mounted") {
					t.Errorf("accepted: %+v", stream.resp)
				}

				after, afterErr := os.ReadFile(path)
				if os.IsNotExist(beforeErr) != os.IsNotExist(afterErr) || !bytes.Equal(before, after) {
					t.Errorf("file changed: %d bytes (%v), was %d bytes (%v)", len(after), afterErr, len(before), beforeErr)
				}
			})
		}
	}
}
