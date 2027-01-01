package command

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestDefaultVolumeSizeLimitAlignsWithErasureCodingRows(t *testing.T) {
	if got := *m.volumeSizeLimitMB; got != util.DefaultVolumeSizeLimitMB {
		t.Fatalf("master volume size default = %d MiB, want %d MiB", got, util.DefaultVolumeSizeLimitMB)
	}
	if got := *masterOptions.volumeSizeLimitMB; got != util.DefaultVolumeSizeLimitMB {
		t.Fatalf("server master volume size default = %d MiB, want %d MiB", got, util.DefaultVolumeSizeLimitMB)
	}

	defaultSize := int64(util.DefaultVolumeSizeLimitMB) * util.MiByte
	largeRowSize := int64(erasure_coding.DataShardsCount) * erasure_coding.ErasureCodingLargeBlockSize
	if remainder := defaultSize % largeRowSize; remainder != 0 {
		t.Fatalf("default volume size leaves %d bytes outside complete EC large-block rows", remainder)
	}
}

func TestPeerIndexIgnoresGrpcPort(t *testing.T) {
	self := pb.ServerAddress("127.0.0.1:9000.19000")
	peers := []pb.ServerAddress{
		"127.0.0.1:9000",
		"127.0.0.1:9002.19002",
		"127.0.0.1:9003.19003",
	}

	if idx := peerIndex(self, peers); idx != 0 {
		t.Fatalf("expected peer index 0 for %q among %+v, got %d", self, peers, idx)
	}
}

func TestCheckPeersAddsSelfWhenGrpcPortMismatches(t *testing.T) {
	self, peers := checkPeers("127.0.0.1", 9000, 19000, "127.0.0.1:9002,127.0.0.1:9003")

	found := false
	for _, peer := range peers {
		if peer.ToHttpAddress() == self.ToHttpAddress() {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected peers %+v to contain self %s by HTTP address", peers, self)
	}
}

func TestCheckPeersCanonicalizesSelfEntry(t *testing.T) {
	self, peers := checkPeers("127.0.0.1", 9000, 19000, "127.0.0.1:9000,127.0.0.1:9002,127.0.0.1:9003")

	for _, peer := range peers {
		if peer.ToHttpAddress() == self.ToHttpAddress() && peer != self {
			t.Fatalf("expected self peer to be canonicalized to %q, got %q", self, peer)
		}
	}
}

func TestCheckPeersDeduplicatesAliasPeers(t *testing.T) {
	_, peers := checkPeers("127.0.0.1", 9000, 19000, "127.0.0.1:9002,127.0.0.1:9002.19002,127.0.0.1:9003")

	if len(peers) != 3 {
		t.Fatalf("expected 3 unique peers after normalization, got %d: %+v", len(peers), peers)
	}

	count9002 := 0
	for _, peer := range peers {
		if peer.ToHttpAddress() == "127.0.0.1:9002" {
			count9002++
			if string(peer) != "127.0.0.1:9002.19002" {
				t.Fatalf("expected canonical peer 127.0.0.1:9002.19002, got %q", peer)
			}
		}
	}
	if count9002 != 1 {
		t.Fatalf("expected one peer for 127.0.0.1:9002, got %d in %+v", count9002, peers)
	}
}

func TestCopyDirForReadOnlyLeavesLinkAlone(t *testing.T) {
	temp, src, elsewhere := t.TempDir(), t.TempDir(), t.TempDir()
	t.Setenv("TMPDIR", temp)
	t.Setenv("TMP", temp)
	if err := os.WriteFile(filepath.Join(src, "conf"), []byte("raft"), 0600); err != nil {
		t.Fatal(err)
	}
	dst, err := copyDirForReadOnly(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dst); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(elsewhere, 0700); err != nil {
		t.Fatal(err)
	}
	// newer than src, as a copy that can be used again is
	if err := os.WriteFile(filepath.Join(elsewhere, "conf"), []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, dst); err != nil {
		t.Skipf("no symlinks here: %v", err)
	}
	got, err := copyDirForReadOnly(src)
	if err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(got, "conf")); err != nil || string(data) != "raft" {
		t.Fatalf("copy %s holds %q, error %v", got, data, err)
	}
}
