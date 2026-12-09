package weed_server

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

func TestReceiveFile_EcShardStagedUntilComplete(t *testing.T) {
	for _, tc := range []struct {
		name string
		cut  bool
	}{{"complete", false}, {"cut", true}} {
		t.Run(tc.name, func(t *testing.T) {
			storeDir := t.TempDir()
			vs := &VolumeServer{store: newTraversalTestStore(storeDir)}
			final := filepath.Join(storeDir, "6.ec03")
			first, second := bytes.Repeat([]byte{1}, 4096), bytes.Repeat([]byte{2}, 100)
			// VolumeEcShardsCopy stages the same shard at <final>.copying.
			otherStaging := []byte("another writer's staging")
			if err := os.WriteFile(final+".copying", otherStaging, 0644); err != nil {
				t.Fatal(err)
			}

			stream := &fakeReceiveFileStream{
				reqs: []*volume_server_pb.ReceiveFileRequest{
					infoReq(&volume_server_pb.ReceiveFileInfo{
						VolumeId:   6,
						Ext:        ".ec03",
						IsEcVolume: true,
						ShardId:    3,
						FileSize:   uint64(len(first) + len(second)),
					}),
					contentReq(first),
					contentReq(second),
				},
				onRecv: func(i int) {
					if i != 2 {
						return
					}
					if _, err := os.Stat(final); !os.IsNotExist(err) {
						t.Errorf("shard exists at its final name mid-stream: %v", err)
					}
					staged := stagedReceives(t, final)
					if len(staged) != 1 {
						t.Fatalf("staged files mid-stream: %v", staged)
					}
					if fi, err := os.Stat(staged[0]); err != nil || fi.Size() != int64(len(first)) {
						t.Errorf("staged shard mid-stream: %v %v", fi, err)
					}
				},
			}
			if tc.cut {
				stream.err = errors.New("connection reset")
			}

			err := vs.ReceiveFile(stream)
			if staged := stagedReceives(t, final); len(staged) != 0 {
				t.Errorf("staged file left behind: %v", staged)
			}
			if got, _ := os.ReadFile(final + ".copying"); !bytes.Equal(got, otherStaging) {
				t.Errorf("another writer's staging file changed to %q", got)
			}
			if tc.cut {
				if err == nil {
					t.Fatal("cut stream reported success")
				}
				if _, statErr := os.Stat(final); !os.IsNotExist(statErr) {
					t.Fatalf("cut stream left a shard at its final name: %v", statErr)
				}
				return
			}
			if err != nil || stream.resp == nil || stream.resp.Error != "" {
				t.Fatalf("ReceiveFile: %v %+v", err, stream.resp)
			}
			got, readErr := os.ReadFile(final)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if !bytes.Equal(got, append(first, second...)) {
				t.Fatalf("shard on disk is %d bytes, want %d", len(got), len(first)+len(second))
			}
		})
	}
}

func TestReceiveFile_RejectsSecondInfo(t *testing.T) {
	storeDir := t.TempDir()
	vs := &VolumeServer{store: newTraversalTestStore(storeDir)}
	shard := filepath.Join(storeDir, "6.ec03")
	stream := &fakeReceiveFileStream{
		reqs: []*volume_server_pb.ReceiveFileRequest{
			infoReq(&volume_server_pb.ReceiveFileInfo{VolumeId: 6, Ext: ".ec03", IsEcVolume: true, ShardId: 3}),
			contentReq([]byte("shard")),
			infoReq(&volume_server_pb.ReceiveFileInfo{VolumeId: 6, Ext: ".ecj", IsEcVolume: true}),
			contentReq([]byte("journal")),
		},
	}
	if err := vs.ReceiveFile(stream); err != nil {
		t.Fatalf("ReceiveFile: %v", err)
	}
	if stream.resp == nil || stream.resp.Error == "" {
		t.Fatalf("second info accepted: %+v", stream.resp)
	}
	for _, p := range append(stagedReceives(t, shard), shard, filepath.Join(storeDir, "6.ecj")) {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Errorf("%s left behind: %v", p, err)
		}
	}
}

func TestReceiveFile_ReclaimsOnlyAbandonedStagedCopies(t *testing.T) {
	storeDir := t.TempDir()
	vs := &VolumeServer{store: newTraversalTestStore(storeDir)}
	final := filepath.Join(storeDir, "6.ec03")
	abandoned := fmt.Sprintf("%s.%d.copying", final, receiveFileSeq.Add(1))
	if err := os.WriteFile(abandoned, []byte("interrupted receive"), 0644); err != nil {
		t.Fatal(err)
	}
	info := infoReq(&volume_server_pb.ReceiveFileInfo{VolumeId: 6, Ext: ".ec03", IsEcVolume: true, ShardId: 3})

	outer := &fakeReceiveFileStream{
		reqs: []*volume_server_pb.ReceiveFileRequest{info, contentReq([]byte("outer"))},
		onRecv: func(i int) {
			if i != 1 {
				return
			}
			live := stagedReceives(t, final)
			if len(live) != 1 || live[0] == abandoned {
				t.Fatalf("staged files after the first info: %v", live)
			}
			inner := &fakeReceiveFileStream{reqs: []*volume_server_pb.ReceiveFileRequest{info, contentReq([]byte("inner"))}}
			if err := vs.ReceiveFile(inner); err != nil || inner.resp == nil || inner.resp.Error != "" {
				t.Fatalf("second ReceiveFile: %v %+v", err, inner.resp)
			}
			if _, err := os.Stat(live[0]); err != nil {
				t.Fatalf("a concurrent receive removed a live staged copy: %v", err)
			}
		},
	}
	if err := vs.ReceiveFile(outer); err != nil || outer.resp == nil || outer.resp.Error != "" {
		t.Fatalf("ReceiveFile: %v %+v", err, outer.resp)
	}
	if got, _ := os.ReadFile(final); string(got) != "outer" {
		t.Fatalf("shard is %q, want the last completed receive", got)
	}
	if staged := stagedReceives(t, final); len(staged) != 0 {
		t.Fatalf("staged files left behind: %v", staged)
	}
}

func stagedReceives(t *testing.T, final string) []string {
	t.Helper()
	staged, err := filepath.Glob(final + ".*.copying")
	if err != nil {
		t.Fatal(err)
	}
	return staged
}
