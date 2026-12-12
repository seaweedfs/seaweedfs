package main

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// The delete's master authority names the restore source of the volume's
// master record, resolved to its layout id; a plain volume and one the
// master does not know name none.
func TestChunkVolumeDeleteAuthorityNamesTheRecordedSource(t *testing.T) {
	m, addr := serveRestoreMaster(t)
	tid, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.vols["vol-r"] = &restoreRec{source: "vol-a", snap: "s1", req: "r1", ready: true}
	m.ids["vol-r"] = tid
	m.vols["vol-p"] = &restoreRec{ready: true}
	m.mu.Unlock()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	lc := control.NewLifecycleServiceClient(conn)
	ask := func(name string) (chunkstore.VolumeRef, bool, error) {
		a := &masterAuthority{lc: lc, req: &control.MarkVolumeDeletingRequest{VolumeId: name, Token: "d1"}}
		return a.RecordedSource(context.Background())
	}
	if src, ok, err := ask("vol-r"); err != nil || !ok || src != (chunkstore.VolumeRef{Name: "vol-a", ID: m.src.ID}) {
		t.Fatalf("restore target: source %+v ok=%v err=%v; want vol-a %s", src, ok, err, m.src.ID)
	}
	if src, ok, err := ask("vol-p"); err != nil || ok {
		t.Fatalf("plain volume: source %+v ok=%v err=%v; want none", src, ok, err)
	}
	if src, ok, err := ask("vol-unknown"); err != nil || ok {
		t.Fatalf("volume unknown to the master: source %+v ok=%v err=%v; want none", src, ok, err)
	}
}
