package main

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// heldApplyStore holds ApplyEntry until released, so a stop can arrive while
// a received entry is being applied.
type heldApplyStore struct {
	storage.LogicalStorage
	entered chan struct{}
	release chan struct{}

	mu     sync.Mutex
	events []string
}

func (s *heldApplyStore) ApplyEntry(lba uint32, data []byte, lsn uint64) error {
	close(s.entered)
	<-s.release
	err := s.LogicalStorage.ApplyEntry(lba, data, lsn)
	s.note("apply returned")
	return err
}

func (s *heldApplyStore) note(event string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, event)
}

// A replica's process stop must not wait for its primary to close the
// replication connection: a live primary keeps it open, and the stop then
// lasted until the service manager's kill. Every connection is closed at once,
// at each step of a frame; an entry already being applied finishes first.
func TestReplicationIngressStopClosesPrimaryConnections(t *testing.T) {
	lineage := transport.RecoveryLineage{SessionID: 1, Epoch: 1, EndpointVersion: 1, TargetLSN: 1}
	entry := transport.EncodeShipEntry(transport.ShipEntry{Lineage: lineage, LBA: 5, Data: make([]byte, 4096), LSN: 1})
	header := func(kind byte, n int) []byte {
		h := make([]byte, 12)
		binary.BigEndian.PutUint32(h[0:4], transport.MagicV3Repl)
		h[4], h[5] = transport.ProtocolVersion, kind
		binary.BigEndian.PutUint32(h[8:12], uint32(n))
		return h
	}
	for _, step := range []string{"idle", "mid-header", "mid-payload", "in apply"} {
		t.Run(step, func(t *testing.T) {
			store := &heldApplyStore{LogicalStorage: storage.NewBlockStore(64, 4096), entered: make(chan struct{}), release: make(chan struct{})}
			r := newReplicationIngress(flags{dataAddr: "127.0.0.1:0", volumeID: "vol1"}, store)
			if err := r.AdmitAsReplica(1); err != nil {
				t.Fatal(err)
			}
			if err := r.EpochTable().Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}}); err != nil {
				t.Fatal(err)
			}
			c, err := net.DialTimeout("tcp", r.listener.Addr(), 2*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err := c.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if step != "in apply" {
				// One whole entry and its barrier answered: a handler owns
				// this connection (a connection still in the accept backlog
				// would only be reset by the listener's close).
				close(store.release)
				if err := transport.WriteMsg(c, transport.MsgShipEntry, entry); err != nil {
					t.Fatal(err)
				}
				if err := transport.WriteMsg(c, transport.MsgBarrierReq, transport.EncodeLineage(lineage)); err != nil {
					t.Fatal(err)
				}
				_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
				if kind, _, err := transport.ReadMsg(c); err != nil || kind != transport.MsgBarrierResp {
					t.Fatalf("barrier: kind=%d err=%v", kind, err)
				}
				store.mu.Lock()
				store.events = nil
				store.mu.Unlock()
			}
			entry2 := transport.EncodeShipEntry(transport.ShipEntry{Lineage: lineage, LBA: 6, Data: make([]byte, 4096), LSN: 2})
			switch step {
			case "mid-header":
				_, err = c.Write(header(transport.MsgShipEntry, len(entry2))[:5])
			case "mid-payload":
				_, err = c.Write(append(header(transport.MsgShipEntry, len(entry2)), entry2[:100]...))
			case "in apply":
				err = transport.WriteMsg(c, transport.MsgShipEntry, entry)
			}
			if err != nil {
				t.Fatal(err)
			}
			if step == "in apply" {
				select {
				case <-store.entered:
				case <-time.After(5 * time.Second):
					t.Fatal("the entry never reached ApplyEntry")
				}
			}
			stopped := make(chan struct{})
			go func() {
				r.Stop()
				store.note("stop returned")
				close(stopped)
			}()
			if step == "in apply" {
				close(store.release)
			}
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				c.Close() // the primary's close is what the stop waited for
				<-stopped
				t.Fatalf("%s: the stop waited for the primary to close its connection", step)
			}
			_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
			if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
				t.Fatalf("%s: connection not closed by the stop: %v", step, err)
			}
			if step == "in apply" {
				store.mu.Lock()
				events := append([]string(nil), store.events...)
				store.mu.Unlock()
				if len(events) != 2 || events[0] != "apply returned" || events[1] != "stop returned" {
					t.Fatalf("the stop returned before the entry's apply: %v", events)
				}
			}
		})
	}
}
