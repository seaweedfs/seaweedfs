package nvme

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/testback"
)

// slowReads finishes a read only when the session ends.
type slowReads struct{ frontend.Backend }

func (slowReads) Read(ctx context.Context, _ int64, _ []byte) (int, error) {
	<-ctx.Done()
	return 0, frontend.ErrBackendBusy
}

// ioQueueHost is the host's end of a connected I/O queue. A pipe has no buffer:
// a send returns when the target has read it, and the target cannot finish
// sending an answer that is not read.
type ioQueueHost struct {
	net.Conn
	r     *Reader
	w     *Writer
	ended chan error // what the session returned
}

func connectIOQueue(t *testing.T, b frontend.Backend) *ioQueueHost {
	t.Helper()
	conn, target := net.Pipe()
	s := newSession(target, NewIOHandler(HandlerConfig{Backend: b}), nil, "", nil)
	s.qid = 1
	s.connected.Store(true)
	h := &ioQueueHost{Conn: conn, r: NewReader(conn), w: NewWriter(conn), ended: make(chan error, 1)}
	go func() { h.ended <- s.serve(context.Background()) }()
	if err := h.w.SendHeaderOnly(pduICReq, &ICRequest{}, icBodySize); err != nil {
		t.Fatal(err)
	}
	h.receive(t, pduICResp, &ICResponse{})
	return h
}

func (h *ioQueueHost) send(op uint8) error {
	return h.w.SendHeaderOnly(pduCapsuleCmd, &CapsuleCommand{OpCode: op, NSID: 1}, capsuleCmdSize)
}

func (h *ioQueueHost) receive(t *testing.T, pduType uint8, pdu PDU) {
	t.Helper()
	ch, err := h.r.Dequeue()
	if err != nil {
		t.Fatal(err)
	}
	if ch.Type != pduType {
		t.Fatalf("got PDU type 0x%x, want 0x%x", ch.Type, pduType)
	}
	if err := h.r.Receive(pdu); err != nil {
		t.Fatal(err)
	}
}

func TestOutstandingCommandsAreLimited(t *testing.T) {
	const limit = 128 // twice the 64 entries of a queue
	rec := testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"})
	for _, tc := range []struct {
		name    string
		backend frontend.Backend
		write   bool
	}{
		{"the backend is slow", slowReads{rec}, false},
		{"the host reads no answer", rec, false},
		{"the host sends no data for a write", rec, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := connectIOQueue(t, tc.backend)
				defer h.Close()
				sent := 0
				if tc.write {
					if err := h.send(ioWrite); err != nil {
						t.Fatal(err)
					}
					sent++
					h.receive(t, pduR2T, &R2THeader{})
				}
				for ; sent < limit; sent++ {
					if err := h.send(ioRead); err != nil {
						t.Fatalf("command %d: %v", sent+1, err)
					}
				}
				synctest.Wait()
				select {
				case err := <-h.ended:
					t.Fatalf("the session ended with %d commands outstanding: %v", limit, err)
				default:
				}

				_ = h.send(ioRead)
				synctest.Wait()
				select {
				case err := <-h.ended:
					if err == nil || !strings.Contains(err.Error(), "outstanding") {
						t.Errorf("the session ended with: %v", err)
					}
				default:
					t.Errorf("the session goes on with %d commands outstanding", limit+1)
				}
			})
		})
	}
}

// The answers that nobody reads must not keep the session from ending.
func TestReceiveErrorEndsTheSessionOfAHostThatDoesNotRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := connectIOQueue(t, testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}))
		defer h.Close()
		if err := h.send(ioRead); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// Data that the target has not asked for.
		if err := h.w.SendHeaderOnly(pduH2CData, &H2CDataHeader{}, h2cDataHdrSize); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case err := <-h.ended:
			if err == nil {
				t.Error("the session ended without an error")
			}
		default:
			t.Error("the session goes on after a PDU that ends the connection")
		}
	})
}

// The target reports 64 entries for a queue. Each kind of command is sent more
// than 128 times in all, so the session would end if its answers did not count.
func TestFullQueueIsServedEachTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := connectIOQueue(t, testback.NewRecordingBackend(frontend.Identity{VolumeID: "v1"}))
		defer h.Close()
		block := make([]byte, DefaultBlockSize)
		const unknown = 0x7e
		commands := []uint8{ioRead, ioFlush, ioWrite, unknown}
		for range 10 {
			for i := range 64 {
				var err error
				if op := commands[i%len(commands)]; op == ioWrite {
					err = h.w.SendWithData(pduCapsuleCmd, 0, &CapsuleCommand{OpCode: op, NSID: 1}, capsuleCmdSize, block)
				} else {
					err = h.send(op)
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			for answers := 0; answers < 64; {
				ch, err := h.r.Dequeue()
				if err != nil {
					t.Fatal(err)
				}
				switch ch.Type {
				case pduC2HData:
					if err := errors.Join(h.r.Receive(&C2HDataHeader{}), h.r.ReceiveData(block)); err != nil {
						t.Fatal(err)
					}
				case pduCapsuleResp:
					if err := h.r.Receive(&CapsuleResponse{}); err != nil {
						t.Fatal(err)
					}
					answers++
				default:
					t.Fatalf("got PDU type 0x%x", ch.Type)
				}
			}
		}
	})
}
