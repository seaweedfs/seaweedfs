package nvme

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// sentBytes is the guest's end of a connection: what was sent to it.
type sentBytes struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *sentBytes) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(b)
}

func (s *sentBytes) len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Len()
}

// answers are the PDUs that were sent: the data PDUs and the completions.
func (s *sentBytes) answers(t *testing.T) (data int, statuses []uint16) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	r := NewReader(bytes.NewReader(s.buf.Bytes()))
	for {
		h, err := r.Dequeue()
		if err == io.EOF {
			return data, statuses
		}
		if err != nil {
			t.Fatal(err)
		}
		switch h.Type {
		case pduC2HData:
			var d C2HDataHeader
			if err := r.Receive(&d); err != nil {
				t.Fatal(err)
			}
			if err := r.ReceiveData(make([]byte, r.Length())); err != nil {
				t.Fatal(err)
			}
			data++
		case pduCapsuleResp:
			var c CapsuleResponse
			if err := r.Receive(&c); err != nil {
				t.Fatal(err)
			}
			statuses = append(statuses, c.Status)
		default:
			t.Fatalf("a PDU of type %#x", h.Type)
		}
	}
}

// gatedSession is an I/O queue whose answers go to sent. Its loop has ended when
// the test ends.
func gatedSession(t *testing.T, gate *frontend.FaultGate) (*Session, *sentBytes, <-chan struct{}) {
	t.Helper()
	sent := new(sentBytes)
	conn, peer := net.Pipe()
	s := &Session{qid: 1, conn: conn, target: &Target{cfg: TargetConfig{FaultGate: gate}},
		wire: newTCPPDUTransport(struct {
			io.Reader
			io.Writer
		}{conn, sent}), respCh: make(chan *response, 8), done: make(chan struct{})}
	ended, broken := make(chan struct{}), make(chan struct{})
	go func() { _ = s.txLoop(); close(ended) }()
	go func() { _, _ = peer.Read(make([]byte, 1)); close(broken) }() // ends when the connection is broken
	t.Cleanup(func() {
		gate.Told(false)
		close(s.done)
		<-ended
		_ = conn.Close()
		<-broken
	})
	return s, sent, broken
}

// Answers that are ready when the gate is closed wait there. They were at work
// before the fault, or came after it; the gate does not ask. No byte of them is
// sent, the data of a read neither. When the fault is written down each gets an
// error; when it is not known to be, the connection is broken and the guest gets
// nothing.
func TestNoAnswerPassesTheClosedGate(t *testing.T) {
	refused := MakeStatusField(SCTGeneric, SCInternalError, true)
	for name, resp := range map[string]func() *response{
		"a read":   func() *response { return &response{c2hData: make([]byte, 512)} },
		"a write":  func() *response { return &response{writeCompletion: true, queuedAt: time.Now()} },
		"a flush":  func() *response { return &response{} },
		"an error": func() *response { return &response{resp: CapsuleResponse{Status: refused}} },
	} {
		for _, held := range []bool{true, false} {
			t.Run(name+map[bool]string{true: ", held", false: ", not known"}[held], func(t *testing.T) {
				ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
				defer cancel()
				gate := new(frontend.FaultGate)
				s, sent, broken := gatedSession(t, gate)
				gate.Close()
				s.enqueueResponse(resp())
				if err := waits.Absent(ctx, "bytes for the guest before the fault is written down", 50*time.Millisecond, func() bool { return sent.len() > 0 }); err != nil {
					t.Fatal(err)
				}
				gate.Told(held)
				if !held {
					if err := waits.Closed(ctx, "the connection is broken", broken); err != nil {
						t.Fatal(err)
					}
					if n := sent.len(); n != 0 {
						t.Fatalf("%d bytes for the guest; want none", n)
					}
					return
				}
				if err := waits.Poll(ctx, "the error of the command", time.Millisecond, func(context.Context) (bool, error) { return sent.len() > 0, nil }); err != nil {
					t.Fatal(err)
				}
				if data, statuses := sent.answers(t); data != 0 || len(statuses) != 1 || statuses[0] != refused {
					t.Fatalf("%d data PDUs, completions %#x; want no data and one %#x", data, statuses, refused)
				}
			})
		}
	}
}

// Before a fault the gate changes nothing.
func TestTheOpenGateLetsAnswersPass(t *testing.T) {
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	s, sent, _ := gatedSession(t, new(frontend.FaultGate))
	s.enqueueResponse(&response{c2hData: make([]byte, 512)})
	want := 0
	if err := waits.Poll(ctx, "the read's answer", time.Millisecond, func(context.Context) (bool, error) {
		n := sent.len()
		done := n > 512 && n == want // nothing more came since the last look
		want = n
		return done, nil
	}); err != nil {
		t.Fatal(err)
	}
	if data, statuses := sent.answers(t); data != 1 || len(statuses) != 1 || statuses[0] != 0 {
		t.Fatalf("%d data PDUs, completions %#x; want the data and success", data, statuses)
	}
}
