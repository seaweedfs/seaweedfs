package recovery

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The base lane sends a block if the replica does not hold its chunk, or if
// the primary wrote its own chunk of it later than that; the chunks of the
// two need not be of one size.
func TestMissingBlocks(t *testing.T) {
	const none = notHeld
	for _, tc := range []struct {
		name string
		held baseHeldPayload
		last storage.LastWrites
		want []blockRange
	}{
		{"equal", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, 5}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{5, 0, 3}}, nil},
		{"the primary wrote more", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, 5}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{5, 6, 3}}, []blockRange{{8, 16}}},
		{"not held, though never written here", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, none}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{0, 0, 0}}, []blockRange{{16, 20}}},
		{"neighbours go in one range", baseHeldPayload{ChunkBlocks: 8, At: []uint64{none, 5, 5}}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{0, 6, 5}}, []blockRange{{0, 16}}},
		{"chunks of two sizes", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, none}}, storage.LastWrites{ChunkBlocks: 4, LSN: []uint64{5, 6, 5, 5, 0}}, []blockRange{{4, 8}, {16, 20}}},
		{"the replica holds nothing", baseHeldPayload{}, storage.LastWrites{ChunkBlocks: 8, LSN: []uint64{0, 0, 0}}, []blockRange{{0, 20}}},
		{"the primary has no record", baseHeldPayload{ChunkBlocks: 8, At: []uint64{5, 5, 5}}, storage.LastWrites{}, []blockRange{{0, 20}}},
	} {
		got, blocks := missingBlocks(20, tc.held, tc.last)
		var n uint32
		for _, r := range got {
			n += r.to - r.from
		}
		if !reflect.DeepEqual(got, tc.want) || blocks != n {
			t.Errorf("%s: %v (%d blocks); want %v", tc.name, got, blocks, tc.want)
		}
	}
	rnd := rand.New(rand.NewSource(1))
	for range 200 { // the same rule, block by block
		n := uint32(1 + rnd.Intn(60))
		held := baseHeldPayload{ChunkBlocks: uint32(1 + rnd.Intn(9))}
		last := storage.LastWrites{ChunkBlocks: uint32(1 + rnd.Intn(9))}
		for i := uint32(0); i < n; i += held.ChunkBlocks {
			held.At = append(held.At, []uint64{notHeld, 3, 5}[rnd.Intn(3)])
		}
		for i := uint32(0); i < n; i += last.ChunkBlocks {
			last.LSN = append(last.LSN, uint64(rnd.Intn(8)))
		}
		sent := make([]bool, n)
		ranges, _ := missingBlocks(n, held, last)
		for _, r := range ranges {
			for i := r.from; i < r.to; i++ {
				sent[i] = true
			}
		}
		for i := range n {
			at := held.At[i/held.ChunkBlocks]
			if want := at == notHeld || last.LSN[i/last.ChunkBlocks] > at; sent[i] != want {
				t.Fatalf("block %d of %d sent %t; want %t (%+v, %+v)", i, n, sent[i], want, held, last)
			}
		}
	}
}

// A SessionStart that asks nothing is what a replica from before the question
// reads. An answer names every chunk of the volume or is refused.
func TestBaseHeldWire(t *testing.T) {
	start := sessionStartPayload{SessionID: 1, FromLSN: 2, TargetLSN: 3, NumBlocks: 20, Epoch: 4}
	if b := encodeSessionStart(start); len(b) != 36 {
		t.Errorf("a SessionStart that does not ask has %d bytes; an older replica takes only 36", len(b))
	}
	for _, asks := range []bool{false, true} {
		start.AsksHeld = asks
		if got, err := decodeSessionStart(encodeSessionStart(start)); err != nil || got.AsksHeld != asks || len(got.EpochRows) != 0 {
			t.Errorf("SessionStart without rows, asks %t: %+v, %v", asks, got, err)
		}
	}
	for _, rows := range [][]byte{{0, 0, 0, 0}, {7}} {
		start.EpochRows = rows
		if got, err := decodeSessionStart(encodeSessionStart(start)); err != nil || !reflect.DeepEqual(got, start) {
			t.Errorf("SessionStart %+v, %v; want %+v", got, err, start)
		}
	}
	if got, err := decodeSessionStart(append(encodeSessionStart(sessionStartPayload{}), 0)); err == nil {
		t.Errorf("a SessionStart with another byte than the question: taken as %+v", got)
	}
	held := baseHeldPayload{SessionID: 7, ChunkBlocks: 8, At: []uint64{5, notHeld, 0}}
	b := encodeBaseHeld(held)
	if got, err := decodeBaseHeld(b, 20); err != nil || !reflect.DeepEqual(got, held) {
		t.Errorf("baseHeld %+v, %v; want %+v", got, err, held)
	}
	if got, err := decodeBaseHeld(encodeBaseHeld(baseHeldPayload{SessionID: 7}), 20); err != nil || len(got.At) != 0 {
		t.Errorf("an answer that holds nothing: %+v, %v", got, err)
	}
	for what, bad := range map[string][]byte{"a chunk short": b[:len(b)-8], "a chunk over": append(b[:len(b):len(b)], b[:8]...), "half a position": b[:len(b)-4], "no chunk size": b[:4]} {
		if got, err := decodeBaseHeld(bad, 20); err == nil {
			t.Errorf("%s: taken as %+v", what, got)
		}
	}
}

// failingSink is a WAL lane that ends with err, or that runs until canceled.
type failingSink struct{ err error }

func (f failingSink) StartSession(uint64) error { return nil }
func (f failingSink) DrainBacklog(ctx context.Context) error {
	if f.err != nil {
		return f.err
	}
	<-ctx.Done()
	return ctx.Err()
}
func (failingSink) EndSession()                                       {}
func (failingSink) NotifyAppend(uint32, uint64, []byte) (bool, error) { return false, nil }

// While the base lane waits for the replica's answer, the session ends with
// whatever ends it: a replica that hangs up, stays silent or answers nonsense,
// the WAL lane.
func TestTheWaitForTheReplicasAnswerEnds(t *testing.T) {
	lane := errors.New("the WAL lane failed")
	for _, tc := range []struct {
		name   string
		sink   failingSink
		answer func(net.Conn)
		check  func(error) bool
	}{
		{"the replica hangs up", failingSink{}, func(c net.Conn) { _ = c.Close() }, func(err error) bool { return errors.Is(err, io.EOF) }},
		{"the replica stays silent", failingSink{}, func(net.Conn) {}, func(err error) bool { return errors.Is(err, os.ErrDeadlineExceeded) }},
		{"an answer for another session", failingSink{}, func(c net.Conn) {
			_ = writeFrame(c, frameBaseHeld, encodeBaseHeld(baseHeldPayload{SessionID: 8}))
		}, func(err error) bool { f := AsFailure(err); return f != nil && f.Kind == FailureProtocol }},
		{"the WAL lane ends", failingSink{lane}, func(net.Conn) {}, func(err error) bool { return errors.Is(err, lane) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ours, theirs := net.Pipe()
			defer ours.Close()
			defer theirs.Close()
			coord := NewPeerShipCoordinator()
			if err := coord.StartSession("r1", 7, 0, 1); err != nil {
				t.Fatal(err)
			}
			s := NewSenderWithSink(storage.NewBlockStore(8, 4096), coord, ours, "r1", tc.sink)
			s.asksHeld, s.epochRows = true, func() []byte { return make([]byte, 4) }
			if s.heldWait = 50 * time.Millisecond; tc.name != "the replica stays silent" {
				s.heldWait = baseHeldWait
			}
			ended := make(chan error, 1)
			go func() { _, err := s.Run(t.Context(), 7, 0, 1); ended <- err }()
			if ft, _, err := readFrame(theirs); err != nil || ft != frameSessionStart {
				t.Fatalf("frame %d, %v; want the SessionStart", ft, err)
			}
			tc.answer(theirs)
			ctx, cancel := waits.Deadline(t, t.Context(), 5*time.Second)
			defer cancel()
			if err, waitErr := waits.Recv(ctx, "the end of the session", ended); waitErr != nil || !tc.check(err) {
				t.Fatalf("the session ended with %v (%v)", err, waitErr)
			}
		})
	}
}

// One SessionStart has one answer. A second one is refused, also when the base
// lane has already taken the first.
func TestASecondAnswerEndsTheSession(t *testing.T) {
	primary, err := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "v"), 32, 4096, storage.WALStoreOptions{ChunkBlocks: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = primary.Close() })
	ours, theirs := net.Pipe()
	defer ours.Close()
	defer theirs.Close()
	coord := NewPeerShipCoordinator()
	if err := coord.StartSessionLegacyBand("r1", 7, 0, 0); err != nil {
		t.Fatal(err)
	}
	s := NewSenderWithBacklogRelay(primary, coord, ours, "r1")
	s.asksHeld, s.epochRows = true, func() []byte { return nil }
	ended := make(chan error, 1)
	go func() { _, err := s.Run(t.Context(), 7, 0, 0); ended <- err }()
	answer := encodeBaseHeld(baseHeldPayload{SessionID: 7})
	go func() {
		for { // until the pipe is closed
			ft, _, err := readFrame(theirs)
			if err != nil {
				return
			}
			switch ft {
			case frameSessionStart:
				_ = writeFrame(theirs, frameBaseHeld, answer)
			case frameBaseDone: // the base lane took the first answer
				_ = writeFrame(theirs, frameBaseHeld, answer)
			case frameBarrierReq:
				go func() { _ = writeFrame(theirs, frameBarrierResp, encodeBarrierResp(0)) }()
			}
		}
	}()
	ctx, cancel := waits.Deadline(t, t.Context(), 5*time.Second)
	defer cancel()
	err, waitErr := waits.Recv(ctx, "the end of the session", ended)
	if f := AsFailure(err); waitErr != nil || f == nil || f.Kind != FailureProtocol {
		t.Fatalf("the session ended with %v (%v); want a protocol failure", err, waitErr)
	}
}

// What the answer costs grows with the volume. At 1 TiB, 262,144 chunks, it is
// far from the limit of the wait.
func TestTheAnswerOfATiBIsQuick(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "sparse") // never write the TiB
	t.Setenv("SWBLOCK_PREZERO", "")
	s, err := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "v"), 1<<28, 4096, storage.WALStoreOptions{ChunkBlocks: 1024})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	start := time.Now()
	install, err := storage.BeginInstall(s, 1, [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	b := encodeBaseHeld(heldChunks(s, install, 1))
	if took := time.Since(start); took > baseHeldWait/10 || len(b) < 8*262144 {
		t.Errorf("an answer of %d bytes took %v; want one of every chunk in well under %v", len(b), took, baseHeldWait)
	}
}

// A primary that asks gets an answer, whatever its epoch rows are, and the base
// lane may then take as long as it takes: the wait was for the answer alone.
func TestAQuestionWithoutHistoryIsAnswered(t *testing.T) {
	t.Parallel()
	create := func() *storage.WALStore {
		s, err := storage.CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "v"), 32, 4096, storage.WALStoreOptions{ChunkBlocks: 8})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		s.DisableAutoFlushForRecoveryTest() // the log stays whole
		return s
	}
	primary, replica := create(), create()
	if _, err := primary.Write(3, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := primary.Sync(); err != nil {
		t.Fatal(err)
	}
	ours, theirs := net.Pipe()
	defer ours.Close()
	defer theirs.Close()
	coord := NewPeerShipCoordinator()
	if err := coord.StartSessionLegacyBand("r1", 7, 0, 1); err != nil {
		t.Fatal(err)
	}
	const wait = 2 * time.Second // longer than an install takes to begin
	slow := &slowStore{WALStore: primary, first: wait + 100*time.Millisecond}
	s := NewSenderWithBacklogRelay(slow, coord, ours, "r1")
	s.asksHeld, s.epochRows, s.heldWait = true, func() []byte { return nil }, wait
	go func() { _, _ = NewReceiver(replica, theirs).Run() }()
	ended := make(chan error, 1)
	go func() { _, err := s.Run(t.Context(), 7, 0, 1); ended <- err }()
	ctx, cancel := waits.Deadline(t, t.Context(), 10*time.Second)
	defer cancel()
	if err, waitErr := waits.Recv(ctx, "the end of the session", ended); waitErr != nil || err != nil {
		t.Fatalf("the session ended with %v (%v)", err, waitErr)
	}
	if n := slow.reads.Load(); n != 32 {
		t.Errorf("sent %d blocks; want the volume", n)
	}
}

// slowStore takes its time for the first block.
type slowStore struct {
	*storage.WALStore
	first time.Duration
	reads atomic.Uint32
}

func (s *slowStore) Read(lba uint32) ([]byte, error) {
	if s.reads.Add(1) == 1 {
		<-time.NewTimer(s.first).C
	}
	return s.WALStore.Read(lba)
}
