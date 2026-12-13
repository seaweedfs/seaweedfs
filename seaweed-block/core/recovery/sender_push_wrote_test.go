package recovery

import (
	"context"
	"testing"
)

type reportingSink struct {
	wrote map[uint64]bool
}

func (s *reportingSink) StartSession(uint64) error                 { return nil }
func (s *reportingSink) DrainBacklog(context.Context) error        { return nil }
func (s *reportingSink) EndSession()                               {}
func (s *reportingSink) NotifyAppend(uint32, uint64, []byte) error { return nil }
func (s *reportingSink) NotifyAppendWrote(_ uint32, lsn uint64, _ []byte) (bool, error) {
	w := s.wrote[lsn]
	s.wrote[lsn] = false // a second push of the same LSN writes nothing
	return w, nil
}

// PushLiveWriteWrote returns the sink's answer for this call, not a value
// read afterwards.
func TestSender_PushLiveWriteWrote_ReturnsTheSinksAnswer(t *testing.T) {
	sink := &reportingSink{wrote: map[uint64]bool{3: true}}
	s := &Sender{sink: sink}
	first, err := s.PushLiveWriteWrote(0, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	dup, err := s.PushLiveWriteWrote(0, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !first || dup {
		t.Fatalf("first=%v dup=%v, want true then false", first, dup)
	}
}
