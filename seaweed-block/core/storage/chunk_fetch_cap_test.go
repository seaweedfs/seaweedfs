package storage

import (
	"context"
	"sync"
	"testing"
	"time"
)

// fetchSlots is a BudgetFetch that counts the fetch slots held, and the most
// held at once.
type fetchSlots struct {
	Budget
	mu            sync.Mutex
	active, holds int
	keys          []string
}

func (f *fetchSlots) HoldFetch(ctx context.Context, key string) (func(), error) {
	f.mu.Lock()
	f.active++
	f.holds++
	f.keys = append(f.keys, key)
	f.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			f.mu.Lock()
			f.active--
			f.mu.Unlock()
		})
	}, nil
}

func (f *fetchSlots) state() (active, holds int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active, f.holds
}

// A chunk fetch holds one host fetch slot exactly across its remote read:
// held while the read is in flight, released once the read has returned (the
// install and the reader's wake-up hold none).
func TestChunkFetchHoldsAHostSlotAroundItsRemoteRead(t *testing.T) {
	s, layer, remote, _ := hydrationFixture(t, 2, 64)
	slots := &fetchSlots{}
	layer.cfg.Budget = slots
	entered, release := holdGets(t, remote)
	read := make(chan error, 1)
	go func() {
		_, err := s.Read(0)
		read <- err
	}()
	select {
	case <-entered:
	case <-time.After(ctLocalBound):
		t.Fatal("the read miss never reached the remote")
	}
	if active, holds := slots.state(); active != 1 || holds != 1 {
		t.Fatalf("during the remote read %d slots are held (%d taken), want exactly one", active, holds)
	}
	release()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(ctLocalBound):
		t.Fatal("the read did not complete")
	}
	if active, _ := slots.state(); active != 0 {
		t.Fatalf("%d fetch slots still held after the read returned", active)
	}
}
