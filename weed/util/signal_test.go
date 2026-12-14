package util

import "testing"

func TestSignalWakesOnlyEarlierWaiters(t *testing.T) {
	var s Signal
	s.Broadcast() // nobody waits yet

	first, second := s.Wait(), s.Wait()
	select {
	case <-first:
		t.Fatal("woken before any Broadcast")
	default:
	}
	s.Broadcast()
	<-first
	<-second

	later := s.Wait()
	select {
	case <-later:
		t.Fatal("a Wait after the Broadcast was woken by it")
	default:
	}
	s.Broadcast()
	<-later
}
