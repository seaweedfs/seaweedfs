package filer

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestKvGetEachLeavesOutMissingKeys(t *testing.T) {
	held := map[string][]byte{"a": []byte("1"), "c": []byte("3")}
	var running, most atomic.Int32
	kvGet := func(_ context.Context, key []byte) ([]byte, error) {
		n := running.Add(1)
		defer running.Add(-1)
		for {
			m := most.Load()
			if n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		if v, ok := held[string(key)]; ok {
			return v, nil
		}
		return nil, ErrKvNotFound
	}
	for _, concurrency := range []int32{1, 2} {
		most.Store(0)
		values, err := KvGetEach(context.Background(), kvGet, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("a")}, int(concurrency))
		if err != nil {
			t.Fatal(err)
		}
		if len(values) != 2 || string(values["a"]) != "1" || string(values["c"]) != "3" {
			t.Fatalf("concurrency %d: values = %q", concurrency, values)
		}
		if most.Load() > concurrency {
			t.Fatalf("%d reads at a time, want at most %d", most.Load(), concurrency)
		}
	}
}

func TestKvGetEachFailsOnAReadError(t *testing.T) {
	failure := errors.New("store down")
	kvGet := func(_ context.Context, key []byte) ([]byte, error) {
		if string(key) == "b" {
			return nil, failure
		}
		return key, nil
	}
	for _, concurrency := range []int{1, 2} {
		if _, err := KvGetEach(context.Background(), kvGet, [][]byte{[]byte("a"), []byte("b")}, concurrency); !errors.Is(err, failure) {
			t.Fatalf("concurrency %d: err = %v, want %v", concurrency, err, failure)
		}
	}
}
