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
	values, err := KvGetEach(context.Background(), kvGet, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("a")}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(values) != 2 || string(values["a"]) != "1" || string(values["c"]) != "3" {
		t.Fatalf("values = %q", values)
	}
	if most.Load() > 2 {
		t.Fatalf("%d reads at a time, want at most 2", most.Load())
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
	if _, err := KvGetEach(context.Background(), kvGet, [][]byte{[]byte("a"), []byte("b")}, 1); !errors.Is(err, failure) {
		t.Fatalf("err = %v, want %v", err, failure)
	}
}
