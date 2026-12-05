package filer

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// restartOnStore starts a filer on store whose log buffer hands what it
// flushes to the returned function, which stops the buffer and decodes it.
func restartOnStore(t *testing.T, store FilerStore, host pb.ServerAddress) (*Filer, func() []*filer_pb.LogEntry) {
	t.Helper()
	f := NewFiler(pb.ServerDiscovery{}, nil, host, "", "", "", "", 255, nil)
	f.LocalMetaLogBuffer.ShutdownLogBuffer()
	f.LocalMetaLogBuffer.WaitForShutdown()
	var flushed []byte
	f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", time.Hour, func(_ *log_buffer.LogBuffer, _, _ time.Time, buf []byte, _, _ int64) {
		flushed = append(flushed, buf...)
	}, nil, nil)
	t.Cleanup(func() {
		close(f.deletionQuit)
		f.flushCancel()
	})
	f.SetStore(store)
	return f, func() []*filer_pb.LogEntry {
		f.LocalMetaLogBuffer.ShutdownLogBuffer()
		f.LocalMetaLogBuffer.WaitForShutdown()
		entries, _, err := decodeLogRecords(flushed)
		if err != nil {
			t.Fatalf("decode restored log: %v", err)
		}
		return entries
	}
}

func TestShutdownKeepsUnflushedMetaLogForNextStart(t *testing.T) {
	store := newStubFilerStore()
	first := NewFiler(pb.ServerDiscovery{}, nil, "10.0.0.1:8888", "", "", "", "", 255, nil)
	first.SetStore(store)
	var wantTs []int64
	for i := 0; i < 3; i++ {
		tsNs, err := first.LocalMetaLogBuffer.AddDataToBufferAndGetTs([]byte("/dir"), []byte(fmt.Sprintf("event %d", i)), 0)
		if err != nil {
			t.Fatal(err)
		}
		wantTs = append(wantTs, tsNs)
	}
	// No master to assign a volume, and the shutdown flush budget already spent.
	first.flushCancel()
	first.Shutdown()

	if _, err := store.KvGet(context.Background(), []byte(KvKeyUnflushedMetaLog)); err != nil {
		t.Fatalf("shutdown kept no unflushed metadata log: %v", err)
	}

	// The address changes across the restart, as a pod IP does.
	second, stop := restartOnStore(t, store, "10.0.0.2:8888")
	if fence := second.LogFenceTsNs(); fence <= wantTs[len(wantTs)-1] {
		t.Errorf("new stamps start at %d, not above the restored %d", fence, wantTs[len(wantTs)-1])
	}
	got := stop()
	if len(got) != len(wantTs) {
		t.Fatalf("restored %d entries, want %d", len(got), len(wantTs))
	}
	for i, entry := range got {
		if entry.TsNs != wantTs[i] || string(entry.Data) != fmt.Sprintf("event %d", i) || string(entry.Key) != "/dir" {
			t.Errorf("entry %d = ts %d key %q data %q, want ts %d", i, entry.TsNs, entry.Key, entry.Data, wantTs[i])
		}
	}
	for key := range store.kv {
		if strings.HasPrefix(key, KvKeyUnflushedMetaLog) {
			t.Errorf("restored log left %s behind", key)
		}
	}
}

func TestUnflushedMetaLogStaysWithItsFilerOnSharedStore(t *testing.T) {
	store := newStubFilerStore()
	wrapped := NewFilerStoreWrapper(store)
	shared := &Filer{Store: wrapped, Dlm: lock_manager.NewDistributedLockManager("10.0.0.1:8888"), MetaAggregator: &MetaAggregator{}}
	shared.MetaAggregator.storeShared.Store(true)
	record := encodeLogRecord(t, &filer_pb.LogEntry{TsNs: 7, Key: []byte("/dir"), Data: []byte("event")})
	if err := shared.keepUnflushedMetaLog(record); err != nil {
		t.Fatal(err)
	}

	if _, stop := restartOnStore(t, store, "10.0.0.2:8888"); len(stop()) != 0 {
		t.Error("a peer on the shared store restored another filer's log")
	}
	if _, stop := restartOnStore(t, store, "10.0.0.1:8888"); len(stop()) != 1 {
		t.Error("the filer did not restore its own log")
	}
}

func TestUnflushedMetaLogSplitsIntoParts(t *testing.T) {
	store := newStubFilerStore()
	f := &Filer{Store: NewFilerStoreWrapper(store)}
	var buf []byte
	var n int
	for len(buf) <= 2*unflushedMetaLogPartSize {
		buf = append(buf, encodeLogRecord(t, &filer_pb.LogEntry{TsNs: int64(n + 1), Data: make([]byte, 1000)})...)
		n++
	}
	half := lastLogRecordEnd(buf, len(buf)/2)
	if err := f.keepUnflushedMetaLog(buf[:half]); err != nil {
		t.Fatal(err)
	}
	if err := f.keepUnflushedMetaLog(buf[half:]); err != nil {
		t.Fatal(err)
	}
	for key, value := range store.kv {
		if len(value) > unflushedMetaLogPartSize {
			t.Errorf("%s holds %d bytes", key, len(value))
		}
	}
	if _, stop := restartOnStore(t, store, "10.0.0.1:8888"); len(stop()) != n {
		t.Errorf("restored a different number of entries than the %d kept", n)
	}
}

func TestLastLogRecordEndKeepsRecordCutBySize(t *testing.T) {
	first := encodeLogRecord(t, &filer_pb.LogEntry{TsNs: 1, Data: []byte("small")})
	second := encodeLogRecord(t, &filer_pb.LogEntry{TsNs: 2, Data: make([]byte, 100)})
	buf := append(append([]byte{}, first...), second...)
	for _, tc := range []struct{ sent, want int }{
		{0, 0},
		{len(first), len(first)},
		{len(first) + 10, len(first)},
		{len(buf), len(buf)},
	} {
		if got := lastLogRecordEnd(buf, tc.sent); got != tc.want {
			t.Errorf("after %d bytes sent: keep from %d, want %d", tc.sent, got, tc.want)
		}
	}
}

func encodeLogRecord(t *testing.T, entry *filer_pb.LogEntry) []byte {
	t.Helper()
	data, err := entry.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	record := make([]byte, 4, 4+len(data))
	util.Uint32toBytes(record, uint32(len(data)))
	return append(record, data...)
}
