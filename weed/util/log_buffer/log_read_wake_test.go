package log_buffer

import (
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// An entry that is appended right as a reader finds nothing new is read without
// waiting for the next one.
func TestReaderDoesNotSleepThroughTheLastEntry(t *testing.T) {
	for name, read := range map[string]func(*LogBuffer, func() bool, func(int64)){
		"by time": func(lb *LogBuffer, goOn func() bool, each func(int64)) {
			lb.LoopProcessLogData("test", NewMessagePosition(1, EvictionGatedOffset), 0, goOn, func(entry *filer_pb.LogEntry) (bool, error) {
				each(entry.TsNs)
				return false, nil
			})
		},
		"with offset": func(lb *LogBuffer, goOn func() bool, each func(int64)) {
			lb.LoopProcessLogDataWithOffset("test", NewMessagePosition(1, EvictionGatedOffset), 0, goOn, func(entry *filer_pb.LogEntry, _ int64) (bool, error) {
				each(entry.TsNs)
				return false, nil
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			lb := NewLogBuffer("test", time.Hour, nil, nil, func() {})
			defer lb.ShutdownLogBuffer()
			seen, done := make(chan int64, 1), make(chan struct{})
			stop := make(chan struct{})
			go func() {
				defer close(done)
				read(lb, func() bool {
					select {
					case <-stop:
						return false
					default:
						return true
					}
				}, func(tsNs int64) { seen <- tsNs })
			}()
			defer func() { close(stop); <-done }()
			for i := range 20_000 {
				tsNs, err := lb.AddDataToBufferAndGetTs(nil, []byte(strconv.Itoa(i)), int64(1000+i))
				if err != nil {
					t.Fatal(err)
				}
				select {
				case got := <-seen:
					if got != tsNs {
						t.Fatalf("read entry %d, not %d", got, tsNs)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("entry %d is not read", i)
				}
			}
		})
	}
}
