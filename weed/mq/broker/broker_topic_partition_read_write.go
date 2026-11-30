package broker

import (
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// shutdownFlushBudget bounds how long Stop lets failing flushes retry, so an
// unreachable filer cannot hold the process open.
const shutdownFlushBudget = 15 * time.Second

// LogBufferStart tracks the starting buffer offset for a live log file
// Buffer offsets are monotonically increasing, count = number of chunks
// Now stored in binary format for efficiency
type LogBufferStart struct {
	StartIndex int64 // Starting buffer offset (count = len(chunks))
}

func (b *MessageQueueBroker) genLogFlushFunc(t topic.Topic, p topic.Partition) log_buffer.LogFlushFuncType {
	partitionDir := topic.PartitionDir(t, p)

	return func(logBuffer *log_buffer.LogBuffer, startTime, stopTime time.Time, buf []byte, minOffset, maxOffset int64) {
		if len(buf) == 0 {
			return
		}

		startTime, stopTime = startTime.UTC(), stopTime.UTC()

		targetFile := fmt.Sprintf("%s/%s", partitionDir, startTime.Format(topic.TIME_FORMAT))

		// Get buffer offset (sequential: 0, 1, 2, 3...)
		bufferOffset := logBuffer.GetOffset()

		for {
			err := b.appendToFileWithBufferIndex(targetFile, buf, bufferOffset, minOffset, maxOffset)
			if err == nil {
				break
			}
			glog.V(0).Infof("metadata log write failed %s: %v", targetFile, err)
			if deadline := b.flushDeadline.Load(); deadline != 0 && time.Now().UnixNano() >= deadline {
				logBuffer.NoteFlushDropped(len(buf))
				glog.Warningf("flush to %s abandoned during shutdown, %d bytes dropped: %v", targetFile, len(buf), err)
				return
			}
			time.Sleep(737 * time.Millisecond)
		}

		logBuffer.SetLastFlushTsNs(stopTime.UnixNano())

		b.accessLock.Lock()
		defer b.accessLock.Unlock()
		if localPartition := b.localTopicManager.GetLocalPartition(t, p); localPartition != nil {
			localPartition.NotifyLogFlushed(logBuffer.GetLastFlushTsNs())
		}

		glog.V(0).Infof("flushing at %d to %s size %d from buffer %s (offset %d)", logBuffer.GetLastFlushTsNs(), targetFile, len(buf), logBuffer.GetName(), bufferOffset)
	}
}
