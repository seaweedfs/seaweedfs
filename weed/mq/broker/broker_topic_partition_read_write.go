package broker

import (
	"context"
	"errors"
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

func (b *MessageQueueBroker) genLogFlushFunc(t topic.Topic, p topic.Partition, fence *topic.PartitionFence) log_buffer.LogFlushFuncType {
	partitionDir := topic.PartitionDir(t, p)

	return func(logBuffer *log_buffer.LogBuffer, startTime, stopTime time.Time, buf []byte, minOffset, maxOffset int64) {
		if len(buf) == 0 {
			return
		}

		startTime, stopTime = startTime.UTC(), stopTime.UTC()

		targetFile := fmt.Sprintf("%s/%s", partitionDir, topic.LogFileName(fence.LogFileTime(startTime), minOffset))

		ctx := b.flushCtx
		if ctx == nil {
			ctx = context.Background()
		}
		if err := b.writeLogFile(ctx, fence, targetFile, startTime, stopTime, buf, minOffset, maxOffset); err != nil {
			// Once cancelled or fenced, every later window drops too, so neither the
			// watermark nor the follower's flush notice passes a dropped window.
			logBuffer.NoteFlushDropped(len(buf))
			if errors.Is(err, errFenceLost) {
				glog.Warningf("flush to %s refused, %d bytes dropped: %v", targetFile, len(buf), err)
			} else {
				glog.Warningf("flush to %s abandoned during shutdown, %d bytes dropped: %v", targetFile, len(buf), err)
			}
			return
		}

		logBuffer.SetLastFlushTsNs(stopTime.UnixNano())

		b.accessLock.Lock()
		defer b.accessLock.Unlock()
		if localPartition := b.localTopicManager.GetLocalPartition(t, p); localPartition != nil && sameGeneration(t, localPartition.Partition, p) {
			localPartition.NotifyLogFlushed(maxOffset)
		}

		glog.V(0).Infof("flushing at %d to %s size %d from buffer %s (offsets %d-%d)", logBuffer.GetLastFlushTsNs(), targetFile, len(buf), logBuffer.GetName(), minOffset, maxOffset)
	}
}
