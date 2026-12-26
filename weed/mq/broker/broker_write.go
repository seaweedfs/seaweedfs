package broker

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"
)

// offsetRange reads the optional (minOffset, maxOffset) of a flushed window.
// A partition's first window starts at offset 0.
func offsetRange(offsetArgs []int64) (minOffset, maxOffset int64, ok bool) {
	if len(offsetArgs) < 2 {
		return 0, 0, false
	}
	minOffset, maxOffset = offsetArgs[0], offsetArgs[1]
	return minOffset, maxOffset, minOffset >= 0 && maxOffset >= minOffset
}

// writeLogFile stores one window, whose messages are from startTime to stopTime, as a
// new file while fence is still the partition's fence.
// It uploads once and retries only the transaction, under one request id.
func (b *MessageQueueBroker) writeLogFile(ctx context.Context, fence *topic.PartitionFence, targetFile string, startTime, stopTime time.Time, data []byte, offsetArgs ...int64) error {
	if fence == nil {
		return fmt.Errorf("%s: this broker holds no fence: %w", targetFile, errFenceLost)
	}
	if fence.IsLost() {
		return fmt.Errorf("%s: %w", fence.Path, errFenceLost)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var fileId string
	var uploadResult *operation.UploadResult
	if err := retryLogWrite(ctx, targetFile, func() (err error) {
		fileId, uploadResult, err = b.assignAndUpload(ctx, targetFile, data)
		return err
	}); err != nil {
		return err
	}

	now := time.Now()
	chunk := uploadResult.ToPbFileChunk(fileId, 0, now.UnixNano())
	dir, name := util.FullPath(targetFile).DirAndName()
	entry := &filer_pb.Entry{
		Name:   name,
		Chunks: []*filer_pb.FileChunk{chunk},
		Attributes: &filer_pb.FuseAttributes{
			FileSize: chunk.Size,
			Crtime:   now.Unix(),
			Mtime:    now.Unix(),
			FileMode: uint32(os.FileMode(0644)),
			Uid:      uint32(os.Getuid()),
			Gid:      uint32(os.Getgid()),
		},
	}
	// the name may be later than the window's messages, so readers bound by time use these
	entry.Extended = map[string][]byte{
		mq.ExtendedAttrTimestampMin: binary.BigEndian.AppendUint64(nil, uint64(startTime.UnixNano())),
		mq.ExtendedAttrTimestampMax: binary.BigEndian.AppendUint64(nil, uint64(stopTime.UnixNano())),
	}
	if minOffset, maxOffset, ok := offsetRange(offsetArgs); ok {
		entry.Extended[mq.ExtendedAttrOffsetMin] = binary.BigEndian.AppendUint64(nil, uint64(minOffset))
		entry.Extended[mq.ExtendedAttrOffsetMax] = binary.BigEndian.AppendUint64(nil, uint64(maxOffset))
		entry.Extended[mq.ExtendedAttrBufferStart] = binary.BigEndian.AppendUint64(nil, uint64(minOffset))
	}

	condition := fenceTokenCondition(fence.Token())
	mutation := &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_PUT, Directory: dir, Entry: entry}
	requestId := uuid.NewString()
	err := retryLogWrite(ctx, targetFile, func() error {
		err := b.fencedTransaction(ctx, fence.Path, condition, requestId, mutation)
		if errors.Is(err, errTransactionFailed) {
			// putting the same entry again is harmless, so run it anew rather than replay the failure
			requestId = uuid.NewString()
		}
		return err
	})
	if errors.Is(err, errFenceLost) {
		fence.MarkLost()
	}
	return err
}

// retryLogWrite retries write until it succeeds, the fence is lost, or ctx ends.
func retryLogWrite(ctx context.Context, targetFile string, write func() error) error {
	for {
		err := write()
		if err == nil || errors.Is(err, errFenceLost) {
			return err
		}
		glog.V(0).Infof("metadata log write failed %s: %v", targetFile, err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(737 * time.Millisecond):
		}
	}
}

// assignAndUpload stops waiting once ctx ends. The abandoned upload works on its
// own copy of data, because the caller frees data when it returns.
func (b *MessageQueueBroker) assignAndUpload(ctx context.Context, targetFile string, data []byte) (fileId string, uploadResult *operation.UploadResult, err error) {

	cipher, err := b.filerCipher(ctx)
	if err != nil {
		return
	}
	uploader, err := operation.NewUploader()
	if err != nil {
		return
	}

	uploadOption := &operation.UploadOption{
		Cipher: cipher,
	}
	if b.option.VolumeServerAccess == "filerProxy" {
		// The current filer can change on failover, so read it per attempt.
		uploadOption.GenUploadUrl = func(host, fileId string) string {
			return util_http.ProxyChunkUrl(b.GetFiler().ToHttpAddress(), fileId)
		}
	}

	owned := mem.Allocate(len(data))
	copy(owned, data)
	type uploaded struct {
		fileId string
		result *operation.UploadResult
		err    error
	}
	done := make(chan uploaded, 1)
	go func() {
		defer mem.Free(owned)
		fileId, uploadResult, err, _ := uploader.UploadWithRetry(
			b,
			&filer_pb.AssignVolumeRequest{
				Count:       1,
				Replication: b.option.DefaultReplication,
				Collection:  "topics",
				DataCenter:  b.option.DataCenter,
				Path:        targetFile,
			},
			uploadOption,
			util.NewBytesReader(owned),
		)
		done <- uploaded{fileId, uploadResult, err}
	}()
	select {
	case u := <-done:
		return u.fileId, u.result, u.err
	case <-ctx.Done():
		return "", nil, ctx.Err()
	}
}

var filerConfigurationTimeout = 10 * time.Second

// filerCipher tells whether the filer this broker writes to encrypts volume
// data. An answer read across a filer update is read again.
func (b *MessageQueueBroker) filerCipher(ctx context.Context) (bool, error) {
	for {
		b.filersLock.RLock()
		filer, updates := b.currentFiler, b.filerUpdates
		cipher, found := b.filerCiphers[filer]
		b.filersLock.RUnlock()
		if found {
			return cipher, nil
		}
		var conf *filer_pb.GetFilerConfigurationResponse
		err := pb.WithGrpcFilerClient(false, 0, filer, b.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) (err error) {
			readCtx, cancel := context.WithTimeout(ctx, filerConfigurationTimeout)
			defer cancel()
			conf, err = client.GetFilerConfiguration(readCtx, &filer_pb.GetFilerConfigurationRequest{})
			return err
		})
		if err != nil {
			return false, fmt.Errorf("read filer configuration: %w", err)
		}
		b.filersLock.Lock()
		current := b.filerUpdates == updates
		if current {
			if b.filerCiphers == nil {
				b.filerCiphers = make(map[pb.ServerAddress]bool)
			}
			b.filerCiphers[filer] = conf.Cipher
		}
		b.filersLock.Unlock()
		if current {
			return conf.Cipher, nil
		}
	}
}
