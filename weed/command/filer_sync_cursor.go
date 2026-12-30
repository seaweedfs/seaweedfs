package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

const syncCursorSaveInterval = time.Hour

func syncCursorName(targetFilerSignature int32, signaturePrefix string) string {
	return fmt.Sprintf("%08x-%016x.json", uint32(targetFilerSignature), uint64(util.HashStringToLong(signaturePrefix)))
}

// saveSyncCursor keeps the sync position on the source filer as a replay
// cursor, so a metadata log purge there keeps the logs the sync has yet to read.
func saveSyncCursor(sourceGrpcDialOption grpc.DialOption, sourceFiler pb.ServerAddress, sourceTokenSource security.FilerTokenSource, name string, cursor filer.SyncCursor) error {
	if cursor.TsNs <= 0 {
		return nil
	}
	cursor.SavedNs = time.Now().UnixNano()
	content, err := json.Marshal(cursor)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = pb.WithGrpcFilerClient(false, 0, sourceFiler, sourceGrpcDialOption, sourceTokenSource, func(client filer_pb.SeaweedFilerClient) error {
		return filer.SaveInsideFiler(ctx, client, filer.SyncCursorDir, name, content)
	})
	if err != nil {
		glog.V(1).Infof("save sync position on %s: %v", sourceFiler, err)
	}
	return err
}

// loadSyncCursor reads the cursor a previous run of the sync kept on the source filer.
func loadSyncCursor(sourceGrpcDialOption grpc.DialOption, sourceFiler pb.ServerAddress, sourceTokenSource security.FilerTokenSource, name string) (cursor filer.SyncCursor, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = pb.WithGrpcFilerClient(false, 0, sourceFiler, sourceGrpcDialOption, sourceTokenSource, func(client filer_pb.SeaweedFilerClient) error {
		content, err := filer.ReadInsideFiler(ctx, client, filer.SyncCursorDir, name)
		if err != nil && !errors.Is(err, filer.ErrDataInChunks) {
			return err
		}
		if err == nil {
			err = json.Unmarshal(content, &cursor)
		}
		if err != nil {
			// the next save replaces it
			glog.Warningf("sync position %s on %s: %v", name, sourceFiler, err)
			cursor = filer.SyncCursor{}
		}
		return nil
	})
	return
}

// cursorProbes carries the served chunks of a sink over to the next run in the
// sync cursor.
type cursorProbes struct {
	sink   *filersink.FilerSink
	load   func() (filer.SyncCursor, error)
	seeded bool
	saved  int
}

// seed gives the sink the probes of the previous run, once.
func (p *cursorProbes) seed() error {
	if p.seeded {
		return nil
	}
	previous, err := p.load()
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return err
	}
	p.sink.SeedServedChunks(previous.ServedChunks)
	p.seeded = true
	return nil
}

// unsaved reports whether the sink has more probes than the cursor.
func (p *cursorProbes) unsaved() bool {
	return len(p.sink.ServedChunks()) > p.saved
}

// save writes the cursor only after the previous one was read, whose probes it
// would replace.
func (p *cursorProbes) save(write func(servedChunks []string) error) error {
	if err := p.seed(); err != nil {
		return err
	}
	servedChunks := p.sink.ServedChunks()
	if err := write(servedChunks); err != nil {
		return err
	}
	p.saved = len(servedChunks)
	return nil
}

// keepSyncCursor saves the cursor once the sync has a position, retries a
// failed save on the next tick, and then rewrites it hourly even when the
// position is stuck, so the purge keeps honoring a running sync and lets a
// stopped one expire. A tick that finds something unsaved does not wait for
// the hour. A fresh sync has no checkpoint until its oldest event finishes, and
// a restart replays everything it has received.
func keepSyncCursor(stop, firstSeen <-chan struct{}, tick <-chan time.Time, storedOffsetTsNs, firstSeenTsNs *atomic.Int64, unsaved func() bool, save func(tsNs int64, checkpointed bool) error) {
	var lastSaveTime time.Time
	for {
		tsNs := storedOffsetTsNs.Load()
		checkpointed := tsNs > 0
		if !checkpointed {
			tsNs = firstSeenTsNs.Load() - 1
		}
		if tsNs > 0 && (lastSaveTime.IsZero() || time.Since(lastSaveTime) >= syncCursorSaveInterval || unsaved()) {
			if save(tsNs, checkpointed) == nil {
				lastSaveTime = time.Now()
			}
		}
		select {
		case <-stop:
			return
		case <-firstSeen:
			firstSeen = nil
		case <-tick:
		}
	}
}
