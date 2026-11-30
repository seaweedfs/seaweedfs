package command

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
func saveSyncCursor(sourceGrpcDialOption grpc.DialOption, sourceFiler pb.ServerAddress, sourceTokenSource security.FilerTokenSource, name string, tsNs int64) {
	if tsNs <= 0 {
		return
	}
	content, err := json.Marshal(struct {
		TsNs    int64 `json:"ts_ns"`
		SavedNs int64 `json:"saved_ns"`
	}{tsNs, time.Now().UnixNano()})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = pb.WithGrpcFilerClient(false, 0, sourceFiler, sourceGrpcDialOption, sourceTokenSource, func(client filer_pb.SeaweedFilerClient) error {
		return filer.SaveInsideFiler(ctx, client, filer.SyncCursorDir, name, content)
	})
	if err != nil {
		glog.V(1).Infof("save sync position on %s: %v", sourceFiler, err)
	}
}
