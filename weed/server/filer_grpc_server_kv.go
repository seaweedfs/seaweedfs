package weed_server

import (
	"context"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (fs *FilerServer) KvGet(ctx context.Context, req *filer_pb.KvGetRequest) (*filer_pb.KvGetResponse, error) {

	var value []byte
	var err error
	if req.Directory == "" {
		value, err = fs.linkRecordAtOwner(ctx, req.Key)
	} else {
		value, err = fs.filer.Store.KvGet(withKvDirectory(ctx, req.Directory), req.Key)
	}
	if err == filer.ErrKvNotFound {
		return &filer_pb.KvGetResponse{}, nil
	}

	if filer_pb.IsNotWriteOwner(err) {
		return nil, err
	}
	if err != nil {
		return &filer_pb.KvGetResponse{Error: err.Error()}, nil
	}

	return &filer_pb.KvGetResponse{
		Value: value,
	}, nil

}

// KvPut sets the key~value. if empty value, delete the kv entry
func (fs *FilerServer) KvPut(ctx context.Context, req *filer_pb.KvPutRequest) (*filer_pb.KvPutResponse, error) {

	ctx = withKvDirectory(ctx, req.Directory)
	if len(req.Value) == 0 {
		if err := fs.filer.Store.KvDelete(ctx, req.Key); err != nil {
			return &filer_pb.KvPutResponse{Error: err.Error()}, nil
		}
		return &filer_pb.KvPutResponse{}, nil
	}

	err := fs.filer.Store.KvPut(ctx, req.Key, req.Value)
	if err != nil {
		return &filer_pb.KvPutResponse{Error: err.Error()}, nil
	}

	return &filer_pb.KvPutResponse{}, nil

}

func withKvDirectory(ctx context.Context, dir string) context.Context {
	if dir == "" {
		return ctx
	}
	return filer.WithKvPath(ctx, util.FullPath(strings.TrimSuffix(dir, "/")+"/"))
}
