package broker

import (
	"context"
	"runtime/debug"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GrpcServerOptions turns a panic in one broker RPC into an error for that
// call, so it cannot take down the process the broker runs in.
func GrpcServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(recoverUnary),
		grpc.ChainStreamInterceptor(recoverStream),
	}
}

func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer recoverRpc(info.FullMethod, &err)
	return handler(ctx, req)
}

func recoverStream(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	defer recoverRpc(info.FullMethod, &err)
	return handler(srv, ss)
}

func recoverRpc(method string, err *error) {
	if r := recover(); r != nil {
		glog.Errorf("broker %s panic: %v\n%s", method, r, debug.Stack())
		*err = status.Errorf(codes.Internal, "broker %s: internal error", method)
	}
}
