package integration

import "google.golang.org/grpc"

// filerDialOption is what a filer-backed store dials the filer with. Without it
// the store works only over a connection that is already open.
type filerDialOption struct {
	grpcDialOption grpc.DialOption
}

// SetGrpcDialOption is for the startup, before the store is used.
func (d *filerDialOption) SetGrpcDialOption(option grpc.DialOption) {
	d.grpcDialOption = option
}

// SetGrpcDialOption is for the startup, before the store is used.
func (c *GenericCachedRoleStore) SetGrpcDialOption(option grpc.DialOption) {
	passGrpcDialOption(c.adapter.store, option)
}

// passGrpcDialOption gives option to a store that dials a filer.
func passGrpcDialOption(store any, option grpc.DialOption) {
	if option == nil {
		return
	}
	if filerStore, ok := store.(interface{ SetGrpcDialOption(grpc.DialOption) }); ok {
		filerStore.SetGrpcDialOption(option)
	}
}
