package mount

import (
	"context"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// capabilityRecheck is how long a capability list that lacks a capability is
// trusted before it is read again.
var capabilityRecheck = time.Minute

// filerCapabilities is a capability list and when it was read.
type filerCapabilities struct {
	names  []string
	readAt time.Time
}

// filerHasCapability says whether the filer advertises name in
// GetFilerConfigurationResponse.capabilities. The list is read on the first
// call that needs it and kept; a list that lacks name is read again once it
// is older than capabilityRecheck, so an upgraded filer is used without a
// remount. A failed read is not kept, and answers false (the caller takes its
// path for an older filer), so the next call reads again. A filer swapped or
// downgraded after the read is caught by the *_checked field its replies
// must carry.
func (wfs *WFS) filerHasCapability(ctx context.Context, name string) bool {
	caps := wfs.filerCaps.Load()
	if caps != nil && (slices.Contains(caps.names, name) || time.Since(caps.readAt) < capabilityRecheck) {
		return slices.Contains(caps.names, name)
	}
	var got []string
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		if err != nil {
			return err
		}
		got = resp.GetCapabilities()
		return nil
	})
	if err != nil {
		glog.V(0).Infof("read the filer's capabilities: %v", err)
		return false
	}
	wfs.filerCaps.Store(&filerCapabilities{names: got, readAt: time.Now()})
	return slices.Contains(got, name)
}
