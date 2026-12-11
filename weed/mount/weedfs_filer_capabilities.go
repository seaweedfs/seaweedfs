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

// filerHasCapability says whether the filer advertises name in
// GetFilerConfigurationResponse.capabilities. The list is read on the first
// call that needs it and kept for the mount's life; a failed read is not kept,
// and answers false (the caller takes its path for an older filer), so the
// next call reads again. A filer swapped or downgraded after the read is
// caught by the *_checked field its replies must carry.
func (wfs *WFS) filerHasCapability(ctx context.Context, name string) bool {
	caps := wfs.filerCaps.Load()
	if caps == nil {
		var got []string
		err := wfs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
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
		wfs.filerCaps.Store(&got)
		caps = &got
	}
	return slices.Contains(*caps, name)
}
