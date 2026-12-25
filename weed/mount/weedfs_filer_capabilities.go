package mount

import (
	"context"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// filerCapsRecheck is how long a capability list that lacks the asked-for
// name is trusted: a filer upgraded under a running mount, or a failover to a
// newer one, is picked up after it.
const filerCapsRecheck = time.Minute

type filerCapabilities struct {
	names  []string
	readAt time.Time
}

// filerHasCapability says whether the filer advertises name in
// GetFilerConfigurationResponse.capabilities. A list that has name is kept for
// the mount's life: a filer swapped or downgraded after the read is caught by
// the *_checked field its replies must carry. One without it is read again
// after filerCapsRecheck. A failed read is not kept and is returned.
func (wfs *WFS) filerHasCapability(ctx context.Context, name string) (bool, error) {
	if caps := wfs.filerCaps.Load(); caps != nil {
		if slices.Contains(caps.names, name) {
			return true, nil
		}
		if time.Since(caps.readAt) < filerCapsRecheck {
			return false, nil
		}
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
		return false, err
	}
	wfs.filerCaps.Store(&filerCapabilities{names: got, readAt: time.Now()})
	return slices.Contains(got, name), nil
}

// checkDirectoryOn has the filer check the directory of a create, unless it
// does so by itself. The mount has found the directory, but hears up to a
// quarter of a second late of one that another mount deleted or moved away. A
// filer with CapabilityCreateChecksDirectory notices. An older one stores the
// entry where no listing shows it, unless it is asked to check the parents,
// and then makes the directory again as well.
func (wfs *WFS) checkDirectoryOn(ctx context.Context, request *filer_pb.CreateEntryRequest) {
	if checks, err := wfs.filerHasCapability(ctx, filer_pb.CapabilityCreateChecksDirectory); err != nil || !checks {
		request.SkipCheckParentDirectory = false
	}
}
