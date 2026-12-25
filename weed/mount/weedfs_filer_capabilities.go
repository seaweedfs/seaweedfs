package mount

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// filerCapsRecheck is how long a capability list that lacks the asked-for
// name is trusted: a filer upgraded under a running mount, or a failover to a
// newer one, is picked up after it.
const filerCapsRecheck = time.Minute

// filerCapsWait bounds the read of a capability the mount can do without. A
// variable for tests to shorten.
var filerCapsWait = 5 * time.Second

type filerCapabilities struct {
	names  []string
	readAt time.Time
	filer  int32 // the filer that sent them, an index into FilerAddresses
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
	caps, err := wfs.readFilerCapabilities(ctx)
	if err != nil {
		return false, err
	}
	return slices.Contains(caps.names, name), nil
}

// filerNowHas says whether the filer has a capability that its replies do not
// confirm. A list is trusted for filerCapsRecheck only, even if it has name,
// and only for the filer that sent it: nothing else tells of a filer that was
// downgraded, or of a failover to an older one. A filer that does not answer
// within filerCapsWait counts as an older one.
func (wfs *WFS) filerNowHas(ctx context.Context, name string) bool {
	caps := wfs.filerCaps.Load()
	if caps == nil || time.Since(caps.readAt) >= filerCapsRecheck || caps.filer != atomic.LoadInt32(&wfs.option.filerIndex) {
		ctx, cancel := context.WithTimeout(ctx, filerCapsWait)
		defer cancel()
		var err error
		if caps, err = wfs.readFilerCapabilities(ctx); err != nil {
			return false
		}
	}
	return slices.Contains(caps.names, name)
}

func (wfs *WFS) readFilerCapabilities(ctx context.Context) (*filerCapabilities, error) {
	caps := &filerCapabilities{}
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		if err != nil {
			return err
		}
		caps.names = resp.GetCapabilities()
		return nil
	})
	if err != nil {
		return nil, err
	}
	caps.readAt, caps.filer = time.Now(), atomic.LoadInt32(&wfs.option.filerIndex)
	wfs.filerCaps.Store(caps)
	return caps, nil
}

// checkDirectoryOn has the filer check the directory of a create, unless it
// does so by itself. The mount has found the directory, but hears up to a
// quarter of a second late of one that another mount deleted or moved away. A
// filer with CapabilityCreateChecksDirectory notices. An older one stores the
// entry where no listing shows it, unless it is asked to check the parents,
// and then makes the directory again as well.
func (wfs *WFS) checkDirectoryOn(ctx context.Context, request *filer_pb.CreateEntryRequest) {
	if !wfs.filerNowHas(ctx, filer_pb.CapabilityCreateChecksDirectory) {
		request.SkipCheckParentDirectory = false
	}
}
