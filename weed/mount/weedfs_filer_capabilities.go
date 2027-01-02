package mount

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// filerCapsRecheck is how long a capability list that lacks the asked-for
// name is trusted: a filer upgraded under a running mount, or a failover to a
// newer one, is picked up after it.
const filerCapsRecheck = time.Minute

// filerCapsWait bounds the question of filerNowHas. A variable for tests to
// shorten.
var filerCapsWait = 5 * time.Second

type filerCapabilities struct {
	names  []string
	readAt time.Time
	filer  int32 // for filerCapsNow: whose they are, an index into FilerAddresses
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
	wfs.filerCaps.Store(caps)
	return slices.Contains(caps.names, name), nil
}

// everyFilerChecksNoReplace says whether no filer takes a RENAME_NOREPLACE for a
// plain rename, which has replaced the target before the reply tells of it. The
// filers can share an address, and the request can go to another one than the
// filer that was asked. A list that says so is read again after filerCapsRecheck
// as well: one of them can be replaced by an older one. It is kept apart from
// filerCaps, whose names stay.
func (wfs *WFS) everyFilerChecksNoReplace(ctx context.Context) (bool, error) {
	caps := wfs.everyFilerCaps.Load()
	if caps == nil || time.Since(caps.readAt) >= filerCapsRecheck {
		var err error
		if caps, err = wfs.readFilerCapabilities(ctx); err != nil {
			return false, err
		}
		wfs.everyFilerCaps.Store(caps)
	}
	has := func(name string) bool { return slices.Contains(caps.names, name) }
	if has(filer_pb.CapabilityCreateChecksDirectory) {
		// It tells of the others, at first only of this capability, which is
		// newer than the check.
		return has(filer_pb.OfEveryFiler(filer_pb.CapabilityRenameNoReplace)) ||
			has(filer_pb.OfEveryFiler(filer_pb.CapabilityCreateChecksDirectory)), nil
	}
	// 4.58 and 4.59 check, and tell of themselves only.
	return has(filer_pb.CapabilityRenameNoReplace), nil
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
	caps.readAt = time.Now()
	return caps, nil
}

// filerNowHas says whether the filer has a capability that its replies do not
// confirm. Nothing else tells then of a filer that was downgraded, or of a
// failover to an older one: what a filer advertised is trusted for
// filerCapsRecheck only, even if it has name, and only for that filer. One
// that cannot tell, or not within filerCapsWait, counts as an older one for as
// long: the next operation is not to wait for the answer again.
func (wfs *WFS) filerNowHas(ctx context.Context, name string) bool {
	filer := atomic.LoadInt32(&wfs.option.filerIndex)
	caps := wfs.filerCapsNow.Load()
	if caps == nil || caps.filer != filer || time.Since(caps.readAt) >= filerCapsRecheck {
		asked := &filerCapabilities{filer: filer}
		err := wfs.callFiler(ctx, false, filerCapsWait, wfs.option.FilerAddresses[filer].ToGrpcAddress(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
			resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			asked.names = resp.GetCapabilities()
			return err
		})
		if err != nil && ctx.Err() != nil {
			return false // the caller gave up, which says nothing about the filer
		}
		asked.readAt = time.Now()
		wfs.filerCapsNow.Store(asked)
		caps = asked
	}
	return slices.Contains(caps.names, name)
}

// checkDirectoryOn has the filer check the directory of a create, unless it
// does so by itself. The mount has found the directory, but hears up to a
// quarter of a second late of one that another mount deleted or moved away. A
// filer with CapabilityCreateChecksDirectory notices. An older one stores the
// entry where no listing shows it, unless it is asked to check the parents,
// and then makes the directory again as well. While one of the filers is older,
// all are asked: the create may go to that one.
//
// Any filer is asked for a granted prefix made in a made-up directory: the mount
// has not found that one, and the filer may lack it. The filer then refuses the
// create, as the token does not let it make the directory either.
func (wfs *WFS) checkDirectoryOn(ctx context.Context, request *filer_pb.CreateEntryRequest) {
	if wfs.parents.Load().has(util.FullPath(request.Directory)) || !wfs.filerNowHas(ctx, filer_pb.OfEveryFiler(filer_pb.CapabilityCreateChecksDirectory)) {
		request.SkipCheckParentDirectory = false
	}
}

// renameRunsAgain says whether every filer runs a directory's rename again that
// another write collided with. With an older one on a store with transactions,
// what this mount saves for a directory in the background can fail the rename
// that another mount asks for once the files are written, of any of the filers.
func (wfs *WFS) renameRunsAgain() bool {
	return wfs.filerNowHas(context.Background(), filer_pb.OfEveryFiler(filer_pb.CapabilityRenameRunsAgain))
}
