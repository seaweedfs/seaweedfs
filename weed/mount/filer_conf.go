package mount

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (wfs *WFS) subscribeFilerConfEvents() (*meta_cache.MetadataFollower, error) {
	confDir := filer.DirectoryEtcSeaweedFS
	confName := filer.FilerConfName
	confFullName := filepath.Join(filer.DirectoryEtcSeaweedFS, filer.FilerConfName)

	if err := wfs.loadFilerConf(); err != nil {
		return nil, err
	}

	processEventFn := func(resp *filer_pb.SubscribeMetadataResponse) error {
		if !isFilerConfUpdateEvent(resp, confDir, confName) {
			return nil
		}

		content := resp.EventNotification.NewEntry.Content
		fc := filer.NewFilerConf()
		if len(content) > 0 {
			if err := fc.LoadFromBytes(content); err != nil {
				// An error here ends the metadata subscription, and with it the
				// mount, through FatalOnError. Keep the rules in hand, as the
				// filer does, until a version that parses arrives.
				glog.Errorf("parse %s, keeping the rules read before: %v", confFullName, err)
				return nil
			}
		}

		wfs.FilerConf = fc

		return nil
	}
	return &meta_cache.MetadataFollower{
		PathPrefixToWatch: confFullName,
		ProcessEventFn:    processEventFn,
	}, nil
}

// loadFilerConf reads the filer configuration as it is now. A filer without
// one leaves the mount without one.
func (wfs *WFS) loadFilerConf() error {
	confDir := filer.DirectoryEtcSeaweedFS
	confName := filer.FilerConfName
	confFullName := filepath.Join(filer.DirectoryEtcSeaweedFS, filer.FilerConfName)

	err := wfs.withFilerClient(context.Background(), false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		content, err := filer.ReadInsideFiler(ctx, client, confDir, confName)
		if errors.Is(err, filer.ErrDataInChunks) {
			// Answered here: failover would replace it with another filer's error.
			glog.Warningf("fuse filer conf %s: %v", confFullName, err)
			wfs.FilerConf = nil
			return nil
		}
		if err != nil {
			return err
		}

		fc := filer.NewFilerConf()
		if len(content) > 0 {
			if err := fc.LoadFromBytes(content); err != nil {
				return fmt.Errorf("parse %s: %v", confFullName, err)
			}
		}

		wfs.FilerConf = fc

		return nil
	})
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			glog.V(0).Infof("fuse filer conf %s not found", confFullName)
			// One read earlier, before a takeover, may have found one.
			wfs.FilerConf = nil
			return nil
		}
		return err
	}
	return nil
}

func isFilerConfUpdateEvent(resp *filer_pb.SubscribeMetadataResponse, confDir, confName string) bool {
	if resp == nil || resp.EventNotification == nil || resp.EventNotification.NewEntry == nil {
		return false
	}
	return filer_pb.MetadataEventTargetDirectory(resp) == confDir &&
		resp.EventNotification.NewEntry.Name == confName
}

func (wfs *WFS) wormEnforcedForEntry(path util.FullPath, entry *filer_pb.Entry) (wormEnforced, wormEnabled bool) {
	conf := wfs.FilerConf
	if entry == nil || conf == nil {
		return false, false
	}
	if !conf.MatchStorageRule(string(path)).GetWorm() {
		return false, false
	}
	return conf.WormEnforced(string(path), entry.WormEnforcedAtTsNs), true
}
