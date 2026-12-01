package s3api

import (
	"context"
	"errors"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
)

// notificationTargetRegistry returns the current target registry; nil has no targets.
func (s3a *S3ApiServer) notificationTargetRegistry() *s3notification.Registry {
	return s3a.notificationTargets.Load()
}

// loadNotificationTargets reads the target registry once at startup; the
// metadata subscription keeps it current from then on.
func (s3a *S3ApiServer) loadNotificationTargets() {
	err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		content, err := filer.ReadInsideFiler(context.Background(), client, s3notification.TargetsDirectory, s3notification.TargetsFile)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return s3a.loadNotificationTargetsFromBytes(content)
	})
	if err != nil {
		glog.Warningf("load notification targets: %v", err)
	}
}

func (s3a *S3ApiServer) loadNotificationTargetsFromBytes(content []byte) error {
	reg, err := s3notification.ParseTargets(content)
	if err != nil {
		return err
	}
	s3a.notificationTargets.Store(reg)
	glog.V(1).Infof("loaded %d notification targets", len(reg.Names()))
	return nil
}

// onNotificationTargetsChange reloads the target registry when its file is
// written, and empties it when the file is deleted or renamed away. A file
// that does not parse leaves the previous registry in place.
func (s3a *S3ApiServer) onNotificationTargetsChange(dir string, oldEntry *filer_pb.Entry, newEntry *filer_pb.Entry) {
	if dir != s3notification.TargetsDirectory {
		return
	}
	if newEntry != nil && newEntry.Name == s3notification.TargetsFile {
		if err := s3a.loadNotificationTargetsFromBytes(newEntry.Content); err != nil {
			glog.Warningf("keeping the previous notification targets: %v", err)
		}
		return
	}
	if oldEntry != nil && oldEntry.Name == s3notification.TargetsFile {
		s3a.notificationTargets.Store(nil)
		glog.V(1).Infof("notification targets removed")
	}
}
