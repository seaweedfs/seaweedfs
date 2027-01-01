package shell

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// A command that changes one setting of a bucket keeps what was set meanwhile.
func TestBucketCommandsChangeOneSettingOnly(t *testing.T) {
	for name, tt := range map[string]struct {
		command command
		args    []string
		changed func(entry *filer_pb.Entry)
	}{
		"owner": {&commandS3BucketOwner{}, []string{"-owner=alice"}, func(entry *filer_pb.Entry) {
			entry.Extended[s3_constants.AmzIdentityId] = []byte("alice")
		}},
		"no owner": {&commandS3BucketOwner{}, []string{"-delete"}, func(entry *filer_pb.Entry) {
			delete(entry.Extended, s3_constants.AmzIdentityId)
		}},
		"versioning": {&commandS3BucketVersioning{}, []string{"-enable"}, func(entry *filer_pb.Entry) {
			entry.Extended[s3_constants.ExtVersioningKey] = []byte(s3_constants.VersioningEnabled)
		}},
		"quota": {&commandS3BucketQuota{}, []string{"-op=set", "-sizeMB=1"}, func(entry *filer_pb.Entry) {
			entry.Quota = 1 << 20
		}},
		"lifecycle fast path": {&commandS3BucketLifecycleFastpath{}, []string{"-enable"}, func(entry *filer_pb.Entry) {
			entry.Extended[s3_constants.ExtLifecycleTtlFastPathKey] = []byte("true")
		}},
		"object lock": {&commandS3BucketLock{}, []string{"-enable"}, func(entry *filer_pb.Entry) {
			entry.Extended[s3_constants.ExtVersioningKey] = []byte(s3_constants.VersioningEnabled)
			entry.Extended[s3_constants.ExtObjectLockEnabledKey] = []byte(s3_constants.ObjectLockEnabled)
		}},
		"empty folders": {&commandS3BucketAllowEmptyFolders{}, []string{"-enable"}, func(entry *filer_pb.Entry) {
			entry.Extended[s3_constants.ExtAllowEmptyFolders] = []byte("true")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			filer := s3tablestest.Start(t)
			filer.Put("/buckets", "bucket", map[string][]byte{"s3-bucket-policy": []byte("{}"), s3_constants.AmzIdentityId: []byte("bob")})
			meanwhile := &filer_pb.Entry{
				Name: "bucket", IsDirectory: true, Quota: 7, Content: []byte("tags"),
				Extended: map[string][]byte{"another-setting": []byte("new"), s3_constants.AmzIdentityId: []byte("bob")},
			}
			filer.BeforeUpdate = func() {
				_, err := filer.Client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/buckets", Entry: meanwhile})
				require.NoError(t, err)
			}

			require.NoError(t, tt.command.Do(append([]string{"-name=bucket"}, tt.args...), newFsDuTestCommandEnv(t, filer), io.Discard))

			want := proto.Clone(meanwhile).(*filer_pb.Entry)
			tt.changed(want)
			if got := filer.Get("/buckets", "bucket"); !proto.Equal(want, got) {
				t.Errorf("bucket is %v, want %v", got, want)
			}
		})
	}
}

// Whether versioning can be suspended is decided on the bucket that is written.
func TestSuspendVersioningSeesAnObjectLockSetMeanwhile(t *testing.T) {
	filer := s3tablestest.Start(t)
	filer.Put("/buckets", "bucket", nil)
	locked := map[string][]byte{
		s3_constants.ExtVersioningKey:        []byte(s3_constants.VersioningEnabled),
		s3_constants.ExtObjectLockEnabledKey: []byte(s3_constants.ObjectLockEnabled),
	}
	filer.BeforeUpdate = func() { filer.Put("/buckets", "bucket", locked) }

	err := (&commandS3BucketVersioning{}).Do([]string{"-name=bucket", "-suspend"}, newFsDuTestCommandEnv(t, filer), io.Discard)
	require.ErrorContains(t, err, "Object Lock is enabled")
	require.Equal(t, locked, filer.Get("/buckets", "bucket").Extended)
}
