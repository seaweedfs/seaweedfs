package s3api

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/stretchr/testify/require"
)

const testNotificationTargets = `{"targets":[
  {"name":"orders","type":"webhook","enabled":true,"endpoint":"https://hooks.internal/orders","bearer_token":"tok","allowed_buckets":["b","orders-*"]},
  {"name":"raw","type":"topic","enabled":true,"allowed_buckets":["*"]},
  {"name":"off","type":"topic","enabled":false,"allowed_buckets":["*"]}
]}`

func targetsEntry(name, content string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Content: []byte(content)}
}

func TestOnNotificationTargetsChange(t *testing.T) {
	s3a := &S3ApiServer{}
	dir := s3notification.TargetsDirectory
	file := s3notification.TargetsFile

	s3a.onNotificationTargetsChange(dir, nil, targetsEntry(file, testNotificationTargets))
	require.Equal(t, []string{"orders", "raw", "off"}, s3a.notificationTargetRegistry().Names())

	// An edit that does not parse keeps what was loaded.
	s3a.onNotificationTargetsChange(dir, targetsEntry(file, testNotificationTargets), targetsEntry(file, `{"targets":[{"name":"x","type":"nope"}]}`))
	require.Equal(t, []string{"orders", "raw", "off"}, s3a.notificationTargetRegistry().Names())

	s3a.onNotificationTargetsChange(dir, targetsEntry(file, testNotificationTargets), targetsEntry(file, `{"targets":[{"name":"raw","type":"topic","enabled":true,"allowed_buckets":["*"]}]}`))
	require.Equal(t, []string{"raw"}, s3a.notificationTargetRegistry().Names())

	// Other files in the directory and the same name elsewhere are ignored.
	s3a.onNotificationTargetsChange(dir, nil, targetsEntry("targets.json.bak", testNotificationTargets))
	s3a.onNotificationTargetsChange("/etc/s3", nil, targetsEntry(file, testNotificationTargets))
	s3a.onNotificationTargetsChange(dir+"/sub", targetsEntry(file, ""), nil)
	require.Equal(t, []string{"raw"}, s3a.notificationTargetRegistry().Names())

	// Renamed away within the directory, then back.
	s3a.onNotificationTargetsChange(dir, targetsEntry(file, ""), targetsEntry("targets.json.bak", ""))
	require.Nil(t, s3a.notificationTargetRegistry())
	s3a.onNotificationTargetsChange(dir, targetsEntry("targets.json.bak", ""), targetsEntry(file, testNotificationTargets))
	require.Len(t, s3a.notificationTargetRegistry().Names(), 3)

	s3a.onNotificationTargetsChange(dir, targetsEntry(file, testNotificationTargets), nil)
	require.Nil(t, s3a.notificationTargetRegistry())

	// A move to another directory arrives under the destination, then is
	// replayed as a delete in the source.
	s3a.onNotificationTargetsChange(dir, nil, targetsEntry(file, testNotificationTargets))
	s3a.onNotificationTargetsChange("/etc/s3/archive", targetsEntry(file, testNotificationTargets), targetsEntry(file, testNotificationTargets))
	require.NotNil(t, s3a.notificationTargetRegistry())
	s3a.onNotificationTargetsChange(dir, targetsEntry(file, testNotificationTargets), nil)
	require.Nil(t, s3a.notificationTargetRegistry())
}

func TestLoadNotificationTargets(t *testing.T) {
	s3a := newHeadBucketTestServer(t, &fakeLookupFiler{entry: targetsEntry(s3notification.TargetsFile, testNotificationTargets)})
	s3a.loadNotificationTargets()
	target, ok := s3a.notificationTargetRegistry().Resolve("orders", "orders-eu")
	require.True(t, ok)
	require.Equal(t, s3notification.TargetTypeWebhook, target.Type)

	missing := newHeadBucketTestServer(t, &fakeLookupFiler{})
	missing.loadNotificationTargets()
	require.Nil(t, missing.notificationTargetRegistry())

	broken := newHeadBucketTestServer(t, &fakeLookupFiler{entry: targetsEntry(s3notification.TargetsFile, `{`)})
	broken.loadNotificationTargets()
	require.Nil(t, broken.notificationTargetRegistry())
}
