package security

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAllowsChunkManifest(t *testing.T) {
	const fid = "3,01637037d6"
	now := time.Now()
	key, previous := SigningKey("current"), SigningKey("previous")
	token := GenJwtForChunkManifest(previous, 10, fid)

	require.True(t, AllowsChunkManifest(key, token, fid, now, previous))
	require.True(t, AllowsChunkManifest(nil, "", fid, now))
	require.False(t, AllowsChunkManifest(key, token, fid, now))
	require.False(t, AllowsChunkManifest(key, token, "3,02637037d6", now, previous))
	require.False(t, AllowsChunkManifest(key, token, fid, now.Add(time.Minute), previous), "expired")
	require.False(t, AllowsChunkManifest(key, "", fid, now))
	require.False(t, AllowsChunkManifest(key, GenJwtForVolumeServer(key, 10, fid), fid, now))
}
