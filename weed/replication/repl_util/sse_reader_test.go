package repl_util

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse/ssetest"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// A process without the key takes it from the filer when it meets a file that
// needs it, and not before.
func TestDecryptContentLoadsTheKey(t *testing.T) {
	ssetest.UseKEK(t)
	encrypted := ssetest.Inline(t, []byte("{}"))
	kek := s3_sse.GetSSES3KeyManager().SetSuperKeyForTest(nil)
	t.Cleanup(func() { s3_sse.GetSSES3KeyManager().SetSuperKeyForTest(kek) })
	wasInitialized := sseInitialized
	sseInitialized = false
	t.Cleanup(func() { sseInitialized = wasInitialized })

	fs := s3tablestest.Start(t)
	_, err := fs.Client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: "/etc/s3", Entry: &filer_pb.Entry{
		Name: "sse_kek", Content: []byte(hex.EncodeToString(kek)),
	}})
	require.NoError(t, err)

	plain, err := DecryptContent(fs.Client, []byte("{}"), &filer_pb.Entry{Content: []byte("{}")})
	require.NoError(t, err)
	require.Equal(t, "{}", string(plain))
	require.False(t, sseInitialized)

	plain, err = DecryptContent(fs.Client, encrypted.Content, encrypted)
	require.NoError(t, err)
	require.Equal(t, "{}", string(plain))
}
