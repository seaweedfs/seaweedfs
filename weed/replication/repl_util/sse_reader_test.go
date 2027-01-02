package repl_util

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse/ssetest"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// memFilerClient is an in-memory filer as the client of a process.
type memFilerClient struct{ *s3tablestest.MemFiler }

func (c memFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c.Client)
}

// startWithoutKeys gives the test a process without the SSE-S3 key and a filer
// that has it in the file stored.
func startWithoutKeys(t *testing.T, stored string) memFilerClient {
	t.Helper()
	t.Setenv("WEED_S3_SSE_KEK", "")
	t.Setenv("WEED_S3_SSE_KEY", "")
	previous := s3_sse.SetGlobalSSES3KeyManagerForTest(s3_sse.NewSSES3KeyManager())
	t.Cleanup(func() { s3_sse.SetGlobalSSES3KeyManagerForTest(previous) })
	fs := s3tablestest.Start(t)
	_, err := fs.Client.CreateEntry(t.Context(), &filer_pb.CreateEntryRequest{Directory: s3_sse.SSES3KEKDirectory, Entry: &filer_pb.Entry{
		Name: s3_sse.SSES3KEKFileName, Content: []byte(stored),
	}})
	require.NoError(t, err)
	return memFilerClient{fs}
}

func encryptedWith(t *testing.T, kek []byte) *filer_pb.Entry {
	t.Helper()
	km := s3_sse.GetSSES3KeyManager()
	previous := km.SetSuperKeyForTest(kek)
	defer km.SetSuperKeyForTest(previous)
	return ssetest.Inline(t, []byte("{}"))
}

// A process without the key takes it from the filer when it meets a file that
// needs it, and not before.
func TestDecryptContentLoadsTheKey(t *testing.T) {
	kek := ssetest.Random(t, 32)
	encrypted := encryptedWith(t, kek)
	fs := startWithoutKeys(t, hex.EncodeToString(kek))

	plain, err := DecryptContent(context.Background(), fs, []byte("{}"), &filer_pb.Entry{Content: []byte("{}")})
	require.NoError(t, err)
	require.Equal(t, "{}", string(plain))
	require.False(t, s3_sse.GetSSES3KeyManager().IsConfigured())

	plain, err = DecryptContent(context.Background(), fs, encrypted.Content, encrypted)
	require.NoError(t, err)
	require.Equal(t, "{}", string(plain))
}

// The stored key can be wrapped with a passphrase. To read it does not change
// how it is stored, which is up to the S3 gateway.
func TestDecryptContentUnwrapsTheStoredKey(t *testing.T) {
	const wrapped = "oKGio6SlpqeoqaqrixOn/dNaewpX3OoMjLT3VUFh+zg+Hd1fqbiWa6Xhc3SAg6hZdXb+Pwo520Fc1dfj"
	kek := make([]byte, 32)
	for i := range kek {
		kek[i] = byte(i)
	}
	encrypted := encryptedWith(t, kek)
	for name, stored := range map[string]string{"wrapped": wrapped, "plain": hex.EncodeToString(kek)} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(s3_sse.SSES3KEKPassphraseEnv, "legacy-passphrase")
			fs := startWithoutKeys(t, stored)
			plain, err := DecryptContent(context.Background(), fs, encrypted.Content, encrypted)
			require.NoError(t, err)
			require.Equal(t, "{}", string(plain))
			require.Equal(t, stored, string(fs.Get(s3_sse.SSES3KEKDirectory, s3_sse.SSES3KEKFileName).Content))
		})
	}
}

// A KMS that cannot be reached at first is set up by a later read.
func TestDecryptContentRetriesTheKMS(t *testing.T) {
	upload := newKMSUpload(t, setupLocalKMS(t))
	upload.addPart(t, []byte("{}"), false)
	entry := upload.entry()
	provider := kms.GetGlobalKMS()
	kms.SetGlobalKMSProvider(nil)

	down := true
	kms.RegisterProvider("down-at-first", func(util.Configuration) (kms.KMSProvider, error) {
		if down {
			return nil, errors.New("connection refused")
		}
		return provider, nil
	})
	v := util.GetViper()
	v.Set("kms", map[string]interface{}{"default_provider": "p", "providers": map[string]interface{}{"p": map[string]interface{}{"type": "down-at-first"}}})
	t.Cleanup(func() {
		v.Set("kms", nil)
		kms.GetKMSManager().RemoveKMSProvider("p")
	})

	// Nor does it need the SSE-S3 key, which cannot be read here.
	fs := startWithoutKeys(t, "")
	t.Setenv("WEED_S3_SSE_KEK", "no key")
	_, err := DecryptContent(context.Background(), fs, upload.ciphertext, entry)
	require.Error(t, err)
	down = false
	plain, err := DecryptContent(context.Background(), fs, upload.ciphertext, entry)
	require.NoError(t, err)
	require.Equal(t, "{}", string(plain))
}
