package s3api

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
)

// testSuperKey is a 32-byte SSE-S3 KEK whose bytes count up from first.
func testSuperKey(first byte) []byte {
	key := make([]byte, SSES3KeySize)
	for i := range key {
		key[i] = first + byte(i)
	}
	return key
}

// setSSES3SuperKeyForTest gives the global SSE-S3 key manager key as its KEK
// until t ends.
func setSSES3SuperKeyForTest(t *testing.T, key []byte) *SSES3KeyManager {
	t.Helper()
	km := GetSSES3KeyManager()
	previous := km.SetSuperKeyForTest(key)
	t.Cleanup(func() { km.SetSuperKeyForTest(previous) })
	return km
}

// useSSES3KeyManagerForTest makes a fresh key manager with KEK key the global
// one until t ends.
func useSSES3KeyManagerForTest(t *testing.T, key []byte) *SSES3KeyManager {
	t.Helper()
	km := NewSSES3KeyManager()
	km.SetSuperKeyForTest(key)
	previous := s3_sse.SetGlobalSSES3KeyManagerForTest(km)
	t.Cleanup(func() { s3_sse.SetGlobalSSES3KeyManagerForTest(previous) })
	return km
}
