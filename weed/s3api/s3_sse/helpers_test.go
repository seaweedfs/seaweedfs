package s3_sse

import "testing"

// initSSES3KeyManagerForTest resets the global SSE-S3 key manager and seeds it
// with a deterministic super key suitable for envelope-encrypt/decrypt cycles
// inside tests. Returns the freshly initialized manager.
func initSSES3KeyManagerForTest(t *testing.T) *SSES3KeyManager {
	t.Helper()
	globalSSES3KeyManager = NewSSES3KeyManager()
	t.Cleanup(func() { globalSSES3KeyManager = NewSSES3KeyManager() })
	km := GetSSES3KeyManager()
	km.superKey = make([]byte, 32)
	for i := range km.superKey {
		km.superKey[i] = byte(i)
	}
	return km
}
