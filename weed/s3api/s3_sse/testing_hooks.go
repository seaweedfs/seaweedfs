package s3_sse

// SetSuperKeyForTest replaces km's KEK and returns the one it had. Tests in
// other packages use it to configure SSE-S3 without a filer.
func (km *SSES3KeyManager) SetSuperKeyForTest(key []byte) (previous []byte) {
	km.mu.Lock()
	defer km.mu.Unlock()
	previous = km.superKey
	km.superKey = key
	return previous
}

// SetGlobalSSES3KeyManagerForTest replaces the key manager GetSSES3KeyManager
// returns and gives back the one it replaced. Tests only.
func SetGlobalSSES3KeyManagerForTest(km *SSES3KeyManager) (previous *SSES3KeyManager) {
	previous = globalSSES3KeyManager
	globalSSES3KeyManager = km
	return previous
}
