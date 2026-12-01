package volume

// SetSoftLimitFallback records why the process runs on the default soft
// memory limit (seam: not reported yet).
func SetSoftLimitFallback(reason string) {}

// SoftLimitFallback is the reason SetSoftLimitFallback recorded (seam).
func SoftLimitFallback() string { return "" }
