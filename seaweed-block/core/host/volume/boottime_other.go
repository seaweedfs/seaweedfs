//go:build !linux

package volume

import "time"

// hostBootTime is constant where no suspend-aware clock is wired: the
// monotonic deadline alone decides. Holders are supported on Linux only.
func hostBootTime() (time.Duration, error) { return 0, nil }
