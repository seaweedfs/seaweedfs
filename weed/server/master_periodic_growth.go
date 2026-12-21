package weed_server

import (
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	defaultPeriodicInterval = 5 * time.Minute
	defaultPeriodicStep     = 2
	maxPeriodicJitter       = 30 * time.Second
)

type periodicGrowthConfig struct {
	interval time.Duration
	step     uint32
}

func parsePeriodicGrowthConfig(v *util.ViperProxy) periodicGrowthConfig {
	cfg := periodicGrowthConfig{interval: defaultPeriodicInterval, step: defaultPeriodicStep}
	const intervalKey = "master.volume_growth.periodic_interval"
	const stepKey = "master.volume_growth.periodic_step"

	if v.IsSet(intervalKey) {
		raw := strings.TrimSpace(v.GetString(intervalKey))
		// Like reservation_timeout, a bare integer is in seconds.
		if _, err := strconv.ParseUint(raw, 10, 64); err == nil {
			raw += "s"
		}
		interval, err := time.ParseDuration(raw)
		if err != nil || interval < time.Second || interval > math.MaxInt64-maxPeriodicJitter {
			glog.Warningf("invalid %s %q, using %s", intervalKey, raw, cfg.interval)
		} else {
			cfg.interval = interval
		}
	}
	if v.IsSet(stepKey) {
		raw := strings.TrimSpace(v.GetString(stepKey))
		step, err := strconv.ParseUint(raw, 10, 32)
		if err != nil || step == 0 {
			glog.Warningf("invalid %s %q, using %d", stepKey, raw, cfg.step)
		} else {
			cfg.step = uint32(step)
		}
	}
	return cfg
}

// Keep the five-minute scan's 30s jitter window, but don't let jitter
// dominate a short interval on clusters with fast-filling volumes.
func (cfg periodicGrowthConfig) nextDelay() time.Duration {
	return cfg.interval + rand.N(min(cfg.interval/10, maxPeriodicJitter))
}

// fitGrowCount trims a periodic grow to the volumes that fit in free slots. A
// refill grows only when all of it fits. A larger batch grows what fits, but
// not fewer than the default step, so default settings stay all-or-nothing.
func fitGrowCount(count uint32, mustGrow bool, fits int64) uint32 {
	if int64(count) <= fits {
		return count
	}
	if mustGrow || fits < defaultPeriodicStep {
		return 0
	}
	return uint32(fits)
}
