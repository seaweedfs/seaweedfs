package weed_server

import (
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func readPeriodicGrowth(t *testing.T, settings string) periodicGrowthConfig {
	t.Helper()
	v := viper.New()
	v.SetConfigType("toml")
	require.NoError(t, v.ReadConfig(strings.NewReader("[master.volume_growth]\n"+settings)))
	return parsePeriodicGrowthConfig(util.NewViperProxy(v))
}

func TestPeriodicGrowthConfig(t *testing.T) {
	for _, tt := range []struct {
		name     string
		settings string
		interval time.Duration
		step     uint32
	}{
		{"defaults", "", 5 * time.Minute, 2},
		{"both", "periodic_interval = \"1m30s\"\nperiodic_step = 4", 90 * time.Second, 4},
		{"seconds", "periodic_interval = 15", 15 * time.Second, 2},
		{"one volume", "periodic_step = 1", 5 * time.Minute, 1},
		{"invalid duration", "periodic_interval = \"soon\"\nperiodic_step = 5", 5 * time.Minute, 5},
		{"invalid step", "periodic_interval = \"1s\"\nperiodic_step = -1", time.Second, 2},
		{"zero", "periodic_interval = 0\nperiodic_step = 0", 5 * time.Minute, 2},
		{"too short", "periodic_interval = \"100ms\"", 5 * time.Minute, 2},
		{"fractional step", "periodic_step = 1.5", 5 * time.Minute, 2},
		{"no room for jitter", "periodic_interval = \"2562047h47m16s\"", 5 * time.Minute, 2},
		{"negative", "periodic_interval = -10", 5 * time.Minute, 2},
		{"overflow", "periodic_interval = 10000000000\nperiodic_step = 4294967296", 5 * time.Minute, 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := readPeriodicGrowth(t, tt.settings)
			require.Equal(t, tt.interval, cfg.interval)
			require.Equal(t, tt.step, cfg.step)
		})
	}
}

func TestPeriodicGrowthDelay(t *testing.T) {
	for _, interval := range []time.Duration{time.Second, 30 * time.Second, 5 * time.Minute, time.Hour} {
		cfg := periodicGrowthConfig{interval: interval}
		for range 100 {
			delay := cfg.nextDelay()
			require.GreaterOrEqual(t, delay, interval)
			require.Less(t, delay, interval+min(interval/10, 30*time.Second))
		}
	}
}

func TestPeriodicGrowthClientTarget(t *testing.T) {
	cfg := readPeriodicGrowth(t, "periodic_step = 8")
	for _, tt := range []struct {
		name              string
		target            uint32
		writable, crowded int
		count             uint32
		refill            bool
	}{
		{"no target uses rack planning", 0, 4, 4, 0, false},
		{"refill exactly the deficit", 30, 20, 18, 10, true},
		{"large step does not trigger growth early", 10, 10, 4, 0, false},
		{"crowded", 10, 10, 9, 8, false},
		{"near twice the target", 10, 17, 16, 3, false},
		{"at twice the target", 10, 20, 20, 0, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			count, refill := cfg.growCount(tt.target, tt.writable, tt.crowded)
			require.Equal(t, tt.count, count)
			require.Equal(t, tt.refill, refill)
		})
	}
}

// Without a client target, a crowded cross-rack layout needs one grow
// for the entire data center, still subject to the operator's copy_2 cap.
func TestPeriodicGrowthRackStep(t *testing.T) {
	c := newAssignTestCluster(t, 5, "010")
	c.grow("photo", 5)
	vl := c.layout("photo")
	for _, vid := range vl.CloneWritableVolumes() {
		vl.RecordAssign(vid, int64(assignTestVolumeSizeLimit)*95/100)
	}
	writable, crowded := vl.GetWritableVolumeCount()
	require.Equal(t, 5, crowded)
	require.Equal(t, writable, crowded)

	for _, tt := range []struct {
		settings string
		want     uint32
	}{
		{"", 2},
		{"periodic_step = 1", 1},
		{"periodic_step = 4", 4},
		{"periodic_step = 100", topology.VolumeGrowStrategy.Copy2Count},
	} {
		cfg := readPeriodicGrowth(t, tt.settings)
		plans := vl.PlanRackAwareGrowth(c.ms.Topo.ListDCAndRacks(), vl.GetLastGrowCount(), cfg.step)
		require.Len(t, plans, 1)
		require.Empty(t, plans[0].Rack)
		require.Equal(t, tt.want, plans[0].WritableVolumeCount, tt.settings)
	}
}

// Two replicas of a large, valid uint32 step used to wrap the required
// capacity to zero, bypassing the free-space check.
func TestPeriodicGrowthReplicaCapacity(t *testing.T) {
	c := newAssignTestCluster(t, 2, "010")
	cfg := readPeriodicGrowth(t, "periodic_step = 2147483648")
	_, err := c.ms.VolumeGrow(t.Context(), &master_pb.VolumeGrowRequest{
		Collection:          "photo",
		Replication:         "010",
		WritableVolumeCount: cfg.step,
	})
	require.ErrorContains(t, err, "not enough for 4294967296")
}

func TestPeriodicGrowthFitsFreeSlots(t *testing.T) {
	for _, tt := range []struct {
		name     string
		count    uint32
		mustGrow bool
		fits     int64
		want     uint32
	}{
		{"batch fits", 8, false, 8, 8},
		{"batch trimmed to free slots", 8, false, 3, 3},
		{"no free slots", 8, false, 0, 0},
		{"default step needs all of it", 2, false, 1, 0},
		{"not trimmed below the default step", 8, false, 1, 0},
		{"refill fits", 10, true, 10, 10},
		{"refill needs all of it", 10, true, 9, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, fitGrowCount(tt.count, tt.mustGrow, tt.fits))
		})
	}
}
