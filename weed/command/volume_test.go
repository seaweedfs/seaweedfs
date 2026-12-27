package command

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/command/scaffold"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/spf13/viper"
)

func TestXYZ(t *testing.T) {
	glog.V(0).Infoln("Last-Modified", time.Unix(int64(1373273596), 0).UTC().Format(http.TimeFormat))
}

// The window has to hold the samples a verdict on a disk needs, both for the
// defaults and for the volume.toml that weed scaffold writes.
func TestDiskIOProbeWindowHoldsItsSamples(t *testing.T) {
	v := &VolumeServerOptions{}
	v.setDiskIOProbeDefaults()
	config := viper.New()
	config.SetConfigType("toml")
	if err := config.ReadConfig(strings.NewReader(scaffold.Volume)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name             string
		window, interval time.Duration
		minSamples       int
	}{
		{"defaults", *v.diskIOWindow, *v.diskIOInterval, *v.diskIOMinSamples},
		{"scaffold", config.GetDuration("volume.disk.io.window"), config.GetDuration("volume.disk.io.interval"), config.GetInt("volume.disk.io.min.samples")},
	} {
		if tc.minSamples == 0 || tc.window < time.Duration(tc.minSamples)*tc.interval {
			t.Errorf("%s: a window of %v does not hold %d samples at an interval of %v", tc.name, tc.window, tc.minSamples, tc.interval)
		}
	}
}

func TestVolumeStopTimeoutCapsBothListeners(t *testing.T) {
	for _, tc := range []struct {
		name               string
		cap                time.Duration
		stop, kill         time.Duration
		wantStop, wantKill time.Duration
	}{
		{"cluster default", 0, 30 * time.Second, time.Minute, 30 * time.Second, time.Minute},
		{"public default", 0, 5 * time.Minute, 5 * time.Minute, 5 * time.Minute, 5 * time.Minute},
		{"cluster capped", time.Second, 30 * time.Second, time.Minute, time.Second, time.Second},
		{"public capped", time.Second, 5 * time.Minute, 5 * time.Minute, time.Second, time.Second},
	} {
		got := VolumeServerOptions{gracefulStopTimeout: tc.cap}.newHttpDown(tc.stop, tc.kill)
		if got.StopTimeout != tc.wantStop || got.KillTimeout != tc.wantKill {
			t.Errorf("%s: stop %s kill %s, want %s and %s", tc.name, got.StopTimeout, got.KillTimeout, tc.wantStop, tc.wantKill)
		}
	}
}
