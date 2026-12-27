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
	config := viper.New()
	config.SetConfigType("toml")
	if err := config.ReadConfig(strings.NewReader(scaffold.Volume)); err != nil {
		t.Fatal(err)
	}
	setting := func(name string) time.Duration { return config.GetDuration("volume.disk.io." + name) }
	v := &VolumeServerOptions{}
	v.setDiskIOProbeDefaults()
	for _, tc := range []struct {
		name                      string
		window, interval, timeout time.Duration
		minSamples                int
		want                      bool
	}{
		{"defaults", *v.diskIOWindow, *v.diskIOInterval, *v.diskIOTimeout, *v.diskIOMinSamples, true},
		{"scaffold", setting("window"), setting("interval"), setting("timeout"), config.GetInt("volume.disk.io.min.samples"), true},
		{"one probe a minute", time.Minute, time.Minute, 2 * time.Second, 10, false},
		{"just enough", 46 * time.Second, 5 * time.Second, 2 * time.Second, 10, true},
		{"a timeout above the interval", time.Minute, 5 * time.Second, 30 * time.Second, 10, false},
		{"no interval", time.Minute, 0, 2 * time.Second, 10, false},
	} {
		v := &VolumeServerOptions{diskIOWindow: &tc.window, diskIOInterval: &tc.interval, diskIOTimeout: &tc.timeout, diskIOMinSamples: &tc.minSamples}
		if tc.minSamples == 0 || v.diskIOWindowHoldsItsSamples() != tc.want {
			t.Errorf("%s: a window of %v, %d samples, an interval of %v and a timeout of %v: want %v", tc.name, tc.window, tc.minSamples, tc.interval, tc.timeout, tc.want)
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
