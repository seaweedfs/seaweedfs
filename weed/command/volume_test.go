package command

import (
	"net/http"
	"reflect"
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

func TestParseMaxVolumeCounts(t *testing.T) {
	for _, tc := range []struct {
		name    string
		input   string
		want    []int32
		wantBad string
		wantErr bool
	}{
		{name: "single", input: "10", want: []int32{10}},
		{name: "auto zero", input: "0", want: []int32{0}},
		{name: "multiple", input: "10,20", want: []int32{10, 20}},
		{name: "negative preserved", input: "-1", want: []int32{-1}},
		{name: "max int32", input: "2147483647", want: []int32{2147483647}},
		{name: "min int32", input: "-2147483648", want: []int32{-2147483648}},
		{name: "overflow to negative", input: "2147483648", wantBad: "2147483648", wantErr: true},
		{name: "overflow to zero", input: "4294967296", wantBad: "4294967296", wantErr: true},
		{name: "underflow", input: "-2147483649", wantBad: "-2147483649", wantErr: true},
		{name: "overflow second entry", input: "10,4294967296", wantBad: "4294967296", wantErr: true},
		{name: "non numeric", input: "abc", wantBad: "abc", wantErr: true},
		{name: "empty", input: "", wantBad: "", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, bad, err := parseMaxVolumeCounts(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseMaxVolumeCounts(%q) = %v, nil; want error", tc.input, got)
				}
				if bad != tc.wantBad {
					t.Fatalf("parseMaxVolumeCounts(%q) bad=%q, want %q", tc.input, bad, tc.wantBad)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseMaxVolumeCounts(%q) unexpected error (bad=%q): %v", tc.input, bad, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("parseMaxVolumeCounts(%q) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}
