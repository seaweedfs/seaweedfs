package command

import (
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

func TestXYZ(t *testing.T) {
	glog.V(0).Infoln("Last-Modified", time.Unix(int64(1373273596), 0).UTC().Format(http.TimeFormat))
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
