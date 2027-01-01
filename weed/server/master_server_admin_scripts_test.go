package weed_server

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/spf13/viper"
)

// A pause cut to whole minutes is none at all below one: the loop then runs the
// scripts without a break, and spins on a master that is not the leader.
func TestAdminScriptsSleepTakesAFractionOfAMinute(t *testing.T) {
	for minutes, want := range map[any]time.Duration{
		0.5: 30 * time.Second,
		1.5: 90 * time.Second,
		17:  17 * time.Minute,
		0:   17 * time.Minute,
	} {
		v := util.NewViperProxy(viper.New())
		v.Set("master.maintenance.sleep_minutes", minutes)
		if got := adminScriptsSleep(v); got != want {
			t.Errorf("sleep_minutes = %v: pause of %v, want %v", minutes, got, want)
		}
	}
}
