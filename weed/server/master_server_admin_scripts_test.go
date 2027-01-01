package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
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

// An admin server takes the setting over in whole minutes.
func TestGetMasterConfigurationRoundsTheSleepUp(t *testing.T) {
	const key = "master.maintenance.sleep_minutes"
	v := util.GetViper()
	old := v.Get(key)
	t.Cleanup(func() { v.Set(key, old) })
	ms := &MasterServer{option: &MasterOption{}, Topo: topology.NewTopology("topo", sequence.NewMemorySequencer(), 1024, 5, false)}

	for minutes, want := range map[any]uint32{0.5: 1, 1.5: 2, 17: 17, 0: 17} {
		v.Set(key, minutes)
		resp, err := ms.GetMasterConfiguration(context.Background(), &master_pb.GetMasterConfigurationRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if resp.MaintenanceSleepMinutes != want {
			t.Errorf("sleep_minutes = %v: %d minutes, want %d", minutes, resp.MaintenanceSleepMinutes, want)
		}
	}
}
