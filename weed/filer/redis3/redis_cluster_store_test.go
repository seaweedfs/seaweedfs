package redis3

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/seaweedfs/seaweedfs/weed/filer/redis_conf"
)

func TestClusterStoreChangesListsOnMasters(t *testing.T) {
	for _, routing := range []struct{ readOnly, routeByLatency bool }{{true, false}, {false, true}} {
		store := &RedisCluster3Store{}
		if err := store.initialize([]string{"127.0.0.1:1"}, "", "", "", routing.readOnly, routing.routeByLatency, nil, redis_conf.Settings{}); err != nil {
			t.Fatalf("initialize %+v: %v", routing, err)
		}
		if !store.Client.(*redis.ClusterClient).Options().ReadOnly {
			t.Errorf("%+v: Client does not read from replicas", routing)
		}
		if options := store.onMaster().(*redis.ClusterClient).Options(); options.ReadOnly || options.RouteByLatency || options.RouteRandomly {
			t.Errorf("%+v: list changes read from replicas", routing)
		}
		store.Shutdown()
	}

	store := &RedisCluster3Store{}
	if err := store.initialize([]string{"127.0.0.1:1"}, "", "", "", false, false, nil, redis_conf.Settings{}); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	if store.onMaster() != store.Client {
		t.Errorf("a second client without replica reads")
	}
	store.Shutdown()
}
