package redis2

import (
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/seaweedfs/seaweedfs/weed/filer/redis_conf"
)

func TestClusterStoreWritesOnMasters(t *testing.T) {
	for _, routing := range []struct{ readOnly, routeByLatency bool }{{true, false}, {false, true}} {
		store := &RedisCluster2Store{}
		if err := store.initialize([]string{"127.0.0.1:1"}, "", "", "", routing.readOnly, routing.routeByLatency, nil, nil, redis_conf.Settings{}); err != nil {
			t.Fatalf("initialize %+v: %v", routing, err)
		}
		if options := store.replicaClient.(*redis.ClusterClient).Options(); !options.ReadOnly || options.RouteByLatency != routing.routeByLatency {
			t.Errorf("%+v: replica reads do not go to replicas", routing)
		}
		if options := store.Client.(*redis.ClusterClient).Options(); options.ReadOnly || options.RouteByLatency || options.RouteRandomly {
			t.Errorf("%+v: writes and the reads they are decided on go to replicas", routing)
		}
		store.Shutdown()
	}

	store := &RedisCluster2Store{}
	if err := store.initialize([]string{"127.0.0.1:1"}, "", "", "", false, false, nil, nil, redis_conf.Settings{}); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	if store.ReadsReplicas() || store.recent != nil {
		t.Errorf("a second client without replica reads")
	}
	store.Shutdown()
}
