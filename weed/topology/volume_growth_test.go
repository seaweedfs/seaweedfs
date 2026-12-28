package topology

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

var topologyLayout = `
{
  "dc1":{
    "rack1":{
      "server111":{
        "volumes":[
          {"id":1, "size":12312},
          {"id":2, "size":12312},
          {"id":3, "size":12312}
        ],
        "limit":3
      },
      "server112":{
        "volumes":[
          {"id":4, "size":12312},
          {"id":5, "size":12312},
          {"id":6, "size":12312}
        ],
        "limit":10
      }
    },
    "rack2":{
      "server121":{
        "volumes":[
          {"id":4, "size":12312},
          {"id":5, "size":12312},
          {"id":6, "size":12312}
        ],
        "limit":4
      },
      "server122":{
        "volumes":[],
        "limit":4
      },
      "server123":{
        "volumes":[
          {"id":2, "size":12312},
          {"id":3, "size":12312},
          {"id":4, "size":12312}
        ],
        "limit":5
      }
    }
  },
  "dc2":{
  },
  "dc3":{
    "rack2":{
      "server321":{
        "volumes":[
          {"id":1, "size":12312},
          {"id":3, "size":12312},
          {"id":5, "size":12312}
        ],
        "limit":4
      }
    }
  }
}
`

func setup(topologyLayout string) *Topology {
	var data interface{}
	err := json.Unmarshal([]byte(topologyLayout), &data)
	if err != nil {
		fmt.Println("error:", err)
	}
	fmt.Println("data:", data)

	//need to connect all nodes first before server adding volumes
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	mTopology := data.(map[string]interface{})
	for dcKey, dcValue := range mTopology {
		dc := NewDataCenter(dcKey)
		dcMap := dcValue.(map[string]interface{})
		topo.LinkChildNode(dc)
		for rackKey, rackValue := range dcMap {
			dcRack := NewRack(rackKey)
			rackMap := rackValue.(map[string]interface{})
			dc.LinkChildNode(dcRack)
			for serverKey, serverValue := range rackMap {
				server := NewDataNode(serverKey)
				serverMap := serverValue.(map[string]interface{})
				if ip, ok := serverMap["ip"]; ok {
					server.Ip = ip.(string)
				}
				dcRack.LinkChildNode(server)
				for _, v := range serverMap["volumes"].([]interface{}) {
					m := v.(map[string]interface{})
					vi := storage.VolumeInfo{
						Id:      needle.VolumeId(int64(m["id"].(float64))),
						Size:    uint64(m["size"].(float64)),
						Version: needle.GetCurrentVersion(),
					}
					if mVal, ok := m["collection"]; ok {
						vi.Collection = mVal.(string)
					}
					if mVal, ok := m["replication"]; ok {
						rp, _ := super_block.NewReplicaPlacementFromString(mVal.(string))
						vi.ReplicaPlacement = rp
					}
					if vi.ReplicaPlacement != nil {
						vl := topo.GetVolumeLayout(vi.Collection, vi.ReplicaPlacement, needle.EMPTY_TTL, types.HardDriveType)
						vl.RegisterVolume(&vi, server, nil)
						vl.setVolumeWritable(vi.Id)
					}
					server.AddOrUpdateVolume(vi)
				}

				disk := server.getOrCreateDisk("")
				disk.UpAdjustDiskUsageDelta("", &DiskUsageCounts{
					maxVolumeCount: int64(serverMap["limit"].(float64)),
				})

			}
		}
	}

	return topo
}

func TestFindEmptySlotsForOneVolume(t *testing.T) {
	topo := setup(topologyLayout)
	vg := NewDefaultVolumeGrowth()
	rp, _ := super_block.NewReplicaPlacementFromString("002")
	volumeGrowOption := &VolumeGrowOption{
		Collection:       "",
		ReplicaPlacement: rp,
		DataCenter:       "dc1",
		Rack:             "",
		DataNode:         "",
	}
	servers, _, err := vg.findEmptySlotsForOneVolume(topo, volumeGrowOption, false)
	if err != nil {
		fmt.Println("finding empty slots error :", err)
		t.Fail()
	}
	for _, server := range servers {
		fmt.Println("assigned node :", server.Id())
	}
}

func TestGrowthBlocker(t *testing.T) {
	topo := setup(topologyLayout)

	rp010, _ := super_block.NewReplicaPlacementFromString("010")
	if err := topo.GrowthBlocker(&VolumeGrowOption{ReplicaPlacement: rp010, DataCenter: "dc1"}); err != nil {
		t.Fatalf("dc1 has the two racks 010 needs, got blocker: %v", err)
	}
	if err := topo.GrowthBlocker(&VolumeGrowOption{ReplicaPlacement: rp010, DataCenter: "dc3"}); err == nil {
		t.Fatal("dc3 has a single rack, 010 should report a blocker")
	}
	if err := topo.GrowthBlocker(&VolumeGrowOption{ReplicaPlacement: rp010, DataCenter: "dc2"}); err == nil {
		t.Fatal("dc2 has no racks, 010 should report a blocker")
	}

	rp000, _ := super_block.NewReplicaPlacementFromString("000")
	if err := topo.GrowthBlocker(&VolumeGrowOption{ReplicaPlacement: rp000, DataCenter: "dc3"}); err != nil {
		t.Fatalf("dc3 has a node for 000, got blocker: %v", err)
	}
	if err := topo.GrowthBlocker(&VolumeGrowOption{ReplicaPlacement: rp000, DataCenter: "dc9"}); err == nil {
		t.Fatal("dc9 does not exist, 000 should report a blocker")
	}

	// The named location binds only the first replica: dc1 hosts it for 100
	// and dc3 has room for the second, so the placement is reachable.
	rp100, _ := super_block.NewReplicaPlacementFromString("100")
	if err := topo.GrowthBlocker(&VolumeGrowOption{ReplicaPlacement: rp100, DataCenter: "dc1"}); err != nil {
		t.Fatalf("dc3 has room for the second 100 replica, got blocker: %v", err)
	}
	if err := topo.GrowthBlocker(&VolumeGrowOption{ReplicaPlacement: rp100, DataCenter: "dc2"}); err == nil {
		t.Fatal("dc2 has no room for the first 100 replica")
	}
}

var topologyLayout2 = `
{
  "dc1":{
    "rack1":{
      "server111":{
        "volumes":[
          {"id":1, "size":12312},
          {"id":2, "size":12312},
          {"id":3, "size":12312}
        ],
        "limit":300
      },
      "server112":{
        "volumes":[
          {"id":4, "size":12312},
          {"id":5, "size":12312},
          {"id":6, "size":12312}
        ],
        "limit":300
      },
      "server113":{
        "volumes":[],
        "limit":300
      },
      "server114":{
        "volumes":[],
        "limit":300
      },
      "server115":{
        "volumes":[],
        "limit":300
      },
      "server116":{
        "volumes":[],
        "limit":300
      }
    },
    "rack2":{
      "server121":{
        "volumes":[
          {"id":4, "size":12312},
          {"id":5, "size":12312},
          {"id":6, "size":12312}
        ],
        "limit":300
      },
      "server122":{
        "volumes":[],
        "limit":300
      },
      "server123":{
        "volumes":[
          {"id":2, "size":12312},
          {"id":3, "size":12312},
          {"id":4, "size":12312}
        ],
        "limit":300
      },
      "server124":{
        "volumes":[],
        "limit":300
      },
      "server125":{
        "volumes":[],
        "limit":300
      },
      "server126":{
        "volumes":[],
        "limit":300
      }
    },
    "rack3":{
      "server131":{
        "volumes":[],
        "limit":300
      },
      "server132":{
        "volumes":[],
        "limit":300
      },
      "server133":{
        "volumes":[],
        "limit":300
      },
      "server134":{
        "volumes":[],
        "limit":300
      },
      "server135":{
        "volumes":[],
        "limit":300
      },
      "server136":{
        "volumes":[],
        "limit":300
      }
    }
  }
}
`

func TestReplication011(t *testing.T) {
	topo := setup(topologyLayout2)
	vg := NewDefaultVolumeGrowth()
	rp, _ := super_block.NewReplicaPlacementFromString("011")
	volumeGrowOption := &VolumeGrowOption{
		Collection:       "MAIL",
		ReplicaPlacement: rp,
		DataCenter:       "dc1",
		Rack:             "",
		DataNode:         "",
	}
	servers, _, err := vg.findEmptySlotsForOneVolume(topo, volumeGrowOption, false)
	if err != nil {
		fmt.Println("finding empty slots error :", err)
		t.Fail()
	}
	for _, server := range servers {
		fmt.Println("assigned node :", server.Id())
	}
}

var topologyLayout3 = `
{
  "dc1":{
    "rack1":{
      "server111":{
        "volumes":[],
        "limit":2000
      }
    }
  },
  "dc2":{
    "rack2":{
      "server222":{
        "volumes":[],
        "limit":2000
      }
    }
  },
  "dc3":{
    "rack3":{
      "server333":{
        "volumes":[],
        "limit":1000
      }
    }
  },
  "dc4":{
    "rack4":{
      "server444":{
        "volumes":[],
        "limit":1000
      }
    }
  },
  "dc5":{
    "rack5":{
      "server555":{
        "volumes":[],
        "limit":500
      }
    }
  },
  "dc6":{
    "rack6":{
      "server666":{
        "volumes":[],
        "limit":500
      }
    }
  }
}
`

func TestFindEmptySlotsForOneVolumeScheduleByWeight(t *testing.T) {
	topo := setup(topologyLayout3)
	vg := NewDefaultVolumeGrowth()
	rp, _ := super_block.NewReplicaPlacementFromString("100")
	volumeGrowOption := &VolumeGrowOption{
		Collection:       "Weight",
		ReplicaPlacement: rp,
		DataCenter:       "",
		Rack:             "",
		DataNode:         "",
	}

	distribution := map[NodeId]int{}
	// assign 1000 volumes
	for i := 0; i < 1000; i++ {
		servers, _, err := vg.findEmptySlotsForOneVolume(topo, volumeGrowOption, false)
		if err != nil {
			fmt.Println("finding empty slots error :", err)
			t.Fail()
		}
		for _, server := range servers {
			// fmt.Println("assigned node :", server.Id())
			if _, ok := distribution[server.id]; !ok {
				distribution[server.id] = 0
			}
			distribution[server.id] += 1
		}
	}

	for k, v := range distribution {
		fmt.Printf("%s : %d\n", k, v)
	}
}

var topologyLayout4 = `
{
  "dc1":{
    "rack1":{
      "serverdc111":{
		"ip": "127.0.0.1",
        "volumes":[
          {"id":1, "size":12312, "collection":"test", "replication":"001"},
          {"id":2, "size":12312, "collection":"test", "replication":"100"},
          {"id":4, "size":12312, "collection":"test", "replication":"100"},
          {"id":6, "size":12312, "collection":"test", "replication":"010"}
        ],
        "limit":100
      }
    }
  },
  "dc2":{
    "rack1":{
      "serverdc211":{
		"ip": "127.0.0.2",
        "volumes":[
          {"id":2, "size":12312, "collection":"test", "replication":"100"},
          {"id":3, "size":12312, "collection":"test", "replication":"010"},
          {"id":5, "size":12312, "collection":"test", "replication":"001"},
          {"id":6, "size":12312, "collection":"test", "replication":"010"}
		],
        "limit":100
      }
    }
  },
  "dc3":{
    "rack1":{
      "serverdc311":{
		"ip": "127.0.0.3",
        "volumes":[
          {"id":1, "size":12312, "collection":"test", "replication":"001"},
          {"id":3, "size":12312, "collection":"test", "replication":"010"},
          {"id":4, "size":12312, "collection":"test", "replication":"100"},
          {"id":5, "size":12312, "collection":"test", "replication":"001"}
		],
        "limit":100
      }
    }
  }
}
`

func TestPickForWrite(t *testing.T) {
	topo := setup(topologyLayout4)
	volumeGrowOption := &VolumeGrowOption{
		Collection: "test",
		DataCenter: "",
		Rack:       "",
		DataNode:   "",
	}
	VolumeGrowStrategy.Threshold = 0.9
	for _, rpStr := range []string{"001", "010", "100"} {
		rp, _ := super_block.NewReplicaPlacementFromString(rpStr)
		vl := topo.GetVolumeLayout("test", rp, needle.EMPTY_TTL, types.HardDriveType)
		volumeGrowOption.ReplicaPlacement = rp
		for _, dc := range []string{"", "dc1", "dc2", "dc3", "dc0"} {
			volumeGrowOption.DataCenter = dc
			for _, r := range []string{""} {
				volumeGrowOption.Rack = r
				for _, dn := range []string{""} {
					if dc == "" && dn != "" {
						continue
					}
					volumeGrowOption.DataNode = dn
					// Small expectedDataSize hint: this test iterates many times
					// and the layout uses a 32KB volume size limit. With hint=0
					// (default 1MB pendingDelta), RecordAssign would exceed the
					// limit on the first call and eagerly remove the volume
					// from writable. Keep the hint tiny so effectiveSize stays
					// below the limit across all iterations.
					fileId, count, _, shouldGrow, err := topo.PickForWrite(1, volumeGrowOption, vl, 1024)
					if dc == "dc0" {
						if err == nil || count != 0 || !shouldGrow {
							fmt.Println(dc, r, dn, "pick for write should be with error")
							t.Fail()
						}
					} else if err != nil {
						fmt.Println(dc, r, dn, "pick for write error :", err)
						t.Fail()
					} else if count == 0 {
						fmt.Println(dc, r, dn, "pick for write count is zero")
						t.Fail()
					} else if len(fileId) == 0 {
						fmt.Println(dc, r, dn, "pick for write file id is empty")
						t.Fail()
					} else if shouldGrow {
						fmt.Println(dc, r, dn, "pick for write error : not should grow")
						t.Fail()
					}

					// Also verify with a non-zero expectedDataSize hint
					if dc != "dc0" {
						fileId2, count2, _, shouldGrow2, err2 := topo.PickForWrite(1, volumeGrowOption, vl, 1024)
						if err2 != nil {
							fmt.Println(dc, r, dn, "pick for write with size hint error:", err2)
							t.Fail()
						} else if count2 == 0 || len(fileId2) == 0 || shouldGrow2 {
							fmt.Println(dc, r, dn, "pick for write with size hint unexpected result")
							t.Fail()
						}
					}
				}
			}
		}
	}
}

// TestPickNodesByWeightPrefersDistinctHosts: a rack runs two physical machines
// with two volume servers each. Picking two nodes (e.g. for a same-rack replica
// pair) must land them on distinct hosts so a single machine failure cannot take
// out both replicas, even though the four data nodes are independent.
func TestPickNodesByWeightPrefersDistinctHosts(t *testing.T) {
	rack := NewRack("rack1")
	mk := func(id, ip string, maxVol int64) *DataNode {
		dn := NewDataNode(id)
		dn.Ip = ip
		rack.LinkChildNode(dn)
		disk := dn.getOrCreateDisk("")
		disk.UpAdjustDiskUsageDelta("", &DiskUsageCounts{maxVolumeCount: maxVol})
		return dn
	}
	mk("s1a", "10.0.0.1", 10)
	mk("s1b", "10.0.0.1", 10)
	mk("s2a", "10.0.0.2", 10)
	mk("s2b", "10.0.0.2", 10)

	option := &VolumeGrowOption{DiskType: types.HardDriveType}

	// Selection is weighted-random, so exercise it repeatedly: with two machines
	// available the chosen pair must always span both.
	for i := 0; i < 50; i++ {
		first, rest, err := rack.PickNodesByWeight(2, option, func(node Node) error { return nil })
		if err != nil {
			t.Fatalf("PickNodesByWeight: %v", err)
		}
		if len(rest) != 1 {
			t.Fatalf("got %d rest nodes, want 1", len(rest))
		}
		if nodeHost(first) == nodeHost(rest[0]) {
			t.Errorf("both picks on host %s; expected distinct machines", nodeHost(first))
		}
	}
}

// The pool of a filer derives ids from the first one up to the count the
// master returns, which only the memory sequencer reserves.
func TestSnowflakeAssignsOneFileIdAtATime(t *testing.T) {
	topo := setup(topologyLayout4)
	seq, err := sequence.NewSnowflakeSequencer("127.0.0.1:9333", 1)
	if err != nil {
		t.Fatal(err)
	}
	topo.Sequence = seq
	rp, _ := super_block.NewReplicaPlacementFromString("001")
	vl := topo.GetVolumeLayout("test", rp, needle.EMPTY_TTL, types.HardDriveType)
	_, count, _, _, err := topo.PickForWrite(5, &VolumeGrowOption{Collection: "test", ReplicaPlacement: rp}, vl, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("snowflake assignment returned count %d, want 1", count)
	}
}

// rackA is full in dc1 and has room in dc2.
var namedPlacementLayout = `
{
  "dc1":{
    "rackA":{ "server11":{"volumes":[{"id":1, "size":12312}], "limit":1} },
    "rack1":{ "server12":{"volumes":[], "limit":10} }
  },
  "dc2":{
    "rackA":{ "server21":{"volumes":[], "limit":10}, "server22":{"volumes":[], "limit":10} },
    "rack2":{ "server23":{"volumes":[], "limit":10} }
  }
}
`

// A rack or data node named without its parents is found wherever it is.
func TestFindEmptySlotsForNamedRackAndDataNode(t *testing.T) {
	topo := setup(namedPlacementLayout)
	vg := NewDefaultVolumeGrowth()
	for _, c := range []struct {
		name, replication, dataCenter, rack, dataNode string
		want                                          []string // servers the first copy may land on
	}{
		{name: "rack", replication: "000", rack: "rack2", want: []string{"server23"}},
		{name: "rack with room in one data center", replication: "000", rack: "rackA", want: []string{"server21", "server22"}},
		{name: "data node", replication: "000", dataNode: "server12", want: []string{"server12"}},
		{name: "data center and data node", replication: "000", dataCenter: "dc2", dataNode: "server23", want: []string{"server23"}},
		{name: "data node with replicas", replication: "001", dataNode: "server22", want: []string{"server22"}},
		{name: "full data node", replication: "000", dataNode: "server11"},
		{name: "data node outside the rack", replication: "000", rack: "rack2", dataNode: "server21"},
	} {
		rp, _ := super_block.NewReplicaPlacementFromString(c.replication)
		// data centers and racks are picked at random
		for i := 0; i < 100; i++ {
			servers, _, err := vg.findEmptySlotsForOneVolume(topo, &VolumeGrowOption{
				ReplicaPlacement: rp, DataCenter: c.dataCenter, Rack: c.rack, DataNode: c.dataNode,
			}, false)
			if len(c.want) == 0 {
				if err == nil {
					t.Fatalf("%s: placed on %s, want an error", c.name, servers[0].Id())
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if len(servers) != rp.GetCopyCount() || !slices.Contains(c.want, string(servers[0].Id())) {
				t.Fatalf("%s: %d copies, the first on %s", c.name, len(servers), servers[0].Id())
			}
		}
	}
}

// Slots held by another grow's reservations are not free for a named rack or data node.
func TestFindEmptySlotsForNamedRackAndDataNodeWithReservations(t *testing.T) {
	topo := setup(namedPlacementLayout)
	vg := NewDefaultVolumeGrowth()
	server21 := topo.GetOrCreateDataCenter("dc2").GetOrCreateRack("rackA").children["server21"].(*DataNode)
	held, ok := server21.TryReserveCapacity(types.HardDriveType, 10)
	if !ok {
		t.Fatal("cannot hold the slots of server21")
	}
	defer server21.ReleaseReservedCapacity(held)

	rp, _ := super_block.NewReplicaPlacementFromString("000")
	for i := 0; i < 100; i++ {
		servers, reservation, err := vg.findEmptySlotsForOneVolume(topo, &VolumeGrowOption{
			ReplicaPlacement: rp, Rack: "rackA",
		}, true)
		if err != nil {
			t.Fatalf("rackA: %v", err)
		}
		reservation.releaseAllReservations()
		if servers[0].Id() != "server22" {
			t.Fatalf("rackA: placed on %s, want server22", servers[0].Id())
		}
		if _, _, err := vg.findEmptySlotsForOneVolume(topo, &VolumeGrowOption{
			ReplicaPlacement: rp, DataNode: "server21",
		}, true); err == nil {
			t.Fatal("server21: placed on a data node whose slots are all held")
		}
	}
}
