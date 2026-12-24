package topology

import (
	"fmt"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

var benchLayoutSmall = `
{
  "dc1":{
    "rack1":{
      "server1":{
        "volumes":[
          {"id":1, "size":2000, "replication":"000"},
          {"id":2, "size":5000, "replication":"000"},
          {"id":3, "size":8000, "replication":"000"}
        ],
        "limit":10
      }
    }
  }
}
`

var benchLayoutMedium = `
{
  "dc1":{
    "rack1":{
      "server1":{
        "volumes":[
          {"id":1,  "size":1000, "replication":"000"},
          {"id":2,  "size":2000, "replication":"000"},
          {"id":3,  "size":3000, "replication":"000"},
          {"id":4,  "size":4000, "replication":"000"},
          {"id":5,  "size":5000, "replication":"000"},
          {"id":6,  "size":6000, "replication":"000"},
          {"id":7,  "size":7000, "replication":"000"},
          {"id":8,  "size":8000, "replication":"000"},
          {"id":9,  "size":9000, "replication":"000"},
          {"id":10, "size":9500, "replication":"000"}
        ],
        "limit":20
      }
    }
  }
}
`

var benchLayoutLarge = `
{
  "dc1":{
    "rack1":{
      "server1":{
        "volumes":[
          {"id":1,  "size":500,  "replication":"000"},
          {"id":2,  "size":1000, "replication":"000"},
          {"id":3,  "size":1500, "replication":"000"},
          {"id":4,  "size":2000, "replication":"000"},
          {"id":5,  "size":2500, "replication":"000"},
          {"id":6,  "size":3000, "replication":"000"},
          {"id":7,  "size":3500, "replication":"000"},
          {"id":8,  "size":4000, "replication":"000"},
          {"id":9,  "size":4500, "replication":"000"},
          {"id":10, "size":5000, "replication":"000"},
          {"id":11, "size":5500, "replication":"000"},
          {"id":12, "size":6000, "replication":"000"},
          {"id":13, "size":6500, "replication":"000"},
          {"id":14, "size":7000, "replication":"000"},
          {"id":15, "size":7500, "replication":"000"},
          {"id":16, "size":8000, "replication":"000"},
          {"id":17, "size":8500, "replication":"000"},
          {"id":18, "size":9000, "replication":"000"},
          {"id":19, "size":9200, "replication":"000"},
          {"id":20, "size":9500, "replication":"000"}
        ],
        "limit":30
      }
    }
  }
}
`

func benchPickForWrite(b *testing.B, layout string, volumeSizeLimit uint64) {
	topo := setupWithLimit(b, layout, volumeSizeLimit)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	vl := topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.HardDriveType)
	option := &VolumeGrowOption{}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		vl.PickForWrite(1, option)
	}
}

func BenchmarkPickForWrite_3Volumes(b *testing.B) {
	benchPickForWrite(b, benchLayoutSmall, 10000)
}

func BenchmarkPickForWrite_10Volumes(b *testing.B) {
	benchPickForWrite(b, benchLayoutMedium, 10000)
}

func BenchmarkPickForWrite_20Volumes(b *testing.B) {
	benchPickForWrite(b, benchLayoutLarge, 10000)
}

func benchPickForWriteConstrained(b *testing.B, layout string, volumeSizeLimit uint64) {
	topo := setupWithLimit(b, layout, volumeSizeLimit)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	vl := topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.HardDriveType)
	option := &VolumeGrowOption{DataCenter: "dc1"}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		vl.PickForWrite(1, option)
	}
}

func BenchmarkPickForWriteConstrained_3Volumes(b *testing.B) {
	benchPickForWriteConstrained(b, benchLayoutSmall, 10000)
}

func BenchmarkPickForWriteConstrained_10Volumes(b *testing.B) {
	benchPickForWriteConstrained(b, benchLayoutMedium, 10000)
}

func BenchmarkPickForWriteConstrained_20Volumes(b *testing.B) {
	benchPickForWriteConstrained(b, benchLayoutLarge, 10000)
}

// benchTopologyLayout spreads one volume of the given fill, in percent, over
// each of racks x servers data nodes with limit volume slots.
func benchTopologyLayout(racks, servers int, fill uint64, volumeSizeLimit uint64, limit int) string {
	var rackList []string
	id := 1
	for r := 0; r < racks; r++ {
		var serverList []string
		for s := 0; s < servers; s++ {
			serverList = append(serverList, fmt.Sprintf(`"server%d_%d":{"volumes":[{"id":%d, "size":%d, "replication":"000"}], "limit":%d}`, r, s, id, fill*volumeSizeLimit/100, limit))
			id++
		}
		rackList = append(rackList, fmt.Sprintf(`"rack%d":{%s}`, r, strings.Join(serverList, ",")))
	}
	return fmt.Sprintf(`{"dc1":{%s}}`, strings.Join(rackList, ","))
}

// benchOption keeps each option on the heap, where the master's assigns have it.
var benchOption *VolumeGrowOption

// benchTopologyPickForWrite measures an assign as the master serves it, with
// a fresh option each time and nobody claiming the growth it may ask for.
func benchTopologyPickForWrite(b *testing.B, fill uint64, limit int) {
	const volumeSizeLimit = 30 << 30
	topo, vl := setupPickTest(b, benchTopologyLayout(10, 20, fill, volumeSizeLimit, limit), volumeSizeLimit)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		option := &VolumeGrowOption{ReplicaPlacement: vl.rp}
		benchOption = option
		if _, _, _, _, err := topo.PickForWrite(1, option, vl, 1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTopologyPickForWrite(b *testing.B) {
	benchTopologyPickForWrite(b, 20, 10)
}

// Every volume is crowded and no slot is left, so growth can never run.
func BenchmarkTopologyPickForWriteCrowdedNoRoom(b *testing.B) {
	benchTopologyPickForWrite(b, 95, 1)
}

// Every volume is crowded with room to grow, as with growth disabled.
func BenchmarkTopologyPickForWriteCrowdedUnclaimed(b *testing.B) {
	benchTopologyPickForWrite(b, 95, 10)
}
