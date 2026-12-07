package weedtest

import (
	"strings"
	"testing"
)

func TestSettledFrom(t *testing.T) {
	const leader = `{"IsLeader":true,"Leader":"127.0.0.1:9333","MaxVolumeId":3}`
	const noLeader = `{"IsLeader":false,"Leader":"","MaxVolumeId":0}`
	dir := func(racks ...string) string {
		var rs []string
		for _, r := range racks {
			rs = append(rs, `{"Id":"`+r+`","DataNodes":[{"Url":"127.0.0.1:8080","Volumes":1,"Max":8}]}`)
		}
		return `{"Topology":{"Max":24,"Free":21,"DataCenters":[{"Id":"dc1","Racks":[` + strings.Join(rs, ",") + `]}]},"Version":"30GB 4.56"}`
	}
	const emptyRack = `{"Topology":{"DataCenters":[{"Id":"dc1","Racks":[{"Id":"rackA","DataNodes":[{"Url":"a"}]},{"Id":"rackB","DataNodes":[{"Url":"b"}]},{"Id":"rackC","DataNodes":[]}]}]}}`
	all := []string{"rackA", "rackB", "rackC"}
	for _, c := range []struct {
		name, cluster, dir string
		racks              []string
		want               string // a substring of the reason; "" settled
	}{
		{"leader and every rack", leader, dir("rackA", "rackB", "rackC"), all, ""},
		{"no leader yet", noLeader, dir("rackA", "rackB", "rackC"), all, "no leader"},
		{"a rack not listed", leader, dir("rackA", "rackB"), all, "rackC"},
		{"a rack with no data node", leader, emptyRack, all, "rackC"},
		{"the live racks after a stop", leader, dir("rackA", "rackB"), []string{"rackA", "rackB"}, ""},
		{"an unreadable cluster status", "<html>", dir("rackA"), []string{"rackA"}, "cluster status"},
		{"an unreadable topology", leader, "", []string{"rackA"}, "dir status"},
	} {
		got := settledFrom([]byte(c.cluster), []byte(c.dir), c.racks)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}
