package main

import (
	"slices"
	"strings"
	"testing"
)

// The chart opens blockmaster's iSCSI portal on the port that the values name, and none
// by default. The portal sends a host to the address of a volume's primary, so the chart
// refuses it while the volumes are on loopback.
func TestChartOpensTheISCSIPortalWhenAsked(t *testing.T) {
	values := func(external bool, port any) func(map[string]any) {
		return func(v map[string]any) {
			pinnedBlockmaster(v)
			v["network"].(map[string]any)["externalISCSI"], v["chap"].(map[string]any)["enabled"] = external, external
			if port != nil {
				v["blockmaster"].(map[string]any)["iscsiPortalPort"] = port
			}
		}
	}
	for _, c := range []struct {
		port any
		want []string
	}{{nil, nil}, {3259, []string{"--iscsi-portal-listen=0.0.0.0:3259"}}} {
		var got []string
		for _, a := range stringsOf(chartContainers(t, "blockmaster.yaml", values(true, c.port))["blockmaster"]["args"]) {
			if strings.HasPrefix(a, "--iscsi-portal") {
				got = append(got, a)
			}
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("iscsiPortalPort %v: the chart passes %q, want %q", c.port, got, c.want)
		}
	}
	if _, refused := renderChart(t, "blockmaster.yaml", values(false, 3259), nil); !strings.Contains(refused, "iscsiPortalPort requires network.externalISCSI=true") {
		t.Errorf("with the volumes on loopback: refused %q; want a refusal that names both settings", refused)
	}
}
