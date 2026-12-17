package testops

import (
	"regexp"
	"strings"
	"testing"
)

// Every shipped blockvolume unit passes --fault-marker-dir
// explicitly, under /var/lib on the root filesystem, and declares it as a
// StateDirectory so systemd creates it for the unit's user. The root-owned
// ublk unit uses its own directory, so it never takes over the shared one
// of the sw-block units.
func TestBlockvolumeUnitsPassTheFaultMarkerDir(t *testing.T) {
	flag := regexp.MustCompile(`--fault-marker-dir=/var/lib/(\S+) \\`)
	for unit, want := range map[string]string{
		"sw-blockvolume.service":      "sw-block/faults",
		"sw-blockvolume@.service":     "sw-block/faults",
		"sw-blockvolume-ublk.service": "sw-block/faults-ublk",
	} {
		body := readRepoFile(t, "deploy", "systemd", unit)
		m := flag.FindAllStringSubmatch(body, -1)
		if len(m) != 1 || m[0][1] != want {
			t.Errorf("%s: --fault-marker-dir lines %v; want exactly one, /var/lib/%s", unit, m, want)
			continue
		}
		declared := false
		for _, l := range unitDirectives(body) {
			if v, ok := strings.CutPrefix(l, "StateDirectory="); ok {
				for _, d := range strings.Fields(v) {
					declared = declared || d == want
				}
			}
		}
		if !declared {
			t.Errorf("%s: no StateDirectory names %s", unit, want)
		}
	}
}
