package testops

import (
	"strings"
	"testing"
)

// A volume unit starts after blockmaster when both run on the host, but
// never pulls it in: a master the operator stopped (or one that runs on
// another host) stays stopped when a volume starts or restarts. The network
// is still both ordered and pulled in.
func TestBlockvolumeUnitsOrderAfterTheMasterWithoutPullingItIn(t *testing.T) {
	for _, name := range []string{"sw-blockvolume.service", "sw-blockvolume@.service", "sw-blockvolume-ublk.service"} {
		t.Run(name, func(t *testing.T) {
			body := readRepoFile(t, "deploy", "systemd", name)
			section := ""
			deps := map[string][]string{}
			for _, line := range strings.Split(body, "\n") {
				line = strings.TrimSpace(line)
				if strings.HasPrefix(line, "[") {
					section = line
					continue
				}
				key, value, ok := strings.Cut(line, "=")
				if ok && section == "[Unit]" {
					deps[key] = append(deps[key], strings.Fields(value)...)
				}
			}
			has := func(key, unit string) bool {
				for _, u := range deps[key] {
					if u == unit {
						return true
					}
				}
				return false
			}
			if !has("After", "sw-blockmaster.service") || !has("After", "network-online.target") {
				t.Errorf("After=%v: want sw-blockmaster.service and network-online.target", deps["After"])
			}
			if !has("Wants", "network-online.target") {
				t.Errorf("Wants=%v: want network-online.target", deps["Wants"])
			}
			for _, key := range []string{"Wants", "Requires", "Requisite", "BindsTo", "PartOf", "Upholds"} {
				if has(key, "sw-blockmaster.service") {
					t.Errorf("%s=%v pulls in sw-blockmaster.service: starting a volume would start a master the operator stopped", key, deps[key])
				}
			}
		})
	}
}
