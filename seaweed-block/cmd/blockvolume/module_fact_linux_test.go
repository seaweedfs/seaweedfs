//go:build linux

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/host/volume"
)

// A module is loaded or available on evidence. Without it nothing is said
// about the host.
func TestAModuleFactClaimsNothingWithoutEvidence(t *testing.T) {
	const module = "no-such-module-here"
	loaded, err := filepath.Glob("/sys/module/*")
	if err != nil || len(loaded) == 0 {
		t.Fatalf("this kernel shows no module: %v", err)
	}
	unknown := volume.FrontendTransportPreflightFact{Reason: "nbd_module_not_loaded", Detail: "whether the host has it is not known; on the host: modprobe no-such-module-here"}
	for _, c := range []struct {
		name, module, modinfo string
		want                  volume.FrontendTransportPreflightFact
	}{
		{"loaded", filepath.Base(loaded[0]), "", volume.FrontendTransportPreflightFact{Available: true, Reason: "nbd_module_loaded"}},
		{"modinfo knows it", module, "#!/bin/sh\nexit 0\n", volume.FrontendTransportPreflightFact{Available: true, Reason: "nbd_module_available"}},
		{"modinfo does not find it", module, "#!/bin/sh\necho 'modinfo: ERROR: Module no-such-module-here not found.' >&2\nexit 1\n", unknown},
		{"modinfo was killed", module, "#!/bin/sh\nkill -9 $$\n", unknown},
		{"no modinfo", module, "", unknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			bin := t.TempDir()
			t.Setenv("PATH", bin)
			if c.modinfo != "" {
				if err := os.WriteFile(filepath.Join(bin, "modinfo"), []byte(c.modinfo), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			c.want.Name = "nbd_module"
			if got := kernelModuleFact(c.module, c.want.Name); got != c.want {
				t.Errorf("%+v, want %+v", got, c.want)
			}
		})
	}
}
