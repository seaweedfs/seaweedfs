package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The parameter nvme_core.multipath exists in sysfs only once the nvme_core
// module is loaded. On a node where nothing has loaded it yet, a missing
// parameter says nothing about the mode: the helper loads the module first
// and reads then.

func writeParam(t *testing.T, sys, value string) {
	t.Helper()
	dir := filepath.Join(sys, "module", "nvme_core", "parameters")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "multipath"), []byte(value), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestNativeMultipathLoadsNVMeCoreBeforeItReadsTheMode(t *testing.T) {
	for _, mode := range []string{"Y", "N"} {
		t.Run("the module is not loaded yet, mode "+mode, func(t *testing.T) {
			sys, loads := plainSysfs(t, map[string]string{"block/sda/device/": "/"}), 0
			r := &realNVMeUtil{sysRoot: sys, loadCore: func(context.Context) error {
				loads++
				writeParam(t, sys, mode+"\n") // loading the module makes its parameters appear
				return nil
			}}
			native, err := r.NativeMultipath(context.Background())
			if err != nil || native != (mode == "Y") || loads != 1 {
				t.Fatalf("native=%t err=%v loads=%d, want native=%t after one load", native, err, loads, mode == "Y")
			}
		})
	}
}

// A module that cannot be loaded leaves the mode unknown, and says why.
func TestNativeMultipathIsUnknownWhenNVMeCoreCannotBeLoaded(t *testing.T) {
	for name, load := range map[string]func(context.Context) error{
		"the load fails":                   func(context.Context) error { return errors.New("modprobe: module nvme_core not found") },
		"the load reports success, no dir": func(context.Context) error { return nil },
	} {
		t.Run(name, func(t *testing.T) {
			r := &realNVMeUtil{sysRoot: plainSysfs(t, map[string]string{"block/sda/device/": "/"}), loadCore: load}
			native, err := r.NativeMultipath(context.Background())
			if err == nil || native {
				t.Fatalf("native=%t err=%v, want the mode unknown with a reason", native, err)
			}
			if !strings.Contains(err.Error(), "nvme_core") {
				t.Fatalf("the reason does not name the module: %v", err)
			}
		})
	}
}

// A loaded module is never loaded again. With the module loaded, a missing
// parameter is "off": a kernel that does not expose it is treated as one
// without native multipath (a known refusal of several portals there).
func TestNativeMultipathOfALoadedModuleReadsOnlyTheParameter(t *testing.T) {
	for name, tc := range map[string]struct {
		entries map[string]string
		native  bool
	}{
		"on":                                 {map[string]string{"module/nvme_core/parameters/multipath": "Y\n"}, true},
		"off":                                {map[string]string{"module/nvme_core/parameters/multipath": "N\n"}, false},
		"loaded, the parameter is not there": {map[string]string{"module/nvme_core/parameters/": "/"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := &realNVMeUtil{sysRoot: plainSysfs(t, tc.entries), loadCore: func(context.Context) error {
				t.Fatal("a loaded module was loaded again")
				return nil
			}}
			native, err := r.NativeMultipath(context.Background())
			if err != nil || native != tc.native {
				t.Fatalf("native=%t err=%v, want %t", native, err, tc.native)
			}
		})
	}
}
