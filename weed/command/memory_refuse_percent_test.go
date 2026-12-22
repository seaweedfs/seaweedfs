package command

import "testing"

// weed server and weed mini run every server in one process, and the memory
// monitor is per process: they take one -memoryRefusePercent and start the
// monitor with it themselves. Per-server copies would let one server's flag
// set the mark for all of them, so none is registered, and the options the
// servers would start the monitor from stay nil.
func TestOneMemoryRefusePercentPerProcess(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cmd        *Command
		components map[string]*int
	}{
		{"server", cmdServer, map[string]*int{
			"volume": serverOptions.v.memoryRefusePercent,
			"filer":  filerOptions.memoryRefusePercent,
			"s3":     s3Options.memoryRefusePercent,
		}},
		{"mini", cmdMini, map[string]*int{
			"volume": miniOptions.v.memoryRefusePercent,
			"filer":  miniFilerOptions.memoryRefusePercent,
			"s3":     miniS3Options.memoryRefusePercent,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := tc.cmd.Flag.Lookup("memoryRefusePercent")
			if f == nil {
				t.Fatalf("weed %s does not expose -memoryRefusePercent", tc.name)
			}
			if f.DefValue != "0" {
				t.Errorf("-memoryRefusePercent default = %q, want 0 (off)", f.DefValue)
			}
			for component, option := range tc.components {
				if name := component + ".memoryRefusePercent"; tc.cmd.Flag.Lookup(name) != nil {
					t.Errorf("weed %s exposes -%s; the process has one monitor and one flag", tc.name, name)
				}
				if option != nil {
					t.Errorf("weed %s sets the %s server's own memoryRefusePercent; it must stay nil", tc.name, component)
				}
			}
		})
	}
}
