package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// On a server with `sw-block host` a named volume starts with a wish or not at
// all, and the refusal leaves no exit record in the volume's place.
func TestStartedByHand(t *testing.T) {
	was := hostSetupFile
	t.Cleanup(func() { hostSetupFile = was })
	hostSetupFile = filepath.Join(t.TempDir(), "host.json")
	f := flags{namedVolume: "n1", volumeID: "n1", durableRoot: "/data/volumes"}
	observed := f // the exit observer has the flags from before the start
	if out := f.startedByHand(); out != nil {
		t.Fatalf("a server without the program: %+v", out)
	}
	if err := os.WriteFile(hostSetupFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	wished := flags{namedVolume: "n1", wishFile: "/data/wish/x.json"}
	if out := wished.startedByHand(); out != nil {
		t.Fatalf("a start with a wish: %+v", out)
	}
	out := f.startedByHand()
	if out == nil || out.code != 78 || holderExitReasons[out.reason] != 78 || !strings.Contains(out.detail, "sw-block host") {
		t.Fatalf("a start by hand: %+v; want 78 and the program named", out)
	}
	if p := lastExitPath(observed); p != "" {
		t.Errorf("the refused start writes its exit to %s", p)
	}
	for _, other := range []flags{{volumeID: "v1", durableRoot: "/data/volumes"}, {namedVolume: "n1", volumeID: "n1", durableRoot: "/data/volumes", wishFile: "/data/wish/x.json"}} {
		if lastExitPath(other) == "" {
			t.Errorf("no exit record for %+v", other)
		}
	}
}
