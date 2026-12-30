package main

import (
	"strings"
	"testing"
)

func TestSpaceBackFlag(t *testing.T) {
	base := append(phase150RequiredBlockvolumeArgs(), "--durable-root=/tmp/sw-block")
	f, err := parseFlags(base)
	if err != nil || f.spaceBack {
		t.Fatalf("default: spaceBack=%v err=%v, want off", f.spaceBack, err)
	}
	for _, impl := range []string{"", "walstore"} {
		_, err := parseFlags(append(base[:len(base):len(base)], "--space-back", "--durable-impl="+impl))
		if err == nil || !strings.Contains(err.Error(), "--space-back requires --durable-impl=walstore-chunk") {
			t.Errorf("--durable-impl=%q: err=%v, want the requirement", impl, err)
		}
	}
	f, err = parseFlags(append(base[:len(base):len(base)], "--space-back", "--durable-impl=walstore-chunk", "--workspace-lease", "--chunk-filer=127.0.0.1:8888"))
	if err != nil || !f.spaceBack {
		t.Fatalf("with walstore-chunk: spaceBack=%v err=%v, want on", f.spaceBack, err)
	}
}
