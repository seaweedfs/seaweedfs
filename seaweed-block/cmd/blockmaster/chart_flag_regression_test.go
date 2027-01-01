package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The chart passes blockmaster no flag that it does not have, under whatever
// values: with one, blockmaster exits at its start.
func TestChartPassesOnlyFlagsThatBlockmasterHas(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "templates", "blockmaster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	_, args, _ := strings.Cut(string(raw), `command: ["/usr/local/bin/blockmaster"]`)
	flags := regexp.MustCompile(`(?m)^ *- "(--[a-z0-9-]+)`).FindAllStringSubmatch(args, -1)
	if len(flags) < 20 {
		t.Fatalf("found %d flags of blockmaster in the chart; has its form changed?", len(flags))
	}
	for _, f := range flags {
		if _, err := parseFlags([]string{f[1] + "=1"}); err != nil && strings.Contains(err.Error(), "not defined") {
			t.Errorf("the chart passes %s: %v", f[1], err)
		}
	}
}
