package main

import (
	"testing"
	"time"
)

// --chunk-capture-interval given (0 included) is explicit: it holds for a
// named volume too; not given, the provider's named default applies.
func TestNamedCutTimerFlagIsExplicitWhenGiven(t *testing.T) {
	base := append(phase150RequiredBlockvolumeArgs(), "--durable-root=/tmp/sw-block", "--durable-impl=walstore-chunk", "--workspace-lease", "--chunk-filer=x:1")
	for _, tc := range []struct {
		extra []string
		set   bool
		want  time.Duration
	}{
		{nil, false, 0},
		{[]string{"--chunk-capture-interval=0"}, true, 0},
		{[]string{"--chunk-capture-interval=10m"}, true, 10 * time.Minute},
	} {
		f, err := parseFlags(append(append([]string{}, base...), tc.extra...))
		if err != nil {
			t.Fatalf("%v: %v", tc.extra, err)
		}
		if f.chunk.captureIntervalSet != tc.set || f.chunk.captureInterval != tc.want {
			t.Fatalf("%v: set %t interval %s; want set %t interval %s", tc.extra, f.chunk.captureIntervalSet, f.chunk.captureInterval, tc.set, tc.want)
		}
	}
}

// --host-limit-cow-bytes given is explicit: the spill ceiling then holds
// for named volumes too; not given, a named volume has none.
func TestNamedSpillCeilingFlagIsExplicitWhenGiven(t *testing.T) {
	dir := t.TempDir()
	base := append(phase150RequiredBlockvolumeArgs(), "--durable-root=/tmp/sw-block", "--durable-impl=walstore-chunk", "--workspace-lease", "--chunk-filer=x:1", "--host-limit-dir="+dir)
	for _, tc := range []struct {
		extra []string
		set   bool
	}{
		{nil, false},
		{[]string{"--host-limit-cow-bytes=2147483648"}, true},
	} {
		f, err := parseFlags(append(append([]string{}, base...), tc.extra...))
		if err != nil {
			t.Fatalf("%v: %v", tc.extra, err)
		}
		if f.chunk.cowBytesSet != tc.set {
			t.Fatalf("%v: cowBytesSet %t; want %t", tc.extra, f.chunk.cowBytesSet, tc.set)
		}
	}
}

// An explicit --host-limit-cow-bytes needs --host-limit-dir even at the
// default value: without the dir the layer would never get it, and a named
// volume would silently have no ceiling. Omitted: no refusal.
func TestNamedSpillCeilingFlagWithoutDirIsRefused(t *testing.T) {
	dir := t.TempDir()
	base := append(phase150RequiredBlockvolumeArgs(), "--durable-root=/tmp/sw-block", "--durable-impl=walstore-chunk", "--workspace-lease", "--chunk-filer=x:1")
	for _, tc := range []struct {
		extra  []string
		refuse bool
	}{
		{nil, false},
		{[]string{"--host-limit-cow-bytes=1073741824"}, true}, // the default value, given
		{[]string{"--host-limit-cow-bytes=2147483648"}, true},
		{[]string{"--host-limit-dir=" + dir, "--host-limit-cow-bytes=1073741824"}, false},
	} {
		f, err := parseFlags(append(append([]string{}, base...), tc.extra...))
		if (err != nil) != tc.refuse {
			t.Fatalf("%v: err %v; want refused %t", tc.extra, err, tc.refuse)
		}
		if err == nil && f.chunk.cowBytesSet != (len(tc.extra) > 0) {
			t.Fatalf("%v: cowBytesSet %t", tc.extra, f.chunk.cowBytesSet)
		}
	}
}
