package main_test

import (
	"encoding/json"
	"fmt"
	"path"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// shownVolumeDir is the volume's directory under the chunk path, from the
// "volume" record of ops chunk show: ids/<id> for an object-named volume,
// else <name>-<id[:8]>.
func shownVolumeDir(out string) (string, error) {
	var shown struct {
		Volume *layout.Volume `json:"volume"`
	}
	if err := json.Unmarshal([]byte(out), &shown); err != nil || shown.Volume == nil || shown.Volume.ID == (layout.VolumeID{}) {
		return "", fmt.Errorf("chunk show stdout has no volume record: %v: %q", err, out)
	}
	if shown.Volume.Format == layout.VolumeFormatNamed {
		return path.Join(layout.NamedObjectsDir, shown.Volume.ID.String()), nil
	}
	return layout.VolumeDir(shown.Volume.Name, shown.Volume.ID), nil
}

// cutChunkObject reports whether the filer entry full is a chunk object of
// the volume in volDir: a file at <chunkPath>/<volDir>/pool/<shard>/<name>
// whose name parses as a chunk of that shard. Segments, roots, records,
// directories and other volumes' objects are not.
func cutChunkObject(chunkPath, volDir, full string, dir bool) bool {
	if dir {
		return false
	}
	rel, ok := strings.CutPrefix(full, path.Join(chunkPath, volDir, layout.PoolDir)+"/")
	if !ok {
		return false
	}
	shard, name, ok := strings.Cut(rel, "/")
	if !ok || strings.Contains(name, "/") {
		return false
	}
	c, err := layout.ParseChunkName(name)
	return err == nil && strconv.FormatUint(layout.Shard(c.Index), 10) == shard
}

// newIn counts the keys of after that before does not hold.
func newIn(after, before map[string]bool) int {
	n := 0
	for k := range after {
		if !before[k] {
			n++
		}
	}
	return n
}

// cutKillReading is what one kill-during-a-cut attempt observed: the HEAD's
// current root and open session before the cut and after the kill (before any
// restart), and the chunk objects (layout.SegDir files) the cut added.
type cutKillReading struct {
	currentBefore, currentAfter string
	sessionBefore, sessionAfter string
	newChunks                   int
}

// cutKillOutcome decides one attempt. committed: the current root moved (the
// cut committed before the kill; try shorter). landed: the root did not move,
// the HEAD holds an open session that was not there before (this cut's begin),
// and at least one chunk object of it is in the store (a kill in the middle of
// an upload). Anything else is too early (try longer): a begin with no chunk
// object yet, or nothing at all. The HEAD's generation is no sign: a cut's
// session-begin writes the HEAD too.
func cutKillOutcome(r cutKillReading) string {
	switch {
	case r.currentAfter != r.currentBefore:
		return "committed"
	case r.sessionAfter != "" && r.sessionAfter != r.sessionBefore && r.newChunks > 0:
		return "landed"
	case r.sessionAfter != "" && r.sessionAfter != r.sessionBefore:
		return "begun, no chunk object"
	}
	return "nothing"
}

// The old reading (any HEAD gen change = committed) against the attempts of
// the 12-24 red: HEAD gen 7 -> 8 by the cut's session-begin s-8, the root
// unchanged, then the kill. The old reading said committed six times; the
// decision says the kill was inside the cut.
func TestCutKillOutcomeReadsTheRootNotTheGeneration(t *testing.T) {
	const a, b = `"root-a"`, `"root-b"`
	oldReading := func(genBefore, genAfter uint64) string {
		if genAfter != genBefore {
			return "committed"
		}
		return "not committed"
	}
	if got := oldReading(7, 8); got != "committed" {
		t.Fatalf("the old reading of gen 7 -> 8: %s", got)
	}
	for _, c := range []struct {
		name string
		r    cutKillReading
		want string
	}{
		{"the 12-24 attempt: begin s-8 landed, root unchanged, chunks uploaded", cutKillReading{a, a, "", "s-8", 3}, "landed"},
		{"the root moved: committed", cutKillReading{a, b, "", "", 48}, "committed"},
		{"the root moved and a later session open: committed", cutKillReading{a, b, "", "s-9", 2}, "committed"},
		{"begun, no chunk object yet", cutKillReading{a, a, "", "s-8", 0}, "begun, no chunk object"},
		{"nothing uploaded, no session", cutKillReading{a, a, "", "", 0}, "nothing"},
		{"chunks but no session of this cut", cutKillReading{a, a, "", "", 5}, "nothing"},
		{"the same session as before the cut", cutKillReading{a, a, "s-7", "s-7", 5}, "nothing"},
	} {
		if got := cutKillOutcome(c.r); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}

// The chunk witness counts pool files of the volume and nothing else: a cut
// that uploaded ten chunks before any segment counts ten; one that wrote only
// segment metadata, roots, records or another volume's chunks counts zero.
func TestCutChunkObjectCountsOnlyTheVolumesPoolFiles(t *testing.T) {
	const base, vol, other = "/buckets/chunks", "v1-0123abcd", "v2-89abcdef"
	hash := strings.Repeat("ab", 32)
	chunk := func(vol string, idx uint64, g string) string {
		return path.Join(base, vol, layout.PoolDir, strconv.FormatUint(layout.Shard(idx), 10), strconv.FormatUint(idx, 10)+"-"+hash+g)
	}
	type entry struct {
		full string
		dir  bool
	}
	count := func(es []entry) int {
		n := 0
		for _, e := range es {
			if cutChunkObject(base, vol, e.full, e.dir) {
				n++
			}
		}
		return n
	}
	var poolOnly []entry
	for i := uint64(0); i < 10; i++ {
		poolOnly = append(poolOnly, entry{chunk(vol, i, "-g8"), false})
	}
	poolOnly = append(poolOnly, entry{path.Join(base, vol, layout.PoolDir), true}, entry{path.Join(base, vol, layout.PoolDir, "0"), true})
	segOnly := []entry{
		{path.Join(base, vol, layout.SegDir, "0-"+hash+"-g8"), false},
		{path.Join(base, vol, layout.SegDir), true},
		{path.Join(base, vol, layout.RootDir, hash+"-g8"), false},
		{path.Join(base, vol, "HEAD"), false},
		{path.Join(base, vol, "VOLUME"), false},
	}
	stray := []entry{
		{chunk(other, 3, "-g8"), false},                                             // another volume's chunk
		{path.Join(base, vol, layout.PoolDir, "1", "3-"+hash+"-g8"), false},         // wrong shard for index 3
		{path.Join(base, vol, layout.PoolDir, "0", "not-a-chunk"), false},           // not a chunk name
		{path.Join(base, vol, layout.PoolDir, "0", "x", "3-"+hash), false},          // nested below a shard
		{path.Join(base, vol+"x", layout.PoolDir, "0", "3-"+hash), false},           // a volume dir sharing the prefix
		{path.Join(base, vol, layout.PoolDir, "0", strconv.Itoa(3)+"-"+hash), true}, // a directory with a chunk name
	}
	if got := count(poolOnly); got != 10 {
		t.Errorf("pool-only (ten chunks, no segment): %d; want 10", got)
	}
	if got := count(segOnly); got != 0 {
		t.Errorf("seg-only (segment, root, records): %d; want 0", got)
	}
	if got := count(stray); got != 0 {
		t.Errorf("stray entries: %d; want 0", got)
	}
	if got := count([]entry{{chunk(vol, 12345, ""), false}}); got != 1 {
		t.Errorf("a chunk with no session part in shard 1: %d; want 1", got)
	}
	before := map[string]bool{chunk(vol, 0, "-g8"): true}
	after := map[string]bool{chunk(vol, 0, "-g8"): true, chunk(vol, 1, "-g9"): true}
	if n := newIn(after, before); n != 1 {
		t.Errorf("newIn: %d; want 1", n)
	}
}

func TestShownVolumeDir(t *testing.T) {
	id := layout.VolumeID{0x01, 0x23, 0xab, 0xcd, 5: 9}
	for _, c := range []struct {
		v    layout.Volume
		want string
	}{
		{layout.Volume{ID: id, Name: "v1", Format: layout.VolumeFormat}, "v1-0123abcd"},
		{layout.Volume{ID: id, Name: "v1", Format: layout.VolumeFormatNamed}, path.Join(layout.NamedObjectsDir, id.String())},
	} {
		b, _ := json.Marshal(map[string]any{"volume": c.v})
		if got, err := shownVolumeDir(string(b)); err != nil || got != c.want {
			t.Errorf("format %d: %q %v; want %q", c.v.Format, got, err, c.want)
		}
	}
	if _, err := shownVolumeDir(`{"head":{}}`); err == nil {
		t.Error("no volume record: no error")
	}
}
