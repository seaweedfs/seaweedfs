package shell

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

const restoreTestVolume = uint32(7)

// restoreNode is a volume server with a copy of the volume.
type restoreNode struct {
	index    []needle_map.NeedleValue         // the entries of its index, as fsck has read it
	now      map[types.NeedleId]types.Cookie  // the needles it has when it is asked later
	at       map[types.NeedleId]needle.Needle // what a read finds, when not the needle
	askErr   error                            // instead of having no needle
	readErr  error
	writeErr error
	loses    bool // what is written to it
	readOnly bool
}

// restoreNodes answers for all of them, by data node id, and notes what they
// are asked to change.
type restoreNodes struct {
	nodes   map[string]*restoreNode
	changes []string
}

func (s *restoreNodes) cookie(rep *restoreReplica, _ uint32, key types.NeedleId) (types.Cookie, error) {
	if cookie, ok := s.nodes[rep.dataNodeId].now[key]; ok {
		return cookie, nil
	}
	if err := s.nodes[rep.dataNodeId].askErr; err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("needle not found %s", key)
}

func (s *restoreNodes) read(rep *restoreReplica, _ uint32, nv needle_map.NeedleValue) ([]byte, *needle.Needle, error) {
	node := s.nodes[rep.dataNodeId]
	if node.readErr != nil {
		return nil, nil, node.readErr
	}
	n, ok := node.at[nv.Key]
	if !ok {
		n = needle.Needle{Id: nv.Key, Cookie: node.now[nv.Key]}
	}
	return []byte(rep.dataNodeId), &n, nil
}

func (s *restoreNodes) write(rep *restoreReplica, volumeId uint32, nv needle_map.NeedleValue, record []byte) error {
	node := s.nodes[rep.dataNodeId]
	if node.writeErr != nil {
		return node.writeErr
	}
	s.changes = append(s.changes, fmt.Sprintf("%d,%s size %d of %s to %s", volumeId, nv.Key, nv.Size, record, rep.dataNodeId))
	if !node.loses {
		if node.now == nil {
			node.now = make(map[types.NeedleId]types.Cookie)
		}
		node.now[nv.Key] = s.nodes[string(record)].now[nv.Key]
	}
	return nil
}

func (s *restoreNodes) makeWritable(rep *restoreReplica, _ uint32) (func() error, error) {
	s.changes = append(s.changes, rep.dataNodeId+" writable")
	return func() error {
		s.changes = append(s.changes, rep.dataNodeId+" as before")
		return nil
	}, nil
}

func stored(key types.NeedleId, at int64) needle_map.NeedleValue {
	return needle_map.NeedleValue{Key: key, Offset: types.ToOffset(at * 8), Size: 100}
}

// restore runs the restore of one volume on index files and a file of
// references as fsck leaves them in its temp folder. The file /rewritten does
// not reference its chunk any more by then.
func restore(t *testing.T, nodes map[string]*restoreNode, apply, toReadOnly bool, items ...Item) (s *restoreNodes, r *chunkRestorer, output string) {
	t.Helper()
	var out bytes.Buffer
	c := &commandVolumeFsck{tempFolder: t.TempDir(), writer: &out}
	var replicas []*restoreReplica
	for id, node := range nodes {
		var index []byte
		for _, nv := range node.index {
			index = append(index, needle_map.ToBytes(nv.Key, nv.Offset, nv.Size)...)
		}
		if err := os.WriteFile(getVolumeFileIdFile(c.tempFolder, id, restoreTestVolume), index, 0o644); err != nil {
			t.Fatal(err)
		}
		replicas = append(replicas, &restoreReplica{dataNodeId: id, vinfo: VInfo{server: pb.ServerAddress(id), isReadOnly: node.readOnly}})
	}
	slices.SortFunc(replicas, func(a, b *restoreReplica) int { return strings.Compare(a.dataNodeId, b.dataNodeId) })
	f, err := os.Create(getFilerFileIdFile(c.tempFolder, restoreTestVolume))
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		if err := item.writeTo(f, make([]byte, readbufferSize)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	s = &restoreNodes{nodes: nodes}
	r = &chunkRestorer{writer: &out, apply: apply, toReadOnly: toReadOnly, needles: s, inFile: func(_ uint32, item *Item) (bool, error) {
		return item.path != "/rewritten", nil
	}}
	if err := c.restoreOneVolume(r, restoreTestVolume, replicas); err != nil {
		t.Fatal(err)
	}
	return s, r, out.String()
}

func TestFsckRestoresAChunkThatAReplicaLacks(t *testing.T) {
	has := func(cookies ...types.Cookie) map[types.NeedleId]types.Cookie {
		now := make(map[types.NeedleId]types.Cookie)
		for i, cookie := range cookies {
			now[types.NeedleId(0xb+i)] = cookie
		}
		return now
	}
	f := Item{fileKey: 0xb, cookie: 0xabc, path: "/f"}
	whole := func() *restoreNode {
		return &restoreNode{index: []needle_map.NeedleValue{stored(0xb, 1)}, now: has(0xabc)}
	}
	for _, c := range []struct {
		name       string
		nodes      map[string]*restoreNode
		items      []Item
		simulate   bool
		toReadOnly bool
		changes    []string
		output     string
		failed     int
	}{
		{
			// Needle c is an orphan, or was deleted and vacuumed on b.
			name: "only what a file references, once",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1), stored(0xc, 2)}, now: has(0xabc, 0xdef)},
				"b": {},
			},
			items:   []Item{f, {fileKey: 0xb, cookie: 0xabc, path: "/a hard link", hardLinkId: []byte{1, 2}}},
			changes: []string{"7,b size 100 of a to b"},
			output:  "RESTORED 7,b00000abc /f: to b from a, size 100\n",
		}, {
			name:     "a simulation changes nothing",
			nodes:    map[string]*restoreNode{"a": whole(), "b": {}},
			items:    []Item{f},
			simulate: true,
			output:   "RESTORE (simulated) 7,b00000abc /f: b lacks it, a has it, size 100\n",
		}, {
			name:     "a simulation says that a replica is read-only",
			nodes:    map[string]*restoreNode{"a": whole(), "b": {readOnly: true}},
			items:    []Item{f},
			simulate: true,
			output: "RESTORE (simulated) 7,b00000abc /f: b lacks it, a has it, size 100\n" +
				"  b: read-only, only -restoreToReadOnly copies to it\n",
		}, {
			name:   "every replica has it",
			nodes:  map[string]*restoreNode{"a": whole(), "b": whole()},
			items:  []Item{f},
			output: "",
		}, {
			name:   "no replica has it",
			nodes:  map[string]*restoreNode{"a": {}, "b": {}},
			items:  []Item{f},
			output: "LOST 7,b00000abc /f: on no replica, absent from 2 and deleted on 0\n",
		}, {
			// Its index has a needle's delete as a later entry.
			name: "a replica that has deleted it is left alone",
			nodes: map[string]*restoreNode{
				"a": whole(),
				"b": {index: []needle_map.NeedleValue{stored(0xb, 1), {Key: 0xb, Offset: types.ToOffset(16), Size: types.TombstoneFileSize}}},
				"c": {index: []needle_map.NeedleValue{stored(0xb, 1), {Key: 0xb}}}, // the older form
				"d": {},
			},
			items:   []Item{f},
			changes: []string{"7,b size 100 of a to d"},
			output: "DELETED 7,b00000abc /f: b has deleted it, a has it; left as it is\n" +
				"DELETED 7,b00000abc /f: c has deleted it, a has it; left as it is\n" +
				"RESTORED 7,b00000abc /f: to d from a, size 100\n",
		}, {
			name: "written again after a delete is not deleted",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{{Key: 0xb, Offset: types.ToOffset(8), Size: types.TombstoneFileSize}, stored(0xb, 2)}, now: has(0xabc)},
				"b": {},
			},
			items:   []Item{f},
			changes: []string{"7,b size 100 of a to b"},
			output:  "RESTORED 7,b00000abc /f: to b from a, size 100\n",
		}, {
			name: "the next replica when the first cannot give it",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1)}, now: has(0xabc), readErr: needle.ErrorCorrupted},
				"b": {},
				"c": whole(),
			},
			items:   []Item{f},
			changes: []string{"7,b size 100 of c to b"},
			output:  "RESTORED 7,b00000abc /f: to b from c, size 100\n",
		}, {
			name: "another needle at its place",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1)}, now: has(0xabc), at: map[types.NeedleId]needle.Needle{0xb: {Id: 0xc, Cookie: 0xabc}}},
				"b": {},
			},
			items:  []Item{f},
			output: "FAILED 7,b00000abc /f: b lacks it: a: needle c with cookie 00000abc is at its place\n",
			failed: 1,
		}, {
			name: "another cookie",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1)}, now: has(0x999)},
				"b": {},
			},
			items:    []Item{f},
			simulate: true,
			output:   "FAILED 7,b00000abc /f: b lacks it: a: its cookie there is 00000999\n",
			failed:   1,
		}, {
			name: "deleted since the indexes were read",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1)}},
				"b": {},
			},
			items:  []Item{f},
			output: "FAILED 7,b00000abc /f: b lacks it: a: needle not found b\n",
			failed: 1,
		}, {
			name:   "deleted on the replica since the indexes were read",
			nodes:  map[string]*restoreNode{"a": whole(), "b": {askErr: errors.New("already deleted")}},
			items:  []Item{f},
			output: "FAILED 7,b00000abc /f: b lacks it: already deleted\n",
			failed: 1,
		}, {
			name:   "written to the replica since the indexes were read",
			nodes:  map[string]*restoreNode{"a": whole(), "b": {now: has(0xabc)}},
			items:  []Item{f},
			output: "PRESENT 7,b00000abc /f: b has it by now\n",
		}, {
			name:   "another one written to the replica under its id",
			nodes:  map[string]*restoreNode{"a": whole(), "b": {now: has(0x999)}},
			items:  []Item{f},
			output: "FAILED 7,b00000abc /f: b lacks it: it has one of this id with cookie 00000999 by now\n",
			failed: 1,
		}, {
			name:   "its file was written again since the references were read",
			nodes:  map[string]*restoreNode{"a": whole(), "b": {}},
			items:  []Item{{fileKey: 0xb, cookie: 0xabc, path: "/rewritten"}},
			output: "UNREFERENCED 7,b00000abc /rewritten: its file does not have it any more\n",
		}, {
			name:    "the replica does not have it after the copy",
			nodes:   map[string]*restoreNode{"a": whole(), "b": {loses: true}},
			items:   []Item{f},
			changes: []string{"7,b size 100 of a to b"},
			output:  "FAILED 7,b00000abc /f: b lacks it: copied, but not read there: needle not found b\n",
			failed:  1,
		}, {
			name:   "a read-only replica is left alone",
			nodes:  map[string]*restoreNode{"a": whole(), "b": {readOnly: true}},
			items:  []Item{f},
			output: "FAILED 7,b00000abc /f: b lacks it: read-only, only -restoreToReadOnly copies to it\n",
			failed: 1,
		}, {
			name: "a read-only replica gets its mark back",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1), stored(0xc, 2)}, now: has(0xabc, 0xdef)},
				"b": {readOnly: true},
			},
			items:      []Item{f, {fileKey: 0xc, cookie: 0xdef, path: "/g"}},
			toReadOnly: true,
			changes:    []string{"b writable", "7,b size 100 of a to b", "7,c size 100 of a to b", "b as before"},
			output:     "RESTORED 7,b00000abc /f: to b from a, size 100\nRESTORED 7,c00000def /g: to b from a, size 100\n",
		}, {
			name: "also when it does not take the chunk",
			nodes: map[string]*restoreNode{
				"a": whole(),
				"b": {readOnly: true, writeErr: errors.New("no space left")},
			},
			items:      []Item{f},
			toReadOnly: true,
			changes:    []string{"b writable", "b as before"},
			output:     "FAILED 7,b00000abc /f: b lacks it: no space left\n",
			failed:     1,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, r, output := restore(t, c.nodes, !c.simulate, c.toReadOnly, c.items...)
			if !slices.Equal(s.changes, c.changes) {
				t.Errorf("changes: %q, want %q", s.changes, c.changes)
			}
			if output != c.output {
				t.Errorf("output:\n%swant:\n%s", output, c.output)
			}
			if r.failed != c.failed {
				t.Errorf("%d failed, want %d", r.failed, c.failed)
			}
		})
	}
}

// An index that cannot be read is not one without needles.
func TestFsckRestoreNeedsEveryIndex(t *testing.T) {
	c := &commandVolumeFsck{tempFolder: t.TempDir(), writer: io.Discard}
	r := &chunkRestorer{writer: io.Discard, apply: true, needles: &restoreNodes{}}
	if err := c.restoreOneVolume(r, restoreTestVolume, []*restoreReplica{{dataNodeId: "a"}}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("restoreOneVolume without an index: %v", err)
	}
}

// A chunk that is on no replica is none the command has restored.
func TestFsckRestoreFailsWhenAChunkIsLost(t *testing.T) {
	c := &commandVolumeFsck{tempFolder: t.TempDir(), writer: io.Discard, env: &CommandEnv{option: &ShellOptions{}}}
	var reference bytes.Buffer
	item := Item{fileKey: 0xb, cookie: 0xabc, path: "/f"}
	if err := item.writeTo(&reference, make([]byte, readbufferSize)); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string][]byte{
		getVolumeFileIdFile(c.tempFolder, "a", restoreTestVolume): nil,
		getVolumeFileIdFile(c.tempFolder, "b", restoreTestVolume): nil,
		getFilerFileIdFile(c.tempFolder, restoreTestVolume):       reference.Bytes(),
	} {
		if err := os.WriteFile(name, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	nodes := map[string]map[uint32]VInfo{"a": {restoreTestVolume: {}}, "b": {restoreTestVolume: {}}}
	if err := c.restoreMissingChunks(nodes, true, false); err == nil || !strings.Contains(err.Error(), "1 missing chunks") {
		t.Fatalf("restoreMissingChunks: %v, want an error for the lost chunk", err)
	}
}

// The restore does not look at erasure coded volumes, and says so.
func TestFsckListedChunkOfAnEcVolumeIsReported(t *testing.T) {
	var out bytes.Buffer
	c := &commandVolumeFsck{tempFolder: t.TempDir(), writer: &out}
	listed := []listedChunk{{fid: needle.FileId{VolumeId: 7, Key: 0xb, Cookie: 0xabc}, path: "/f"}}
	if err := c.collectListedFileIds(listed, map[string]map[uint32]VInfo{"a": {7: {isEcVolume: true}}}); err != nil {
		t.Fatal(err)
	}
	want := "NOT CHECKED 7,0b00000abc /f: no replicated volume of this id is looked at\n0 of 1 listed chunks are referenced by their file and checked\n"
	if out.String() != want {
		t.Fatalf("output:\n%swant:\n%s", out.String(), want)
	}
}

func TestFsckReadChunkList(t *testing.T) {
	chunks, err := readChunkList(strings.NewReader("# from a report\n\n7,0b00000abc /a dir/f 1\n  8,c1251a39e03d3bb   /g\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := []listedChunk{
		{fid: needle.FileId{VolumeId: 7, Key: 0xb, Cookie: 0xabc}, path: "/a dir/f 1"},
		{fid: needle.FileId{VolumeId: 8, Key: 0xc1251a3, Cookie: 0x9e03d3bb}, path: "/g"},
	}
	if !slices.Equal(chunks, want) {
		t.Fatalf("got %+v, want %+v", chunks, want)
	}
	for _, bad := range []string{"7,0b00000abc", "7,0b00000abc f", "/f 7,0b00000abc"} {
		if _, err := readChunkList(strings.NewReader("7,0b00000abc /f\n" + bad + "\n")); err == nil || !strings.Contains(err.Error(), "line 2") {
			t.Errorf("%q: %v, want an error for line 2", bad, err)
		}
	}
}

func TestFsckListedChunkIsReferenced(t *testing.T) {
	fid := needle.FileId{VolumeId: 7, Key: 0xb, Cookie: 0xabc}
	for _, c := range []struct {
		chunk *filer_pb.FileChunk
		want  bool
	}{
		{&filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 0xb, Cookie: 0xabc}}, true},
		{&filer_pb.FileChunk{FileId: "7,0b00000abc"}, true},
		{&filer_pb.FileChunk{FileId: "7,0b00000abd"}, false},
		{&filer_pb.FileChunk{FileId: "8,0b00000abc"}, false},
	} {
		if got := referencesChunk([]*filer_pb.FileChunk{{FileId: "9,0100000001"}, c.chunk}, fid); got != c.want {
			t.Errorf("%v references %s: %v, want %v", c.chunk, fid.String(), got, c.want)
		}
	}
}

func TestFsckRestoreFlags(t *testing.T) {
	list := t.TempDir() + "/list"
	if err := os.WriteFile(list, []byte("# nothing\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ args, want string }{
		{"-applyRestore", "need -restoreMissingFromReplica"},
		{"-restoreFromList=" + list, "need -restoreMissingFromReplica"},
		{"-restoreToReadOnly", "need -restoreMissingFromReplica"},
		{"-restoreMissingFromReplica", "needs -findMissingChunksInFiler"},
		{"-restoreMissingFromReplica -findMissingChunksInFiler -reallyDeleteFilerEntries", "neither"},
		{"-restoreMissingFromReplica -findMissingChunksInFiler -reallyDeleteFromVolume", "neither"},
		{"-restoreMissingFromReplica -findMissingChunksInFiler -volumeId=7 -restoreFromList=" + list, "without -volumeId"},
		{"-restoreMissingFromReplica -findMissingChunksInFiler -restoreFromList=" + list, "no chunk is listed"},
	} {
		if err := (&commandVolumeFsck{}).Do(strings.Fields(c.args), nil, io.Discard); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.args, err, c.want)
		}
	}
}
