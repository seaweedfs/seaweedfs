package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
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
	markErr  error // the read-only mark cannot be put back
	noMark   bool  // read-only when its index was read, and not by a mark
	// deleted has a delete reach this one while its needle is copied, too late
	// for the other one.
	deleted   bool
	removeErr error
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
	if source := s.nodes[string(record)]; source.deleted {
		delete(source.now, nv.Key)
	}
	return nil
}

func (s *restoreNodes) remove(rep *restoreReplica, volumeId uint32, key types.NeedleId, cookie types.Cookie) error {
	if err := s.nodes[rep.dataNodeId].removeErr; err != nil {
		return err
	}
	s.changes = append(s.changes, fmt.Sprintf("%d,%s%08x deleted on %s", volumeId, key, cookie, rep.dataNodeId))
	return nil
}

func (s *restoreNodes) makeWritable(rep *restoreReplica, _ uint32) (func() error, error) {
	if s.nodes[rep.dataNodeId].noMark {
		return nil, nil
	}
	s.changes = append(s.changes, rep.dataNodeId+" writable")
	return func() error {
		if err := s.nodes[rep.dataNodeId].markErr; err != nil {
			return err
		}
		s.changes = append(s.changes, rep.dataNodeId+" as before")
		return nil
	}, nil
}

func stored(key types.NeedleId, at int64) needle_map.NeedleValue {
	return needle_map.NeedleValue{Key: key, Offset: types.ToOffset(at * 8), Size: 100}
}

// restore runs the restore of one volume on index files and a file of
// references as fsck leaves them in its temp folder. The file /rewritten does
// not reference its chunk any more by then, and /leaves not once it is copied.
func restore(t *testing.T, nodes map[string]*restoreNode, apply, toReadOnly bool, items ...Item) (s *restoreNodes, r *chunkRestorer, output string, err error) {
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
		return item.path != "/rewritten" && (item.path != "/leaves" || len(s.changes) == 0), nil
	}}
	err = c.restoreOneVolume(r, restoreTestVolume, replicas)
	return s, r, out.String(), err
}

func TestFsckRestoresAChunkThatAReplicaLacks(t *testing.T) {
	has := func(cookies ...types.Cookie) map[types.NeedleId]types.Cookie {
		now := make(map[types.NeedleId]types.Cookie)
		for i, cookie := range cookies {
			now[types.NeedleId(0xb+i)] = cookie
		}
		return now
	}
	f, leaves := Item{fileKey: 0xb, cookie: 0xabc, path: "/f"}, Item{fileKey: 0xb, cookie: 0xabc, path: "/leaves"}
	const writable, readOnlyAgain = "volume 7 on b is made writable to copy to it\n", "volume 7 on b is read-only again\n"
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
		err        string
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
			name:    "another name of the file still leads to it",
			nodes:   map[string]*restoreNode{"a": whole(), "b": {}},
			items:   []Item{{fileKey: 0xb, cookie: 0xabc, path: "/rewritten"}, f},
			changes: []string{"7,b size 100 of a to b"},
			output: "UNREFERENCED 7,b00000abc /rewritten: its file does not have it any more\n" +
				"RESTORED 7,b00000abc /f: to b from a, size 100\n",
		}, {
			name: "deleted while it was copied",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1)}, now: has(0xabc), deleted: true, askErr: storage.ErrorDeleted},
				"b": {},
			},
			items:   []Item{leaves},
			changes: []string{"7,b size 100 of a to b", "7,b00000abc deleted on b"},
			output:  "UNREFERENCED 7,b00000abc /leaves: it was deleted while it was copied to b, and is deleted there as well\n",
		}, {
			name: "deleted and vacuumed while it was copied",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1)}, now: has(0xabc), deleted: true},
				"b": {removeErr: errors.New("volume is offline")},
			},
			items:   []Item{leaves},
			changes: []string{"7,b size 100 of a to b"},
			output:  "FAILED 7,b00000abc /leaves: b lacks it: copied, but it was deleted meanwhile, and b keeps the copy: volume is offline\n",
			failed:  1,
		}, {
			// A rename leaves the chunk alone.
			name:    "its file gives it up while it is copied, and it is not deleted",
			nodes:   map[string]*restoreNode{"a": whole(), "b": {}},
			items:   []Item{leaves},
			changes: []string{"7,b size 100 of a to b"},
			output: "UNREFERENCED 7,b00000abc /leaves: its file gave it up while it was copied, an orphan on b if no other has it\n" +
				"RESTORED 7,b00000abc /leaves: to b from a, size 100\n",
		}, {
			name: "its file gives it up while it is copied, and nobody tells why",
			nodes: map[string]*restoreNode{
				"a": {index: []needle_map.NeedleValue{stored(0xb, 1)}, now: has(0xabc), deleted: true, askErr: errors.New("connection refused")},
				"b": {},
			},
			items:   []Item{leaves},
			changes: []string{"7,b size 100 of a to b"},
			output:  "FAILED 7,b00000abc /leaves: b lacks it: copied, but its file gave it up meanwhile, and a does not tell whether it was deleted: connection refused\n",
			failed:  1,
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
			output:     writable + "RESTORED 7,b00000abc /f: to b from a, size 100\nRESTORED 7,c00000def /g: to b from a, size 100\n" + readOnlyAgain,
		}, {
			name:       "a replica that has space again has no mark",
			nodes:      map[string]*restoreNode{"a": whole(), "b": {readOnly: true, noMark: true}},
			items:      []Item{f},
			toReadOnly: true,
			changes:    []string{"7,b size 100 of a to b"},
			output:     "RESTORED 7,b00000abc /f: to b from a, size 100\n",
		}, {
			name: "also when it does not take the chunk",
			nodes: map[string]*restoreNode{
				"a": whole(),
				"b": {readOnly: true, writeErr: errors.New("no space left")},
			},
			items:      []Item{f},
			toReadOnly: true,
			changes:    []string{"b writable", "b as before"},
			output:     writable + "FAILED 7,b00000abc /f: b lacks it: no space left\n" + readOnlyAgain,
			failed:     1,
		}, {
			name:       "a replica that stays writable is an error",
			nodes:      map[string]*restoreNode{"a": whole(), "b": {readOnly: true, markErr: errors.New("no master")}},
			items:      []Item{f},
			toReadOnly: true,
			changes:    []string{"b writable", "7,b size 100 of a to b"},
			output:     writable + "RESTORED 7,b00000abc /f: to b from a, size 100\n",
			err:        "the replica on b was made writable for the restore and is not read-only again: no master",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, r, output, err := restore(t, c.nodes, !c.simulate, c.toReadOnly, c.items...)
			if got := fmt.Sprint(err); got != c.err && (err != nil || c.err != "") {
				t.Errorf("restoreOneVolume: %v, want %q", err, c.err)
			}
			if !slices.Equal(s.changes, c.changes) {
				t.Errorf("changes: %q, want %q", s.changes, c.changes)
			}
			if output != c.output {
				t.Errorf("output:\n%swant:\n%s", output, c.output)
			}
			if r.failed != c.failed {
				t.Errorf("%d failed, want %d", r.failed, c.failed)
			}
			if restored := strings.Count(output, "RESTORED "); r.restored != restored {
				t.Errorf("%d restored, want %d", r.restored, restored)
			}
			chunks := make(map[uint64]bool)
			for _, item := range c.items {
				chunks[item.fileKey] = true
			}
			if r.referenced != len(chunks) || r.missing > len(chunks)*len(c.nodes) {
				t.Errorf("%d referenced and %d missing, for %d chunks on %d nodes", r.referenced, r.missing, len(chunks), len(c.nodes))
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

	// Nor is one that nobody has looked for.
	for name, count := range map[string]*atomic.Int64{"were not checked, see above": &c.uncheckedChunks, "cannot be read": &c.unresolvedManifestEntries} {
		count.Store(1)
		if err := c.restoreMissingChunks(nil, true, false); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("restoreMissingChunks: %v, want an error that says %q", err, name)
		}
		count.Store(0)
	}
	if err := c.restoreMissingChunks(nil, true, false); err != nil {
		t.Errorf("restoreMissingChunks with nothing missing: %v", err)
	}
}

// What the volume servers are asked while a replica is writable must come to an
// end, or it does not get its mark back.
func TestFsckRestoreCallsHaveADeadline(t *testing.T) {
	var calls, unbounded []string // one call at a time
	server := &restoreVolumeServer{canDeleteMark: true}
	address := startRestoreVolumeServer(t, server, grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		calls = append(calls, path.Base(info.FullMethod))
		if _, bounded := ctx.Deadline(); !bounded {
			unbounded = append(unbounded, path.Base(info.FullMethod))
		}
		return handler(ctx, req)
	}))

	rep := &restoreReplica{vinfo: VInfo{server: address, canDelete: true}}
	s := volumeServerNeedles{grpc.WithTransportCredentials(insecure.NewCredentials())}
	s.cookie(rep, 7, 0xb)
	s.read(rep, 7, stored(0xb, 1))
	s.write(rep, 7, stored(0xb, 1), nil)
	putBack, _ := s.makeWritable(rep, 7)
	putBack()
	for _, c := range []struct {
		result *volume_server_pb.DeleteResult
		fails  bool
	}{
		{&volume_server_pb.DeleteResult{Status: http.StatusAccepted, Size: 100}, false},
		{&volume_server_pb.DeleteResult{Status: http.StatusNotFound, Error: "not found"}, false},
		{&volume_server_pb.DeleteResult{Status: http.StatusInternalServerError, Error: "volume 7 is read only"}, true},
	} {
		server.deleteResult = c.result
		if err := s.remove(rep, 7, 0xb, 0xabc); (err != nil) != c.fails {
			t.Errorf("remove with the answer %v: %v", c.result, err)
		}
	}
	want := []string{"VolumeNeedleStatus", "ReadVolumeFileStatus", "ReadNeedleBlob", "WriteNeedleBlob", "ReadVolumeFileStatus", "VacuumVolumeCheck", "VolumeMarkWritable", "VolumeMarkReadonly",
		"BatchDelete", "BatchDelete", "BatchDelete"}
	if !slices.Equal(calls, want) || len(unbounded) > 0 {
		t.Errorf("calls %q, want %q; without a deadline: %q", calls, want, unbounded)
	}
	if !slices.Equal(server.deleted, []string{"7,0b00000abc", "7,0b00000abc", "7,0b00000abc"}) {
		t.Errorf("deleted %q", server.deleted)
	}
}

// A volume can be read-only for low disk space, with or without a mark. A mark
// put on one that had none would keep it read-only once there is space again,
// and one that is lost would let writes in.
func TestFsckRestorePutsBackTheMarkThatWasThere(t *testing.T) {
	inVif := &volume_server_pb.VolumeInfo{ReadOnly: true, ReadOnlyCanDelete: true}
	noAnswer := errors.New("no answer")
	for _, c := range []struct {
		name      string
		canDelete bool
		server    *restoreVolumeServer
		err       string
		changes   []string
	}{
		{"low disk space", true, &restoreVolumeServer{diskLow: true}, errDiskSpaceLow.Error(), nil},
		{"low disk space until now", true, &restoreVolumeServer{}, "", nil},
		{"low disk space, or a mark", true, &restoreVolumeServer{checkErr: noAnswer}, noAnswer.Error(), nil},
		{"a mark until the restart", true, &restoreVolumeServer{canDeleteMark: true}, "", []string{"writable", "read-only, persist false, can delete true"}},
		{"a mark until the restart, and low disk space", true, &restoreVolumeServer{canDeleteMark: true, diskLow: true}, "", []string{"writable", "read-only, persist false, can delete true"}},
		{"a mark in the .vif, and low disk space", true, &restoreVolumeServer{canDeleteMark: true, diskLow: true, info: inVif}, "", []string{"writable", "read-only, persist true, can delete true"}},
		{"a mark that refuses deletes, and low disk space", false, &restoreVolumeServer{strictMark: true, diskLow: true}, "", []string{"writable", "read-only, persist false, can delete false"}},
		{"a mark that refuses deletes in the .vif", false, &restoreVolumeServer{strictMark: true, info: &volume_server_pb.VolumeInfo{ReadOnly: true}}, "", []string{"writable", "read-only, persist true, can delete false"}},
		{"a mark in the .vif that refuses deletes now", true, &restoreVolumeServer{strictMark: true, info: &volume_server_pb.VolumeInfo{ReadOnly: true}}, "", []string{"writable", "read-only, persist true, can delete false"}},
		{"a mark in the .vif that takes deletes now", false, &restoreVolumeServer{canDeleteMark: true, info: inVif}, "", []string{"writable", "read-only, persist true, can delete true"}},
		{"a mark that refused deletes until now", false, &restoreVolumeServer{}, "", nil},
		{"a mark that refused deletes until now, and low disk space", false, &restoreVolumeServer{diskLow: true}, errDiskSpaceLow.Error(), nil},
		{"a mark that takes deletes now", false, &restoreVolumeServer{canDeleteMark: true}, "", []string{"writable", "read-only, persist false, can delete true"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			rep := &restoreReplica{vinfo: VInfo{server: startRestoreVolumeServer(t, c.server), isReadOnly: true, canDelete: c.canDelete}}
			putBack, err := volumeServerNeedles{grpc.WithTransportCredentials(insecure.NewCredentials())}.makeWritable(rep, 7)
			if (err != nil) != (c.err != "") || err != nil && !strings.Contains(err.Error(), c.err) {
				t.Fatalf("make it writable: %v, want %q", err, c.err)
			}
			if putBack != nil {
				if err := putBack(); err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal(c.server.changes, c.changes) {
				t.Fatalf("changes %q, want %q", c.server.changes, c.changes)
			}
		})
	}
}

func startRestoreVolumeServer(t *testing.T, server *restoreVolumeServer, opts ...grpc.ServerOption) pb.ServerAddress {
	t.Helper()
	srv := grpc.NewServer(opts...)
	volume_server_pb.RegisterVolumeServerServer(srv, server)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	pb.InvalidateGrpcConnection(lis.Addr().String())
	return pb.ServerAddress(fmt.Sprintf("127.0.0.1:1.%d", lis.Addr().(*net.TCPAddr).Port))
}

type restoreVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	deleteResult *volume_server_pb.DeleteResult
	deleted      []string
	info         *volume_server_pb.VolumeInfo

	diskLow, canDeleteMark, strictMark bool
	checkErr                           error
	changes                            []string // the marks it was told, one call at a time
}

func (s *restoreVolumeServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{Version: uint32(needle.GetCurrentVersion()), VolumeInfo: s.info}, nil
}

func (s *restoreVolumeServer) VacuumVolumeCheck(context.Context, *volume_server_pb.VacuumVolumeCheckRequest) (*volume_server_pb.VacuumVolumeCheckResponse, error) {
	return &volume_server_pb.VacuumVolumeCheckResponse{DiskSpaceLow: s.diskLow && !s.canDeleteMark && !s.strictMark, CanDeleteMark: s.canDeleteMark}, s.checkErr
}

func (s *restoreVolumeServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{IsReadOnly: s.diskLow || s.canDeleteMark || s.strictMark}, nil
}

func (s *restoreVolumeServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.changes = append(s.changes, "writable")
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func (s *restoreVolumeServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.changes = append(s.changes, fmt.Sprintf("read-only, persist %v, can delete %v", req.Persist, req.CanDelete))
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (s *restoreVolumeServer) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	s.deleted = append(s.deleted, req.FileIds...)
	return &volume_server_pb.BatchDeleteResponse{Results: []*volume_server_pb.DeleteResult{s.deleteResult}}, nil
}

// A chunk that the file has next to a manifest is looked at also when that cannot
// be read. Of one that may be in the manifest it is not known whether the file has it.
func TestFsckListedChunkNextToAnUnreadableManifest(t *testing.T) {
	var out bytes.Buffer
	c := &commandVolumeFsck{tempFolder: t.TempDir(), writer: &out, env: startStubFiler(t, &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/f": {HardLinkId: []byte("link"), Chunks: []*filer_pb.FileChunk{
			{Fid: &filer_pb.FileId{VolumeId: 9, FileKey: 1, Cookie: 1}, Size: 10, IsChunkManifest: true},
			{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 0xb, Cookie: 0xabc}, Size: 10},
		}},
	}})}
	listed := []listedChunk{
		{fid: needle.FileId{VolumeId: 7, Key: 0xb, Cookie: 0xabc}, path: "/f"},
		{fid: needle.FileId{VolumeId: 7, Key: 0xc, Cookie: 0xdef}, path: "/f"},
		{fid: needle.FileId{VolumeId: 7, Key: 0xb, Cookie: 0xabc}, path: "/gone"},
	}
	if err := c.collectListedFileIds(listed, map[string]map[uint32]VInfo{"a": {7: {}}}); err != nil {
		t.Fatal(err)
	}
	var items []string
	if err := c.readFilerFileIdItems(7, func(item *Item) {
		items = append(items, fmt.Sprintf("%x%08x %s %s", item.fileKey, item.cookie, item.path, item.hardLinkId))
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(items, []string{"b00000abc /f link"}) || c.uncheckedChunks.Load() != 1 ||
		!strings.Contains(out.String(), "NOT CHECKED 7,0c00000def /f: its chunk manifest cannot be read") || !strings.Contains(out.String(), "UNREFERENCED 7,0b00000abc /gone\n") {
		t.Fatalf("to check: %q, not checked: %d, output:\n%s", items, c.uncheckedChunks.Load(), out.String())
	}
}

// needleBlobs has records by their offset in the volume.
type needleBlobs struct {
	volume_server_pb.VolumeServerClient
	at map[int64][]byte
}

func (b needleBlobs) ReadNeedleBlob(_ context.Context, req *volume_server_pb.ReadNeedleBlobRequest, _ ...grpc.CallOption) (*volume_server_pb.ReadNeedleBlobResponse, error) {
	if b.at[req.Offset] == nil {
		return nil, io.EOF
	}
	return &volume_server_pb.ReadNeedleBlobResponse{NeedleBlob: b.at[req.Offset]}, nil
}

// An offset of 4 bytes that has wrapped can lead to a needle of the same size.
func TestReadNeedleRecordAtAWrappedOffset(t *testing.T) {
	if types.OffsetSize != 4 {
		t.Skip("offsets do not wrap")
	}
	var size types.Size
	record := func(id types.NeedleId) (blob []byte) {
		n := &needle.Needle{Id: id, Cookie: 0xabc, Data: []byte("some data")}
		n.Checksum = needle.NewCRC(n.Data)
		var err error
		if blob, size, err = needleBlobFromNeedle(n, needle.GetCurrentVersion()); err != nil {
			t.Fatal(err)
		}
		return blob
	}
	const at, wrapped = 8, 8 + int64(types.MaxPossibleVolumeSize)
	for _, c := range []struct {
		name  string
		blobs map[int64][]byte
		want  types.NeedleId
	}{
		{"not wrapped", map[int64][]byte{at: record(0xb), wrapped: record(0xc)}, 0xb},
		{"wrapped", map[int64][]byte{at: record(0xc), wrapped: record(0xb)}, 0xb},
		{"at neither place", map[int64][]byte{at: record(0xc), wrapped: record(0xd)}, 0xc},
		{"a volume that has not wrapped", map[int64][]byte{at: record(0xc)}, 0xc},
	} {
		blob, n, err := readNeedleRecord(context.Background(), needleBlobs{at: c.blobs}, 7, 0xb, types.ToOffset(at), size, needle.GetCurrentVersion())
		if err != nil || n.Id != c.want || !bytes.Equal(blob, record(c.want)) {
			t.Errorf("%s: needle %v, %v, want %s", c.name, n, err, c.want)
		}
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
	if out.String() != want || c.uncheckedChunks.Load() != 1 {
		t.Fatalf("%d not checked, output:\n%swant 1:\n%s", c.uncheckedChunks.Load(), out.String(), want)
	}
}

func TestFsckReadChunkList(t *testing.T) {
	chunks, err := readChunkList(strings.NewReader("# from a report\n\n7,0b00000abc /a dir/f 1\n  8,c1251a39e03d3bb   /g \n"))
	if err != nil {
		t.Fatal(err)
	}
	want := []listedChunk{
		{fid: needle.FileId{VolumeId: 7, Key: 0xb, Cookie: 0xabc}, path: "/a dir/f 1"},
		{fid: needle.FileId{VolumeId: 8, Key: 0xc1251a3, Cookie: 0x9e03d3bb}, path: "/g "},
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
