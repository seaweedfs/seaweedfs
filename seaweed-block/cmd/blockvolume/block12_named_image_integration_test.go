//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// THE PROCESS ROW, against a real filer, by the real
// binaries, with no master process:
//
//	the volume n1 is served, written, detached and PUBLISHED: it is an image;
//	the image at its entries: its delete is refused, a process started on it
//	  is refused and serves nothing, the listing shows it; its record's bytes
//	  do not change;
//	n2 is STARTED FROM THE IMAGE; its process, on an empty disk, serves and
//	  READS THE WHOLE IMAGE;
//	a write into one of the image's chunks and one into a chunk the image
//	  does not have; a cut; a restart: both writes and the image's blocks
//	  read back; the chunks n2 never wrote keep the image's references;
//	its maintenance pass runs; its detach and its delete remove what is under
//	  ITS id and nothing else: every entry under the image's id is byte for
//	  byte what the publish left, and the image reads whole from the store.
func TestBlock12Named_AVolumeStartedFromAnImageThroughTheProcess(t *testing.T) {
	ctx := context.Background()
	p := newNamedProc(t)
	a := p.own()
	const chunkBlocks = 1024 // 4 MiB chunks of 4096-byte blocks
	const blocks = 268435456 / 4096
	filler := func(s string) []byte { return bytes.Repeat([]byte(s), 4096/len(s)) }
	filer, base := p.env.cluster.filerGRPC, p.env.chunkPath // every invocation below is literal, for the CLI's argument guard
	answer := func(out string) map[string]any {
		var m map[string]any
		_ = json.Unmarshal([]byte(strings.TrimSpace(out)), &m)
		return m
	}
	argsFor := func(name, at, root string, extra ...string) []string {
		return append([]string{"--volume-lock-dir-test-only", p.locks, "--named-volume", name, "--at", at,
			"--server-id", "s1", "--replica-id", "r1",
			"--data-addr", a.data, "--ctrl-addr", a.ctrl, "--status-addr", a.status,
			"--durable-root", root, "--durable-impl", "walstore-chunk",
			"--chunk-filer", filer, "--chunk-path", base, "--chunk-control-endpoint",
			"--nvme-listen", a.nvme, "--nvme-subsysnqn", plannedHandoffNQN}, extra...)
	}
	recordOf := func(name string) (chunkstore.VolumeRef, layout.Head) {
		t.Helper()
		ref, h, err := p.cat.OpenNamed(ctx, name)
		if err != nil {
			t.Fatalf("the record of %s: %v", name, err)
		}
		return ref, h
	}
	// tree is every entry under dir in the store, by path: its content, its
	// chunks' file ids and its size.
	tree := func(dir string) map[string]string {
		t.Helper()
		out := map[string]string{}
		var walk func(d string)
		walk = func(d string) {
			after := ""
			for {
				es, err := p.client.ListEntries(ctx, d, "", after, 1000)
				if err != nil {
					t.Fatalf("list %s: %v", d, err)
				}
				for _, e := range es {
					after = e.Name
					if e.IsDirectory {
						walk(path.Join(d, e.Name))
						continue
					}
					var b strings.Builder
					b.Write(e.Content)
					for _, c := range e.Chunks {
						fmt.Fprintf(&b, "|%s:%d", c.FileId, c.Size)
					}
					out[path.Join(d, e.Name)] = b.String()
				}
				if len(es) < 1000 {
					return
				}
			}
		}
		walk(dir)
		return out
	}
	same := func(x, y map[string]string) bool {
		if len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if y[k] != v {
				return false
			}
		}
		return true
	}
	// whole reads the whole device through the guest.
	// whole reads the volume back in commands of 8 blocks (32 KiB): within
	// the transfer limit the target reports (its default MDTS), as a host
	// must; a larger command is refused before the backend.
	whole := func(c *nvmeInitiator) []byte {
		t.Helper()
		out := make([]byte, 0, blocks*4096)
		for lba := uint64(0); lba < blocks; lba += 8 {
			out = append(out, c.read(t, lba, 8*4096)...)
		}
		return out
	}
	// cold reads the record's current image from the store alone.
	cold := func(ref chunkstore.VolumeRef, h layout.Head) ([]byte, map[uint64]layout.Ref) {
		t.Helper()
		st, err := p.cat.Store(ref)
		if err != nil {
			t.Fatal(err)
		}
		rd, err := layout.NewNamedReader(path.Join(p.env.chunkPath, layout.NamedObjectsDir), ref.ID, st.Fetch)
		if err != nil {
			t.Fatal(err)
		}
		refs := map[uint64]layout.Ref{}
		if err := rd.EachRef(ctx, *h.Current, layout.AllShards, func(i uint64, r layout.Ref) bool { refs[i] = r; return true }); err != nil {
			t.Fatalf("a cold read of %s's manifest: %v", ref.Name, err)
		}
		out := make([]byte, blocks*4096)
		for i, r := range refs {
			c, err := rd.ReadRef(ctx, r)
			if err != nil {
				t.Fatalf("a cold read of chunk %d of %s: %v", i, ref.Name, err)
			}
			copy(out[int(i)*chunkBlocks*4096:], c)
		}
		return out, refs
	}

	// THE IMAGE: n1 served, three blocks in three chunks, detached, published.
	b0, b3, b9 := filler("image-chunk-zero"), filler("image-chunk-3333"), filler("image-chunk-nine")
	vol := p.h.start(t, "image-holder", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, vol, a.nvme)
	c.write(t, 11, b0)
	c.write(t, 3*chunkBlocks+5, b3)
	c.write(t, 9*chunkBlocks+1000, b9)
	c.flush(t)
	imageWhole := whole(c)
	c.close()
	token := startIncarnation(t, vol)
	if out, errOut, code := p.env.h.run(t, "ops", "chunk", "detach", "--volume", "n1", "--status-addr", a.status, "--at", token, "--timeout", "120s"); code != 0 {
		t.Fatalf("the detach of n1: exit %d: %s %s", code, out, errOut)
	}
	if code := exited(t, vol, 30*time.Second, "n1's process after its detach"); code != 0 {
		t.Fatalf("n1's process after its detach exited %d; its log ends:\n%s", code, vol.tail(30))
	}
	img, det := recordOf("n1")
	if det.State != layout.StateDetached {
		t.Fatalf("after the detach the record of n1 is %q", det.State)
	}
	detachedAt := fmt.Sprintf("%s,%d", p.id, det.Gen)
	out, errOut, code := p.env.h.run(t, "ops", "chunk", "named-publish", "--chunk-filer", filer, "--chunk-path", base, "--name", "n1", "--at", detachedAt)
	if code != 0 || answer(out)["outcome"] != "PUBLISHED" {
		t.Fatalf("named-publish: exit %d: %s %s", code, out, errOut)
	}
	_, pub := recordOf("n1")
	imageDir := path.Join(p.env.chunkPath, layout.NamedObjectsDir, p.id.String())
	imageRecord, imageTree := p.recordBytes(t), tree(imageDir)
	imageCold, imageRefs := cold(img, pub)
	if !bytes.Equal(imageCold, imageWhole) || len(imageRefs) != 3 || len(imageTree) == 0 {
		t.Fatalf("the published image: a cold read equals the holder's last content %t, %d chunks, %d entries under its id; want equal, 3, some", bytes.Equal(imageCold, imageWhole), len(imageRefs), len(imageTree))
	}
	imageAsLeft := func(what string) {
		t.Helper()
		if !bytes.Equal(p.recordBytes(t), imageRecord) {
			t.Fatalf("%s: the image's record changed", what)
		}
		if !same(tree(imageDir), imageTree) {
			t.Fatalf("%s: an entry under the image's id changed, went or came", what)
		}
	}

	// THE IMAGE AT ITS ENTRIES.
	at := fmt.Sprintf("%s,%d", p.id, pub.Gen)
	if out, errOut, code := p.env.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", filer, "--chunk-path", base, "--name", "n1", "--at", at); code == 0 || !strings.Contains(out+errOut, "published image") {
		t.Fatalf("a delete of the image: exit %d: %s %s; want refused: a published image is not deleted", code, out, errOut)
	}
	onImage := p.h.start(t, "start-on-image", p.h.volume, argsFor("n1", at, filepath.Join(p.h.dir, "root-on-image"))...)
	if code := exited(t, onImage, 60*time.Second, "a process started on the image"); code == 0 {
		t.Fatalf("a process started on the image exited 0; its log ends:\n%s", onImage.tail(30))
	}
	if conn, err := dialNVMeErr(a.nvme, plannedHandoffNQN); err == nil {
		conn.close()
		t.Fatal("a process started on the image served NVMe")
	}
	out, errOut, code = p.env.h.run(t, "ops", "chunk", "named-images", "--chunk-filer", filer, "--chunk-path", base)
	if code != 0 || !strings.Contains(out, `"name":"n1"`) || !strings.Contains(out, p.id.String()) {
		t.Fatalf("named-images: exit %d: %s %s; want the image n1 with its id", code, out, errOut)
	}
	imageAsLeft("after a delete, a process start and a listing on the image")

	// THE START FROM THE IMAGE; its process on an empty disk reads the image.
	out, errOut, code = p.env.h.run(t, "ops", "chunk", "named-start-from", "--chunk-filer", filer, "--chunk-path", base, "--name", "n2", "--image", "n1")
	started := answer(out)
	if code != 0 || started["outcome"] != "CREATED" || started["image_id"] != p.id.String() || started["id"] == p.id.String() {
		t.Fatalf("named-start-from: exit %d: %s %s; want CREATED with a new id and the image's id", code, out, errOut)
	}
	id2 := started["id"].(string)
	root2 := filepath.Join(p.h.dir, "named-root-2")
	if err := os.MkdirAll(root2, 0o700); err != nil {
		t.Fatal(err)
	}
	args2 := argsFor("n2", id2+",1", root2, "--chunk-maintenance-interval", "2s")
	vol2 := p.h.start(t, "started-from-image", p.h.volume, args2...)
	c = p.serve(t, vol2, a.nvme)
	if got := whole(c); !bytes.Equal(got, imageWhole) {
		t.Fatal("the process of the volume started from the image does not read the whole image")
	}
	imageAsLeft("after the started volume's first holder read the whole image")

	// Its own writes, a cut, a restart.
	own0, own5 := filler("n2-over-chunk-0!"), filler("n2-new-chunk-5!!")
	c.write(t, 12, own0)
	c.write(t, 5*chunkBlocks, own5)
	c.flush(t)
	c.close()
	token2 := startIncarnation(t, vol2)
	if out, errOut, code := p.env.h.cutRetryingBusy(t, "ops", "chunk", "cut", "--volume", "n2", "--status-addr", a.status, "--at", token2, "--timeout", "120s"); code != 0 {
		t.Fatalf("the first cut of the started volume: exit %d: %s %s", code, out, errOut)
	}
	want := append([]byte(nil), imageWhole...)
	copy(want[12*4096:], own0)
	copy(want[5*chunkBlocks*4096:], own5)
	w, wh := recordOf("n2")
	wCold, wRefs := cold(w, wh)
	if !bytes.Equal(wCold, want) {
		t.Fatal("a cold read of the started volume after its first cut is not the image's blocks with its two writes")
	}
	for _, i := range []uint64{3, 9} {
		if wRefs[i] != imageRefs[i] || wRefs[i].OwnerID != p.id {
			t.Fatalf("chunk %d, which the started volume never wrote: reference %+v; want the image's exactly, %+v", i, wRefs[i], imageRefs[i])
		}
	}
	for _, i := range []uint64{0, 5} {
		if wRefs[i].OwnerID != w.ID {
			t.Fatalf("chunk %d, which the started volume wrote: owner %s; want its own id %s", i, wRefs[i].OwnerID, w.ID)
		}
	}
	// One maintenance pass of the running holder, after the cut.
	logged := func() int {
		b, _ := os.ReadFile(vol2.log)
		return strings.Count(string(b), "maintenance volume=n2 clean=named")
	}
	passes := logged()
	poll(t, 60*time.Second, "no maintenance pass of the started volume after its cut", func() bool { return logged() > passes })
	imageAsLeft("after the started volume's cut and a maintenance pass")
	vol2.term(t, 60*time.Second)
	again := p.h.start(t, "started-from-image-restart", p.h.volume, argsFor("n2", id2+",1", root2)...)
	c = p.serve(t, again, a.nvme)
	if got := whole(c); !bytes.Equal(got, want) {
		t.Fatal("after a restart the started volume does not read back the image's blocks with its two writes")
	}
	c.close()

	// Its detach and its delete: only what is under its own id.
	token2 = startIncarnation(t, again)
	if out, errOut, code := p.env.h.run(t, "ops", "chunk", "detach", "--volume", "n2", "--status-addr", a.status, "--at", token2, "--timeout", "120s"); code != 0 {
		t.Fatalf("the detach of the started volume: exit %d: %s %s", code, out, errOut)
	}
	if code := exited(t, again, 30*time.Second, "the started volume's process after its detach"); code != 0 {
		t.Fatalf("the started volume's process after its detach exited %d; its log ends:\n%s", code, again.tail(30))
	}
	_, sealed := recordOf("n2")
	sealedAt := fmt.Sprintf("%s,%d", id2, sealed.Gen)
	out, errOut, code = p.env.h.run(t, "ops", "chunk", "named-delete", "--chunk-filer", filer, "--chunk-path", base, "--name", "n2", "--at", sealedAt)
	if code != 0 || answer(out)["outcome"] != "DELETED" {
		t.Fatalf("the delete of the started volume: exit %d: %s %s", code, out, errOut)
	}
	if left := tree(path.Join(p.env.chunkPath, layout.NamedObjectsDir, id2)); len(left) != 0 {
		t.Fatalf("the delete left %d entries under the started volume's id", len(left))
	}
	imageAsLeft("after the started volume's detach and delete")
	if got, _ := cold(img, pub); !bytes.Equal(got, imageWhole) {
		t.Fatal("after the started volume's delete the image does not read whole from the store")
	}
	p.noMaster(t)
	t.Logf("NAMED-IMAGE: n1 published at (%s, %d); n2 (%s) started from it, read the whole image through its process, cut, restarted, was deleted; the image's %d entries and its record are byte for byte what the publish left", p.id, pub.Gen, id2, len(imageTree))
}
