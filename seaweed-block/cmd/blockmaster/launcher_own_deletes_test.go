package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"gopkg.in/yaml.v3"
)

// object is a Deployment as the API has it, or a part of one.
type object = map[string]any

// deployments is a Kubernetes API that keeps the Deployments it is given. It
// gives each a UID and each state of it a version, and honours both as
// preconditions of a delete.
type deployments struct {
	live     map[string]object // by namespace/name
	did      []string
	versions int
	listed   func() // runs once, after the next list
	refuse   bool   // change nothing and answer with an error
	lose     bool   // do what is asked and answer with an error
}

func (a *deployments) put(key string, d object) {
	a.versions++
	d["metadata"].(object)["uid"] = "uid-" + strconv.Itoa(a.versions)
	d["metadata"].(object)["resourceVersion"] = strconv.Itoa(a.versions)
	a.live[key] = d
}

// change puts other containers on a live Deployment, which keeps its UID.
func (a *deployments) change(key string, containers ...any) {
	a.versions++
	a.live[key]["metadata"].(object)["resourceVersion"] = strconv.Itoa(a.versions)
	if containers != nil {
		a.live[key]["spec"].(object)["template"].(object)["spec"].(object)["containers"] = containers
	}
}

func (a *deployments) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	namespace, name, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/apis/apps/v1/namespaces/"), "/deployments")
	key := namespace + name
	if r.Method == http.MethodGet {
		items := []object{}
		for _, key := range slices.Sorted(maps.Keys(a.live)) {
			if strings.HasPrefix(key, namespace+"/") {
				items = append(items, a.live[key])
			}
		}
		_ = json.NewEncoder(w).Encode(object{"items": items})
		if a.listed != nil {
			a.listed()
			a.listed = nil
		}
		return
	}
	body, _ := io.ReadAll(r.Body)
	short := strings.TrimPrefix(name, "/sw-blockvolume-")
	switch {
	case a.refuse:
	case r.Method == http.MethodPatch:
		d := object{}
		if err := yaml.Unmarshal(body, &d); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		a.put(key, d)
		a.did = append(a.did, "make "+short)
	case r.Method == http.MethodDelete:
		var options struct{ Preconditions map[string]any }
		_ = json.Unmarshal(body, &options)
		for field, want := range options.Preconditions {
			if a.live[key] == nil || a.live[key]["metadata"].(object)[field] != want {
				a.did = append(a.did, "conflict "+short)
				http.Error(w, "the "+field+" is another one", http.StatusConflict)
				return
			}
		}
		delete(a.live, key)
		a.did = append(a.did, "delete "+short)
	}
	if a.refuse || a.lose {
		http.Error(w, "no answer", http.StatusInternalServerError)
	}
}

// launcherCluster is one cluster; open starts a blockmaster in it on a directory.
type launcherCluster struct {
	t         *testing.T
	api       *deployments
	h         *master.Host
	stores    *master.LifecycleStores
	log       *bytes.Buffer // of the blockmaster that runs
	namespace string        // of the launcher
	ownerRef  bool          // the manifests name the PVC
}

func newLauncherCluster(t *testing.T) *launcherCluster {
	c := &launcherCluster{t: t, namespace: "ns", api: &deployments{live: map[string]object{}}}
	server := httptest.NewServer(c.api)
	newDeploymentClient = func() (*launcher.KubernetesDeploymentClient, error) {
		return launcher.NewKubernetesDeploymentClient(launcher.KubernetesDeploymentClientConfig{BaseURL: server.URL}), nil
	}
	t.Cleanup(func() {
		c.close()
		newDeploymentClient = launcher.NewInClusterDeploymentClient
		server.Close()
	})
	return c
}

func (c *launcherCluster) must(err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatal(err)
	}
}

func (c *launcherCluster) close() {
	if c.h != nil {
		_ = c.h.Close(context.Background())
		c.h = nil
	}
}

// open ends the blockmaster that runs and starts one on dir.
func (c *launcherCluster) open(dir string) {
	c.t.Helper()
	c.close()
	c.log = &bytes.Buffer{}
	h := loopbackMaster(c.t, master.Config{AuthorityStoreDir: filepath.Join(dir, "authority"), LifecycleStoreDir: filepath.Join(dir, "lifecycle"), Logger: log.New(c.log, "", 0)})
	c.h, c.stores = h, h.Lifecycle()
	_, err := c.stores.Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "m2", DataAddr: "10.0.0.2:9201", CtrlAddr: "10.0.0.2:9101",
		Pools: []lifecycle.StoragePool{{PoolID: "default", TotalBytes: 1 << 40, FreeBytes: 1 << 40, BlockSize: 4096}}})
	c.must(err)
}

// older returns a copy of dir, made while no blockmaster runs on it.
func (c *launcherCluster) older(dir string) string {
	c.t.Helper()
	c.close()
	to := c.t.TempDir()
	c.must(os.CopyFS(to, os.DirFS(dir)))
	return to
}

// forgetLayoutID makes the record of volume in dir one from before there were
// layout ids, and starts a blockmaster on dir.
func (c *launcherCluster) forgetLayoutID(dir, volume string) {
	c.t.Helper()
	c.close()
	file := filepath.Join(dir, "lifecycle", "volumes", volume+".json")
	raw, err := os.ReadFile(file)
	c.must(err)
	old := regexp.MustCompile(`(?m)^.*"layout_id".*\n`).ReplaceAll(raw, nil)
	if c.must(os.WriteFile(file, old, 0o600)); len(old) == len(raw) {
		c.t.Fatalf("the record has no layout id to forget: %s", raw)
	}
	c.open(dir)
}

func (c *launcherCluster) place(volume string, slot lifecycle.PlacementCandidate) {
	c.t.Helper()
	slot.VolumeID, slot.ServerID, slot.PoolID = volume, "m2", "default"
	_, err := c.stores.Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: volume, DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{slot}})
	c.must(err)
}

func (c *launcherCluster) create(volumes ...string) {
	c.t.Helper()
	for _, v := range volumes {
		_, err := c.stores.Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: v, SizeBytes: 1 << 20, ReplicationFactor: 1})
		c.must(err)
		c.place(v, lifecycle.PlacementCandidate{Source: lifecycle.PlacementSourceBlankPool})
	}
}

func (c *launcherCluster) remove(volumes ...string) {
	c.t.Helper()
	for _, v := range volumes {
		c.must(c.stores.Placements.DeletePlacement(v))
		c.must(c.stores.Volumes.DeleteVolume(v))
	}
}

// operatorDeletes takes a replica of a volume away from outside.
func (c *launcherCluster) operatorDeletes(replica string) { delete(c.api.live, liveKey(replica)) }

func liveKey(replica string) string { return "ns/sw-blockvolume-" + replica }

// tryPass runs one launcher pass and returns what it did to the Deployments.
func (c *launcherCluster) tryPass() ([]string, error) {
	c.api.did = nil
	err := runLifecycleLauncherTick(c.h, flags{launcherKubernetesApply: true, launcherNamespace: c.namespace, launcherPVCOwnerRef: c.ownerRef, launcherImage: "i", launcherMasterAddr: "x:1",
		launcherDurableRoot: "/var/lib/sw-block", launcherDurableImpl: "walstore", launcherReplicationAck: "best-effort", launcherISCSIPortBase: 3260})
	slices.Sort(c.api.did)
	return c.api.did, err
}

func (c *launcherCluster) pass(when string, want ...string) {
	c.t.Helper()
	if did, err := c.tryPass(); err != nil || !slices.Equal(did, want) {
		c.t.Fatalf("%s: the pass did %q, err %v, want %q", when, did, err, want)
	}
}

// logs checks how many lines of the blockmaster that runs have text in them.
func (c *launcherCluster) logs(text string, want int) {
	c.t.Helper()
	if got := strings.Count(c.log.String(), text); got != want {
		c.t.Fatalf("%q is %d times in the log, want %d: %s", text, got, want, c.log)
	}
}

func (c *launcherCluster) layoutID(volume string) string {
	r, _ := c.stores.Volumes.GetVolume(volume)
	return r.Spec.LayoutID
}

// own is the container of a volume, as each release has written it.
func own(args ...string) object {
	return object{"name": "blockvolume", "command": []string{"/usr/local/bin/blockvolume"}, "args": args}
}

const otherID = "--layout-id=1234567890abcdef1234567890abcdef"

// Blockmaster runs on a directory that has another volume of the same name. When
// that one is deleted, the one that runs stays. Volumes from before there were
// layout ids have none: then nothing shows that they are two.
func TestTheVolumeOfAWrongDirectoryIsNotTheOneThatRuns(t *testing.T) {
	for what, withID := range map[string]bool{"with layout ids": true, "without": false} {
		t.Run(what, func(t *testing.T) {
			c := newLauncherCluster(t)
			c.open(t.TempDir())
			c.create("a")
			c.pass("a", "make a-r1")
			ran, wrong := c.layoutID("a"), t.TempDir()
			c.open(wrong)
			c.create("a")
			if !withID {
				c.api.change(liveKey("a-r1"), own("--volume-id=a"))
				c.forgetLayoutID(wrong, "a")
			}
			c.pass("on the wrong directory")
			id := c.layoutID("a")
			c.remove("a")
			c.pass("the other a is deleted")
			c.logs("volume=\"a\" has replicas in Kubernetes and no record here", 1)
			if withID {
				c.logs("its layout id is "+id+", that of the replica "+ran+":", 1)
			}
		})
	}
}

// An older copy knows each volume by name, but has the place that one of them
// has left since. What runs is the later place: it stays, also after a second
// start.
func TestAnOlderCopyThatKnowsEveryNameKeepsAMovedReplica(t *testing.T) {
	c := newLauncherCluster(t)
	dir := t.TempDir()
	c.open(dir)
	c.create("a", "b")
	c.pass("a and b", "make a-r1", "make b-r1")
	older := c.older(dir)
	c.open(dir)
	c.place("a", lifecycle.PlacementCandidate{ReplicaID: "r2", Source: lifecycle.PlacementSourceExistingReplica, DataAddr: "10.0.0.2:3270", CtrlAddr: "10.0.0.2:3271"})
	c.operatorDeletes("a-r1")
	c.pass("a has moved", "make a-r2")
	for range 2 {
		c.open(older)
		c.pass("on the older copy")
		c.pass("once more")
		c.logs("volume=\"a\" has the replica sw-blockvolume-a-r2 in Kubernetes, and here is no such place for the volume", 1)
		c.logs("look first where the volume runs now", 1)
		c.logs("kubectl -n ns delete deployment sw-blockvolume-a-r2", 1)
	}
}

// After a start on an empty directory a volume is made under the name of one
// that runs. It is another one: nothing starts beside the one that runs, and
// deleting the new one does not end it.
func TestAVolumeMadeAgainAfterAnEmptyStartIsNotTheOneThatRuns(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a")
	c.pass("a", "make a-r1")
	c.open(t.TempDir())
	c.create("a", "w")
	c.pass("a is made again, and w")
	c.remove("a")
	c.pass("the new a is deleted")
	c.operatorDeletes("a-r1")
	c.pass("the old a is gone", "make w-r1")
}

// What stays is logged once, and no longer remembered when it is gone: if it
// comes back, that is news. In turn a volume without a record, and one that has
// the name of another.
func TestADeploymentThatComesBackIsLoggedAgain(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a", "b")
	c.pass("a and b", "make a-r1", "make b-r1")
	ran := maps.Clone(c.api.live)
	ran[liveKey("b-r2")] = maps.Clone(ran[liveKey("b-r1")]) // two replicas, one line
	c.open(t.TempDir())
	c.create("a")
	for times := 1; times < 4; times++ {
		for key, d := range ran {
			c.api.put(key, d)
		}
		c.pass("both are there")
		c.pass("still")
		c.logs("volume=\"a\" has the replica sw-blockvolume-a-r1 in Kubernetes", times)
		c.logs("volume=\"b\" has replicas in Kubernetes and no record here", times)
		c.operatorDeletes("b-r1")
		c.operatorDeletes("b-r2")
		c.pass("b is gone")
		c.operatorDeletes("a-r1")
		c.pass("a is gone too", "make a-r1")
	}
}

// Between the list and the delete a Deployment is replaced by one of its name,
// or it changes and keeps its UID. Then it stays in this pass, and the next one
// looks at it again. Nothing starts before it is gone.
func TestADeploymentThatChangesBeforeItsDeleteStays(t *testing.T) {
	for what, change := range map[string]func(*deployments){
		"replaced":                      func(a *deployments) { a.put(liveKey("a-r1"), maps.Clone(a.live[liveKey("a-r1")])) },
		"its status":                    func(a *deployments) { a.change(liveKey("a-r1")) },
		"it runs another volume by now": func(a *deployments) { a.change(liveKey("a-r1"), own("--volume-id=a", otherID)) },
	} {
		t.Run(what, func(t *testing.T) {
			c := newLauncherCluster(t)
			c.open(t.TempDir())
			c.create("a", "b")
			c.pass("a and b", "make a-r1", "make b-r1")
			c.remove("a", "b")
			c.create("w")
			c.api.listed = func() { change(c.api) }
			c.pass("a changes", "conflict a-r1", "delete b-r1")
			if what == "it runs another volume by now" {
				c.pass("another volume runs")
				return
			}
			c.pass("the next pass", "delete a-r1")
			c.pass("a is gone", "make w-r1")
		})
	}
}

// A volume without a placement is not planned: its replica stays.
func TestAVolumeThatIsOnlyNotPlannedStays(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a")
	c.pass("a", "make a-r1")
	c.must(c.stores.Placements.DeletePlacement("a"))
	c.pass("no placement")
	c.logs("If the volume is just being deleted, the replica can go by itself", 1)
}

// The server of volume a leaves, so a has no plan. Its replica stays. Another
// volume starts if that replica is the one of the placement, which has its ports.
// If not, nobody knows what it listens on, and nothing starts.
func TestAVolumeWhoseServerLeftKeepsNoOtherFromStarting(t *testing.T) {
	placed := func(change func(*lifecycle.PlacementCandidate)) func(*launcherCluster) {
		return func(c *launcherCluster) {
			slot := lifecycle.PlacementCandidate{Source: lifecycle.PlacementSourceExistingReplica, ReplicaID: "r1",
				DataAddr: "10.0.0.2:9201", CtrlAddr: "10.0.0.2:9101", ISCSIListenPort: 3260, NVMeListenPort: 4420}
			change(&slot)
			c.place("a", slot)
		}
	}
	for what, tt := range map[string]struct {
		change func(*launcherCluster)
		starts []string
		logged int
	}{
		"as the launcher placed it": {func(*launcherCluster) {}, []string{"make b-r1"}, 0},
		"as placed":                 {placed(func(*lifecycle.PlacementCandidate) {}), []string{"make b-r1"}, 0},
		"another layout id":         {func(c *launcherCluster) { c.api.change(liveKey("a-r1"), own("--volume-id=a", otherID)) }, nil, 1},
		"another replica":           {placed(func(s *lifecycle.PlacementCandidate) { s.ReplicaID = "r2" }), nil, 1},
		"no data address":           {placed(func(s *lifecycle.PlacementCandidate) { s.DataAddr = "" }), nil, 1},
		"no control address":        {placed(func(s *lifecycle.PlacementCandidate) { s.CtrlAddr = "" }), nil, 1},
		"no iSCSI port":             {placed(func(s *lifecycle.PlacementCandidate) { s.ISCSIListenPort = 0 }), nil, 1},
		"no NVMe port":              {placed(func(s *lifecycle.PlacementCandidate) { s.NVMeListenPort = 0 }), nil, 1},
	} {
		t.Run(what, func(t *testing.T) {
			c := newLauncherCluster(t)
			c.open(t.TempDir())
			c.create("a")
			c.pass("a", "make a-r1")
			tt.change(c)
			_, err := c.stores.Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "m3", DataAddr: "10.0.0.3:9201", CtrlAddr: "10.0.0.3:9101",
				Pools: []lifecycle.StoragePool{{PoolID: "default", TotalBytes: 1 << 40, FreeBytes: 1 << 40, BlockSize: 4096}}})
			c.must(err)
			c.must(c.stores.Nodes.RemoveNode("m2"))
			_, err = c.stores.Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "b", SizeBytes: 1 << 20, ReplicationFactor: 1})
			c.must(err)
			_, err = c.stores.Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "b", DesiredRF: 1, Candidates: []lifecycle.PlacementCandidate{
				{VolumeID: "b", ServerID: "m3", PoolID: "default", Source: lifecycle.PlacementSourceBlankPool}}})
			c.must(err)
			for _, want := range [][]string{tt.starts, nil} {
				did, err := c.tryPass()
				if !slices.Equal(did, want) || err == nil || !strings.Contains(err.Error(), `volume a: `) || !strings.Contains(err.Error(), `"m2" has no node inventory`) {
					t.Fatalf("the pass did %q, err %v, want %q and the reason for a", did, err, want)
				}
			}
			if c.api.live[liveKey("a-r1")] == nil {
				t.Error("the replica of a is gone")
			}
			c.logs("the launcher starts no replica of any volume", tt.logged)
		})
	}
}

// Volume a has a plan, and from now on no manifest, as it has no PVC to name. It
// runs on. The one that Kubernetes refuses does not hide that.
func TestARunningVolumeWithoutAManifestKeepsNoOtherFromStarting(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a")
	c.pass("a", "make a-r1")
	_, err := c.stores.Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "b", SizeBytes: 1 << 20, ReplicationFactor: 1, PVCName: "b", PVCNamespace: "ns", PVCUID: "u"})
	c.must(err)
	c.place("b", lifecycle.PlacementCandidate{Source: lifecycle.PlacementSourceBlankPool})
	c.ownerRef, c.api.refuse = true, true
	if _, err := c.tryPass(); err == nil || !strings.Contains(err.Error(), "apply sw-blockvolume-b-r1") || !strings.Contains(err.Error(), "volume a: launcher: pvc owner reference") {
		t.Fatalf("err %v, want the refusal for b and the reason for a", err)
	}
	c.api.refuse = false
	if did, err := c.tryPass(); !slices.Equal(did, []string{"make b-r1"}) || err == nil || c.api.live[liveKey("a-r1")] == nil {
		t.Fatalf("the pass did %q, err %v, want b started, a kept and named", did, err)
	}
}

// A reservation names a volume and no layout id, and an admitted one can be
// taken back. The replica goes when the record is removed.
func TestAReservedDeletionWaitsForTheRecordToGo(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a")
	c.pass("a", "make a-r1")
	_, err := c.stores.Deletions.Admit("a", "token")
	c.must(err)
	c.pass("the deletion is admitted")
	_, err = c.stores.Deletions.Commit("a", "token")
	c.must(err)
	c.pass("the deletion is committed")
	c.remove("a")
	c.pass("the record is gone", "delete a-r1")
}

// The price: blockmaster ends between the deletion of a volume and the next
// pass. The next start cannot tell this from records that lack the volume, so
// somebody has to delete the replica.
func TestAVolumeDeletedJustBeforeARestartStays(t *testing.T) {
	c := newLauncherCluster(t)
	dir := t.TempDir()
	c.open(dir)
	c.create("a")
	c.pass("a", "make a-r1")
	c.remove("a")
	c.open(dir)
	c.create("w")
	c.pass("after the restart")
	c.remove("a")
	c.pass("the deletion is asked again")
	c.logs("volume=\"a\" has replicas in Kubernetes and no record here", 1)
	c.operatorDeletes("a-r1")
	c.pass("a is gone", "make w-r1")
}

// The delete fails, or only its answer is lost: the next pass deletes again or
// sees that it is gone.
func TestADeletionThatFailsIsTriedAgain(t *testing.T) {
	for _, lost := range []bool{false, true} {
		c := newLauncherCluster(t)
		c.open(t.TempDir())
		c.create("a")
		c.pass("a", "make a-r1")
		c.remove("a")
		c.api.lose, c.api.refuse = lost, !lost
		if did, err := c.tryPass(); err == nil {
			t.Fatalf("answer lost=%t: the pass did %q and has no error", lost, did)
		}
		c.api.lose, c.api.refuse = false, false
		if !lost {
			c.pass("the delete again", "delete a-r1")
		}
		c.pass("a is gone")
	}
}

// A volume is deleted while a pass that has planned it still runs. Its replica
// starts in that pass and goes in the next. Then nothing of it is remembered.
func TestAVolumeDeletedDuringAPassGoesInTheNext(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a")
	a := lifecycle.VolumeIdentity{VolumeID: "a", LayoutID: c.layoutID("a")}
	c.api.listed = func() { c.remove("a") }
	c.pass("a is deleted after the plan", "make a-r1")
	c.pass("the next pass", "delete a-r1")
	c.pass("a is gone")
	if c.stores.Volumes.WasDeleted(a) {
		t.Fatal("a volume that is gone is still remembered")
	}
}

// A volume from before there were layout ids is as planned, and nothing waits
// for it. A replica whose args name another volume than its labels is not.
func TestADeploymentIsPlannedIfItsArgsAre(t *testing.T) {
	c := newLauncherCluster(t)
	dir := t.TempDir()
	c.open(dir)
	c.create("a", "b")
	c.pass("a and b", "make a-r1", "make b-r1")
	c.api.change(liveKey("a-r1"), own("--volume-id=a"))
	c.forgetLayoutID(dir, "a")
	c.create("w")
	c.pass("a has no layout id", "make w-r1")
	c.api.change(liveKey("b-r1"), own("--volume-id=c", "--layout-id="+c.layoutID("b")))
	c.create("x")
	c.pass("b runs c")
	c.remove("b")
	c.pass("b is deleted and c runs")
}

// Without a lifecycle store there are no records: nothing starts and nothing ends.
func TestALauncherWithoutALifecycleStoreDoesNothing(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a")
	c.pass("a", "make a-r1")
	c.close()
	c.h = loopbackMaster(t, master.Config{AuthorityStoreDir: t.TempDir()})
	c.pass("no lifecycle store")
}

// The launcher lists one namespace, its own, also if none is given. A manifest
// of another one ends the pass: what runs there was not listed.
func TestALauncherHasOneNamespace(t *testing.T) {
	c := newLauncherCluster(t)
	c.open(t.TempDir())
	c.create("a")
	c.pass("a", "make a-r1")
	c.remove("a")
	client, err := newDeploymentClient()
	c.must(err)
	c.api.did = nil
	for _, namespace := range []string{"apps", "\"\""} {
		manifest := launcher.RenderedManifest{Name: "w", YAML: []byte("kind: Deployment\nmetadata:\n  name: w\n  namespace: " + namespace)}
		if _, err := launcherWork(c.h, client, "ns", []launcher.RenderedManifest{manifest}, nil); err == nil || len(c.api.did) != 0 {
			t.Fatalf("namespace %s: did %q, err %v, want an error and nothing done", namespace, c.api.did, err)
		}
	}
	c.pass("a good plan", "delete a-r1")
	c.namespace = ""
	c.create("b")
	c.pass("no namespace given", "make b-r1")
	if c.api.live["kube-system/sw-blockvolume-b-r1"] == nil {
		t.Fatalf("live: %v, want b in kube-system", c.api.live)
	}
	c.remove("b")
	c.pass("nothing is planned", "delete b-r1")
}
