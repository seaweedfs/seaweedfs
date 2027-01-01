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
	h, err := master.New(master.Config{AuthorityStoreDir: filepath.Join(dir, "authority"), LifecycleStoreDir: filepath.Join(dir, "lifecycle"), Listen: "127.0.0.1:0", Logger: log.New(c.log, "", 0)})
	c.must(err)
	h.Start()
	c.h, c.stores = h, h.Lifecycle()
	_, err = c.stores.Nodes.RegisterNode(lifecycle.NodeRegistration{ServerID: "m2", DataAddr: "10.0.0.2:9201", CtrlAddr: "10.0.0.2:9101",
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
	err := runLifecycleLauncherTick(c.h, flags{launcherKubernetesApply: true, launcherNamespace: c.namespace, launcherImage: "i", launcherMasterAddr: "x:1",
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
			wrong := t.TempDir()
			c.open(wrong)
			c.create("a")
			if !withID {
				c.api.change(liveKey("a-r1"), own("--volume-id=a"))
				c.forgetLayoutID(wrong, "a")
			}
			c.pass("on the wrong directory")
			c.remove("a")
			c.pass("the other a is deleted")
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

// That the plan lacks a volume that has a record is no reason to end it: its
// placement or its node can be missing.
func TestAVolumeThatIsOnlyNotPlannedStays(t *testing.T) {
	for what, take := range map[string]func(*master.LifecycleStores) error{
		"no placement": func(s *master.LifecycleStores) error { return s.Placements.DeletePlacement("a") },
		"no node":      func(s *master.LifecycleStores) error { return s.Nodes.RemoveNode("m2") },
	} {
		t.Run(what, func(t *testing.T) {
			c := newLauncherCluster(t)
			c.open(t.TempDir())
			c.create("a")
			c.pass("a", "make a-r1")
			c.must(take(c.stores))
			c.pass(what)
		})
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
