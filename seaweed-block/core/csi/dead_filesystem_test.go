package csi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// deadFilesystemMountinfo has one volume per line pair: its staging mount and
// the mount of its pod, whose UID is uid-<name>.
func deadFilesystemMountinfo(staging, pod string, volumes ...[4]string) string {
	out := "22 1 259:1 / / rw,noatime shared:1 - xfs /dev/root rw,attr2\n"
	for _, v := range volumes {
		name, device, mountOptions, filesystem := v[0], v[1], v[2], v[3]
		out += "100 22 " + device + " / " + staging + name + "/globalmount " + mountOptions + " shared:50 - " + filesystem + "\n"
		out += "101 22 " + device + " / " + pod + "uid-" + name + "/volumes/kubernetes.io~csi/pv-" + name + "/mount " + mountOptions + " shared:50 - " + filesystem + "\n"
	}
	return out
}

const (
	testStagingDir = "/var/lib/kubelet/plugins/kubernetes.io/csi/" + DriverName + "/"
	testPodsDir    = "/var/lib/kubelet/pods/"
)

// Which mounts are of a filesystem that stopped: an XFS whose root answers
// EIO, an ext4 that the kernel made read-only. Not one that was asked to be
// read-only, one that answers, or that of another driver.
func TestPodsOnDeadFilesystems(t *testing.T) {
	info := deadFilesystemMountinfo(testStagingDir, testPodsDir,
		[4]string{"xfs", "8:0", "rw,relatime", "xfs /dev/sda rw,attr2"},
		[4]string{"xfs-down", "8:16", "rw,relatime", "xfs /dev/sdb rw,attr2"},
		[4]string{"ext4", "8:32", "rw,relatime", "ext4 /dev/sdc rw,stripe=8"},
		[4]string{"ext4-ro", "8:48", "rw,relatime", "ext4 /dev/sdd ro,stripe=8"},
		[4]string{"ext4-emergency", "8:64", "rw,relatime", "ext4 /dev/sde rw,emergency_ro"},
		[4]string{"ext4-shutdown", "8:80", "rw,relatime", "ext4 /dev/sdf rw,shutdown"},
		[4]string{"asked-ro", "8:96", "ro,relatime", "ext4 /dev/sdg ro"},
		[4]string{"absent", "8:112", "rw,relatime", "ext4 /dev/sdh rw"},
		[4]string{"ext4-aborted", "8:128", "rw,relatime", "ext4 /dev/sdi rw"},
		[4]string{"xfs-disk", "8:144", "rw,relatime", "xfs /dev/sdi rw"},
	) + deadFilesystemMountinfo("/var/lib/kubelet/plugins/kubernetes.io/csi/other.example.com/", testPodsDir,
		[4]string{"other", "9:0", "rw", "ext4 /dev/x ro"}) + "short line\n"
	dead, got := podsOnDeadFilesystems(info, func(path string) error {
		switch {
		case strings.Contains(path, "/xfs-down/"):
			return &os.PathError{Op: "lstat", Path: path, Err: syscall.EIO}
		case strings.Contains(path, "/absent/"):
			return &os.PathError{Op: "lstat", Path: path, Err: syscall.ENOENT}
		}
		return nil
	}, func(device, filesystem string) string {
		if device == "8:128" && filesystem == "ext4" || device == "8:144" && filesystem == "xfs" {
			return "says the disk"
		}
		return ""
	})
	want := []string{"uid-ext4-aborted", "uid-ext4-emergency", "uid-ext4-ro", "uid-ext4-shutdown", "uid-xfs-disk", "uid-xfs-down"}
	if uids := slices.Sorted(maps.Keys(got)); !slices.Equal(uids, want) {
		t.Fatalf("pods %v, want %v", uids, want)
	}
	if v := testStagingDir + "xfs-down/globalmount"; got["uid-xfs-down"] != v || dead[v] == "" || len(dead) != len(want) {
		t.Fatalf("dead %v, pods on them %v", dead, got)
	}
}

// An ext4 whose mount says nothing has stopped when its count of errors grew
// since it was first seen and the last one is a write that it refused. The
// superblock keeps the errors of earlier mounts: those do not count.
func TestExt4RefusesWritesSinceItsJournalAborted(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fs/ext4")
	set := func(disk, count, function, code string) {
		t.Helper()
		for name, v := range map[string]string{"errors_count": count, "last_error_func": function, "last_error_errcode": code} {
			if err := os.MkdirAll(filepath.Join(dir, disk), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, disk, name), []byte(v+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	sys := filepath.Dir(filepath.Dir(dir))
	if err := os.MkdirAll(filepath.Join(sys, "dev/block"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../../devices/pci/block/sdb", filepath.Join(sys, "dev/block/8:16")); err != nil {
		t.Fatal(err)
	}
	e := &ext4Errors{sysfs: sys}
	expect := func(want bool, when string) {
		t.Helper()
		if got := e.stopped("8:16", "ext4"); (got != "") != want {
			t.Fatalf("%s: %q, want that it stopped: %v", when, got, want)
		}
		if got := e.stopped("8:16", "xfs"); got != "" {
			t.Fatalf("%s: an xfs there: %q", when, got)
		}
	}
	expect(false, "not in sysfs")
	set("sdb", "3", "ext4_journal_check_start", "2")
	expect(false, "errors of an earlier mount")
	expect(false, "errors of an earlier mount, seen again")
	set("sdb", "4", "ext4_lookup", "5")
	expect(false, "another error, with which it goes on")
	set("sdb", "5", "ext4_journal_check_start", "2")
	expect(true, "a write refused")
	set("sdb", "6", "__ext4_new_inode", "8")
	expect(true, "a write refused further up")
	expect(true, "no more writes since")

	// The next mount has another directory, and the count that the disk keeps.
	if err := os.Rename(filepath.Join(dir, "sdb"), filepath.Join(dir, "old")); err != nil {
		t.Fatal(err)
	}
	set("sdb", "7", "ext4_journal_check_start", "2")
	expect(false, "mounted again")
	set("sdb", "8", "ext4_journal_check_start", "2")
	expect(true, "a write refused after it was mounted again")

	// The kernel took the disk away. Without sysfs nothing is known.
	if err := os.Remove(filepath.Join(sys, "dev/block/8:16")); err != nil {
		t.Fatal(err)
	}
	for _, filesystem := range []string{"ext4", "xfs"} {
		if got := e.stopped("8:16", filesystem); got != "its disk is gone" {
			t.Errorf("%s on a disk that is gone: %q", filesystem, got)
		}
		if got := e.stopped("8:16", "btrfs"); got != "" {
			t.Errorf("btrfs, whose number is not a disk's: %q", got)
		}
		if got := (&ext4Errors{sysfs: t.TempDir()}).stopped("8:16", filesystem); got != "" {
			t.Errorf("%s without sysfs: %q", filesystem, got)
		}
	}
}

// kubernetesPods answers as the API does, with the pods that it has.
type kubernetesPods struct {
	items    string
	requests []string
	fail     int // status of a delete; 0: 200
}

func (k *kubernetesPods) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	line := r.Method + " " + r.URL.Path
	if r.Method == http.MethodGet {
		line += "?" + r.URL.Query().Get("fieldSelector")
	} else {
		var o struct {
			Preconditions struct{ UID string }
		}
		_ = json.Unmarshal(body, &o)
		line += " " + o.Preconditions.UID
	}
	k.requests = append(k.requests, line+" "+r.Header.Get("Authorization"))
	if r.Method == http.MethodGet {
		_, _ = io.WriteString(w, `{"items":[`+k.items+`]}`)
	} else if k.fail != 0 {
		http.Error(w, "no", k.fail)
	}
}

// Only the pods of this node that have such a mount, that are not ending and
// that a controller replaces are deleted, by UID. Another is named once.
func TestDeadFilesystemPodsAreDeletedWhenAControllerReplacesThem(t *testing.T) {
	pod := func(name, more string) string {
		policy := "Always"
		if strings.Contains(name, "-runs-once") {
			policy = "Never"
		}
		return `{"metadata":{"name":"` + name + `","namespace":"db","uid":"uid-` + name + `"` + more + `},"spec":{"restartPolicy":"` + policy + `"}}`
	}
	owned := `,"ownerReferences":[{"kind":"StatefulSet","controller":true}]`
	k := &kubernetesPods{items: strings.Join([]string{
		pod("healthy", owned), pod("dead", owned), pod("dead-ending", owned+`,"deletionTimestamp":"2026-01-01T00:00:00Z"`),
		pod("dead-bare", ""), pod("dead-owned-not-controlled", `,"ownerReferences":[{"kind":"Thing"}]`),
		pod("dead-static", `,"ownerReferences":[{"kind":"Node","controller":true}]`),
		pod("dead-job-runs-once", `,"ownerReferences":[{"kind":"Job","controller":true}]`),
		pod("dead-step-runs-once", `,"ownerReferences":[{"kind":"Workflow","controller":true}]`),
	}, ",")}
	srv := httptest.NewServer(k)
	defer srv.Close()
	token := "one"
	pods := &InClusterNodePods{client: srv.Client(), host: srv.URL, node: "node-a", token: func() (string, error) { return token, nil }}
	info := filepath.Join(t.TempDir(), "mountinfo")
	write := func(state string, names ...string) {
		t.Helper()
		var v [][4]string
		for _, n := range names {
			v = append(v, [4]string{n, "8:" + n, "rw", "ext4 /dev/" + n + " " + state})
		}
		v = append(v, [4]string{"healthy", "8:healthy", "rw", "ext4 /dev/healthy rw"})
		if err := os.WriteFile(info, []byte(deadFilesystemMountinfo(testStagingDir, testPodsDir, v...)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	buf := &strings.Builder{}
	d := &DeadFilesystemPods{Pods: pods, Logger: log.New(buf, "", 0), mountinfo: info, lstat: func(string) error { return nil }, ext4: ext4Errors{sysfs: t.TempDir()}}
	now := time.Unix(1, 0)
	look := func() error { k.requests = nil; now = now.Add(time.Hour); return d.look(context.Background(), now) }

	write("rw", "dead", "dead-bare")
	if err := look(); err != nil || len(k.requests) != 0 {
		t.Fatalf("with no dead filesystem: %v, requests %v", err, k.requests)
	}
	write("ro", "dead", "dead-ending", "dead-bare", "dead-owned-not-controlled", "dead-static", "dead-job-runs-once", "dead-step-runs-once")
	token = "two" // kubelet renewed it
	if err := look(); err != nil {
		t.Fatal(err)
	}
	want := []string{"GET /api/v1/pods?spec.nodeName=node-a Bearer two", "DELETE /api/v1/namespaces/db/pods/dead uid-dead Bearer two"}
	if !slices.Equal(k.requests, want) {
		t.Fatalf("requests %q, want %q", k.requests, want)
	}
	if err := look(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(buf.String(), "pod db/dead-bare: "); got != 1 {
		t.Errorf("a pod that nothing replaces is named %d times, want once:\n%s", got, buf.String())
	}
	if got := strings.Count(buf.String(), "deleted pod db/dead: "); got != 2 {
		t.Errorf("deletions logged %d times, want 2:\n%s", got, buf.String())
	}
	for status, ok := range map[int]bool{http.StatusNotFound: true, http.StatusConflict: true, http.StatusForbidden: false} {
		k.fail = status
		if err := look(); (err == nil) != ok {
			t.Errorf("a delete that answers %d: %v", status, err)
		}
	}
	k.fail = 0
	pods.token = func() (string, error) { return "", errors.New("no token") }
	if err := look(); err == nil {
		t.Error("no error without a token")
	}
}

// A new pod that is on the node before the last one is gone gets the same dead
// mount. It is deleted too, after a pause that doubles up to five minutes, and
// the log says what to do. So it is when each new mount works for a moment: the
// count is the volume's, and ends when it was not seen dead for ten minutes.
func TestPodsThatGetTheSameDeadMountAreDeletedEverMoreRarely(t *testing.T) {
	info := filepath.Join(t.TempDir(), "mountinfo")
	device := "8:16"
	write := func(state, pod string, more ...string) {
		t.Helper()
		out := "100 22 " + device + " / " + testStagingDir + "v/globalmount rw - ext4 /dev/sdb " + state + "\n"
		for _, name := range append(more, pod) {
			out += "101 22 " + device + " / " + testPodsDir + name + "/volumes/kubernetes.io~csi/pv/mount rw - ext4 /dev/sdb " + state + "\n"
		}
		if err := os.WriteFile(info, []byte(out), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pods := &fakeNodePods{}
	buf := &strings.Builder{}
	d := &DeadFilesystemPods{Pods: pods, Logger: log.New(buf, "", 0), Interval: 10 * time.Second, mountinfo: info, lstat: func(string) error { return nil }, ext4: ext4Errors{sysfs: t.TempDir()}}
	var now time.Time
	run := func(seconds int) (at []int) {
		t.Helper()
		for s := 0; s < seconds; s += 10 {
			n := len(pods.deleted)
			if err := d.look(context.Background(), now.Add(time.Duration(s)*time.Second)); err != nil {
				t.Fatal(err)
			}
			if len(pods.deleted) > n {
				at = append(at, s)
			}
		}
		now = now.Add(time.Duration(seconds) * time.Second)
		return at
	}
	write("ro", "a")
	if got, want := run(1300), []int{0, 10, 30, 70, 150, 310, 610, 910, 1210}; !slices.Equal(got, want) {
		t.Fatalf("deleted at %v s, want %v", got, want)
	}
	if got := strings.Count(buf.String(), "scale what owns it to 0 and back"); got != 7 {
		t.Errorf("the log says %d times what to do, want from the third deletion on, 7:\n%s", got, buf.String())
	}
	// Between two pods only the staging mount is there: the count stays.
	if err := os.WriteFile(info, []byte("100 22 8:16 / "+testStagingDir+"v/globalmount rw - ext4 /dev/sdb ro\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run(10)
	write("ro", "b")
	if got := run(100); len(got) != 0 {
		t.Errorf("deleted at %v s although the pause is not over", got)
	}
	write("rw", "b")
	run(590)
	write("ro", "b")
	if got := run(20); !slices.Equal(got, []int{0}) {
		t.Errorf("after 590 s with a mount that worked: deleted at %v s, want 0: the next pause is 5 minutes", got)
	}
	write("rw", "b")
	run(600)
	write("ro", "b", "a")
	pods.deleted = nil
	if got := run(20); !slices.Equal(got, []int{0, 10}) {
		t.Errorf("after ten minutes with a mount that worked: deleted at %v s, want 0 and 10", got)
	}
	if want := []string{"a", "b", "a", "b"}; !slices.Equal(pods.deleted, want) {
		t.Errorf("two pods on one mount: deleted %v, want %v", pods.deleted, want)
	}

	// Each new pod gets a new mount, which works for one look.
	d.deleted, pods.deleted = nil, nil
	var got []int
	for s := 0; s < 1300; s += 10 {
		write("ro", "a")
		if n := len(pods.deleted); n > 0 && len(got) < n {
			got = append(got, s-10)
			device = "8:" + strconv.Itoa(16*(n+1))
			write("rw", "a")
		}
		run(10)
	}
	if want := []int{0, 20, 40, 80, 160, 320, 620, 920, 1220}; !slices.Equal(got, want) {
		t.Errorf("a volume that stops again on each new mount: deleted at %v s, want %v", got, want)
	}

	pods.fail = errors.New("no")
	write("ro", "a")
	now = now.Add(time.Hour)
	for range 2 {
		if err := d.look(context.Background(), now); err == nil {
			t.Error("a deletion that failed is taken for one that was done")
		}
	}
}

type fakeNodePods struct {
	deleted []string
	fail    error
}

func (f *fakeNodePods) List(context.Context) ([]NodePod, error) {
	return []NodePod{{Name: "a", UID: "a", Replaced: true}, {Name: "b", UID: "b", Replaced: true}}, nil
}

func (f *fakeNodePods) Delete(_ context.Context, pod NodePod) error {
	if f.fail == nil {
		f.deleted = append(f.deleted, pod.UID)
	}
	return f.fail
}
