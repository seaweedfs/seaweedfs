package command

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/localsink"
	s3sink "github.com/seaweedfs/seaweedfs/weed/replication/sink/s3sink"
)

func makeDateDirs(t *testing.T, dir string, now time.Time, fromDaysAgo, toDaysAgo int) {
	t.Helper()
	for i := fromDaysAgo; i >= toDaysAgo; i-- {
		d := now.AddDate(0, 0, -i).Format(incrementalBackupDateLayout)
		if err := os.MkdirAll(filepath.Join(dir, d, "sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, d, "sub", "f"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names
}

func TestPurgeExpiredIncrementalBackupsLocal(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.Local)
	dir := t.TempDir()
	makeDateDirs(t, dir, now, 60, 0)
	// entries that are not date directories must survive
	if err := os.Mkdir(filepath.Join(dir, "notes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "2020-01-01"), []byte("file, not dir"), 0o644); err != nil {
		t.Fatal(err)
	}

	local := &localsink.LocalSink{Dir: dir}
	if !purgeExpiredIncrementalBackups(local, dir, 20, now) {
		t.Fatal("local retention should continue on the next pass")
	}

	var want []string
	// retentionDays=20 keeps 2026-11-27 .. 2026-12-16
	for i := 19; i >= 0; i-- {
		want = append(want, now.AddDate(0, 0, -i).Format(incrementalBackupDateLayout))
	}
	want = append(want, "2020-01-01", "notes")
	sort.Strings(want)
	if got := dirNames(t, dir); !reflect.DeepEqual(got, want) {
		t.Fatalf("remaining entries\n got: %v\nwant: %v", got, want)
	}
}

func TestPurgeExpiredIncrementalBackupsLocalIncSink(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.Local)
	dir := t.TempDir()
	makeDateDirs(t, dir, now, 5, 0)
	local := &localsink.LocalIncSink{LocalSink: localsink.LocalSink{Dir: dir}}
	purgeExpiredIncrementalBackups(local, dir, 2, now)
	want := []string{"2026-12-15", "2026-12-16"}
	if got := dirNames(t, dir); !reflect.DeepEqual(got, want) {
		t.Fatalf("remaining entries got %v, want %v", got, want)
	}
}

func TestPurgeExpiredIncrementalBackupsMissingDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "does-not-exist")
	purgeExpiredIncrementalBackups(&localsink.LocalSink{Dir: dir}, dir, 20, time.Now())
}

func TestPurgeExpiredIncrementalBackupsDisabled(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.Local)
	dir := t.TempDir()
	makeDateDirs(t, dir, now, 3, 0)
	purgeExpiredIncrementalBackups(&localsink.LocalSink{Dir: dir}, dir, 0, now)
	if got := dirNames(t, dir); len(got) != 4 {
		t.Fatalf("retentionDays=0 removed entries: %v", got)
	}
}

// recordingSink records the keys passed to DeleteEntry.
type recordingSink struct {
	sink.ReplicationSink
	deleted []string
}

func (r *recordingSink) DeleteEntry(key string, isDirectory, deleteIncludeChunks bool, signatures []int32) error {
	r.deleted = append(r.deleted, key)
	return nil
}

func TestPurgeExpiredIncrementalBackupsUnsupportedSink(t *testing.T) {
	rec := &recordingSink{ReplicationSink: &s3sink.S3Sink{}}
	if purgeExpiredIncrementalBackups(rec, "/backup", 20, time.Now()) {
		t.Fatal("reported retention support for a sink without recursive cleanup")
	}
	if purgeExpiredIncrementalBackups(&s3sink.S3Sink{}, "/backup", 20, time.Now()) {
		t.Fatal("reported retention support for S3")
	}
	if len(rec.deleted) != 0 {
		t.Fatalf("retention tried to delete directory markers: %v", rec.deleted)
	}
}

func TestPurgeExpiredFilerDateDirs(t *testing.T) {
	entries := map[string]*filer_pb.Entry{}
	for _, name := range []string{"2026-11-01", "2026-11-25", "2026-11-26", "2026-11-27", "2026-12-16", "notes"} {
		entries["/backup/"+name] = &filer_pb.Entry{Name: name, IsDirectory: true}
	}
	entries["/backup/2020-01-01"] = &filer_pb.Entry{Name: "2020-01-01"}
	client := &stubFilerClient{entries: entries}
	purgeExpiredFilerDateDirs(client, "/backup", "2026-11-26")
	var got []string
	for _, req := range client.deleted {
		if !req.IsRecursive || !req.IsDeleteData || req.IgnoreRecursiveError || req.IsFromOtherCluster {
			t.Errorf("delete %s/%s: want a strict recursive local delete, got %+v", req.Directory, req.Name, req)
		}
		got = append(got, req.Directory+"/"+req.Name)
	}
	want := []string{"/backup/2026-11-01", "/backup/2026-11-25", "/backup/2026-11-26"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("deleted keys got %v, want %v", got, want)
	}
}
