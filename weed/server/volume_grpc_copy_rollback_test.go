package weed_server

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage"
)

func TestLinkReplacedVolumeFilesPreservesPresentFiles(t *testing.T) {
	dir := t.TempDir()
	dat := filepath.Join(dir, "vol_1.dat")
	idx := filepath.Join(dir, "vol_1.idx")
	for _, f := range []string{dat, idx} {
		if err := os.WriteFile(f, []byte("x"), 0644); err != nil {
			t.Fatal(err)
		}
	}

	links, complete := linkReplacedVolumeFiles(dat, idx, filepath.Join(dir, "vol_1.vif"))
	if !complete {
		t.Fatal("linking existing files should report complete")
	}
	if len(links) != 2 {
		t.Fatalf("expected 2 links for 2 present files, got %d", len(links))
	}
	for _, link := range links {
		if _, err := os.Stat(link); err != nil {
			t.Fatalf("link %s missing: %v", link, err)
		}
	}
}

func TestLinkReplacedVolumeFilesReportsUnpreservedFile(t *testing.T) {
	dir := t.TempDir()
	dat := filepath.Join(dir, "vol_1.dat")
	if err := os.WriteFile(dat, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	// a copying/ path that exists as a file cannot hold the backup links
	if err := os.WriteFile(filepath.Join(dir, "copying"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}

	links, complete := linkReplacedVolumeFiles(dat)
	if complete {
		t.Fatal("a present file that cannot be linked must report incomplete")
	}
	if len(links) != 0 {
		t.Fatalf("expected no links, got %v", links)
	}
}

func TestRestoreReplacedVolumeFilesPutsLinksBack(t *testing.T) {
	dir := t.TempDir()
	dat := filepath.Join(dir, "vol_1.dat")
	if err := os.WriteFile(dat, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	links, complete := linkReplacedVolumeFiles(dat)
	if !complete || len(links) != 1 {
		t.Fatalf("link setup failed: links=%v complete=%v", links, complete)
	}
	if err := os.Remove(dat); err != nil {
		t.Fatal(err)
	}

	restoreReplacedVolumeFiles(links)
	if _, err := os.Stat(dat); err != nil {
		t.Fatalf("restored file %s missing: %v", dat, err)
	}
	if _, err := os.Stat(links[0]); !os.IsNotExist(err) {
		t.Fatalf("link %s should be consumed by the restore", links[0])
	}
}

func TestRestoreReplacedVolumeFilesRestoresRepeatedPathOnce(t *testing.T) {
	dir := t.TempDir()
	idx := filepath.Join(dir, "vol_1.idx")
	if err := os.WriteFile(idx, []byte("replica"), 0644); err != nil {
		t.Fatal(err)
	}

	links, complete := linkReplacedVolumeFiles(idx, idx)
	if !complete || len(links) != 1 {
		t.Fatalf("a repeated path should link once: links=%v complete=%v", links, complete)
	}
	if err := os.Remove(idx); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(idx, []byte("copy"), 0644); err != nil {
		t.Fatal(err)
	}

	restoreReplacedVolumeFiles(links)
	got, err := os.ReadFile(idx)
	if err != nil {
		t.Fatalf("restored file %s missing: %v", idx, err)
	}
	if string(got) != "replica" {
		t.Fatalf("the second pass deleted the restored file: %q", got)
	}
}

func TestRestoreReplacedVolumeFilesReplacesSurvivingPartial(t *testing.T) {
	dir := t.TempDir()
	dat := filepath.Join(dir, "vol_1.dat")
	if err := os.WriteFile(dat, []byte("replica"), 0644); err != nil {
		t.Fatal(err)
	}
	links, complete := linkReplacedVolumeFiles(dat)
	if !complete || len(links) != 1 {
		t.Fatalf("link setup failed: links=%v complete=%v", links, complete)
	}
	if err := os.Remove(dat); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dat, []byte("copy"), 0644); err != nil {
		t.Fatal(err)
	}

	restoreReplacedVolumeFiles(links)
	got, err := os.ReadFile(dat)
	if err != nil {
		t.Fatalf("restored file %s missing: %v", dat, err)
	}
	if string(got) != "replica" {
		t.Fatalf("a surviving partial replaced the restored file: %q", got)
	}
	if _, err := os.Stat(links[0]); !os.IsNotExist(err) {
		t.Fatalf("link %s should be consumed by the restore", links[0])
	}
}

// A backup that an earlier copy could not put back may be the only intact
// file, so only a copy that landed may remove it.
func TestEarlierReplacedBackupStaysUntilACopyLands(t *testing.T) {
	dir := t.TempDir()
	dat := filepath.Join(dir, "1.dat")
	copying := filepath.Join(dir, "copying")
	if err := os.Mkdir(copying, 0755); err != nil {
		t.Fatal(err)
	}
	earlier := filepath.Join(copying, "replaced_1.dat")
	others := []string{"replaced_1.dat.bak", "replaced_11.dat", "replaced_c_1.dat"}
	for name, content := range map[string]string{dat: "replica", earlier: "earlier"} {
		if err := os.WriteFile(name, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range others {
		if err := os.WriteFile(filepath.Join(copying, name), []byte("other"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	checkContent := func(name, want string) {
		t.Helper()
		if got, err := os.ReadFile(name); err != nil || string(got) != want {
			t.Fatalf("%s = %q, %v; want %q", name, got, err, want)
		}
	}

	links, complete := linkReplacedVolumeFiles(dat)
	if !complete || len(links) != 1 {
		t.Fatalf("link setup failed: links=%v complete=%v", links, complete)
	}
	checkContent(earlier, "earlier")
	if err := os.Remove(dat); err != nil {
		t.Fatal(err)
	}
	if unrestored := restoreReplacedVolumeFiles(links); len(unrestored) != 0 {
		t.Fatalf("unrestored links %v", unrestored)
	}
	checkContent(dat, "replica")
	checkContent(earlier, "earlier")

	if _, complete = linkReplacedVolumeFiles(dat); !complete {
		t.Fatal("linking the replica again failed")
	}
	locations := []*storage.DiskLocation{{Directory: dir, IdxDirectory: dir}}
	if err := removeReplacedBackups(locations, func(volumeName string) bool { return volumeName == "1" }); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(copying)
	if err != nil {
		t.Fatal(err)
	}
	var left []string
	for _, entry := range entries {
		left = append(left, entry.Name())
	}
	slices.Sort(left)
	slices.Sort(others)
	if !slices.Equal(left, others) {
		t.Fatalf("copying/ holds %v, want %v", left, others)
	}
}

func TestRestoreReplacedVolumeFilesReportsUnrestoredFile(t *testing.T) {
	dir := t.TempDir()
	dat := filepath.Join(dir, "1.dat")
	if err := os.WriteFile(dat, []byte("replica"), 0644); err != nil {
		t.Fatal(err)
	}
	links, complete := linkReplacedVolumeFiles(dat)
	if !complete || len(links) != 1 {
		t.Fatalf("link setup failed: links=%v complete=%v", links, complete)
	}
	if err := os.Remove(dat); err != nil {
		t.Fatal(err)
	}
	// a directory with a file in it cannot be removed as a leftover
	if err := os.MkdirAll(filepath.Join(dat, "x"), 0755); err != nil {
		t.Fatal(err)
	}

	if unrestored := restoreReplacedVolumeFiles(links); !slices.Equal(unrestored, links) {
		t.Fatalf("unrestored = %v, want %v", unrestored, links)
	}
	if got, err := os.ReadFile(links[0]); err != nil || string(got) != "replica" {
		t.Fatalf("the backup must stay: %q, %v", got, err)
	}
}
