package chunk_cache

import (
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// bootIdFile holds, beside the files of the disk layers, the id of the boot
// during which they were written.
const bootIdFile = "boot_id"

// currentBootId is "" where the system does not tell. It is a variable so a
// test can restart the machine.
var currentBootId = func() string {
	id, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(id))
}

// hasEarlierBoot reports whether dir has files of a cache from before the
// machine went down. The cache syncs nothing, so after a power loss the disk
// can have a chunk in the index and only a part of its data: the rest reads as
// something else, what the disk had there earlier or a chunk written there
// since. After an exit of the process alone all of it is there.
func hasEarlierBoot(dir, boot string) bool {
	if boot == "" {
		return false
	}
	if written, err := os.ReadFile(filepath.Join(dir, bootIdFile)); err == nil && string(written) == boot {
		return false
	}
	entries, err := os.ReadDir(dir)
	return err != nil || slices.ContainsFunc(entries, func(entry os.DirEntry) bool { return isDiskLayerFile(entry.Name()) })
}

// noteBoot lets a cache that opens in dir during boot keep the files.
func noteBoot(dir, boot string) {
	if boot == "" {
		return
	}
	if err := os.WriteFile(filepath.Join(dir, bootIdFile), []byte(boot), 0644); err != nil {
		glog.V(0).Infof("chunk cache %s: starts empty next time, cannot note the boot: %v", dir, err)
	}
}

// emptyDiskFiles drops the chunks of all disk files and reports whether none is
// left in dir. A file it could not empty stays closed, see
// OnDiskCacheLayer.reset. The files of a larger cache before this one are
// emptied too, and stay closed. One that another process has open keeps its
// chunks.
func (c *TieredChunkCache) emptyDiskFiles(dir string) bool {
	emptied, seen := true, make(map[string]bool)
	for _, layer := range c.diskCaches {
		for i := range layer.diskCaches {
			seen[filepath.Base(layer.diskCaches[i].fileName)] = true
			emptied = layer.reset(i) && emptied
		}
	}
	entries, err := os.ReadDir(dir)
	for _, entry := range entries {
		name := strings.TrimSuffix(entry.Name(), filepath.Ext(entry.Name()))
		if !isDiskLayerFile(entry.Name()) || seen[name] {
			continue
		}
		seen[name] = true
		v, err := LoadOrCreateChunkCacheVolume(filepath.Join(dir, name), 0)
		if err == nil {
			err = v.doReset()
		}
		if err != nil {
			glog.V(0).Infof("chunk cache %s: starts empty next time, cannot empty %s: %v", dir, name, err)
			emptied = false
		}
	}
	return emptied && err == nil
}
