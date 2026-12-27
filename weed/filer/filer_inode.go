package filer

import (
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ensureEntryInode numbers an entry that came without an inode. The names of a
// hard-linked file all get the one their link id gives.
func (f *Filer) ensureEntryInode(entry *Entry) {
	if entry == nil || entry.Attr.Inode != 0 {
		return
	}
	if entry.Attr.Crtime.IsZero() {
		entry.Attr.Crtime = time.Now()
	}
	if len(entry.HardLinkId) > 0 {
		entry.Attr.Inode = util.NormalizeInode(uint64(util.HashStringToLong(string(entry.HardLinkId))))
		return
	}
	entry.Attr.Inode = f.inodes.Next()
}
