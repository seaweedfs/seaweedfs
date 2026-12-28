package filer

import (
	"bytes"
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

// ShownInode is the number mounts show for the entry: a hash of its path and
// creation time if it was stored before entries had a number.
func (entry *Entry) ShownInode() uint64 {
	if entry.Attr.Inode == 0 && len(entry.HardLinkId) == 0 {
		return entry.FullPath.AsInode(entry.Attr.Crtime.Unix())
	}
	return entry.Attr.Inode
}

// inheritInode numbers entry, written over oldEntry. The file keeps its number,
// unless it replaces one name of a hard-linked file, which lives on under its
// other names.
func (f *Filer) inheritInode(oldEntry, entry *Entry) {
	switch old := oldEntry.Attr.Inode; {
	case bytes.Equal(oldEntry.HardLinkId, entry.HardLinkId), len(oldEntry.HardLinkId) == 0 && entry.Attr.Inode == 0:
		if entry.Attr.Inode == 0 {
			old = oldEntry.ShownInode()
		}
		if old != 0 {
			entry.Attr.Inode = old
		}
		if oldEntry.Attr.Indexed && entry.Attr.Inode == oldEntry.Attr.Inode {
			entry.Attr.Indexed = true // whoever wrote entry may not know the flag
			entry.Attr.IndexedFromRoot = entry.Attr.IndexedFromRoot || oldEntry.Attr.IndexedFromRoot
		}
	case len(entry.HardLinkId) == 0 && entry.Attr.Inode == old:
		entry.Attr.Inode = 0
	}
	f.ensureEntryInode(entry)
}
