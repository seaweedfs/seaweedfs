package filer_pb

import (
	"path/filepath"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// RequestPaths returns the entries a request is about, one for each of a batch,
// and none for a request that names no entry.
func RequestPaths(req any) (paths []util.FullPath) {
	path := func(dir, name string) []util.FullPath {
		return []util.FullPath{util.NewFullPath(filepath.ToSlash(dir), name)}
	}
	keptWith := func(dir string) []util.FullPath {
		if dir == "" {
			return nil
		}
		return path(dir, "")
	}
	switch r := req.(type) {
	case *LookupDirectoryEntryRequest:
		return path(r.Directory, r.Name)
	case *LookupDirectoryEntriesRequest:
		for _, one := range r.Requests {
			paths = append(paths, path(one.GetDirectory(), one.GetName())...)
		}
	case *ListEntriesRequest:
		return path(r.Directory, "")
	case *ListEntriesRecursiveRequest:
		return path(r.Directory, "")
	case *TraverseBfsMetadataRequest:
		return path(r.Directory, "")
	case *CreateEntryRequest:
		return path(r.Directory, r.GetEntry().GetName())
	case *UpdateEntryRequest:
		return path(r.Directory, r.GetEntry().GetName())
	case *TouchAccessTimeRequest:
		return path(r.Directory, r.Name)
	case *AppendToEntryRequest:
		return path(r.Directory, r.EntryName)
	case *DeleteEntryRequest:
		return path(r.Directory, r.Name)
	case *ObjectTransactionRequest:
		return []util.FullPath{util.FullPath(r.LockKey)}
	case *ObjectTransactionBatchRequest:
		for _, one := range r.Transactions {
			paths = append(paths, util.FullPath(one.GetLockKey()))
		}
	case *AtomicRenameEntryRequest:
		return path(r.OldDirectory, r.OldName)
	case *StreamRenameEntryRequest:
		return path(r.OldDirectory, r.OldName)
	case *LinkEntryRequest:
		return append(path(r.OldDirectory, r.OldName), path(r.NewDirectory, r.NewName)...)
	case *IndexInodesRequest:
		for _, one := range r.Items {
			paths = append(paths, path(one.GetDirectory(), one.GetName())...)
		}
	case *LookupInodeRequest:
		return path(r.Under, "")
	case *CacheRemoteObjectToLocalClusterRequest:
		return path(r.Directory, r.Name)
	case *KvGetRequest:
		return keptWith(r.Directory)
	case *KvPutRequest:
		return keptWith(r.Directory)
	}
	return paths
}

// ChangesBucket reports whether req can change what the bucket of its paths has.
func ChangesBucket(req any) bool {
	switch req.(type) {
	case *LookupDirectoryEntryRequest, *LookupDirectoryEntriesRequest, *TouchAccessTimeRequest, *KvGetRequest, *LookupInodeRequest,
		*ListEntriesRequest, *ListEntriesRecursiveRequest, *TraverseBfsMetadataRequest:
		return false
	}
	return true
}
