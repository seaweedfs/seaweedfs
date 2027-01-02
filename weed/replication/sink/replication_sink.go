package sink

import (
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// MaxObjectKeyLength is the longest key an object store takes: in bytes, and in
// characters on Azure. A longer one fails at every try, and was never stored.
const MaxObjectKeyLength = 1024

type ReplicationSink interface {
	GetName() string
	Initialize(configuration util.Configuration, prefix string) error
	DeleteEntry(key string, isDirectory, deleteIncludeChunks bool, signatures []int32) error
	CreateEntry(key string, entry *filer_pb.Entry, signatures []int32) error
	UpdateEntry(key string, oldEntry *filer_pb.Entry, newParentPath string, newEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) (foundExistingEntry bool, err error)
	GetSinkToDirectory() string
	// GetDestinationIdentity distinguishes this sink's write destination from
	// any other destination the same sink type could write to: endpoint or
	// account, bucket or container, and directory. filer.backup keys its resume
	// checkpoint on it, so two configurations writing to different places must
	// not share a value.
	GetDestinationIdentity() string
	SetSourceFiler(s *source.FilerSource)
	IsIncremental() bool
}

// EntryMover is an optional capability for sinks that can relocate an entry
// natively, in one atomic step, instead of create-then-delete. Drivers prefer
// it for a rename so a failed copy can never leave the source deleted with no
// committed destination, a directory move never deletes descendants before they
// are recreated, and the entry's chunks are neither re-copied nor leaked.
type EntryMover interface {
	MoveEntry(oldKey, newKey string, oldEntry, newEntry *filer_pb.Entry, signatures []int32) error
}

// RenameTargetWriter can guard a queued rename against a newer write at the
// target. A retry after the old name failed to delete must still retry that
// delete even when the target has moved on.
type RenameTargetWriter interface {
	CreateRenameTarget(key string, sourcePath util.FullPath, entry *filer_pb.Entry, signatures []int32) error
}

func CreateRenameTarget(s ReplicationSink, key string, sourcePath util.FullPath, entry *filer_pb.Entry, signatures []int32) error {
	if w, ok := s.(RenameTargetWriter); ok {
		return w.CreateRenameTarget(key, sourcePath, entry, signatures)
	}
	return s.CreateEntry(key, entry, signatures)
}

// MetadataOnlyDeleter is an optional capability for sinks whose own delete
// events reach remote write-back daemons: the destination filer re-emits a
// replicated delete, so a source delete that kept the remote object must stay
// metadata-only there too.
type MetadataOnlyDeleter interface {
	DeleteEntryKeepingRemoteObject(key string, oldEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) error
}

// LatestVersionWriter is an optional capability for sinks whose CreateEntry and
// DeleteEntryVersion guard a replayed event against the live source at the key's
// own path. A caller that already resolved the current source state — a flattened
// latest version lives under a different source path than the key it lands on —
// must not be skipped as stale by that check.
type LatestVersionWriter interface {
	CreateEntryLatest(key string, entry *filer_pb.Entry, signatures []int32) error
	// DeleteEntryLatest deletes the object at key and no other key, as one below
	// it. tsNs is as in DeleteEntryVersion.
	DeleteEntryLatest(key string, tsNs int64, signatures []int32) error
}

func CreateEntryLatest(s ReplicationSink, key string, entry *filer_pb.Entry, signatures []int32) error {
	if w, ok := s.(LatestVersionWriter); ok {
		return w.CreateEntryLatest(key, entry, signatures)
	}
	return s.CreateEntry(key, entry, signatures)
}

func DeleteEntryLatest(s ReplicationSink, key string, tsNs int64, signatures []int32) error {
	if w, ok := s.(LatestVersionWriter); ok {
		return w.DeleteEntryLatest(key, tsNs, signatures)
	}
	return s.DeleteEntry(key, false, true, signatures)
}

// VersionedDeleter is an optional capability for sinks that check what a delete
// was about before removing the destination: a delete that reaches the sink
// after the source, or for a filer the destination, has put something else at
// the path must not remove that, since no later event brings it back. tsNs is the
// delete's mutation time, or 0 when the event does not carry one.
type VersionedDeleter interface {
	DeleteEntryVersion(key string, oldEntry *filer_pb.Entry, tsNs int64, deleteIncludeChunks bool, signatures []int32) error
}

func DeleteEntryVersion(s ReplicationSink, key string, oldEntry *filer_pb.Entry, tsNs int64, deleteIncludeChunks, keepRemoteObject bool, signatures []int32) error {
	if deleter, ok := s.(MetadataOnlyDeleter); ok && keepRemoteObject {
		return deleter.DeleteEntryKeepingRemoteObject(key, oldEntry, deleteIncludeChunks, signatures)
	}
	if deleter, ok := s.(VersionedDeleter); ok {
		return deleter.DeleteEntryVersion(key, oldEntry, tsNs, deleteIncludeChunks, signatures)
	}
	return s.DeleteEntry(key, oldEntry.IsDirectory, deleteIncludeChunks, signatures)
}

var (
	Sinks []ReplicationSink
)
