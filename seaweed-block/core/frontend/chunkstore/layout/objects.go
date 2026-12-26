package layout

import (
	"context"
	"errors"
	"fmt"
	"sort"
)

// ObjectMeta is what an object entry (chunk, segment, root) carries besides
// its bytes: the session of its last writer, a removal mark (the session
// of a cleaning that planned to remove it; empty when unmarked) and the id
// of the volume it belongs to (content names repeat across volumes and
// across a volume's re-creation under its name).
type ObjectMeta struct {
	Session string
	Mark    string
	Volume  VolumeID // the volume the entry belongs to, stamped by the store at Create
}

// ErrExists is returned by ObjectStore.Create when the entry exists.
var ErrExists = errors.New("layout: object exists")

// ObjectStore holds a volume's objects by path relative to the volume
// root. Every change of an existing entry is conditional on its metadata,
// so a late write fails its own condition instead of undoing a newer one.
type ObjectStore interface {
	// Stat returns an entry's metadata; a missing entry is found=false.
	Stat(ctx context.Context, rel string) (meta ObjectMeta, found bool, err error)
	// Create writes a new entry exclusively (data first, entry after),
	// with session as its writer and the store's volume id; ErrExists if
	// the entry exists.
	Create(ctx context.Context, rel string, data []byte, session string) error
	// Reuse sets session as the writer and clears the mark, only if the
	// entry's metadata is still expect (ErrPrecondition otherwise).
	Reuse(ctx context.Context, rel string, expect ObjectMeta, session string) error
	// Mark sets mark, only if the entry's metadata is still expect
	// (ErrPrecondition otherwise).
	Mark(ctx context.Context, rel string, expect ObjectMeta, mark string) error
	// DeleteMarked deletes the entry only if it carries mark
	// (ErrPrecondition otherwise); a missing entry succeeds.
	DeleteMarked(ctx context.Context, rel string, mark string) error
	// DeleteOfVolume deletes the entry only if it belongs to volume
	// (ErrPrecondition otherwise); a missing entry succeeds.
	DeleteOfVolume(ctx context.Context, rel string, volume VolumeID) error
}

// maxEnsureRounds bounds EnsureObject's retries when another writer moves
// the entry between its read and its conditional write.
const maxEnsureRounds = 8

// EnsureObject is transition 3, the write of one object for a session: an
// absent entry is created with the session as writer; an existing one
// (content-named, so already complete) is reused by a conditional update
// that sets the session and clears any mark, so a cleaning's planned mark
// or delete of it fails its own condition from then on. An entry already
// written by this session and unmarked needs nothing.
func EnsureObject(ctx context.Context, os ObjectStore, rel string, data []byte, session string) error {
	return EnsureObjectPaced(ctx, os, rel, data, session, nil)
}

// EnsureObjectPaced is EnsureObject that calls beforeSend (when set) with
// the payload size before each Create, the only step that sends the bytes:
// an entry already present costs a Stat and a metadata update, not a send.
func EnsureObjectPaced(ctx context.Context, os ObjectStore, rel string, data []byte, session string, beforeSend func(context.Context, int) error) error {
	if session == "" {
		return errors.New("layout: EnsureObject needs a session")
	}
	for round := 0; round < maxEnsureRounds; round++ {
		meta, found, err := os.Stat(ctx, rel)
		if err != nil {
			return err
		}
		switch {
		case !found:
			if beforeSend != nil {
				if err := beforeSend(ctx, len(data)); err != nil {
					return err
				}
			}
			err = os.Create(ctx, rel, data, session)
			if errors.Is(err, ErrExists) {
				continue
			}
			return err
		case meta.Session == session && meta.Mark == "":
			return nil
		default:
			err = os.Reuse(ctx, rel, meta, session)
			if errors.Is(err, ErrPrecondition) {
				continue
			}
			return err
		}
	}
	return fmt.Errorf("layout: %s kept moving under %d attempts", rel, maxEnsureRounds)
}

// WriteObjectOnce writes one object of an object-named volume: only by the
// exclusive create, never a stat-then-put and never a re-stamp. An entry
// already under the name is this session's own earlier sending when it
// carries the session and no mark (the reply of that create was lost);
// anything else is refused and left as it is.
func WriteObjectOnce(ctx context.Context, os ObjectStore, rel string, data []byte, session string, beforeSend func(context.Context, int) error) error {
	if session == "" {
		return errors.New("layout: WriteObjectOnce needs a session")
	}
	if beforeSend != nil {
		if err := beforeSend(ctx, len(data)); err != nil {
			return err
		}
	}
	err := os.Create(ctx, rel, data, session)
	if !errors.Is(err, ErrExists) {
		return err
	}
	meta, found, serr := os.Stat(ctx, rel)
	if serr != nil {
		return serr
	}
	if found && meta.Session == session && meta.Mark == "" {
		return nil
	}
	return fmt.Errorf("%w: %s is another session's object", ErrExists, rel)
}

// PrepareRootDeltaOnce is PrepareRootDelta on an object-named volume: the
// segments and the root are created once, under the session of gen.
func PrepareRootDeltaOnce(ctx context.Context, os ObjectStore, root Root, segs map[SegName][]byte, session string, gen uint64) (RootName, error) {
	if gen == 0 {
		// Generation zero is never a session's: under it an empty root
		// would take the birth's empty image's name, which no
		// object may carry. Refused before any write.
		return RootName{}, fmt.Errorf("layout: session %q has no generation: a named write needs one", session)
	}
	names := make([]SegName, 0, len(segs))
	for n := range segs {
		if root.Segments[n.Shard] != n || n.SessionGen != gen {
			return RootName{}, fmt.Errorf("layout: segment %s is not the one the root names for shard %d in session g%d", n.Path(), n.Shard, gen)
		}
		names = append(names, n)
	}
	sort.Slice(names, func(a, b int) bool { return names[a].Shard < names[b].Shard })
	for _, n := range names {
		if err := WriteObjectOnce(ctx, os, n.Path(), segs[n], session, nil); err != nil {
			return RootName{}, err
		}
	}
	rn, rb, err := NameRootAt(root, gen)
	if err != nil {
		return RootName{}, err
	}
	return rn, WriteObjectOnce(ctx, os, rn.Path(), rb, session, nil)
}

// PrepareRoot writes root for session: every segment it names (segs holds
// their bytes, by name) in shard order, then the root itself, each by
// EnsureObject, so the root is written only after all it names. It returns
// the root's name. A segment the root names that segs lacks is an error.
func PrepareRoot(ctx context.Context, os ObjectStore, root Root, segs map[SegName][]byte, session string) (RootName, error) {
	shards := make([]uint64, 0, len(root.Segments))
	for sh := range root.Segments {
		shards = append(shards, sh)
	}
	sort.Slice(shards, func(a, b int) bool { return shards[a] < shards[b] })
	for _, sh := range shards {
		n := root.Segments[sh]
		b, ok := segs[n]
		if !ok {
			return RootName{}, fmt.Errorf("layout: root names segment %s, its bytes are not given", n.Path())
		}
		if err := EnsureObject(ctx, os, n.Path(), b, session); err != nil {
			return RootName{}, err
		}
	}
	rn, rb, err := NameRoot(root)
	if err != nil {
		return RootName{}, err
	}
	return rn, EnsureObject(ctx, os, rn.Path(), rb, session)
}

// PrepareRootDelta writes a commit by change's objects in session: each of
// segs (the changed shards' new segments, each named by root), then root.
// The segments root names and segs does not are the previous root's; they
// are not written or read here.
func PrepareRootDelta(ctx context.Context, os ObjectStore, root Root, segs map[SegName][]byte, session string) (RootName, error) {
	names := make([]SegName, 0, len(segs))
	for n := range segs {
		if root.Segments[n.Shard] != n {
			return RootName{}, fmt.Errorf("layout: segment %s is not the one the root names for shard %d", n.Path(), n.Shard)
		}
		names = append(names, n)
	}
	sort.Slice(names, func(a, b int) bool { return names[a].Shard < names[b].Shard })
	for _, n := range names {
		if err := EnsureObject(ctx, os, n.Path(), segs[n], session); err != nil {
			return RootName{}, err
		}
	}
	rn, rb, err := NameRoot(root)
	if err != nil {
		return RootName{}, err
	}
	return rn, EnsureObject(ctx, os, rn.Path(), rb, session)
}

// ownedBySession reports whether rel exists, carries session as its writer
// and is unmarked: an object a commit of that session may name.
// ownedOrAdopted is ownedBySession that first adopts rel when it is an
// object of volume written by another session, or marked: it re-stamps it to
// session (Reuse, conditional on the metadata it read; a lost race reads
// again), which also clears a cleaning's mark, so the cleaning's conditional
// delete then removes nothing. An absent rel, or one of another volume, is
// not owned.
func ownedOrAdopted(ctx context.Context, os ObjectStore, rel, session string, volume VolumeID) (bool, error) {
	for round := 0; round < maxEnsureRounds; round++ {
		meta, found, err := os.Stat(ctx, rel)
		if err != nil {
			return false, err
		}
		switch {
		case !found, meta.Volume != volume:
			return false, nil // absent, or another volume's: never ours
		case meta.Session == session && meta.Mark == "":
			return true, nil
		}
		err = os.Reuse(ctx, rel, meta, session)
		if errors.Is(err, ErrPrecondition) {
			continue
		}
		if err != nil {
			return false, err
		}
		return true, nil
	}
	return false, fmt.Errorf("layout: %s kept moving under %d attempts", rel, maxEnsureRounds)
}

func ownedBySession(ctx context.Context, os ObjectStore, rel, session string) (bool, error) {
	meta, found, err := os.Stat(ctx, rel)
	if err != nil {
		return false, err
	}
	return found && meta.Session == session && meta.Mark == "", nil
}
