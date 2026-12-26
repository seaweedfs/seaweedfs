package layout

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
)

// Commit refusals.
var (
	// ErrNotPrepared: an object the new root reaches is not in the store
	// yet (a chunk of this volume, a segment or the root itself).
	ErrNotPrepared = errors.New("layout: commit names an object not written yet")
	// ErrStaleBase: the previous manifest given is not HEAD's current
	// root, so what is new cannot be told.
	ErrStaleBase = errors.New("layout: previous manifest is not HEAD's current root")
	// ErrPositionBehind: a commit's position is below HEAD's. HEAD's position
	// only rises (an equal one names an unchanged image); a lower commit
	// has no legitimate source, so it is fenced, never retried.
	ErrPositionBehind = errors.New("layout: commit position below HEAD's")
	// ErrSnapshotExists: the snapshot name is taken by another root.
	ErrSnapshotExists = errors.New("layout: snapshot name taken")
	// ErrTooManySnapshots: HEAD already holds MaxSnapshots.
	ErrTooManySnapshots = errors.New("layout: snapshot limit reached")
	// ErrForeignRefAdded: the new manifest holds another volume's chunk at
	// an index where the previous manifest did not hold that same chunk. A
	// restore target keeps or drops its source's references, never gains
	// one, so a dependency is never deeper than one step.
	ErrForeignRefAdded = errors.New("layout: commit adds a reference to another volume's chunk")
)

// ErrWrongReference: on an object-named volume, a commit names at some
// position neither an object its own session wrote nor the base root's
// reference there.
var ErrWrongReference = errors.New("layout: a commit names an object of neither its session nor its base")

// CommitRequest is what a snapshot session commits: the image at
// Position, as a manifest, and optionally a snapshot name for it. Prev is
// the manifest of HEAD's current root that the session computed what is
// new against: empty when HEAD has no current root, and empty also when
// the current root is that of an empty image.
// StateDetached commits the final image of a stop: Position must be the local
// synced position taken after the caller closed its guest-write barrier.
type CommitRequest struct {
	Session  string
	Prev     map[uint64]Ref
	Next     map[uint64]Ref
	Position uint64
	Snapshot string       // "" = no named snapshot
	Meta     SnapshotMeta // the new snapshot's retention facts
	State    string       // StateLive, or StateDetached for the final synced image
	// ObjectsChecked says CheckCommitObjects passed for this request's
	// session and root, in the same open session: RunCommit then skips the
	// object lookups. The caller keys it to exactly (session, root).
	ObjectsChecked bool
	// Plan, when set, is PlanCommit of this request built beforehand (with
	// lookups unless ObjectsChecked), so no attempt of the commit rebuilds
	// it. The caller keys it to exactly this request.
	Plan *CommitPlan
	// Delta, when set, is the commit by change: Prev and Next are unused,
	// and the plan builds and checks only the changed shards and the root.
	Delta *CommitDelta
	// ManifestBytes, when set, is the size of the committed root's manifest
	// (the root and every segment it names): HEAD's CurrentBytes after the
	// commit, and the named snapshot's size. nil writes neither (unknown).
	ManifestBytes *uint64
	// V11: the commit writes a v1.1 HEAD. HEAD is then version 1 whether or
	// not ManifestBytes is known (an upgraded volume's first commit by change
	// does not know it).
	V11 bool
}

// CommitDelta is a commit by change (cost table K3): HEAD's current root,
// the previous segment of every changed shard it names, and the changes.
// Base is nil only when HEAD has no current root (BaseRoot is then empty).
type CommitDelta struct {
	// SessionGen, on an object-named volume, is the g of the committing
	// session: its new objects carry it, and every other changed position
	// must equal the base's (CheckByPosition). 0: an unnamed volume.
	SessionGen uint64
	Base       *RootName
	BaseRoot   Root
	Prev       map[uint64]Segment // by shard; only the changed shards Base names
	Changes    map[uint64]*Ref    // by chunk index; nil = the index reads as zeros
}

// CommitRoot is the root a commit of next names.
func CommitRoot(next map[uint64]Ref) (RootName, error) {
	root, _, err := rootOf(next)
	return root, err
}

// rootOf names the root of a manifest.
func rootOf(m map[uint64]Ref) (RootName, map[SegName][]byte, error) {
	root, segs, err := Build(m)
	if err != nil {
		return RootName{}, nil, err
	}
	rn, _, err := NameRoot(root)
	return rn, segs, err
}

// CheckByPosition is an object-named volume's commit check, per changed
// position: a reference naming the session of gen is the session's own new
// object (looked up later, never adopted); any other reference must equal
// the base's at that position; a position may read as zeros. Anything else
// is ErrWrongReference. gen 0 means no session is open: then every
// reference must be the base's.
func CheckByPosition(d CommitDelta, gen uint64) error {
	for i, r := range d.Changes {
		if r == nil || gen != 0 && r.Chunk.SessionGen == gen {
			continue
		}
		if was, ok := d.Prev[Shard(i)].Chunks[i]; ok && was == *r {
			continue
		}
		return fmt.Errorf("%w: position %d names %s of session g%d", ErrWrongReference, i, r.Chunk, r.Chunk.SessionGen)
	}
	return nil
}

// newOwn returns the entries of next held in vol's pool whose name is not
// at the same index of prev: the only chunks a commit must look up (every
// name prev's root names is already in its owner's pool).
func newOwn(vol string, prev, next map[uint64]Ref) map[uint64]Ref {
	out := map[uint64]Ref{}
	for i, r := range next {
		if r.Owner == vol && prev[i] != r {
			out[i] = r
		}
	}
	return out
}

// Commit is transition 4 as a pure step on HEAD: for the holder at HEAD's
// epoch with snap(session) open, current = root, position, the optional
// snapshot added, activity idle, and state live or detached. Detached is the
// clean-stop proof and refuses every later holder operation at this epoch.
// A live HEAD that already shows this commit
// applied (idle, current = root, position, the snapshot) is a replay:
// unchanged, changed=false.
func (h Head) Commit(me HolderID, session string, root RootName, position uint64, snapshot string, meta SnapshotMeta, state string) (next Head, changed bool, err error) {
	if session == "" {
		return Head{}, false, errors.New("layout: Commit needs a session id")
	}
	if err := h.holderErr(me); err != nil {
		return Head{}, false, err
	}
	if state != StateLive && state != StateDetached {
		return Head{}, false, fmt.Errorf("%w: invalid commit state %q", ErrMalformed, state)
	}
	if h.State == state && h.Activity.Kind == ActIdle && h.Current != nil && *h.Current == root && h.Position == position {
		if s, ok := h.Snapshots[snapshot]; snapshot == "" || ok && s.Root == root && s.Position == position {
			return h, false, nil
		}
	}
	if h.Activity != (Activity{Kind: ActSnap, Session: session}) {
		return Head{}, false, fmt.Errorf("%w: HEAD has %s(%s), not snap(%s)", ErrNoSession, h.Activity.Kind, h.Activity.Session, session)
	}
	// The position is produced here: never one with no room for a next
	// LSN (a HEAD already there keeps it, e.g. to stop).
	if position == ^uint64(0) && position != h.Position {
		return Head{}, false, fmt.Errorf("%w: commit at %d", ErrNoNextPosition, position)
	}
	if position < h.Position {
		return Head{}, false, fmt.Errorf("%w: commit at %d, HEAD at %d", ErrPositionBehind, position, h.Position)
	}
	next = h.clone()
	if snapshot != "" {
		if s, ok := next.Snapshots[snapshot]; ok {
			// the same name at another root or another position is another
			// commit's snapshot, never this one's replay
			if s.Root != root || s.Position != position {
				return Head{}, false, fmt.Errorf("%w: %q", ErrSnapshotExists, snapshot)
			}
		} else {
			if len(next.Snapshots) >= MaxSnapshots {
				return Head{}, false, fmt.Errorf("%w: at most %d per volume; delete a snapshot, or let retention prune", ErrTooManySnapshots, MaxSnapshots)
			}
			if next.Snapshots == nil {
				next.Snapshots = map[string]Snapshot{}
			}
			if len(snapshot) > MaxSnapshotNameBytes {
				return Head{}, false, fmt.Errorf("%w: snapshot name %q is %d bytes, at most %d", ErrMalformed, snapshot, len(snapshot), MaxSnapshotNameBytes)
			}
			if err := meta.check(snapshot); err != nil {
				return Head{}, false, err
			}
			meta = meta.clone()
			if meta.Operation != nil {
				meta.Operation.Generation = h.Gen + 1
				meta.Operation.Epoch = h.Epoch
				next.Version = 1
			}
			var publishingGen uint64
			if next.Version == HeadVersion1 {
				if h.Gen == ^uint64(0) {
					return Head{}, false, ErrHeadGenerationExhausted
				}
				publishingGen = h.Gen + 1
			}
			next.Snapshots[snapshot] = Snapshot{Root: root, Position: position, Gen: publishingGen, Meta: meta}
		}
	}
	rn := root
	next.Current = &rn
	next.Position = position
	next.Activity = Activity{Kind: ActIdle}
	next.State = state
	if state == StateDetached { // a process that no longer serves has no address
		next.endpoint = Endpoint{}
	}
	return next, true, nil
}

// CommitPlan is what a commit of a request computes from the request
// alone: the new root and its segments, the root of Prev, the owners of the
// entries that changed (for the foreign-reference check), and, when the
// object lookups run, the objects to look up in order. It is built once per
// request, outside the conditional HEAD update, so that update's step does no
// work that grows with the chunk count, on any attempt.
type CommitPlan struct {
	rootObj   Root // a commit by change's new root (PrepareRootDelta writes it)
	root      RootName
	segs      map[SegName][]byte
	base      RootName
	prevEmpty bool
	owners    []changedOwner
	lookups   bool
	rels      []string
	named     bool // an object-named volume's commit: no adoption
}

// changedOwner is one owner of the entries of Next that differ from Prev at
// the same index, with the smallest such index it holds.
type changedOwner struct {
	owner string
	id    VolumeID
	first uint64
}

// PlanCommit builds req's plan for vol; lookups says whether the plan carries
// the objects to look up (RunCommitPlanned refuses an unchecked request
// without them).
func PlanCommit(vol string, req CommitRequest, lookups bool) (CommitPlan, error) {
	if req.Delta != nil {
		return planDelta(vol, *req.Delta, lookups)
	}
	root, segs, err := rootOf(req.Next)
	if err != nil {
		return CommitPlan{}, err
	}
	base, _, err := rootOf(req.Prev)
	if err != nil {
		return CommitPlan{}, err
	}
	p := CommitPlan{root: root, segs: segs, base: base, prevEmpty: len(req.Prev) == 0, lookups: lookups}
	type key struct {
		owner string
		id    VolumeID
	}
	first := map[key]uint64{}
	for i, r := range req.Next {
		if req.Prev[i] == r {
			continue
		}
		k := key{r.Owner, r.OwnerID}
		if at, ok := first[k]; !ok || i < at {
			first[k] = i
		}
	}
	for k, at := range first {
		p.owners = append(p.owners, changedOwner{owner: k.owner, id: k.id, first: at})
	}
	sort.Slice(p.owners, func(a, b int) bool { return p.owners[a].first < p.owners[b].first })
	if lookups {
		chunks := newOwn(vol, req.Prev, req.Next)
		idx := make([]uint64, 0, len(chunks))
		for i := range chunks {
			idx = append(idx, i)
		}
		sort.Slice(idx, func(a, b int) bool { return idx[a] < idx[b] })
		for _, i := range idx {
			p.rels = append(p.rels, chunks[i].Chunk.Path())
		}
		names := make([]SegName, 0, len(segs))
		for n := range segs {
			names = append(names, n)
		}
		sort.Slice(names, func(a, b int) bool { return names[a].Shard < names[b].Shard })
		for _, n := range names {
			p.rels = append(p.rels, n.Path())
		}
		p.rels = append(p.rels, root.Path())
	}
	return p, nil
}

// planDelta is PlanCommit of a commit by change. Its work grows with the
// change: it builds the changed shards' segments and the root
// (BuildDelta), and its lookups are the new chunks of this volume, the new
// segments and the root. An unchanged segment is not looked up: its name is
// in HEAD's current root, as an unchanged chunk's is (newOwn).
func planDelta(vol string, d CommitDelta, lookups bool) (CommitPlan, error) {
	if d.Base == nil && len(d.BaseRoot.Segments) > 0 {
		return CommitPlan{}, fmt.Errorf("%w: a base root without its name", ErrMalformed)
	}
	if d.Base != nil {
		bn, _, err := NameRootAt(d.BaseRoot, d.Base.SessionGen)
		if err != nil {
			return CommitPlan{}, err
		}
		if bn != *d.Base {
			return CommitPlan{}, fmt.Errorf("%w: base root %s does not hash to its name %s", ErrMalformed, bn, *d.Base)
		}
	}
	if d.SessionGen != 0 {
		if err := CheckByPosition(d, d.SessionGen); err != nil {
			return CommitPlan{}, err
		}
	}
	root, segs, err := BuildDeltaAt(d.BaseRoot, d.Prev, d.Changes, d.SessionGen)
	if err != nil {
		return CommitPlan{}, err
	}
	rn, _, err := NameRootAt(root, d.SessionGen)
	if err != nil {
		return CommitPlan{}, err
	}
	p := CommitPlan{rootObj: root, root: rn, segs: segs, prevEmpty: d.Base == nil, lookups: lookups, named: d.SessionGen != 0}
	if d.Base != nil {
		p.base = *d.Base
	}
	type key struct {
		owner string
		id    VolumeID
	}
	first := map[key]uint64{}
	var own []uint64
	for i, r := range d.Changes {
		if r == nil {
			continue
		}
		if was, ok := d.Prev[Shard(i)].Chunks[i]; ok && was == *r {
			continue
		}
		k := key{r.Owner, r.OwnerID}
		if at, ok := first[k]; !ok || i < at {
			first[k] = i
		}
		if r.Owner == vol {
			own = append(own, i)
		}
	}
	for k, at := range first {
		p.owners = append(p.owners, changedOwner{owner: k.owner, id: k.id, first: at})
	}
	sort.Slice(p.owners, func(a, b int) bool { return p.owners[a].first < p.owners[b].first })
	if lookups {
		sort.Slice(own, func(a, b int) bool { return own[a] < own[b] })
		for _, i := range own {
			p.rels = append(p.rels, d.Changes[i].Chunk.Path())
		}
		names := make([]SegName, 0, len(segs))
		for n := range segs {
			names = append(names, n)
		}
		sort.Slice(names, func(a, b int) bool { return names[a].Shard < names[b].Shard })
		for _, n := range names {
			p.rels = append(p.rels, n.Path())
		}
		p.rels = append(p.rels, rn.Path())
	}
	return p, nil
}

// Root is the root the planned commit names.
func (p CommitPlan) Root() RootName { return p.root }

// Segments are the segments the planned commit writes before its root, by
// name: every segment of the new root (a full commit), or only the changed
// shards' new ones (a commit by change).
func (p CommitPlan) Segments() map[SegName][]byte { return p.segs }

// RootObject is a commit by change's new root (empty for a full commit,
// whose root PrepareRoot builds from the manifest).
func (p CommitPlan) RootObject() Root { return p.rootObj }

// Lookups are the objects the planned commit looks up, in order.
func (p CommitPlan) Lookups() []string { return p.rels }

// foreignAt returns an index of next holding another volume's chunk that
// prev does not hold at that index (the smallest, for a stable refusal),
// from the plan's changed owners. Another volume is told by identity, name
// and id: a volume re-created under this name is another volume.
func (p CommitPlan) foreignAt(vol string, id VolumeID) (uint64, bool) {
	// The owners are distinct and ordered by their smallest changed index,
	// and at most one of them is this volume, so the first foreign owner is
	// one of the first two.
	for i := 0; i < len(p.owners) && i < 2; i++ {
		if o := p.owners[i]; !(o.owner == vol && o.id == id) {
			return o.first, true
		}
	}
	return 0, false
}

// ownerAt is the owner of the changed entries whose smallest index is i.
func (p CommitPlan) ownerAt(i uint64) string {
	for _, o := range p.owners {
		if o.first == i {
			return o.owner
		}
	}
	return ""
}

// RunCommit checks that every object the new root reaches is written by
// this session and unmarked (the new chunks of this volume against HEAD's
// current root, every segment, the root: see EnsureObject), then commits
// by one conditional update. An object present but written by another
// session, or marked for removal, is not prepared: EnsureObject reuses it
// first. Prev must build to HEAD's current root; a re-run after a lost
// reply finds a live commit applied and writes nothing. For a stop, the caller
// reads HEAD after an unknown outcome: detached at its claim means stopped;
// it never resumes serving without that read.
func RunCommit(ctx context.Context, st HeadStore, os ObjectStore, vol string, me HolderID, req CommitRequest, cause HeadWriteCause) (Head, error) {
	plan, err := req.planned(vol, !req.ObjectsChecked)
	if err != nil {
		return Head{}, err
	}
	return runTransition(ctx, st, cause, func(h Head) (Head, bool, error) {
		return commitChecked(ctx, h, os, vol, me, req, plan, !req.ObjectsChecked, false)
	})
}

// planned returns req's plan: req.Plan when set, else built here. A plan
// without its object lookups is refused when lookups must run.
func (req CommitRequest) planned(vol string, lookups bool) (CommitPlan, error) {
	if req.Plan == nil {
		return PlanCommit(vol, req, lookups)
	}
	if lookups && !req.Plan.lookups {
		return CommitPlan{}, errors.New("layout: an unchecked commit needs a plan with its object lookups")
	}
	return *req.Plan, nil
}

// CheckCommitObjects runs RunCommit's checks of req against h, the object
// lookups included, without the update. It is run in the open session after
// its last upload, with the caller's budget rather than the HEAD update's:
// no cleaning can begin while the session is open, so what it found holds
// until that session's commit. A commit already applied passes.
//
// It adopts what an earlier session of this volume wrote: an object present
// under its name, of h's volume, but stamped by another session or marked,
// is re-stamped to req.Session by one conditional update (as EnsureObject
// reuses an object it finds), so a cut whose upload outlived its session
// (a request that ran out of time and aborted it) commits it without
// sending it again. The name is the content's hash and an entry exists only
// once complete, so the bytes are the ones the commit names. An object of
// another volume, or absent, is refused as before.
func CheckCommitObjects(ctx context.Context, h Head, os ObjectStore, vol string, me HolderID, req CommitRequest) error {
	plan, err := req.planned(vol, true)
	if err != nil {
		return err
	}
	_, _, err = commitChecked(ctx, h, os, vol, me, req, plan, true, true)
	return err
}

// commitChecked is the commit of req against h after its checks; lookups
// says whether the object lookups run. Apart from those lookups, its work
// does not grow with the chunk count: everything computed from the request
// alone is in plan. adopt re-stamps this volume's objects written by another
// session (CheckCommitObjects only; never inside the HEAD step).
func commitChecked(ctx context.Context, h Head, os ObjectStore, vol string, me HolderID, req CommitRequest, plan CommitPlan, lookups, adopt bool) (Head, bool, error) {
	if next, changed, err := h.Commit(me, req.Session, plan.root, req.Position, req.Snapshot, req.Meta, req.State); err != nil || !changed {
		return next, changed, err // refused, or already applied: no lookups
	}
	// The base is HEAD's current root. Before any commit there is none
	// and the previous manifest must be empty; after one (even of an
	// empty image, which is a real root) the previous manifest must
	// build to it.
	if h.Current == nil {
		if !plan.prevEmpty {
			return Head{}, false, ErrStaleBase
		}
	} else if plan.base != *h.Current {
		return Head{}, false, ErrStaleBase
	}
	if i, ok := plan.foreignAt(vol, h.VolumeID); ok {
		return Head{}, false, fmt.Errorf("%w: index %d names %s's chunk", ErrForeignRefAdded, i, plan.ownerAt(i))
	}
	if lookups {
		// A commit that was not checked first looks up every new chunk here,
		// inside the HEAD step's fixed limit: work that grows with the
		// volume. Every production commit is checked first (fixed-limits
		// table, the unchecked-commit row, and its caller guard); a new
		// caller must check first too.
		if err := allOwnedBySession(ctx, os, plan.rels, req.Session, h.VolumeID, adopt && !plan.named); err != nil {
			return Head{}, false, err
		}
	}
	next, changed, err := h.Commit(me, req.Session, plan.root, req.Position, req.Snapshot, req.Meta, req.State)
	if err == nil && changed {
		next = next.withManifestBytes(req.Snapshot, req.ManifestBytes, req.V11)
	}
	return next, changed, err
}

// withManifestBytes records the committed root's manifest size: HEAD's
// CurrentBytes (nil: unknown, also when an earlier commit knew it), and the
// size of the snapshot this commit named, written once. A v1.1 commit (v11)
// writes HEAD version 1, the size known or not; a size is a v1.1 field.
func (h Head) withManifestBytes(snapshot string, size *uint64, v11 bool) Head {
	h = h.clone() // the snapshot map is shared with the HEAD it came from
	if (v11 || size != nil) && h.Version < HeadVersion1 {
		h.Version = HeadVersion1
	}
	h.CurrentBytes = cloneSize(size)
	if s, ok := h.Snapshots[snapshot]; snapshot != "" && ok && s.ManifestBytes == nil {
		s.ManifestBytes = cloneSize(size)
		h.Snapshots[snapshot] = s
	}
	return h
}

// commitVerifyParallel bounds the object lookups one commit runs at once.
// A first snapshot of a large volume names one new chunk per 4 MiB (about
// 262k for 1 TiB); checked one round trip at a time that outlasts the cut's
// whole budget, on every retry.
const commitVerifyParallel = 32

// allOwnedBySession checks that every rel exists, is written by session and
// is unmarked (with adopt, after re-stamping one of volume written by
// another session or marked: ownedOrAdopted), with at most
// commitVerifyParallel lookups in flight. It is
// all-or-nothing, like a serial check: the first failing rel in rels order
// decides the error (a lookup error before a "not prepared"), so the result
// does not depend on which lookup finished first. Once any lookup fails no
// new one starts: lookups start in rels order, so every rel before a failure
// has already started and is waited for, and the first failure in order is
// still the one reported.
func allOwnedBySession(ctx context.Context, os ObjectStore, rels []string, session string, volume VolumeID, adopt bool) error {
	type outcome struct {
		done bool
		ok   bool
		err  error
	}
	got := make([]outcome, len(rels))
	sem := make(chan struct{}, commitVerifyParallel)
	var wg sync.WaitGroup
	var failed atomic.Bool
	for i, rel := range rels {
		sem <- struct{}{}
		if failed.Load() {
			<-sem
			break
		}
		wg.Add(1)
		go func(i int, rel string) {
			defer wg.Done()
			defer func() { <-sem }()
			var ok bool
			var err error
			if adopt {
				ok, err = ownedOrAdopted(ctx, os, rel, session, volume)
			} else {
				ok, err = ownedBySession(ctx, os, rel, session)
			}
			got[i] = outcome{done: true, ok: ok, err: err}
			if ok && err == nil {
				// One completed object from this plan, after every ownership
				// and conditional-adoption guard. Failed attempts never renew.
				if progress, observes := os.(interface {
					CommitObjectVerified(context.Context, string)
				}); observes {
					progress.CommitObjectVerified(ctx, rel)
				}
			}
			if err != nil || !ok {
				failed.Store(true)
			}
		}(i, rel)
	}
	wg.Wait()
	for i, rel := range rels {
		if !got[i].done {
			break // not started: the failure that stopped the starts came earlier
		}
		if got[i].err != nil {
			return fmt.Errorf("layout: look up %s: %w", rel, got[i].err)
		}
		if !got[i].ok {
			return fmt.Errorf("%w: %s (absent, written by another session, or marked)", ErrNotPrepared, rel)
		}
	}
	if failed.Load() {
		return errors.New("layout: commit object check stopped without its failure") // unreachable: refuse, never pass
	}
	return nil
}

func (m SnapshotMeta) clone() SnapshotMeta {
	if m.Operation != nil {
		copy := *m.Operation
		m.Operation = &copy
	}
	if m.Labels != nil {
		l := make(map[string]string, len(m.Labels))
		for k, v := range m.Labels {
			l[k] = v
		}
		m.Labels = l
	}
	return m
}
