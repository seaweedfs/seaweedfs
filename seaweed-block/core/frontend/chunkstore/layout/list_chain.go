package layout

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ListCursor is HEAD's bounded continuation. Generation identifies the
// publishing attempt, not subsequent cursor writes. The immutable page repeats
// these facts, so a valid page from another chain is never executable here.
type ListCursor struct {
	Ref        ListRef         `json:"ref"`
	Kind       ListKind        `json:"kind"`
	Producer   string          `json:"producer"`
	Generation uint64          `json:"generation"`
	Target     *SnapshotTarget `json:"target,omitempty"`
}

func (c ListCursor) check() error {
	if err := c.Ref.check(); err != nil {
		return err
	}
	return checkListContext(c.Kind, c.Producer, c.Generation, c.Target)
}
func (c ListCursor) clone() *ListCursor {
	if c.Target != nil {
		t := *c.Target
		c.Target = &t
	}
	return &c
}
func sameTarget(a, b *SnapshotTarget) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}
func sameList(a, b *ListCursor) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Ref == b.Ref &&
		a.Kind == b.Kind && a.Producer == b.Producer && a.Generation == b.Generation && sameTarget(a.Target, b.Target)
}

// ListPageReader preflights declared size and rejects returned bytes above
// MaxListPageBytes. The blob adapter trusts its backend for allocation during
// GET; this interface does not promise a capped streaming read. Missing is
// distinct from an empty, successfully completed chain.
type ListPageReader interface {
	ReadListPage(context.Context, ListRef) ([]byte, bool, error)
}

var ErrListPageMissing = errors.New("layout: list continuation is missing; work remains pending")

// ErrIntentPageGone: HEAD's list slot holds a published snapshot delete
// intent whose page the filer answers as not found. Retrying cannot clear
// the slot; only a repair can.
var ErrIntentPageGone = errors.New("layout: the published delete intent's page is gone")

// ListSlotRefusal refuses work that needs HEAD's list slot while h.List
// holds a list. A snapshot delete intent whose page reads as missing (the
// filer's not-found answer, as its consumption reads it) while HEAD, read
// again after that answer, still names it at the same generation is
// ErrIntentPageGone, naming the intent: cleaning removes a page only once
// HEAD no longer reaches it. Anything else, a read error or a timeout
// included, is ErrBusy. It writes nothing.
func ListSlotRefusal(ctx context.Context, st ListChainStore, h Head) error {
	c := h.List
	if c == nil || c.Kind != ListSnapshotDeleteIntent || c.Target == nil {
		return ErrBusy
	}
	if _, err := readListPage(ctx, st, h.VolumeID, *c); !errors.Is(err, ErrListPageMissing) {
		return ErrBusy
	}
	now, found, err := st.ReadHead(ctx)
	if err != nil || !found || now.Gen != h.Gen || !sameList(now.List, c) {
		return ErrBusy
	}
	return fmt.Errorf("%w: intent %s@%d, page %s", ErrIntentPageGone, c.Target.Name, c.Target.Gen, c.Ref.Hash)
}

func readListPage(ctx context.Context, r ListPageReader, volume VolumeID, c ListCursor) (ListPage, error) {
	if err := c.check(); err != nil {
		return ListPage{}, err
	}
	raw, found, err := r.ReadListPage(ctx, c.Ref)
	if err != nil {
		return ListPage{}, err
	}
	if !found {
		return ListPage{}, ErrListPageMissing
	}
	p, err := DecodeListPage(raw, c.Ref, volume)
	if err != nil {
		return ListPage{}, err
	}
	if p.Kind != c.Kind || p.Producer != c.Producer || p.Generation != c.Generation || !sameTarget(p.Target, c.Target) {
		return ListPage{}, fmt.Errorf("%w: list continuation context", ErrIdentity)
	}
	reportMaintenanceRead(ctx)
	return p, nil
}

// ReadListChain walks at most MaxListPages bounded pages, holding one page at
// a time. visit observes reachability; it must not execute candidate effects.
func ReadListChain(ctx context.Context, r ListPageReader, volume VolumeID, c ListCursor, visit func(ListRef, ListPage) error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p, err := readListPage(ctx, r, volume, c)
		if err != nil {
			return err
		}
		if visit != nil {
			if err := visit(c.Ref, p); err != nil {
				return err
			}
		}
		if p.Next == nil {
			return nil
		}
		c.Ref = *p.Next
	}
}

// ListChainStore uses the same exclusive data-first object writes, session
// tags and conditional HEAD as manifest publication. No separate authority.
type ListChainStore interface {
	HeadStore
	ObjectStore
	ListPageReader
}

// ErrQueueFull is retryable backpressure: the bounded pending-list slot
// remains owned by its current work. No references were dropped.
var ErrQueueFull = fmt.Errorf("%w: pending list queue is full", ErrBusy)

func listSession(h Head, me HolderID, session, kind string) error {
	if err := h.holderErr(me); err != nil {
		return err
	}
	if session == "" || h.Activity != (Activity{Kind: kind, Session: session}) {
		return ErrNoSession
	}
	return nil
}

// ListStageRequestTimeout is VolDelSweep r3's RT: each staging attempt starts
// its own deadline before HEAD is read, including its subsequent object write.
// This bounds client waiting; it cannot cancel an already queued server apply.
const ListStageRequestTimeout = 30 * time.Second

// StageListPage writes a bounded page in the already-open snap session.
// Ending the session during I/O may leave an orphan, but cannot authorize
// its later publication: that CAS checks the original generation/session.
func StageListPage(ctx context.Context, st ListChainStore, me HolderID, session string, p ListPage) (ListRef, error) {
	if p.Kind == ListSnapshotDeleteIntent {
		return ListRef{}, fmt.Errorf("%w: use non-retagging snapshot-delete staging", ErrIdentity)
	}
	ctx, cancel := context.WithTimeout(ctx, ListStageRequestTimeout)
	defer cancel()
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return ListRef{}, err
	}
	if !found {
		return ListRef{}, ErrHeadAbsent
	}
	if err := listSession(h, me, session, ActSnap); err != nil {
		return ListRef{}, err
	}
	if h.Gen == ^uint64(0) || p.VolumeID != h.VolumeID || p.Producer != session || p.Generation != h.Gen+1 {
		return ListRef{}, ErrIdentity
	}
	raw, err := p.Encode()
	if err != nil {
		return ListRef{}, err
	}
	ref, _ := p.Ref()
	rel, _ := ref.Path()
	if err := EnsureObject(ctx, st, rel, raw, session); err != nil {
		return ListRef{}, err
	}
	return ref, nil
}

// RunPublishList authenticates every durable page before sending the one HEAD
// CAS. The caller retains the same base/cursor after an unknown reply. This
// function never abandons a session, removes pages, or turns absence at the
// original generation into proof that an outstanding CAS cannot land.
func RunPublishList(ctx context.Context, st ListChainStore, me HolderID, session string, base uint64, c ListCursor) (Head, error) {
	if c.Kind == ListSnapshotDeleteIntent {
		return Head{}, fmt.Errorf("%w: snapshot deletion requires the atomic intent transition", ErrIdentity)
	}
	h, err := runTransition(ctx, st, CauseListPublish, func(h Head) (Head, bool, error) {
		if err := listSession(h, me, session, ActSnap); err != nil {
			return Head{}, false, err
		}
		if sameList(h.List, &c) {
			return h, false, nil
		}
		if h.Gen != base || base == ^uint64(0) || c.Generation != base+1 || c.Producer != session {
			return Head{}, false, ErrPrecondition
		}
		if h.List != nil {
			return Head{}, false, ErrQueueFull
		}
		if err := ReadListChain(ctx, st, h.VolumeID, c, nil); err != nil {
			return Head{}, false, err
		}
		next, _, err := h.StampSnapshotGenerations()
		if err != nil {
			return Head{}, false, err
		}
		next.Version, next.List = HeadVersion1, c.clone()
		return next, true, nil
	})
	if err == nil {
		return h, nil
	}
	// A refused resend may follow an earlier landed send. Reachability wins
	// over the reply; no cleanup is performed even if settlement cannot read.
	observed, found, readErr := st.ReadHead(ctx)
	if readErr == nil && found && sameList(observed.List, &c) {
		return observed, nil
	}
	return Head{}, err
}

// ConsumeListPage executes one authenticated page under the existing cleaning
// exclusion, then advances its persisted cursor. apply must finish idempotent,
// independently authorized effects before returning nil: a crash or refused
// CAS repeats the page. It must not treat candidate membership as delete
// authority. No object retirement occurs here.
func ConsumeListPage(ctx context.Context, st ListChainStore, me HolderID, session string, apply func(context.Context, ListPage) error) (bool, error) {
	h, err := RunAdvanceList(ctx, st, me, session, apply)
	return err == nil && h.List == nil, err
}

// RunAdvanceList reads an authenticated page, finishes its idempotent effects,
// then conditionally advances the exact observed continuation. A lost reply is
// settled before reporting success. Retirement is a separate reachable-set check.
func RunAdvanceList(ctx context.Context, st ListChainStore, me HolderID, session string, apply func(context.Context, ListPage) error) (Head, error) {
	var next *ListCursor
	attempted := false
	h, err := runTransition(ctx, st, CauseListAdvance, func(h Head) (Head, bool, error) {
		if err := listSession(h, me, session, ActClean); err != nil {
			return Head{}, false, err
		}
		if h.List == nil {
			return h, false, nil
		}
		if h.Gen == ^uint64(0) {
			return Head{}, false, ErrPrecondition
		}
		if h.List.Kind == ListSnapshotDeleteIntent {
			return Head{}, false, fmt.Errorf("%w: use the persisted delete-intent consumer", ErrIdentity)
		}
		if apply == nil {
			return Head{}, false, fmt.Errorf("%w: list consumer needs an executor", ErrMalformed)
		}
		c := *h.List.clone()
		p, err := readListPage(ctx, st, h.VolumeID, c)
		if err != nil {
			return Head{}, false, err
		}
		// Keep the authenticated continuation independent of executor memory.
		if p.Next != nil {
			next = c.clone()
			next.Ref = *p.Next
		}
		if err := apply(ctx, p); err != nil {
			return Head{}, false, err
		}
		n := h.clone()
		n.List = next
		attempted = true
		return n, true, nil
	})
	if err == nil {
		return h, nil
	}
	if attempted {
		observed, found, readErr := st.ReadHead(ctx)
		if readErr == nil && found && sameList(observed.List, next) && listSession(observed, me, session, ActClean) == nil {
			return observed, nil
		}
	}
	return Head{}, err
}
