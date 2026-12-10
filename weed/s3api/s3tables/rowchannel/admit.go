package rowchannel

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// Admit stores b in the channel and publishes it: a durable reservation,
// the upload of the batch, then a durable publication that advances the
// head. generation is the channel generation the batch was validated in.
// It returns the published reference; once it does, the batch survives any
// failure of this process.
func (in *Ingester) Admit(ctx context.Context, t Table, generation uint64, b Batch) (BatchRef, error) {
	// One restage: a reservation revoked during a slow upload is reserved
	// again under a fresh ID, still in the validated generation.
	// The restage's reservation drops the revoked one's record: its
	// publication has ended.
	var revokedID string
	for attempt := 0; ; attempt++ {
		ref, batchID, err := in.admitOnce(ctx, t, generation, b, revokedID)
		if errors.Is(err, ErrRevoked) && attempt == 0 {
			revokedID = batchID
			continue
		}
		return ref, err
	}
}

func (in *Ingester) admitOnce(ctx context.Context, t Table, generation uint64, b Batch, replaces string) (BatchRef, string, error) {
	batchID := randomID()
	ref, err := in.admitAs(ctx, t, generation, b, batchID, replaces)
	return ref, batchID, err
}

func (in *Ingester) admitAs(ctx context.Context, t Table, generation uint64, b Batch, batchID, replaces string) (BatchRef, error) {
	data, header, err := encodeBatch(t, batchID, b)
	if err != nil {
		return BatchRef{}, err
	}
	res, state, err := in.reserveReplacing(ctx, t, generation, batchID, header.Bytes, replaces)
	if errors.Is(err, ErrThrottled) {
		// A full ring is paged by the request it turns away, so admission
		// resumes even when nothing else pages it.
		if pageErr := in.Page(ctx, t); pageErr != nil {
			glog.V(1).Infof("row ingest %s: page a full ring: %v", t.Root(), pageErr)
		}
	}
	if err != nil {
		return BatchRef{}, err
	}
	headerJSON, err := json.Marshal(header)
	if err != nil {
		in.release(ctx, t, res)
		return BatchRef{}, err
	}
	// An upload ends well within the retention of its reservation's
	// revocation, so a publication after it is told revoked from published.
	uploadCtx, cancel := context.WithTimeout(ctx, time.Unix(0, res.DeadlineNs).Add(revokedRetention/2).Sub(in.now()))
	err = in.writeFile(uploadCtx, t.batchesDir(), batchID, state.placement(), data, map[string][]byte{BatchHeaderKey: headerJSON}, batchMime)
	cancel()
	if err != nil {
		in.release(ctx, t, res)
		return BatchRef{}, err
	}
	ref, state, err := in.publish(ctx, t, res, BatchRef{
		BatchID:  batchID,
		Rows:     header.Rows,
		Bytes:    header.Bytes,
		SchemaID: header.SchemaID,
		SpecID:   header.SpecID,
	})
	switch {
	case errors.Is(err, ErrRevoked), errors.Is(err, ErrClosed), errors.Is(err, ErrNotEnabled):
		// Revoked, cancelled or discarded: no publication can name it any more.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockWait)
		if delErr := in.deleteFile(cleanupCtx, t.batchesDir(), batchID); delErr != nil {
			glog.Warningf("row ingest %s: delete unpublished batch %s: %v", t.Root(), batchID, delErr)
		}
		cancel()
		return BatchRef{}, err
	case err != nil:
		// The outcome is unknown: the reservation stays until a
		// revocation removes it with its batch.
		return BatchRef{}, err
	}
	if state.Limits.withDefaults().abovePagingMark(len(state.Ring)) {
		if err := in.Page(ctx, t); err != nil {
			glog.V(1).Infof("row ingest %s: page the ring: %v", t.Root(), err)
		}
	}
	return ref, nil
}

// reserve records a fresh reservation of batchID, revoking any reservation
// past its deadline in the same write.
func (in *Ingester) reserve(ctx context.Context, t Table, generation uint64, batchID string, size uint64) (Reservation, *State, error) {
	return in.reserveReplacing(ctx, t, generation, batchID, size, "")
}

// reserveReplacing is reserve dropping the revocation record of replaces,
// a revoked batch whose publication has ended.
func (in *Ingester) reserveReplacing(ctx context.Context, t Table, generation uint64, batchID string, size uint64, replaces string) (Reservation, *State, error) {
	token := randomID()
	var res Reservation
	var revoked, earlier []Reservation
	state, err := in.mutate(ctx, t, func(s *State) (bool, error) {
		res = Reservation{}
		earlier, revoked = append(earlier, revoked...), nil
		if i := s.reservation(batchID); i >= 0 && s.Reservations[i].Token == token {
			res = s.Reservations[i]
			return false, nil
		}
		if s.State != StateOpen || s.Generation != generation {
			return false, ErrClosed
		}
		revoked = s.revokeExpired(in.now())
		if replaces != "" {
			s.Revoked = slices.DeleteFunc(s.Revoked, func(r Revocation) bool { return r.BatchID == replaces })
		}
		limits := s.Limits.withDefaults()
		if len(s.Ring)+len(s.Reservations) >= limits.RingCapacity ||
			len(s.Revoked)+len(s.Reservations) >= maxRevokedKept ||
			len(s.Reservations) >= limits.MaxReservations ||
			len(s.Reservations) > 0 && s.reservedBytes()+size > limits.MaxReservedBytes {
			if len(revoked) > 0 {
				return true, nil
			}
			return false, ErrThrottled
		}
		res = Reservation{
			BatchID:    batchID,
			Token:      token,
			Generation: s.Generation,
			DeadlineNs: in.now().Add(time.Duration(limits.ReservationTimeout) * time.Second).UnixNano(),
			Bytes:      size,
			After:      s.Head.Sequence,
		}
		s.Reservations = append(s.Reservations, res)
		return true, nil
	})
	if err == nil {
		in.deleteStaged(ctx, t, revokedBy(state, revoked, earlier))
	}
	if err == nil && res.Token == "" {
		// Only revocations were written: the channel is still full.
		err = ErrThrottled
	}
	return res, state, err
}

// revokeExpired drops the reservations past their deadline, records them as
// revoked, and returns them.
func (s *State) revokeExpired(now time.Time) []Reservation {
	s.pruneRevoked(now)
	var revoked []Reservation
	kept := s.Reservations[:0]
	for _, r := range s.Reservations {
		if r.DeadlineNs < now.UnixNano() {
			revoked = append(revoked, r)
			s.Revoked = append(s.Revoked, Revocation{BatchID: r.BatchID, DeadlineNs: r.DeadlineNs})
		} else {
			kept = append(kept, r)
		}
	}
	s.Reservations = kept
	return revoked
}

// publish consumes res and appends ref, numbered after the head, in one
// write. A publication already applied, as after a lost reply, returns the
// reference it stored.
func (in *Ingester) publish(ctx context.Context, t Table, res Reservation, ref BatchRef) (BatchRef, *State, error) {
	var published BatchRef
	var searchPages bool
	state, err := in.mutate(ctx, t, func(s *State) (bool, error) {
		published, searchPages = BatchRef{}, false
		i := s.reservation(res.BatchID)
		if i < 0 || s.Reservations[i].Token != res.Token {
			if stored, ok := s.ringRef(res.BatchID); ok {
				published = stored
				return false, nil
			}
			if !s.revoked(res.BatchID) && s.PagedThrough > res.After {
				searchPages = true
			}
			return false, ErrRevoked
		}
		if s.State != StateOpen || s.Generation != res.Generation {
			s.Reservations = append(s.Reservations[:i], s.Reservations[i+1:]...)
			return true, nil
		}
		s.Reservations = append(s.Reservations[:i], s.Reservations[i+1:]...)
		published = ref
		published.Sequence = s.Head.Sequence + 1
		published.AdmittedNs = in.now().UnixNano()
		s.Ring = append(s.Ring, published)
		s.Head.Sequence = published.Sequence
		s.Head.Rows += published.Rows
		s.Head.Bytes += published.Bytes
		return true, nil
	})
	if errors.Is(err, ErrRevoked) && searchPages {
		// Published, then paged before the reply was seen, or revoked and
		// no longer recorded: only pages covering every sequence since the
		// reservation tell which.
		if stored, found, pageErr := in.findPaged(ctx, t, res.After, res.BatchID); pageErr != nil {
			return BatchRef{}, nil, pageErr
		} else if found {
			return stored, state, nil
		}
	}
	if err != nil {
		return BatchRef{}, nil, err
	}
	if published.BatchID == "" {
		return BatchRef{}, nil, ErrClosed
	}
	return published, state, nil
}

// release gives a reservation back after its upload failed, even for a
// cancelled request, so it does not hold the channel until its deadline.
func (in *Ingester) release(ctx context.Context, t Table, res Reservation) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockWait)
	defer cancel()
	_, err := in.mutate(ctx, t, func(s *State) (bool, error) {
		i := s.reservation(res.BatchID)
		if i < 0 || s.Reservations[i].Token != res.Token {
			return false, nil
		}
		s.Reservations = append(s.Reservations[:i], s.Reservations[i+1:]...)
		return true, nil
	})
	if err != nil && !errors.Is(err, ErrNotEnabled) {
		glog.V(1).Infof("row ingest %s: release reservation %s: %v", t.Root(), res.BatchID, err)
		return
	}
	if err := in.deleteFile(ctx, t.batchesDir(), res.BatchID); err != nil {
		glog.V(1).Infof("row ingest %s: delete batch %s: %v", t.Root(), res.BatchID, err)
	}
}

// RevokeExpired revokes the reservations past their deadline. Their staged
// batches are deleted once the revocation is stored, so a late publication
// can never name them.
func (in *Ingester) RevokeExpired(ctx context.Context, t Table) (int, error) {
	var revoked, earlier []Reservation
	state, err := in.mutate(ctx, t, func(s *State) (bool, error) {
		earlier = append(earlier, revoked...)
		revoked = s.revokeExpired(in.now())
		return len(revoked) > 0, nil
	})
	if err != nil {
		return 0, err
	}
	revoked = revokedBy(state, revoked, earlier)
	in.deleteStaged(ctx, t, revoked)
	return len(revoked), nil
}

// revokedBy returns the reservations a mutation revoked: revoked, from the
// run whose state was stored, and those of earlier, from runs a lost reply
// or a changed entry repeated, that state, as stored after it, records as
// revoked and no longer reserves.
func revokedBy(state *State, revoked, earlier []Reservation) []Reservation {
	seen := make(map[Reservation]bool, len(revoked))
	for _, r := range revoked {
		seen[r] = true
	}
	for _, r := range earlier {
		if seen[r] {
			continue
		}
		seen[r] = true
		if state.reservation(r.BatchID) < 0 && state.revoked(r.BatchID) {
			revoked = append(revoked, r)
		}
	}
	return revoked
}

func (in *Ingester) deleteStaged(ctx context.Context, t Table, revoked []Reservation) {
	for _, r := range revoked {
		if err := in.deleteFile(ctx, t.batchesDir(), r.BatchID); err != nil {
			glog.Warningf("row ingest %s: delete revoked batch %s: %v", t.Root(), r.BatchID, err)
		}
	}
}
