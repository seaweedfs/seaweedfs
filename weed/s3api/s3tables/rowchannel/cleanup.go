package rowchannel

import (
	"context"
)

// Trim deletes the batches through the sequence through and the pages that
// hold only those. The caller passes a durable committed watermark: what it
// covers is never read again.
func (in *Ingester) Trim(ctx context.Context, t Table, through uint64) error {
	state, _, err := in.Read(ctx, t)
	if err != nil {
		return err
	}
	through = min(through, state.Head.Sequence)
	pages, err := in.listPages(ctx, t)
	if err != nil {
		return err
	}
	for _, pf := range pages {
		if pf.first > through {
			continue
		}
		p, err := in.readPage(ctx, t, pf.first, pf.last)
		if err != nil {
			return err
		}
		for _, ref := range p.Refs {
			if ref.Sequence <= through {
				if err := in.deleteFile(ctx, t.batchesDir(), ref.BatchID); err != nil {
					return err
				}
			}
		}
		if pf.last <= through {
			if err := in.deleteFile(ctx, t.pagesDir(), pageName(pf.first, pf.last)); err != nil {
				return err
			}
		}
	}
	for _, ref := range state.Ring {
		if ref.Sequence <= through {
			if err := in.deleteFile(ctx, t.batchesDir(), ref.BatchID); err != nil {
				return err
			}
		}
	}
	return nil
}

// SweepOrphans deletes the batch files no reservation, ring or page names:
// uploads whose reservation was revoked or released. The files are listed
// before the channel is read, so a file being published is still reserved
// in the state read.
func (in *Ingester) SweepOrphans(ctx context.Context, t Table) (int, error) {
	files, err := in.listFiles(ctx, t.batchesDir())
	if err != nil || len(files) == 0 {
		return 0, err
	}
	state, _, err := in.Read(ctx, t)
	if err != nil {
		return 0, err
	}
	referenced := make(map[string]bool)
	for _, r := range state.Reservations {
		referenced[r.BatchID] = true
	}
	for _, ref := range state.Ring {
		referenced[ref.BatchID] = true
	}
	pages, err := in.listPages(ctx, t)
	if err != nil {
		return 0, err
	}
	for _, pf := range pages {
		p, err := in.readPage(ctx, t, pf.first, pf.last)
		if err != nil {
			return 0, err
		}
		for _, ref := range p.Refs {
			referenced[ref.BatchID] = true
		}
	}
	swept := 0
	for _, f := range files {
		if referenced[f.Name] {
			continue
		}
		if err := in.deleteFile(ctx, t.batchesDir(), f.Name); err != nil {
			return swept, err
		}
		swept++
	}
	return swept, nil
}

// Reconcile is the periodic pass over a channel: it revokes overdue
// reservations, pages a ring above half its capacity and sweeps orphaned
// batches, so a channel recovers even while no admission succeeds.
func (in *Ingester) Reconcile(ctx context.Context, t Table) error {
	if _, err := in.RevokeExpired(ctx, t); err != nil {
		return err
	}
	if err := in.Page(ctx, t); err != nil {
		return err
	}
	_, err := in.SweepOrphans(ctx, t)
	return err
}
