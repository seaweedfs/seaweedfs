package storage

import "context"

// casDeltaVia makes a test remote's commit by change go through its own
// CASHead (its hooks, faults, delays and counters): the change set applied
// to the inner remote's HEAD, as the remotes' CASHeadDelta defines it, then
// the wrapper's full CASHead. A wrapper that overrides CASHead only would
// otherwise see no commit at all from a layer that commits by change (the
// embedded remote's CASHeadDelta bypasses it).
func casDeltaVia(ctx context.Context, get func(context.Context) (chunkHead, error),
	cas func(context.Context, chunkHeadVersion, chunkHead) (uint64, error),
	expected chunkHeadVersion, next chunkHead, changes map[uint64]*chunkRef) (uint64, error) {
	h, err := get(ctx)
	if err != nil {
		return 0, err
	}
	applied, err := deltaMatchesNext(h, next, changes)
	if err != nil {
		return 0, err
	}
	next.Chunks = applied
	return cas(ctx, expected, next)
}

func (r *currentCutHeldRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, c map[uint64]*chunkRef) (uint64, error) {
	return casDeltaVia(ctx, r.fakeChunkRemote.GetHead, r.CASHead, e, n, c)
}

func (r *crashRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, c map[uint64]*chunkRef) (uint64, error) {
	return casDeltaVia(ctx, r.fakeChunkRemote.GetHead, r.CASHead, e, n, c)
}

func (r *fixedSpanRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, c map[uint64]*chunkRef) (uint64, error) {
	return casDeltaVia(ctx, r.fakeChunkRemote.GetHead, r.CASHead, e, n, c)
}

func (r *stepRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, c map[uint64]*chunkRef) (uint64, error) {
	return casDeltaVia(ctx, r.chunkRemote.GetHead, r.CASHead, e, n, c)
}

func (r *plainCASRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, c map[uint64]*chunkRef) (uint64, error) {
	return casDeltaVia(ctx, r.chunkRemote.GetHead, r.CASHead, e, n, c)
}

func (r *precopyTimedHeadRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, c map[uint64]*chunkRef) (uint64, error) {
	return casDeltaVia(ctx, r.fakeChunkRemote.GetHead, r.CASHead, e, n, c)
}

func (r *claimFaultRemote) CASHeadDelta(ctx context.Context, e chunkHeadVersion, n chunkHead, c map[uint64]*chunkRef) (uint64, error) {
	return casDeltaVia(ctx, r.ChunkRemote.GetHead, r.CASHead, e, n, c)
}
