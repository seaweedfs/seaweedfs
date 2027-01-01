package util

import "context"

// MaxChunkBuffers is the most chunks one chunked upload holds in memory at
// once, reading the next while earlier ones are stored.
const MaxChunkBuffers = 4

// GatewayUploadCharge returns the bytes a gateway (S3 or filer) upload reserves
// against its in-flight upload budget.
//
// A request never holds more than its chunk buffers: at most MaxChunkBuffers
// chunks, and with a budget no more than it was charged for (ChunkBuffers). So
// a known length is charged min(length, MaxChunkBuffers*chunk), not its
// declared size, or a multi-GB PUT would wait for an idle gateway. An unknown
// length (chunked transfer) counts as one chunk.
// When the budget limit is positive the charge is also capped at half of it
// (and at least 1 byte), as the volume server does: charged the whole limit, a
// request would only be admitted on an idle server; charged half, it is admitted
// while at most half the budget is in use. With limit 0 the charge is still
// computed, because the byte counters are kept for metrics and circuit breakers.
func GatewayUploadCharge(declared, chunk, limit int64) int64 {
	charge := min(CountedUploadSize(declared, chunk), MaxChunkBuffers*chunk)
	if limit > 0 {
		charge = min(charge, max(limit/2, 1))
	}
	return charge
}

type uploadChargeKey struct{}

// WithUploadCharge records on ctx the bytes a gateway reserved for an upload
// against its in-flight upload budget, so the upload holds no more chunk
// buffers than that; see ChunkBuffers. Record it only when the budget is
// enforced: without one the charge only feeds the gauges.
func WithUploadCharge(ctx context.Context, charged int64) context.Context {
	return context.WithValue(ctx, uploadChargeKey{}, charged)
}

// UploadCharge is the charge that WithUploadCharge recorded on ctx, if any.
func UploadCharge(ctx context.Context) (charged int64, ok bool) {
	charged, ok = ctx.Value(uploadChargeKey{}).(int64)
	return charged, ok
}

// ChunkBuffers is how many chunk buffers an upload may hold at once: as many
// whole chunks as ctx says it was charged for, at least one and at most
// MaxChunkBuffers, or MaxChunkBuffers when ctx records no charge.
//
// The budget counts the charge, not the buffers, so without this an upload of
// unknown length, charged one chunk, held four, and a gateway admitting uploads
// up to its budget held several times the budget. With one buffer the next
// chunk is read once the previous one is stored.
func ChunkBuffers(ctx context.Context, chunk int64) int {
	charged, ok := UploadCharge(ctx)
	if !ok || chunk <= 0 {
		return MaxChunkBuffers
	}
	return int(min(max(charged/chunk, 1), MaxChunkBuffers))
}
