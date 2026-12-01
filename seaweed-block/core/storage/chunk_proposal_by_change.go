package storage

// sameProposalByChange decides whether a commit by change landed in cur,
// without comparing whole chunk maps (V4-B PR 4; the rule is SegCut's
// "proposal landed" decision, the model's existing row): O(C) in the cut's
// changed and equal-marked chunks. The proposal landed iff
//
//  1. cur's generation is past the base the CAS expected (baseGen);
//  2. every identity field the full comparison has is equal: epoch, holder,
//     position, the detached state and who detached, the chunk size and the
//     manifest's chunk count;
//  3. for every changed index cur names exactly the new reference (nothing,
//     for a chunk the change made zeros);
//  4. for every candidate the cut marked equal to its base reference, cur
//     names that base reference, or nothing when the base named nothing (a
//     zero chunk marked equal to an absent base); a mark assumes it, and
//     without the check an index another writer changed would be marked
//     published under a hash HEAD does not name.
//
// Indices the cut neither changed nor marked carry marks set by earlier
// landings and are not compared. cur's chunks are read through ref (a lookup
// in whatever representation the caller has: a map, the ref table).
func sameProposalByChange(cur, ident chunkHead, baseGen uint64, ref func(idx uint64) (chunkRef, bool),
	changes, marked map[uint64]*chunkRef) bool {
	return cur.Gen > baseGen && sameByChange(cur, ident, ref, changes, marked)
}

// sameByChange is sameProposalByChange without the generation (conditions
// 2-4): a no-op cut, which commits nothing, compares HEAD with its base so.
func sameByChange(cur, ident chunkHead, ref func(idx uint64) (chunkRef, bool), changes, marked map[uint64]*chunkRef) bool {
	if cur.Epoch != ident.Epoch || cur.Holder != ident.Holder || cur.RemoteLSN != ident.RemoteLSN ||
		cur.ChunkBytes != ident.ChunkBytes || cur.ManifestChunkCount != ident.ManifestChunkCount {
		return false
	}
	if chunkHeadIsDetached(cur) != chunkHeadIsDetached(ident) || (cur.DetachedBy == nil) != (ident.DetachedBy == nil) ||
		(cur.DetachedBy != nil && (cur.DetachedBy.Holder != ident.DetachedBy.Holder || cur.DetachedBy.Epoch != ident.DetachedBy.Epoch)) {
		return false
	}
	same := func(a, b chunkRef) bool { return a.Key == b.Key && a.SHA256 == b.SHA256 && a.Encoding == b.Encoding }
	// names reports whether cur names exactly want at idx (nil: nothing).
	names := func(idx uint64, want *chunkRef) bool {
		got, ok := ref(idx)
		if want == nil {
			return !ok
		}
		return ok && same(got, *want)
	}
	for idx, want := range changes {
		if !names(idx, want) {
			return false
		}
	}
	for idx, base := range marked {
		if !names(idx, base) {
			return false
		}
	}
	return true
}
