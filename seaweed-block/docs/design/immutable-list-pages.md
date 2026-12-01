# Immutable cleaning and intent list pages

This Draft codec prepares persisted metadata; it has no storage writer,
HEAD publication, retirement or cleaner caller. Those transitions require
the page-chain crash refinement before integration.

Version 1 is compact canonical JSON with keys in this order:
`version, volume_id, kind, producer, generation, pages, next?, target?, entries`.
Each reference is `{hash, pages}`. A snapshot target is `{name, gen}`.
Kinds are `drop`, `upload-intent`, and `snapshot-delete-intent`; the last
requires a captured nonzero snapshot incarnation. The enclosing full volume
ID binds it to its volume. The producer is an opaque identifier, not authority.

The object name is SHA-256 of `swblock:list-page:v1` followed by a NUL and
the exact canonical bytes, stored under `lists/<lowercase hex hash>`.
The decoder checks the reference hash, full volume ID and remaining-page
count. Entries are strictly sorted unique canonical owned root/segment/chunk
paths, not HEAD, VOLUME, another list or arbitrary paths. Consumers must still
check live roots and retain the existing Stat/HEAD/conditional Mark/Delete
ordering; listing a name gives no right to remove it.

Format ceilings (not time limits): 1 MiB per encoded page, 4,096 entries per
page, 4,096 pages per chain, 256 producer bytes. A tail has pages=1 and no next;
a non-tail has pages=next.pages+1. One read/encode allocates one bounded page,
not a volume-sized chain. A producer reaching a ceiling must refuse before
its effect, never truncate or omit required work. These explicit ceilings
are proposed for format review and must be confirmed before declaration.

A chain reader also validates producer/kind/target/generation consistency
across pages; this codec checks one page only. The future consumer may
advance progress only after completing its effects. An unread continuation
must remain reachable until retirement is authorized. Neither an absent page
nor malformed metadata may mean empty/completed work.

Fixed files in `layout/testdata/list-page-v1` cover a drop page, upload intent,
and a two-page snapshot-delete intent. Their independent SHA-256 names are
pinned in tests. Negative controls exercise truncation, unknown/duplicate
fields, kind confusion, identity/hash mismatch, counts, canonical ordering,
forbidden paths and size/entry limits. Unknown newer versions are refused.

The fallback cleaner stays a full mark/sweep until a separately reviewed
switch, made safe for reachable list/intent objects. Nothing in this codec
starts that switch or weakens existing reclamation protections.