# v1.0.0 filer entries of the layout store

`entries.json` was generated once by `TestWriteGoldenV100Entries` (`golden_v100_test.go`), run with `SW_GOLDEN_WRITE` on a checkout of the tag **v1.0.0**, commit **bef007fddf341944faa2eb0ed36e1b3aefda96e8**. It is never regenerated on main.

The life it records, from fixed inputs:
1. create a volume: its VOLUME and its unclaimed HEAD;
2. claim it;
3. open a snap session and write one chunk, its segment and its root;
4. commit, naming the snapshot `daily`;
5. mark the chunk for cleaning. The segment and root stay unmarked, with no mark attribute at all.

Each entry is recorded as its path, its inline content (base64), its chunk file ids and its extended attributes (`swb.layout.kind`, `volume`, `gen`, `session`, `mark`). Times are not recorded.

The checks:
- `TestLayoutStoreWritesTheV100Entries`: today's store writes the same entries and attributes.
- `TestLayoutStoreReadsTheV100Entries`: today's store reads the VOLUME, the HEAD and every object's attributes. The unmarked objects read as unmarked, and the chunk carries its mark.
- `TestGoldenEntriesAreTheV100File`: the fixture's git blob hash.

A failing check is fixed by restoring the writer, or by the format path (a version bump, and a refusal of the old format first), never by rewriting the fixture.
