# v1.0.0 authority store files of the master

Generated once by `TestWriteGoldenV100Authority` (`golden_v100_test.go`), run with `SW_GOLDEN_WRITE` on a checkout of the tag **v1.0.0**, commit **bef007fddf341944faa2eb0ed36e1b3aefda96e8**, on Linux (these stores sync their directories). The inputs are fixed. The files are never regenerated on main.

They are the durable authority lines (`*.v3auth.json`) and the forced-move lost ranges (`*.lostrange.json`).

`workspace/` holds three workspace lines, written through the publisher at a fixed clock with a stored clock-skew margin:
- `wl`: a live lease;
- `wa`: revoked, with its ACK, not moved;
- `wm`: moved clean and then forced, which leaves two move records (stored as `OldHolder`/`NewHolder`) and a lost range.

`TestAuthorityDecisionsOverTheV100WorkspaceLines` reloads them and checks the decisions: the recorded holder's renewal is granted, the clean move is issued on the recorded ACK, and both move ids are issued.

Primary evidence: what a workspace move writes is pinned here. `wm.v3auth.json` carries the primary evidence of its moves, kind 3 after the forced move, and it is covered by the file's bytes and blob hash. Replicated promotion evidence is not pinned; replication is not supported in v1.0.x.

A master upgraded first reads these files. The checks:
- the store writes the same files for the same inputs;
- the store reads the files back as the same records;
- each file's git blob hash matches the one written on the tag.

A failing check is fixed by restoring the store, or by the format path (a version bump, and a refusal of the old format first), never by rewriting a fixture.
