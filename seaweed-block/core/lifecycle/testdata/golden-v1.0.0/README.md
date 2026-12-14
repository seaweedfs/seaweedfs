# v1.0.0 lifecycle store files of the master

Generated once by `TestWriteGoldenV100Stores` (`golden_v100_test.go`), run with `SW_GOLDEN_WRITE` on a checkout of the tag **v1.0.0**, commit **bef007fddf341944faa2eb0ed36e1b3aefda96e8**, on Linux (these stores sync their directories). The inputs are fixed. The files are never regenerated on main.

The stores are volume records (`volumes/`), placement intents (`placements/`), node inventory (`nodes/`), deletion reservations (`deletions/`) and workspace bindings (`bindings/`).

A volume record's layout ids are minted at random by the store (CreateVolume refuses a given one). The write check therefore compares volume records with those ids blanked; every other byte of every file is compared as written.

A master upgraded first reads these files. The checks:
- the store writes the same files for the same inputs;
- the store reads the files back as the same records;
- each file's git blob hash matches the one written on the tag.

A failing check is fixed by restoring the store, or by the format path (a version bump, and a refusal of the old format first), never by rewriting a fixture.
