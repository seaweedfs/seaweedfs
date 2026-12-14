# v1.0.0 layout encodings

Generated once by `TestWriteGoldenV100` (`golden_v100_test.go`), run with `SW_GOLDEN_WRITE` on a checkout of the tag **v1.0.0**, commit **bef007fddf341944faa2eb0ed36e1b3aefda96e8**. The inputs are fixed: volume ids, chunk payloads, snapshot metadata. They are never regenerated on main.

| file | what |
|---|---|
| head-unclaimed.bin | a new volume's HEAD |
| head-live-snapshots.bin | a claimed live HEAD with a current root, two snapshots (scheduled with labels and a dependent; pinned with an expiry) |
| head-snap-session.bin | the same HEAD with an open snap session |
| head-clean-session.bin | the same HEAD with an open cleaning session (a holder stopped mid-pass); `TestStartOverAV100CleaningHead` attaches over it |
| head-detached.bin | the same HEAD, detached |
| head-deleting.bin | the HEAD of a volume being deleted |
| head-tombstone.bin | a restore target's tombstone (deleted, idle) |
| volume.bin | a VOLUME record |
| root.bin, segment-0.bin | the root and segment of a two-chunk image |

`TestLayoutEncodingsAreTheV100Bytes` checks today's encoders against these bytes. `TestLayoutV100FixturesRoundTrip` checks that decode then encode returns them. `TestLayoutGoldenFixturesAreTheV100Files` checks their git blob hashes, so editing a fixture fails too. A failing check is fixed by restoring the encoder, or by the format path (a version bump, and a refusal of the old format first), never by rewriting a fixture.
