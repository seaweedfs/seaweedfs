# Retention-only maintenance integration control

`maintenance-retention-only.json` is pinned by
`TestMaintenanceStatusRealPassAndTimeout/retention-only` in the sibling test.
It is the Maintenance portion of the real public-provider status after the
production `newChunkMaintenance(..., collect=false, ...)` callback completes.

The guard seeds an orphan chunk, root and segment, kicks the holder loop,
requires no cleaner lookup, and proves the HEAD and all three objects remain.
The callback succeeds (`passesOk: 1`, empty error); `headGen: 0` and the zero
counts must NOT be classified as a completed cleaning or an orphan-free store.

Only `lastPass.atNs` is normalized to 1 after asserting that the actual end time
is positive. A consumer control must use a matching injected evaluation time
(or replace the timestamp with its fresh clock) and require unknown specifically
for missing cleaning evidence. Otherwise a stale-time rejection could hide a
bad passesOk-only classifier. The consumer should read this fixture rather than
invent a second retention-only response.