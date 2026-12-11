# Read-only verification on the production layout

For v1.0.1, this replaces v1.0.0's warning not to use `ops chunk verify` on the production layout. Resolve a logical name with `--master MASTER --volume NAME`, or inspect an explicit `<name>-<id8>` directory without the master. The full owner identity selects each referenced store, including borrowed restore chunks. `MasterIdentityChecked` discloses whether the full identity was compared with the master. With `--master`, an unresolved logical name leaves verification incomplete and exits 1. Without `--master`, an offline directory with no VOLUME record is a usage error and exits 2 without a missing-object finding. Uncertain dependent records suppress orphan conclusions. Verification remains read-only, including when it reports findings.


## List pages left by a v1.1 volume delete

v1.1 omitted `lists/` pages when deleting a volume. In v1.1.1,
`ops chunk verify --orphans` reports these names as `ORPHAN` only when the
same directory's authenticated HEAD says `deleted` and its generation is stable
through the final confirmation. Live or deleting volumes may have pending list
work and are not reported by this check. A listing/confirmation failure is not
permission to remove anything. The report reads names, not page payloads, and
never deletes objects. Exit 3 means findings, not automatic repair.

Inspect the exact old directory, rather than a logical name that may now name
a replacement:

```text
sw-block ops chunk verify --chunk-filer FILER --chunk-path /blocks --volume NAME-ID8 --orphans
```

For manual cleanup, first retain the report and the old directory's VOLUME and
HEAD records. Check the full VOLUME ID against the deleted volume's recorded ID,
the canonical `NAME-ID8` directory, and HEAD's `deleted` state. Ensure that no
holder or operator is still writing this incarnation. If any identity or state
is uncertain, leave the objects and investigate. A replacement with the same
logical name has a different full ID and must be left intact.

Using an administrator's `weed shell` connected to the same filer, remove only
the individual `lists/` leaf paths printed in that complete, stable report:

```text
fs.rm /blocks/NAME-ID8/lists/EXACT_REPORTED_HASH
```

Substitute the configured base and the exact reported directory/hash; repeat
for each reported page. Do not use recursion, a wildcard, or a logical-name
prefix. Do not remove HEAD, VOLUME, pool, root or segment objects as part of this
procedure. Run the same read-only verification again and retain its output.
Previously deleted roots can also appear as `MISSING`; this procedure authorizes
only the reported list-page leaves. A page landing later is reported on the next
scan; this cleanup makes no terminal-write-fence or scheduled-resweep promise.
