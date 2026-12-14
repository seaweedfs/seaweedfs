# Snapshot operation receipt index

Snapshot operations use a bounded per-volume filer index and one small receipt
file per admitted sequence. The index is the authority for admission identity,
capacity, order and eligibility for retirement. A receipt file alone is never
authority. The implementation remains under development with the asynchronous
operation executor; this is not a release-branch compatibility promise.

```text
new ID -> CAS INDEX (allocate sequence; retire oldest flagged terminal if full)
       -> remove retired receipt -> exclusive create op-<sequence>
pending advance -> receipt owner/revision CAS
terminal advance -> receipt owner/revision CAS -> terminal flag in INDEX
missing indexed receipt -> same-intent retry -> HEAD binding? settle only
                                             -> otherwise create accepted intent
retired sequence -> operation_retired, even if its orphan file still exists
```

The binary index has a 48-byte header (magic/version, volume identity, revision,
next sequence, count and reserved zero bytes), followed by 73 bytes per slot:
8-byte sequence, full 32-byte request-key digest, full 32-byte intent commitment
and a one-byte terminal flag. Slots are in admission order. At 4096 slots the
inline body is exactly 299,056 bytes. Decode refuses malformed lengths, flags,
identities, revision attributes, repeated keys and non-monotonic sequences before
accepting the observation. Sequences and revisions never wrap.

The key commits to verb and client ID. The intent commits to snapshot name and
the caller's full canonical intent fingerprint, including when that caller
supplies an inconsistent name/fingerprint pair. No short hash is used. The
immutable instance derives from volume identity and admission sequence; it is
not separately stored in the index. Each receipt is at most 8192 bytes, and its
sequence-qualified filename cannot alias an earlier incarnation of the same
client ID. Its canonical bytes and attributes must agree with the index slot.

The bound counts accepted, running, stalled, succeeded and refused receipts.
At capacity, only the oldest terminal-flagged slot retires. A stalled operation
never retires. If no flag is set, admission checks for persisted terminal files
whose flag publication was interrupted and repairs one before retrying capacity;
otherwise it refuses retryably with `operation records full: 4096 pending`.
Flag publication may lag a durable terminal file, and a same-ID replay repairs
that lag before answering. A terminal flag never leads its file.

An uncertain index write or receipt write is retryable. Retrying the same ID
reads the index rather than allocating a second identity. If its receipt is
missing, the index's intent commitment still refuses changed intent. A creating
HEAD binding retains the sequence and full canonical intent fingerprint along
with instance, owner and original publication generation/epoch. That redundant
fingerprint lets settlement validate the index commitment before reconstructing
a missing receipt from the binding; it grants no separate publication authority.
Reconstruction is success-only and never performs another cut. Missing HEAD
refuses recovery. A missing terminal file without a matching binding is refused
as corruption, not reclassified as a fresh operation.

Retirement removes a slot in the same CAS that admits its replacement; receipt
cleanup follows. A crash can leave an orphan file but cannot make it answerable
or adoptable. Repair of a torn admission sweeps sequence-qualified orphan files
with bounded listing pages. A collector only deletes sequences below its
observed high water and absent from that index, so newer admissions cannot be
collected by an older observation. Conditional cleanup is idempotent. A removal
of an already settled, retired HEAD binding is allowed; a retained nonterminal
binding still settles before the HEAD removal. Handles bind volume identity,
client ID, verb, immutable instance and sequence. A retired sequence answers
typed `operation_retired` (HTTP 410), including after the client ID is reused.

## Resource costs

| Operation | Local memory | Filer I/O | Dependence on history or volume size |
| --- | --- | --- | --- |
| Admit / retire | O(K) compact index decode/copy; one small receipt | Read/CAS index, create receipt, conditional removal of retired receipt | K is fixed at 4096; independent of volume bytes and total past operations |
| Pending owner/state advance | O(K) index validation plus bounded receipt | Read index/receipt, CAS one receipt; no index rewrite | Same fixed K; no full-receipt table |
| Terminal advance | Same | Persist receipt first, then CAS terminal flag | Same fixed K |
| Poll / replay | O(K) index decode plus bounded receipt | HEAD liveness checks, index and one receipt lookup | Read-only polling; no worker or HEAD writes; closed incarnations refuse |
| Recover lagging terminal flag at capacity | Same | Up to K receipt lookups before a repair/refusal | Exceptional bounded scan; normal flagged retirement needs no receipt scan |
| Repair missing receipt / interrupted retirement | Same plus one 128-entry listing page and retained-sequence set | HEAD read, paged orphan listing and conditional removals, receipt create or binding settlement | Context-bounded recovery; no cross-process lock or unbounded tombstone list |

The fixed index body is rewritten on admission and flag publication. Temporary
Go decode/copy allocations exceed its serialized byte count; concurrent requests
multiply those allocations and CAS conflicts may require another attempt. No
native latency, peak-heap or whole-unit qualification is claimed by this design
note. Receipt bytes are not copied en masse at each transition. Asynchronous
catalog delete and native interruption qualification remain separate unit work.

## Delete target admission (development, not activated)

`AdmitSnapshotDeleteOperation` reads the indexed delete receipt before invoking
its target resolver. A retained pending or terminal receipt preserves the
original target and result, including across a new LayoutStore on another host.
Changed names refuse before resolution. Only new admission or a torn indexed
slot without its file resolves the entry again. The slot's existing full intent
commitment rejects a different generation during torn-file repair.

Delete receipts add `target_generation` as an explicit uint64 intent fact.
Their canonical SHA-256 fingerprint covers a fixed kind, name and generation;
the compact index's full intent commitment covers that name and fingerprint.
Field-only changes fail receipt validation; changing the fingerprint too fails
the index commitment. Create receipts omit the field and keep their bytes.
The index remains a 48-byte header and 73-byte slots. Delete receipt bodies gain
one bounded scalar; no history or root list is copied into the index.

The resolver must return the entry's persisted publishing generation after the
legacy stamping write; zero denotes initial absence and is retained as such.
Admission records an immutable initial-not-found refusal; an interrupted
refusal resumes without resolution. A zero absence fact cannot enter running,
stalled or succeeded and is never a valid snapshot incarnation. An admitted
nonzero target that has since disappeared succeeds without removing anything.
This low-level admission API does not execute a delete, start a daemon, stamp
HEAD, or claim crash/legacy integration qualification. Catalog and CLI callers,
V8's universal publishing-generation field, the target-qualified HEAD CAS and
its legacy stamp controls remain owed. The corresponding ledger rows are STUB.

## Operation incarnation and volume close

INDEX and all receipts live under
`<volume-root>/operations/<full-volume-id>-0000000000000001/`. The generation is
the immutable creation generation, not HEAD's current generation: `createHead`
exclusively writes the first HEAD at generation 1, later transitions increase
it, and a deleted full VolumeID is never reused. Reusing a display name creates
a different full VolumeID and a different operation namespace. Claims, cuts and
snapshot publications keep the same namespace.

Index readers first read the enclosing HEAD. Deleting/deleted HEAD refuses
before a receipt can grant authority; a missing HEAD with an existing index is
also refused. A never-created volume with neither HEAD nor INDEX keeps the
empty read-only query answer. Reads of retained handles and receipts recheck
HEAD before returning an outcome. Admission still checks HEAD after its INDEX
and receipt writes and refuses an observed close. A late remote publication
therefore lands in a permanently dead incarnation, never an accepted operation
or a replacement volume's namespace. The immutable deleted HEAD stays in place.

After ordered volume deletion, catalog GC removes receipt files conditional on
full volume ID and sequence, then INDEX conditional on full volume ID and kind.
An interrupted pass reruns, and a later pass collects any writes that arrived
after the earlier pass returned. GC cannot remove another volume incarnation.
HEAD, VOLUME and directories remain. No time window, remote transport drain,
or guarantee of "nothing arrives after END" decides safety. The two-executor
controls deliberately let the old write land, require closed-incarnation reads
to refuse, create a replacement under the same display name, and rerun dead
GC without changing the replacement's receipt. The old flat-directory layout
fails those same controls.

This is a development-only receipt path change; the earlier flat-directory
Draft data is not adopted or migrated. SnapVolDel rows 257-260 cover the per-incarnation refinement (safe, shared-path,
missing-recheck and sweep-by-volume controls). Rows 254-256 are superseded;
NoOrphanAfterEnd is not its target. GC visits only the incarnation whose own
HEAD was observed deleted, never every child of the operations parent; a sibling
without that death observation stays untouched. Whole-unit and native qualification remain separate.

## CLI-owned catalog logical delete

`BCatalog.RunSnapshotDeleteOperation` accepts an already admitted receipt. It
reads that exact volume/instance/sequence, checks intent and owner/revision,
then takes the existing running transition. It never resolves the name or
admits a new request. An interrupted attempt persists stalled state; cleanup
rereads only the captured incarnation, and another CLI host can resume it.

Without a work override the catalog uses the shared snapshot-delete intent
transition. It reads the retained `(name, gen)`, stages its root, segment and
locally owned chunk candidates as immutable pages, then calls
`RunDeleteSnapshotWithIntent`. That ONE HEAD CAS removes only the retained
incarnation and publishes the durable intent. The catalog adds no HEAD writer
and does not claim a holder or change its epoch. A currently absent/replaced
target needs no HEAD write. The final fixed-target absence proof precedes the
receipt's conditional terminal write. No provider error alone becomes refusal.

The typed success result is `{volume_id, name, gen}`: the incarnation confirmed
absent, not a count of reclaimed bytes. The create receipt/result never changes.
Receipt retirement cannot strand physical reclamation: a later executor calls
`RunConsumeSnapshotDeleteIntent` from HEAD/pages alone with the ordinary
reachability, activity and conditional mark/delete guards. It does not require
the delete receipt or the original process. Metadata reply loss settles by
rereading the fixed target, and settlement failure leaves the same operation
resumable without another unlink.

Page identity uses the immutable operation instance and sequence, independent
of a changing HEAD CAS base or owner token. Enumeration holds the decoded root
and its shard order plus one segment and one at-most-4096-entry page; it does
not accumulate a volume-wide candidate list. Each page is at most 1 MiB and the
chain at most 4096 pages. Sorting is per segment/page. Total planning work still
scales with the removed root's references; root-read progress windows remain
unit-2 work. Foreign pool objects are not this volume's removal candidates.

The CLI execution seam returns an admitted handle without work for no-wait and
uses this catalog adapter for normal execution; a custom work callback cannot
fabricate success merely by returning nil. Public snapshot-delete flag parsing
and admission still need activation against the shared stamped-generation
producer. Local controls qualify the logical HEAD/receipt coupling and offline
intent resume, not the entire public procedure or native power-loss path.

## Legacy name-only deletion

The old `sw-block ops chunk snapshot-delete --name` command and holder
snapshot-delete API carry no retained operation identity. They refuse a v1.1
HEAD with `snapshot_delete_requires_operation` (not retryable; host HTTP 409).
The version check runs inside the common conditional HEAD transition, so a
legacy check cannot authorize an update after a concurrent upgrade. This
refusal writes no HEAD and does not kick maintenance. Legacy format-0 deletion
keeps its previous behavior. Public v1.1 delete admission/flags remain pending;
the catalog execution seam requires an already admitted captured target.