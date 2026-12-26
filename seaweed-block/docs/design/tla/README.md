# The Block 1.2 model

`Block12.tla` is a TLA+ model of how Seaweed Block 1.2 keeps one named volume's record and its objects consistent. It
models:
- one volume V with a single block, and one fork W of V;
- two hosts, A and B, and one operator;
- every record write and every object step as its own message.

The `.cfg` files next to the module are the configurations it was checked with.

**What this is and is not:**
- It is a set of finished model checks at SMALL BOUNDS, run with TLC. It is NOT a proof that Block 1.2 is correct:
  the code is traced to the model (`.github/model-code-trace.tsv`), not derived from it.
- TLC tells states apart by a 64-bit fingerprint. In O2-base, its estimate of having missed a state reached .23 (its
  optimistic figure) and .017 (from the actual fingerprints).
- It ASSUMES the record store never goes back and never hands out the same version twice. SwN4 (below) shows that
  breaking this alone already breaks I3.
- It checks SAFETY ONLY: nothing here says that anything eventually happens. The deadlock check was off in every run.

"Serves the guest", in I5 and C3, means: the process is up, it is serving, and its guest link is not cut.

## Properties

| Name | Holds when |
|---|---|
| I1 | every holder record write the store accepts comes from the holder the record names, in its current incarnation (a restart write brings the new incarnation) |
| I2 | a claim or a restore seeds the new copy with the value the record holds |
| I3 | a Live or Detached record references only objects that exist |
| I5 | a host that serves the guest is the holder the record names, with the copy it names |
| I6 | while the fork's head exists, the object it references exists |
| C1 | a guest read returns the expected value: the last write; after a crash or power-off of the holder, the last value made durable on it; after a restore, the restored value |
| C3 | at most one host serves the guest at any time |
| C4 | a restore lands the value the operator was shown, which is still the record's value when the restore lands |
| C5 | a commit marked as synced covers the last write made before its barrier, except a write that was lost when the holder stopped before it was made durable, or one made on a history that a restore has since replaced |
| CapOK | on a serving host, the writes not yet in a committed cut never exceed CapB |
| NoStrandedHolder | a Live record that names an up host names the copy that host holds, except while a restore onto that host is authorised and has not landed |

`Safe` is the conjunction of the first ten. The bases check those ten. NoStrandedHolder is checked by S-F8 only, and by
its wrong variant S-V12-F8.

## Witnesses

Each witness must be VIOLATED: the trace shows that the situation is reachable. All are recorded as violated.

| Name | The reachable situation | Configuration |
|---|---|---|
| NoW1 | a restart after a crash, with no operator action | R-W1 |
| NoW2 | a claim while both hosts are up | S-W2 |
| NoW3 | the write cap reached while the store is down | R-W3 |
| NoW4 | a right read after a restore | S-W4 |
| NoW5 | an object deleted while a publish session is open | O1-W5 |
| NoW6 | a delete from an old view lands after a commit made after that view | O1-W6 |
| NoW7 | an object request the old holder sent after the restore arrives (with SwV6 TRUE: the guests-only fence) | O1-W7 |

## Switches (all FALSE in the base configurations)

Each switch turns on one WRONG or ALTERNATIVE design. Its configuration checks the property it should break, so a
violation shows that the property has teeth. Where the table says NOT violated, the run asked whether that property still holds
without the usual rule.

| Switch | What it changes | Configuration | Recorded result |
|---|---|---|---|
| SwV1 | a host may serve without the record naming it | S-V1-C3 | C3 violated |
| SwV2 | a host taking over keeps its own local data when it is at least as far as the seed, instead of seeding from the record | S-V2-C1, S-V2-C4, S-V2-I2 | C1, C4, I2 violated |
| SwV4 | a holder write that lost (the version moved on) is sent again with the same decision on the version just read, instead of the host stepping down | S-V4-I1 (with SwV5 also TRUE) | I1 violated |
| SwV5 | the restore needs no fence of the old host | S-V5-C3, S-V5-I1 | C3 violated. I1 NOT violated at these bounds: stopped by its time limit in the main run; finished in a later run of the same configuration, 975,940,242 distinct states |
| SwV6 | the fence cuts the guests' links only, not the old host's store link | O1-V6-I3 | I3 NOT violated (finished); only I3 was checked there, with one cleaning view |
| SwV7 | a restart serves at once, with no restart record write | S-V7-I1 | I1 violated |
| SwV8 | a restore record write is accepted without the version check | S-V8-C4 | C4 violated |
| SwV9 (+ SwV9Vol) | a fork's dependent is registered after its target; then the source snapshot is deleted (V9a) or, with SwV9Vol, the source volume (V9b) | K-V9a-I6, K-V9b-I6 | I6 violated |
| SwV10 | the answer to a sync gives the position of the cut but not the history it belongs to (the restore count), so a caller cannot tell that the write it waits for was on a history a restore has replaced. Modelled in the C5 check: the "same history" condition is dropped | S-V10-C5 | C5 violated |
| SwV11 | the cap counts the durable position instead of the written position | R-V11-Cap | CapOK violated |
| SwDraw | a prepared copy is named by a fresh draw, not by (host, version) | S-V12-F8 | NoStrandedHolder violated |
| SwN1 | a commit is sent with no session-open check | O1-N1-I3 | I3 violated |
| SwN2 | a reader takes an unreadable snapshot root as empty | K-N2-I3 | I3 violated |
| SwN3 | a commit may reference another session's object | O1-N3-I3 | I3 violated |
| SwN4 | the store hands out a version a second time (the record steps back once) | O1-N4-I3 (without duplicated delivery, unlike the other O1 rows) | I3 violated |

## Scenarios and bounds

- `Feat` picks what may happen at all.
- MaxW bounds the guest writes and MaxCut the cuts. CapB is the write cap.
- MaxClean bounds the VIEWS a cleaner takes; one view may delete several objects. S and R have a value for it but no
  cleaning.

| Base | Feat | MaxW, MaxCut, MaxClean, CapB | Distinct states (finished) |
|---|---|---|---|
| S-base | crash, move, restore | 2, 2, 2, 1 | 254,322,799 |
| R-base | crash, down | 3, 2, 2, 2 | 1,019,508 |
| O1-base | restore, clean, dup | 2, 2, 1, 1 | 98,752,271 |
| O2-base | restore, clean, dup | 2, 2, 2, 1 | 845,983,179 |
| K-base | crash, snap, fork, del, clean, dup | 2, 2, 1, 1 | 470,825,353 |

Features were checked only in the combinations shown. No configuration has all of them:
- S has no cleaning.
- O1 and O2 have no crash and no planned move.
- K has no restore.

Besides the four bounds, the module allows at most one of each of these per run:
- a crash of each host;
- a planned move;
- a fence;
- a restore;
- a snapshot;
- a fork;
- a volume delete;
- a store outage;
- a message delivered twice.

The `size-*` configurations repeat the bases to size the runs. S-F8 checks NoStrandedHolder on S's scenario: it
finished, with no violation.
