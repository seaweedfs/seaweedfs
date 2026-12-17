# Model citations for mapped files

The spec-trace workflow reads `model-code-trace.tsv` and the validator from
the target branch. A PR cannot replace its own mapping or checker.

Each non-comment line has two tab-separated columns: an exact repository
path and `Module.Action`. Repeat a path to list alternative actions that
cover it. Paths are case-sensitive; directories and glob patterns are not
expanded. Missing, empty or malformed mappings refuse the check.

Source line numbers are not part of this file-wide mapping. Moving a function
or test within its file does not change its model obligations or rewrite the
table. The time-bound registry separately keys individual bounds by file,
function, bound kind and occurrence; CI scans current source locations for
diagnostics rather than committing those locations.

Git uses its built-in union merge for this table so concurrent row additions
are retained. After a merge, sort and deduplicate the non-comment rows; the
checker refuses unsorted or duplicate rows. Review removals explicitly: a
union merge does not decide whether an old mapping should be removed.

The reviewed map uses the neutral public module names: `SnapshotRemoval`,
`RestoreTarget`, `HolderInterface`, `EngineAdapter`, `StopAndRestart`,
`MoveAdmission`, `Promotion`, `ProbeRound`, `FencingRound`, `VolumeCreate`,
`ReplicationPeer` and `RestoreCommand`.
Actions name top-level definitions used by the corresponding model's `Next`.
The mapping is the source of accepted citations; private model names and
storage locations do not belong in the public map or PR description.

For every changed mapped path, including deletions, the PR's `Model:` line
must contain a listed action, `NONE (pure function of Module)` for that
module, or `NONE (outside the modules of path: function)`. Separate multiple
citations with semicolons, for example:

```text
Model: EngineAdapter.Begin; MoveAdmission.Revoke; NONE (pure function of RestoreTarget)
```

The table maps whole files. Use the last form when the changed function
implements none of the modules that the table lists for its file. `path` is the
file as the table spells it, and `function` is one Go name, `Name` or
`Type.Name`. Write one such citation for each changed function. If the function
implements a module that the table does not list, add the row instead.

For the reviewer: CI accepts a file as soon as one citation fits it. Compare
the citations with all functions that the change touches in that file. A
function without its own is a finding.

Unmapped paths keep the existing spec-trace policy. Both `NONE` forms are
review claims: CI checks the module, or the path and the form, not their truth.
So a file of this table never takes the `post-merge-review` route: it may not
be on that allow list.

The check reads the changed paths as the table spells them (`core/...`). A path
with `seaweed-block/` in front matches no row, so the check refuses the list.
Start the scripts that list the changes in the directory `seaweed-block/`
itself. In a directory below it they print shorter paths and leave out every
change elsewhere, and the check cannot see that.

## Adding a model or file

1. Have the model owner confirm its neutral public module name and the
   top-level action definitions used by `Next`. Use those names in public
   code, mapping rows and PR descriptions.
2. Add an exact-path TSV row for each implementation and enforcement file
   that the action covers. Split actions get separate rows. Include receiving
   guards as well as senders; a reviewer checks that each file really enforces
   the cited action. Environment actions without a Go site and mutant test
   obligations are not implementation mappings.
3. Add controls for accepted and refused citations when extending the
   checker. For mapping additions, check the real map against representative
   affected paths. Run `python3 -B .github/scripts/model-trace-check-test.py`
   and `bash .github/scripts/spec-trace-check-test.sh` on Linux.
4. Submit the map and its evidence for review with the model change or before
   its callers land. The PR description cites the applicable public actions.
   The new rows govern later PRs once they are on the target branch; changing
   a PR's own map never changes the check that evaluates that PR.
