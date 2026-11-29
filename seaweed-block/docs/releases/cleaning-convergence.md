# Planned cleaning changes after v1.0.0

These changes are proposed for v1.0.1. They are not a claim about v1.0.0 or
qualification of a published binary. The v1.0.0 release note's cleaning limits
describe that release; this change replaces those limits when it is released.

- Cleaning removes unreferenced roots, then segments, then chunks. It no longer
  waits for volume deletion to reclaim abandoned roots and segments.
- Bounded passes preserve segment and chunk shard/name progress. Every new
  session first scans roots again, then resumes the cursor, and a completed pass
  wraps. Space may return over several passes; a process restart resets progress.
- A snapshot with restore dependents stays in HEAD when an operator or retention
  tries to delete it. Its root therefore remains reachable throughout cleaning.
- The holder notices removed snapshot names through a 30-second HEAD probe,
  skipping open sessions/cleaning. The 200-volume and AG1b measurements must
  report its read rate per host and filer-capacity percentage; above 1% requires
  revisiting the design.
- The local opt-in schedule control can queue an immediate daily/weekly attempt
  through the existing worker. Queued is not completed; an ended worker refuses.

See [cleaning and the schedule command](../standalone-deployment.md#resuming-cleaning-passes).
Linux/race qualification and the production-layout CLI verifier evidence remain
separate gates. A live graph/count check is not a `verify`-clean result.

### Last holder maintenance pass

On the volume's host, `GET /status/durable?volume=V` reports
`Volumes[i].Chunk.Maintenance` when its maintenance loop is enabled. The listener
is loopback-only: an off-host checker reports "not checked here".

`passesOk` counts completed passes in this holder process. `inProgress` and
`currentStartNs` show a running pass (unix nanoseconds; zero start when idle).
`lastPass` is absent until a pass ends, then records `atNs` (unix nanosecond end),
`planned` and `removed` total object counts, a one-line `error` (empty on success),
and `headGen`, the generation observed after opening the cleaning. `plannedChunks`, `plannedRoots`, and `plannedSegments` give the planning
breakdown. `removedChunks`, `removedRoots`, and `removedSegments` give the deletion
breakdown; metadata is included in the total. A metadata-only pass therefore
never reports `removed: 0` when it reclaimed roots or segments. A pass that fails before entering
cleaning has zero counts and generation; these zeros do not prove a clean store.
An unreadable HEAD generation is named as "not read" in `headGenError`; its zero
generation is unavailable, not a storage fact. This diagnostic does not fail the
cleaning callback or suppress its success count. A timed-out pass is recorded as an error and does not increment `passesOk`.
These are process-local observations, not authority or a safety decision.
