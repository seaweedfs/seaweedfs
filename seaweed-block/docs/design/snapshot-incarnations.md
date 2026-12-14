# Snapshot incarnation identities

A v1.1 snapshot entry carries `gen`, its publishing HEAD generation. The
identity is the enclosing volume's full ID, the snapshot name and this
immutable generation. Name, root, position and wall-clock creation time
alone cannot distinguish recreation on an unchanged image.

An absent field is a legacy, unstamped snapshot. Zero is not a delete target;
an explicit zero is refused. The first v1.1 write stamps every legacy entry
with that write's generation. Different names may receive the same stamp.
An older binary refuses the new known field, preventing a gen-less replacement.

`Head.StampSnapshotGenerations` prepares this conversion without changing its
input or writing anything. Its caller must retain the ordinary holder and
transition guards and publish conditional on the observed HEAD generation.
After a CAS conflict it rereads and recomputes; after a lost reply it keeps
already persisted identities. Generation exhaustion refuses rather than wraps.

`Head.DeleteSnapshotAt` and `RunDeleteSnapshotAt` act on a previously admitted
`(name, gen)`. They remove only that incarnation, retain dependent and volume
state guards, and succeed without removal if the target has disappeared or
been replaced. An unstamped current entry refuses. New admission is separate:
an initially absent target is not found, and a retained receipt supplies its
original target on every retry without resolving the current name again.

This first slice supplies the format reader/encoder and kernel helpers. It
does not enable the production stamp writer or asynchronous delete executor.
The v1.1 writer integration must stamp every newly published scheduled,
unbound and operation-bound snapshot and preserve all existing nonzero gens.
Any duplicate operation-binding generation must match the entry. These remain
requirements for the producer integration before format declaration.