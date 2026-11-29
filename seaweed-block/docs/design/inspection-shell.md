# Inspection shell

`sw-block shell -master 127.0.0.1:9000` reads commands from stdin; `-c` runs one
command. This is a client over the existing evidence, workspace-query and filer
interfaces. It adds no server state, control RPC or authority decision. Existing
`ops` commands retain their flags and output.

```sh
sw-block shell -master 127.0.0.1:9000 -c 'volume.list -o json'
printf 'cluster.status\nvolume.status v1 -o json\nquit\n' | sw-block shell -master 127.0.0.1:9000
sw-block shell -master 127.0.0.1:9000 -filer 127.0.0.1:18888 -server-id host1 -status-addr 127.0.0.1:9090 -c 'cluster.check v1'
```

The inspection commands are `cluster.status`, `cluster.check [volume]`,
`volume.list`, `volume.status <volume>`, `volume.explain <volume>`,
`snapshot.list <volume>`, `store.show <volume>`, `store.usage <volume>` and
`volume.verify <volume>`. `-o json` selects JSON. Store commands reuse the
existing chunk commands' JSON bodies in either output mode. Mutations are not
inspection commands; use the existing admitted `ops` paths.

Shell flags supply the master, filer, chunk path and local holder status address
once. No endpoint is discovered from an absent master field. `-server-id`
defaults to the local hostname; set it to the local blockvolume's actual server
ID when they differ. A host check runs only when that ID matches the master's
primary host. The response must also name the observed volume, replica and epoch.
Status HTTP is restricted to explicit loopback IPs and refuses redirects. Do not
enable an unauthenticated external status listener for remote inspection.

`cluster.check` emits the thirteen checks in the troubleshooting page's order.
Each failed line includes the same cure paragraph and a link to its page section.
Tests pin both order and cure paragraphs. Exit 0 means all checks completed
without findings, 1 reports a failed check, 2 is invalid input and 3 means at
least one check could not be performed here. Off-host or unavailable data never
becomes `ok`. A stream retains any nonzero command result even if a later command
succeeds. Quotes group words; there is no shell expansion or subprocess execution.

These are separate read observations, not one atomic snapshot. A changed primary
can require rerunning the command. Workspace lease evidence applies to RF1 only.
Heartbeat freshness is the master's yes/no observation; the registration time is
not shown as heartbeat age. Clock skew includes round-trip uncertainty and uses
the shell's configured `-max-clock-skew`, which must match blockmaster.

Cut failures are cumulative since process start. A single observation with a
historical failure count cannot prove a new failure; it is reported as incomplete
with the count and the log reference. Pending HEAD outcomes and overdue scheduled
snapshots are explicit findings. Missing version, readiness or cut fields are
reported as unavailable, with no inferred healthy default.

The cleaning-result check reads `Chunk.Maintenance`: `passesOk`, optional
`lastPass{atNs,planned,removed,error,headGen}`, `inProgress` and `currentStartNs`.
An absent last pass, recorded error or missing required fields cannot become ok.
A pass still running is incomplete, with its start time shown. Older builds
without Maintenance give an unavailable observation. Build revisions likewise
depend on the master and holder publishing their revisions. This client does not
implement the exact HEAD-generation accounting verdict.
