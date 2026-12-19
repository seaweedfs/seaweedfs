# Holder last-exit records

From v1.1.3, a holder attempts to replace `.last-exit-<volume-digest>.json` in its resolved
`--durable-root` directory when it decides to exit. With `--layout-id`, that is
the volume's identity directory beneath the supplied root. The record has
version 1, `code`, `reason`, `detail`, `facts`, and `decided_at`. Facts include
the process id and configured volume, replica, server and layout identities;
where available they also include the deciding startup generation, fence or
store-admission facts. The registry below assigns each reason to one code.

Parser notices and help retain their plain multiline form in the bounded output worker; they are not embedded in the record's detail.

The decision line `blockvolume: exiting status=... reason=...` is printed when the
exit is decided, before the drain, and adds `record=` followed by the same JSON
object. Once the drain has ended, or its bound fired, the unit's final journal
line is `blockvolume: exited status=... reason=... drained=true|false after=...s`.
A clean stop (status 0) drains for at most 25 s, below the units'
`TimeoutStopSec=30s`; past that bound the record is rewritten as `drain_timeout`
(status 1) and the final line says `drained=false`. The exit status is always the
one decided; the record and both lines are best effort within their budgets, the
same as the decision record. The rewrite and the final line add at most one
budget each, so a timed-out clean stop exits within 27 s. One process writes its
records in order: the rewrite starts only after the decision's write returned, so
a late decision write cannot replace it. If that write is still blocked when the
rewrite's budget ends, the rewrite is not written; a
`last-exit record unavailable` line says so, best effort like every diagnostic
line. It can be read through
`systemctl status` or `journalctl -u sw-blockvolume@<volume>`. A tool can instead
read the JSON file directly after the process ends. Compare its process id and
decision time with the unit invocation being investigated: an older record is
not an explanation for the current invocation. Missing, stale or malformed
records mean **no record** for that invocation, not an inferred exit reason.

Several volumes sharing a legacy root have separate files. An argument error before
a volume is known uses `.last-exit.json` if the supplied directory is usable.
The digest is the first 32 lowercase hexadecimal characters of SHA-256 over the volume id's UTF-8 bytes (no trailing newline). A reader computes that digest to find the file, then verifies the full id in `facts.volume_id`. The fixed 48-byte basename stays below filesystem name limits and cannot be mistaken for another volume's chunk sidecar. Invalid volume path components produce only the final line. If parsing has recognized `--layout-id` before it fails, the file is omitted because the identity directory has not been resolved.

Parsing stops at the first invalid argument. A `--layout-id` placed after that error is not recognized: earlier parsed `--durable-root` and `--volume-id` values can then write the legacy-root diagnostic and replace its previous record. For example, `--durable-root=R --volume-id=V --bogus --layout-id=X` can write V's diagnostic in R. For argument failures, use the final journal line and verify the process id and invocation time before attributing a saved record. This limitation affects diagnostics only; no startup decision reads the record.

Records are diagnostics only. Startup never reads them, and they authorize no
lease, placement, recovery or serving action. Temporary files use mode 0600;
replacement is temp-write followed by rename, without file or directory fsync.
Records may be lost after a power cut. A process killed without running its
exit path cannot leave a new record. Nonpersistent holders, or argument errors
before a usable state directory is available, have only the final line.

The exit census covers explicit exits in the holder's `package main`. An
unhandled goroutine panic, SIGKILL or an OOM kill bypasses these diagnostics and
leaves no record for that exit. An absent record means no reason is available;
it never identifies the cause of termination.

The record and final line share `exitDiagnosticBudget`, one second from the
exit decision. The existing resource-cleanup bound is separate. A failed or
stalled write, a full or read-only filesystem, and stderr that does not drain
cannot change the selected code or hold the exit beyond the diagnostic budget. On Unix, diagnostic writes use a private descriptor above stderr so a closed pipe returns an error instead of replacing the selected status with SIGPIPE. At the terminal decision, SIGPIPE is ignored so concurrent cleanup logging cannot replace the selected status. Ordinary output before that decision is unchanged.
A failed write attempts one diagnostic within that same budget. A blocked sink
may prevent delivery; termination takes precedence. No record write creates a
missing state directory, fsyncs it, or changes the supervisor's restart policy.

## Reason registry

Code 0 means a completed or requested stop; 2 means invalid arguments or
configuration; 1 is another fatal error; 74 is durability unknown; 75 requests
a retry; 78 is a permanent refusal for this process; 79 is a recorded revocation
refusal. `released` is the successful ACK closeout, while `revoked` is code 79. The existing successful closeout selects `(0, revoked)` internally; diagnostics alone name that pair `(0, released)` before the registry check. They preserve the selected status and do not perform a release or change the first-outcome latch.
The generic fatal durable-open class is `storage_open_failed`; it does not
infer capacity failure from an unclassified timeout.

Before recording, the holder checks that the reason is registered under the
selected code. An unknown reason or a reason under a different code is recorded
as `unregistered`, with the original code, detail and facts unchanged, and one
error line is attempted within the diagnostic budget. `unregistered` is a
diagnostic sentinel, not a reason assigned to any status class.

| Code | Reasons |
|---|---|
| 0 | `completed`, `released`, `signal` |
| 1 | `configfs_missing`, `drain_timeout`, `frontend_geometry_failed`, `host_close_failed`, `host_open_failed`, `iscsi_start_failed`, `master_tls_failed`, `nbd_module_missing`, `nvme_rdma_listener_disabled`, `nvme_rdma_transport_unsupported`, `nvme_start_failed`, `nvmet_rdma_module_missing`, `peer_hook_failed`, `probe_config_failed`, `probe_start_failed`, `process_failed`, `profile_start_failed`, `provider_open_failed`, `rdma_bind_address_invalid`, `rdma_bind_address_unassigned`, `rdma_device_missing`, `rdma_port_conflict`, `rdma_preflight_failed`, `rdma_subsystem_conflict`, `rdma_target_permission_denied`, `rdma_target_start_failed`, `replica_floor_failed`, `replica_listener_failed`, `replication_profile_failed`, `replication_publish_failed`, `replication_store_missing`, `status_start_failed`, `storage_open_failed`, `ublk_start_failed` |
| 2 | `invalid_arguments`, `invalid_logging` |
| 74 | `durability_unknown` |
| 75 | `assignment_timeout`, `lease_expired`, `master_too_old`, `master_unreachable`, `remote_full`, `remote_unavailable`, `revoke_ack_unconfirmed`, `startup_probe_timeout`, `store_record_unreadable`, `volume_not_listed`, `volume_record_unavailable` |
| 78 | `deleted`, `geometry_refused`, `head_fenced`, `head_newer_version`, `layout_identity_mismatch`, `missing_local_root`, `moved`, `store_format_newer`, `store_lost`, `superseded` |
| 79 | `revoked` |

Two reasons concern the question a holder asks blockmaster before it opens its
local store. `master_unreachable`: the question failed before gRPC reported a
peer for it. Start by checking connectivity to blockmaster: its address, its
process, the network and, with TLS, the certificates. No reported peer does not
prove there was no connection: an established connection with no free stream can
produce the same result. `store_record_unreadable`: a peer was reported
(blockmaster, or a proxy in front of it), but the question failed: an error, a
dropped connection, or no answer in 10 seconds. Start with `detail` in the
holder log, then check blockmaster or proxy logs for that request. This reason
alone does not identify a storage fault. v1.1.4 and earlier give
`store_record_unreadable` in both cases. After either, the holder has written
nothing to its store, and exit 75 requests a retry.
