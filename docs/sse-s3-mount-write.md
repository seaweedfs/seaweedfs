# Experimental SSE-S3 writes from Linux mounts

`weed mount -sseS3Write` opts a writable mount into SSE-S3 writes and
decrypts SSE-S3 objects on read. Set `-sseS3Write.endpoint=https://s3.example.org:8443`
to the gateway for both operations. The mount rejects missing or non-HTTPS
endpoints and refuses redirects. This option is off by default. The separate
`-sseS3Read` option uses `-sseS3Read.endpoint`.

The Linux kernel enforces the existing owner, group, ACL and mode checks
(`-defaultPermissions` is required); there is no per-UID setting.
The credentials of the mount process authenticate gateway requests. Use
credentials scoped to the mounted S3 prefix, and only share the mount with
clients entitled to use that scoped identity under the filesystem's Unix
permission rules.

Upgrade the Filer and gateway together. The Filer must support the collection
assertion on CreateEntry to check placement when it folds chunks into manifests.
Use an HTTPS gateway with IAM enabled that supports the mount-write operation
and a mount path below the root of a bucket that has never had versioning
enabled (the gateway refuses mount writes to an Enabled or Suspended bucket
with `NotImplemented`); unauthenticated/anonymous gateway
requests are rejected. Configure the Filer's path placement rule and the
mount's `-collection` identically to a dedicated collection distinct from the
bucket's default collection: the server checks the assigned collection before
uploading data (including for 0-byte creates/truncates) rather than honoring a
client-supplied placement override, and rejects the bucket's default
collection. If configured, the mount's existing `-collectionQuotaMB` is checked
before file growth. Concurrent dirty handles share this mount-local reservation
until publication. Collection statistics cannot identify which writer caused
an increase. Recent uploads remain charged until the statistics lag window
passes. This can temporarily count the same bytes twice and return ENOSPC
early. Direct S3 writes and other mounts have independent accounting.

Security boundary: encrypted reads and regular-file content writes go through
the S3 gateway under the mount's AWS credentials, whereas metadata-only
operations (`unlink`, `rename`, `mkdir`, `rmdir`, `chmod`, `chown`, `setxattr`)
are still sent directly to the Filer gRPC service. Only SSE-S3 and unencrypted
regular files are supported; existing SSE-KMS and SSE-C objects are refused.

Dirty data is staged in an unlinked temporary file in the mount's write cache.
The file contains authenticated encrypted pages with a per-handle key held in
memory. Sparse holes require no pages. By default a partial edit or truncation
stages all retained bytes of a published file, including zero ranges. Each
modified 64 KiB page may occupy two ciphertext slots during overwrite. Reserve
cache space accordingly. A single conditional gateway upload publishes the
whole file on flush, fsync or close. A flush that fails with a 5xx, a transport
error, 408, 409 or 429 keeps the staged bytes for the next flush while the file
stays open. The last close of the file drops them even if its flush fails, so
keep a descriptor open while retrying. The exception is a 5xx or transport
error after which the Filer shows that another writer replaced or deleted the
file: the staged bytes are discarded and the handle reports ESTALE. A
definitive rejection such as AccessDenied also aborts the flush.

Truncation publishes a resized view synchronously. A rejection leaves any
earlier writes available to flush at their original length. If the reply is
lost, the mount retains the upload ID and reserved growth. A later fsync
checks the owner without resending the resize. While the old revision is
still visible, fsync reports EIO and further writes are blocked. If the
outcome remains unknown, close the handle and check the file before retrying.
The single upload limit is 5 GiB. Partial edits to a published file can
require reading and uploading the entire object. A full local staging disk or the mount's
`-collectionQuotaMB` reports ENOSPC; a gateway that cannot store the upload
reports EIO.

A definitive staging failure aborts the uncommitted sequence of the file
on this mount. Every descriptor of the file shares one handle, so the unflushed writes
of other processes are dropped too. Further writes, fsync and close report the
error. Close all descriptors and retry from the last published revision. A write
to a file after it is unlinked reports ESTALE. A publication holds the file's
handle for the whole upload, so `stat` of a large file waits for it. The mount cannot detect data that a
remote client never sent. Direct I/O also limits shared writable mappings.
The gateway requests synchronous chunk and metadata writes. Crash durability
depends on the backing stores implementing those requests.

Create publishes an encrypted empty file before the first data write. If
that write fails, retryable data stays available until the last descriptor
closes. If the final flush also fails, the mount removes the empty file
only if it still matches the exact revision acknowledged at creation.
After a local rename, cleanup follows the new name only when the Filer
reports the exact source revision and the destination entry matches except
for its name and revision. An older Filer that omits the source revision
cannot provide that proof. In that case the mount leaves the file in place.
FUSE can deliver the final release after close returns. Once that release
starts the rollback, a reopen on this mount waits for it. A reopen before
the release shares the failed handle, and cleanup waits until that
descriptor closes too. After a definitive failure its writes fail. After a
retryable failure it can repeat the failed write or flush, and a successful
flush keeps the file. Intentional empty files and existing files
opened for writing are excluded. Live mount handover is unavailable for
`-sseS3Write` mounts.

Rollback uses a conditional delete under the Filer's local path lock. It
protects replacements only when all writers reach the same write owner.
The mount skips cleanup with multiple configured Filer addresses. With
`-dlm`, it also skips cleanup when the lock client cannot confirm a stable
owner at the configured address. With the default `-dlm=false` the mount
can remove a placeholder after a definitive rejection. If a POST might
still commit, it leaves the entry in place and accounts for the possible
growth until the usual statistics refresh.
A single address can still hide multiple Filers. Do not rely on rollback
during split brain. Shutdown waits for rollbacks already in progress and
skips new ones once the drain starts. A skipped or rejected delete can
leave an empty file.

NFS export, writeback cache and `-ttl` are unsupported. File names that
contain `\` cannot be written: creating, writing or truncating one fails before
any bytes are staged, because the mount cannot tell whether the gateway keeps
`\` literally (`-allowBackslashInKey`). Such files can still be read. CSI
validation uses a test mount wrapper to supply flags and credentials.

For a new file written sequentially and synced once, staging, checksumming and
the gateway upload each process the file a constant number of times. By
default each additional fsync of dirty data publishes another full object.
Calling fsync after every small append can transfer quadratic total bytes.

## Incremental updates

Add `-sseS3Write.incremental` to the Linux `-sseS3Write` mount after upgrading
the gateway and every `weed filer.replicate` and `weed filer.backup` process.
Older versions decrypt a partially published object with a single key and
copy wrong bytes. The option is off by default. It requires the Filer's collection
and no-TTL checks. Use a prefix without a TTL. The caller needs both GetObject
and PutObject for a partial publication, including an append. The 5 GiB file
limit, kernel permission checks, quota reservations and conditional commit
rules still apply.

A full publication opts in with `weed-mount-ranges=full`. The gateway records
a digest of the verified collection and ordered file IDs, offsets and lengths
only if the assigned chunks have no TTL.
Existing files without this marker, including files uploaded through ordinary
S3 PUT, need one full publication before they can reuse chunks. A changed
collection or a copy to new file IDs invalidates the marker. A gateway that
does not understand the query refuses both full and partial publications.
Before downgrading the gateway, stop new writes, successfully sync all
dirty files, then remount with incremental writes disabled. Keep upgraded
replication readers while any objects still contain chunks from multiple
publications.

On the first partial edit to a chunk the mount reads that chunk with a
single conditional S3 Range GET, streaming the response into encrypted
pages. A complete overwrite of a chunk needs no read of its previous bytes.
Reads through a dirty handle combine staged bytes with conditional reads of
the original revision. Sequential reads can look ahead up to 8 MiB within
one clean chunk. A short read of the extra bytes discards the speculative
tail. The requested bytes must still arrive in full. This memory is separate
from the encrypted staging file.
A resize fetches only missing bytes in the retained prefix. Before a local
unlink or rename over an open file, the mount tries to preserve its bytes.

If a sync succeeds after its reply was lost, the next read can verify the
mount's upload ID and inode against the Filer and retry without another
upload. Confirming an earlier upload allows reads to resume while newer
edits still need a successful sync.

If a write to an existing stage is interrupted, a required owner lookup
temporarily fails, or a range GET times out or ends early, the mount
keeps earlier edits and records the failed range. Retry the entire range in one write on the same open handle. Until
that succeeds, writes that skip any part of it, flush and fsync return
`EIO`. A successful read cannot clear this error. Truncating to the start
of the failed range or earlier explicitly discards it. A resize retaining
any of the failed bytes returns `EIO`.

A peer rename updates the path used for range reads. If another
client replaces or removes an unversioned object, the old revision may no
longer exist. A read that needs unavailable bytes reports `ESTALE`. Bytes
already staged remain readable while the stage is open. The mount never
fills gaps from the peer's replacement.

An unlink or rename over a dirty file can require a final conditional GET
to keep open descriptors readable. If read permission was revoked, the
operation fails with `EACCES` before changing either name. Restore access
and retry, or close the descriptors before removing the file. Cancelling
the GET interrupts removal without discarding the staged bytes.

A pure append usually sends only new bytes. To keep long runs of small
chunks below the manifest threshold, the mount occasionally folds up to
64 chunks into a tail of at most 4 MiB. Smaller groups carry into larger
size classes. For example, syncing after each 64 KiB append sends 63 small
POSTs, then reads those 63 chunks in one GET and sends a 4 MiB POST.
Subsequent folds leave the completed prefix in place. This bounds the
payload per fold. Metadata processing and the full-upload fallbacks below
still depend on the layout.

The signed mount POST carries sorted half-open byte ranges, such as
`weed-mount-ranges=4194304-8388608,12582912-16777216`, and their concatenated
contents. The client sends a fixed-length body with a SHA-256 checksum.
The mount POST does not use the `aws-chunked` PUT protocol. Each range
covers whole chunks and the last can extend past EOF.
The gateway validates the boundaries, body length, checksum and original
entry. It encrypts the packed stream with fresh key material and derives each
chunk IV from its offset in that stream before assigning the final file
offsets. The Filer compares the original entry under the path lock. Cleanup
of rejected uploads only targets newly assigned file IDs. The Filer handles
superseded chunks through its normal overwrite path.

The request checksum covers just the transmitted bytes. A composite object
has an opaque ETag and carries no full-object MD5 or S3 checksum. The ETag
can change even when the plaintext is identical. Filer replication to S3
reads each chunk using its own encryption metadata so that reused chunks
and newly written chunks can come from different uploads.

The mount uses a full upload for truncation, unsupported or fragmented
layouts, a range list over 2 KiB, a non-final split inside an AES block,
or a layout approaching the Filer's manifest thresholds. If a new TTL
forbids reuse, the gateway returns HTTP 412 with `MountFullUploadRequired`.
Only that explicit refusal triggers one full upload against the original
revision. A stale revision, a placement refusal or an uncertain outcome
does not trigger this fallback. Each incremental sync transfers changed
chunks and processes metadata for the complete chunk list.

## Integration tests

The integration tests accept a disposable mount in `WEED_TEST_MOUNT_DIR`, its
Filer in `WEED_TEST_FILER`, the matching `WEED_TEST_S3_BUCKET` and
`WEED_TEST_S3_PREFIX`, and an HTTPS `WEED_TEST_S3_ENDPOINT`. Run them as a
mount user with prefix-scoped credentials and the gateway CA.

For the existing-object test, the gateway creates the file before the test
opens it via FUSE. In an isolated fixture, start the embedded gateway with
`-s3.defaultFileMode=0644` (standalone `weed s3 -defaultFileMode=0644`).
Give the test UID ownership of its disposable directory with mode `0700`.
Keep `-defaultPermissions` enabled. The UID needs search permission on each
parent and read permission on the gateway-created file. Do not change
shared bucket permissions to run this test.

For the incremental test, use `weed filer -maxMB=4` or `-maxMB=8`.
For `weed server` or `weed mini`, use `-filer.maxMB=4` or `-filer.maxMB=8`.
Set `WEED_TEST_S3_INCREMENTAL=1` with the mount and gateway settings above.
`TestMountedSSES3IncrementalWrite` checks file IDs after an edit and an
append and a 64-append tail fold. It compares SHA-256 through the reopened
file and S3 GET.

Optionally set `WEED_TEST_FULL_MOUNT_DIR` to a separate, disposable mount
on the same gateway with incremental writes disabled. On an isolated node,
`TestMountedSSES3AppendThroughput` times 128 synced writes of 64 KiB in
each mode. It checks the reopened contents and requires the median of
three incremental runs to beat the full-upload median. Omit the second
mount on shared CI workers where contention makes timings unreliable.

Set `WEED_TEST_SSE_QUOTA_DIR` to a second writable SSE-S3 mount backed by
a separate empty collection with `-collectionQuotaMB=4`. The middle-write
test checks a quota failure followed by a write at a later offset, sync,
close and a SHA-256 comparison with the committed bytes after reopening.

```sh
go test -tags integration ./weed/mount -run '^TestMountedSSES3' -count=1
go test -tags integration ./weed/mount -run '^$' -bench '^BenchmarkMountedSSES3SequentialWrite$' -benchtime=1x -count=5
```
