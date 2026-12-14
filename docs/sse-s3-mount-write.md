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
until publication. A delayed statistics reply retains the charge for writes
published while the request was in flight. Direct S3 writes and other mounts have independent accounting.

Security boundary: encrypted reads and regular-file content writes go through
the S3 gateway under the mount's AWS credentials, whereas metadata-only
operations (`unlink`, `rename`, `mkdir`, `rmdir`, `chmod`, `chown`, `setxattr`)
are still sent directly to the Filer gRPC service. Only SSE-S3 and unencrypted
regular files are supported; existing SSE-KMS and SSE-C objects are refused.

Dirty data is staged in an unlinked temporary file in the mount's write cache.
The file contains authenticated encrypted pages with a per-handle key held in
memory. Sparse holes require no pages, but a partial edit or truncation of a
published file stages all of its retained bytes, zero ranges included. Each
modified 64 KiB page may occupy two ciphertext slots during overwrite. Reserve
cache space accordingly. A single conditional gateway upload publishes the
whole file on flush, fsync or close. A flush that fails with a 5xx, a transport
error, 408, 409 or 429 keeps the staged bytes for the next flush. The exception
is a 5xx or transport error after which the Filer shows that another writer
replaced the file: the staged bytes are discarded and the handle reports
ESTALE. Truncation
publishes a resized view synchronously. If the gateway rejects it, the original
staged bytes stay for the next flush, which cannot replay the failed resize. If
the gateway also rejects that flush with another 4xx (for example
AccessDenied), the staged bytes are discarded and the handle reports the error.
If a resize fails without a rejection and the Filer cannot show that it did not
commit, the handle reports that error on every later write and flush and never
publishes the staged bytes; close it and check the file. The single upload
limit is 5 GiB. Partial edits to a published file can
require reading and uploading the entire object. A full local staging disk or the mount's
`-collectionQuotaMB` reports ENOSPC; a gateway that cannot store the upload
reports EIO.

A failed staging write aborts the uncommitted sequence on that open handle.
Further writes, fsync and close report the error. Close all descriptors and
retry from the last published revision. The mount cannot detect data that a
remote client never sent. Direct I/O also limits shared writable mappings.
The gateway requests synchronous chunk and metadata writes. Crash durability
depends on the backing stores implementing those requests.

If initial publication fails, cleanup compares the original placeholder revision
and deletes it in one Filer transaction. A changed entry survives. If the Filer
cannot confirm the revision or authorize the transaction, the placeholder may
remain. NFS export, writeback cache and `-ttl` are unsupported. File names that
contain `\` cannot be written: creating, writing or truncating one fails before
any bytes are staged, because the mount cannot tell whether the gateway keeps
`\` literally (`-allowBackslashInKey`). Such files can still be read. CSI
validation uses a test mount wrapper to supply flags and credentials.

For a new file written sequentially and synced once, staging, checksumming and
the gateway upload each process the file a constant number of times. Each
additional fsync of dirty data publishes another full object. Calling fsync
after every small append to a growing file can transfer quadratic total bytes.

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

Set `WEED_TEST_SSE_QUOTA_DIR` to a second writable SSE-S3 mount backed by
a separate empty collection with `-collectionQuotaMB=4` for the failed
middle-write test. It checks a quota failure followed by a write at a later
offset, sync, close and a SHA-256 comparison after reopening.

```sh
go test -tags integration ./weed/mount -run '^TestMountedSSES3' -count=1
go test -tags integration ./weed/mount -run '^$' -bench '^BenchmarkMountedSSES3SequentialWrite$' -benchtime=1x -count=5
```
