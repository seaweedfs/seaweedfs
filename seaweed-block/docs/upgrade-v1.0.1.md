# Upgrade from v1.0.0 to v1.0.1

**Use this when:** you run v1.0.0 single-replica volumes (`--durable-impl walstore-chunk`, standalone under systemd)
and move them to v1.0.1.

**What changes on disk:** nothing. v1.0.1 reads every v1.0.0 store as it is: the local data directory, the volume
records and the chunks, roots and HEAD in SeaweedFS. There is no conversion step and no flag to set.

## Order

1. **blockmaster first.**
2. **Then each volume host, one at a time.** Each volume on the host serves again before you start on the next host.
3. **The `sw-block` CLI last.**

Before you start: take a snapshot of each volume (`sw-block ops chunk snapshot`). Every volume then has a recent
restore point whatever happens during the upgrade, and the seal in step 2 has little left to copy. The seal runs on
v1.0.0 with v1.0.0's limits: each request is bounded at 5 minutes, and a restore target's first cut reads every byte
it has filled.

## 1. blockmaster

1. Stop it: `systemctl stop sw-blockmaster`.
2. Replace the `blockmaster` binary with v1.0.1's. Check it: `blockmaster --version`.
3. Start it with the same flags and the same stores (`--lifecycle-store`, the authority store, the cluster spec):
   `systemctl start sw-blockmaster`.

Volumes keep serving through a short restart. Each holder renews its lease every 10 s or less and may serve until 20 s
after its last renewal (with the default flags). A blockmaster that answers again within about 10 s interrupts
nothing. A longer stop is fail-closed: a holder whose lease ends stops I/O, exits 75 (`reason=lease_expired`), is
started again by its unit and serves again once blockmaster is back and its barrier has passed (see
[standalone deployment](standalone-deployment.md)). No acknowledged write is lost either way.

During the rest of the upgrade, blockmaster is v1.0.1 while some volume hosts and the `sw-block` CLI are still
v1.0.0. This mixed state is supported: v1.0.0 holders keep serving, snapshots and restores work, and every command of
step 2 runs from the v1.0.0 CLI.

## 2. Each volume host

For each volume on the host, do the [planned return to the same host](volume-lifecycle.md#same-host) with the binary
swap in the middle:

1. **Seal and hand back** (steps 1 to 5 of the [planned hand-over](volume-lifecycle.md#planned-hand-over)): read the
   holder, stop the writer, seal with `ops chunk detach --plain`, revoke with the sealed generation, and wait for the
   recorded ACK. The holder exits with status 0 after its ACK.

   If the seal answers a retryable error or an unknown outcome, run the same command again: repeating it is safe, and
   once it has applied it answers from the sealed HEAD (`sw-block ops chunk show` then shows `head.State`
   `detached`).
2. **Replace** the `blockvolume` binary with v1.0.1's by installing a new file, not by writing over the old one:

   ```bash
   sudo install -m 0755 ./blockvolume /usr/local/bin/blockvolume
   blockvolume --version
   ```

   `install` replaces the file, so processes still running from the old binary keep it. On a host with several
   volumes the binary is one file: replace it once, at the first volume's step 2.
3. **Move back to this host** (step 6, with your own host as the target: `--target-host` this host's `server_id` and
   the volume's usual `--target-data` and `--target-ctrl`).
4. **Start** `blockvolume` within 30 seconds, with the unchanged settings and local root (step 7). Have the start
   command ready before you run the move. It claims the sealed HEAD at the new epoch and serves its sealed image.
5. **Verify** (step 8): the holder logs `adopted as PRIMARY`, and `ops workspace show` prints the new epoch. Reconnect
   the guest.

Nothing the volume acknowledged is lost. If a step answers otherwise than its page says, stop there and follow that
page's table; do not go on to the next volume.

A host that holds several volumes runs one `blockvolume` per volume: upgrade them one at a time, the same way.

## 3. The `sw-block` CLI

Replace `sw-block` on every machine that runs it.

## After the upgrade

- Check every volume with the read-only verify:

  ```bash
  sw-block ops chunk verify --master MASTER --volume v1 --chunk-filer FILER --all-snapshots --depth data --timeout 30m
  ```

  Exit 0 is clean. A snapshot taken before the upgrade restores as before.
- v1.0.0 left the roots and segments of old cuts in place. v1.0.1's cleaning removes them, starting at the next
  `--chunk-maintenance-interval` (hourly by default) and over as many passes as it needs; each pass logs
  `maintenance volume=<v> ... planned=N removed=N` on the volume's host. Until it has finished, the same verify with
  `--orphans` lists those roots and segments: that is expected after an upgrade, not damage. Run the `--orphans`
  check after the cleaning has passed; if it still lists them, run it again after the next pass.

## If a step is interrupted

Each step can be repeated, and the procedure resumes at the step that did not finish:

- **blockmaster killed while it starts:** start it again. Volumes behave as in a longer blockmaster stop above.
- **A holder killed during its seal:** its unit starts it again. Check with `sw-block ops chunk show`: if
  `head.State` is `detached`, the seal finished; go on with the revoke. Otherwise the volume is not sealed and the
  holder serves again from its local WAL; seal again.
- **The new `blockvolume` killed while it starts:** start it again. It claims the sealed HEAD at the next renewal. If
  more than 30 seconds pass after the move, start it after 65 seconds, as in
  [after a crash](volume-lifecycle.md#after-a-crash).
- **A whole host lost power mid-procedure:** start its units again, then resume at the step it had not finished.

## Downgrade

Downgrade is not supported and is not a tested procedure. Do not start a v1.0.0 build on a store that v1.0.1 has
served.

One case is a hazard, not only unsupported: **never let v1.0.0 serve a volume larger than 256 GiB.** v1.0.0 cannot
finish the commit check of such a volume's cut within its time limit, so its snapshots fail with an unknown
outcome.
