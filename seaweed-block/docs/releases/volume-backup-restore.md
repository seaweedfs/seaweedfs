# Volume backup and restore (v1.0.1)

`sudo sw-block volume backup` and `sudo sw-block volume restore` (with `--abort`) are whole-job commands for walstore-chunk volumes started with `volume start`; see [Volume backup and restore](../standalone-deployment.md#volume-backup-and-restore).

`volume restore` and `--abort` need a v1.0.1 blockmaster. Its `GetVolume` answer now carries a restore target's recorded restore tuple (`source_volume`, `source_snapshot`, `create_request_id`; empty for a plain volume), so `--abort` can confirm a target is its own before changing anything. Against an older blockmaster, `--abort` refuses with nothing changed.
