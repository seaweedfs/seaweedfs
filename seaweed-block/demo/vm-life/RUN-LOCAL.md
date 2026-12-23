# The 1.2 demonstration, run on your machine

```mermaid
flowchart LR
    T["a terminal on the Mac, or on the Linux host"] --> C["./demo-local.sh<br/>(sudo on Linux)"]
    C --> G["the Linux guest starts<br/>about 10 s"] --> D["eight acts, narrated as they happen<br/>about 90 s"]
    D --> P["a table: act, PASS or FAIL, time<br/>results copied beside this page"] --> X["the guest stops<br/>about 20 s"]
```

**What it is.** One microVM's whole life on a 1.2 named volume, in about two minutes, on one machine. On a Mac, a
Linux guest (built once by `./setup.sh`, KIT.md) plays three hosts; on Linux, the host itself does (H1; H2 and H3 are
separate namespaces). The product is the 1.2 source this folder sits in, built once by `./setup.sh`; the hypervisor is
the official Firecracker v1.15.1 release. Nothing is downloaded by a run and nothing leaves the machine. On a Mac
nothing needs sudo; on Linux the demonstration runs as root (KIT.md says why).

| Act | What you see | The number printed |
|---|---|---|
| 1 | a 2 GiB named volume is created, started and connected as a disk | create to device node, s |
| 2 | a microVM boots on that disk, makes a file system, writes files | boot to first write, s |
| 3 | two checkpoints by command; the second uploads only what changed | bytes uploaded each time |
| 4 | the VM sleeps (memory image) and wakes on the same host | wake to first I/O, s |
| 5 | the VM moves to host H2 with its memory image; an out-of-date image is refused | detach to first I/O on H2, s |
| 6 | H2 dies; a restore on H3 from the last checkpoint; writes after it are lost, as promised | restore to first read, s |
| 7 | publish once, start two independent copies | each copy to first read, s |
| 8 | delete a copy: refused while it is live, done after a detach; the other copy unharmed | none |
| tail | stop politely, start again by name, read a file back | start to first read, s |

**What the screen shows, per act:** a header with what happens and why; every product command as run (`$ ...`)
with its answer; the block (`BLOCK`: the volume's record as `show` prints it, with id, state, holder, epoch and
generation; its local directory, NVMe target and NQN; `DEVICE`: the device node and its size); the VM state at each
change (`[vm]` booting, running, frozen, paused, memory image written, hypervisor ended, resumed, cold booted, shut
down); the verdict and the act's time. At the end, a table: act, PASS or FAIL, time, the number.

## Run it

In a terminal, in this folder (`seaweed-block/demo/vm-life` of the checkout), after `./setup.sh` once (KIT.md):

```
./demo-local.sh          # on a Mac
sudo ./demo-local.sh     # on Linux
```

The results are copied to `runs/run-<time>/` beside this page (`narration.txt`, `timeline.txt`, `results.json`,
`commands.txt`, `run.log`). Then the guest stops (on Linux: the demo's volume processes and object store stop) and one `times:` line ends the run. Run it again whenever you like;
each run is new. `./demo-local.sh --quiet` prints only the short timeline.

## Look around

`--keep` runs the same, then leaves the guest up. The surviving copy is started again by name, with its microVM shut
down. It is connected on the guest host and mounted **read-only** at `/srv/vm/demo/mnt`. It is never mounted while
a microVM has it.

```
./demo-local.sh --keep
./demo-local.sh --shell
```

In the guest (a root shell), five commands: the files on the volume, its record, its live status page, the narration,
the timeline.

```
N=$(cat /srv/vm/demo/latest/NAME)
ls -l /srv/vm/demo/mnt | head
sw-block ops chunk named-restore-show --name $N --chunk-filer 127.0.0.1:18888
curl -s "http://127.0.0.1:5630/status/durable?volume=$N"; echo
head -40 /srv/vm/demo/latest/narration.txt
cat /srv/vm/demo/latest/timeline.txt
exit
```

From the Mac in one line: `./demo-local.sh --shell ls -l /srv/vm/demo/mnt`. On Linux there is no guest: after
`sudo ./demo-local.sh --keep`, run the same five commands in a root shell of your own, with `/srv/vm/bin` first on
`PATH`.

## Stop

```
./demo-local.sh --stop
```

This unmounts, disconnects and stops the serving volume politely, stops the demo's object store, then stops the
guest. On Linux: `sudo ./demo-local.sh --stop`, which stops only the demo's own processes. A run without `--keep`
stops them by itself.

## When it does not start

| You see | Do |
|---|---|
| `the guest did not start` or `no guest named ...` | `./demo-local.sh --stop`, then `./demo-local.sh` again. If it says `no guest named`, the guest is not built or was removed: `./setup.sh` (KIT.md) |
| `NOT A CLEAN STATE` | `./demo-local.sh --stop`, then `./demo-local.sh` again (a guest restart clears every process and connection). On Linux the line names what is in the way: another SeaweedFS process, a port in use, another NVMe target or connection; the demo does not touch them, so stop them yourself or use another host |
| a run interrupted in the middle (Ctrl-C, terminal closed) | the same: `./demo-local.sh --stop`, then `./demo-local.sh` again |
