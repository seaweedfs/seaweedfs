# What this folder adds to the 1.2 repository

```mermaid
flowchart LR
    R["the 1.2 tree around this folder<br/>(product source, unchanged)"] --> B["built by setup.sh:<br/>blockvolume, sw-block, weed"]
    K["this folder"] --> D["demo drivers"] & P["decision tools"] & G["preparation and wrappers"]
```

Nothing of the product source is copied here: `setup.sh` builds the tree this folder sits in. Every file below is
part of this folder only.

| File | What it is |
|---|---|
| `setup.sh` | prepares once (a Lima guest on a Mac, the host itself on Linux); `--remove` |
| `demo-local.sh` | runs the demonstration (in the guest on a Mac, on the host on Linux) |
| `KIT.md`, `RUN-LOCAL.md`, `NOT-IN-REPO.md`, `.gitignore` | the pages; `.work/` and `runs/` ignored |
| `guest/guest.yaml.in` | the Lima guest definition (Mac only); the image path is filled in by `setup.sh` |
| `guest/prep-guest.sh` | packages, pinned downloads, root file system, build, the store's rules, decision tools, staging, pins |
| `guest/reference-hashes.txt` | the 11 hashes of the reference build (aarch64) |
| `guest/run-in-guest.sh` | the demo's own side of `demo-local.sh`: check, run, tidy, stop |
| `guest/narrate.py` | the narration (it only prints) |
| `guest/s0init.sh` | the microVM's init: a shell on the serial console |
| `guest/drivers/s0drv.py` | hypervisor, in-kernel NVMe target, serial console |
| `guest/drivers/s2drv.py` | store, volume process, host path, ordering checks, memory image, file-set checks |
| `guest/drivers/s3drv.py` | the kept-decision process |
| `guest/drivers/demo.py` | the eight acts |
| (not copied) `internal/testutil/vmpair` | the decision package of the source tree: it decides, from what the drivers observe, whether a VM's pair of states is consistent and what is kept; `prep-guest.sh` builds the two tools below with it |
| `guest/_go/decide/main.go` | the pairing decision's command line wrapper |
| `guest/_go/keptd/main.go` | the kept decision's long-lived process |

Downloaded at setup, not held here: Lima and the Ubuntu image (Mac only), Firecracker, its kernel and root file
system, Go, Ubuntu packages, Go modules (KIT.md lists each with its sha256).

Fixed paths: everything the demo makes lives under `/srv/vm` and `/srv/sw` (in the guest on a Mac, on the host on
Linux). The NVMe names `nqn.2026-12.lab.local:*` are a placeholder domain for test targets on the loopback address.
