#!/bin/sh
# The demo's own side of demo-local.sh. It runs as root: on the Mac path inside the kit's Lima guest (the Mac script
# copies it in and calls it), on the Linux path directly on the host.
#   run-in-guest.sh check            is this a clean state? exit 0 yes, 3 no (the reason is printed)
#   run-in-guest.sh run OUT MODE [keep]  the eight acts (the demo driver, unchanged); MODE verbose: the narration
#                                    (narrate.py, printing only), quiet: the short timeline; then one line per act
#   run-in-guest.sh stopvol          politely stop every volume process (before the guest stops)
#   run-in-guest.sh stopstore        stop the demo's object store (only the processes working in /srv/sw)
#   run-in-guest.sh untarget         remove the drivers' kernel NVMe test targets (Linux path, after a run)
#   run-in-guest.sh unkeep           tidy what an earlier run left: a --keep volume (polite stop), the driver's minor holders,
#                                    the local working directories of earlier runs (all but the newest), the demo's store
# Nothing is downloaded. Every staged file is checked against the hash recorded when it was staged.
set -u
FC=/srv/vm/opt/s0/fc151
export PATH=/srv/vm/bin:$PATH
# the demo's ports on 127.0.0.1: the object store, and the volumes of the eight acts (each volume uses its port and +1000..+3000)
PORTS='9333 19333 8080 18080 8888 18888 4600 4610 4620 4630 4640 5600 5610 5620 5630 5640 6600 6610 6620 6630 6640 7600 7610 7620 7630 7640'
vols() { pgrep -f '^blockvolume .*nqn[.]2026-12[.]lab[.]local:'; }
ours() { for p in $(pgrep -x weed); do [ "$(readlink /proc/$p/cwd)" = /srv/sw ] && echo $p; done; }
# the staged files and their hashes: written by setup.sh at the end of the build (/srv/vm/local/pins.txt)
PINS=$(cat /srv/vm/local/pins.txt 2>/dev/null)

check() {
  bad=''
  [ -n "$PINS" ] || bad="$bad; no pins file (/srv/vm/local/pins.txt): run setup.sh"
  echo "$PINS" | sha256sum -c --quiet - > /tmp/pins.out 2>&1 || bad="$bad; staged file changed or missing: $(grep -v ': OK' /tmp/pins.out | tr '\n' ' ')"
  p=$(pgrep -ax 'blockvolume|fc151|keptd.cli|decide.cli' | tr '\n' ' ')
  [ -n "$p" ] && bad="$bad; still running: $p"
  o=$(pgrep -x weed | grep -vxF "$(ours)" | tr '\n' ' ')
  [ -n "$o" ] && bad="$bad; another SeaweedFS (weed) runs here (pid $o): the demo starts and stops its own and must not meet another"
  busy=''; for q in $PORTS; do ss -Htln "sport = :$q" 2>/dev/null | grep -q . && busy="$busy $q"; done
  [ -n "$busy" ] && bad="$bad; port(s) in use:$busy (the demo needs them on 127.0.0.1)"
  t=$(ls /sys/kernel/config/nvmet/subsystems 2>/dev/null | grep -v '^nqn.2026-12.lab.local:' | tr '\n' ' ')
  [ -n "$t" ] && bad="$bad; another NVMe target is configured here ($t)"
  c=$(nvme list-subsys 2>/dev/null | grep -c 'tcp traddr')
  [ "$c" != 0 ] && bad="$bad; $c storage connection(s) still open"
  free=$(df -Pm /srv | awk 'NR==2{print $4}')
  [ "$free" -lt 3000 ] && bad="$bad; only $free MB free under /srv"
  if [ -n "$bad" ]; then echo "NOT A CLEAN STATE${bad}"; return 3; fi
  echo "clean state: the 11 staged files match the hashes recorded at setup (the product as built at setup, the Firecracker v1.15.1 release); no volume process, no microVM, no open connection; ${free} MB free"
}

stopvol() {
  umount /srv/vm/demo/mnt 2>/dev/null
  for q in $(nvme list-subsys 2>/dev/null | sed -n 's/.*NQN=\(nqn.2026-12.lab.local:demo[0-9]*-c1-keep\).*/\1/p'); do nvme disconnect -n "$q" > /dev/null 2>&1; done
  for pid in $(vols); do kill -TERM "$pid"; done
  i=0; while [ -n "$(vols)" ] && [ $i -lt 30 ]; do sleep 1; i=$((i+1)); done
  [ -n "$(vols)" ] && { echo "a volume process did not stop in 30 s"; return 1; }
  return 0
}

run() {
  OUT=$1; MODE=${2:-verbose}; KEEP=${3:-}
  modprobe kvm 2>/dev/null; modprobe nvme-tcp; modprobe nvmet; modprobe nvmet-tcp
  check > /dev/null || { check; exit 3; }
  # the driver names its run by the minute: never two runs in one minute
  while [ -e "/srv/sw/demo-$(date -u +%m%d%H%M)" ]; do sleep 2; done
  mkdir -p "$OUT"
  if [ "$MODE" = quiet ]; then
    python3 -u /srv/vm/s1/demo.py "$FC" "$OUT" < /dev/null 2>&1 | tee "$OUT/run.log" | sed -u -n 's/.*TIMELINE //p'
  else
    python3 -u /srv/vm/s1/demo.py "$FC" "$OUT" < /dev/null 2>&1 | tee "$OUT/run.log" | python3 -u /srv/vm/local/narrate.py | tee "$OUT/narration.txt"
  fi
  ln -sfn "$OUT" /srv/vm/demo/latest
  python3 - "$OUT" <<'EOF'
import json, sys
out = sys.argv[1]
try: R = json.load(open(out + '/results.json'))
except Exception as e: print('NO RESULTS: the driver did not finish (%s); see %s/run.log' % (e, out)); sys.exit(1)
what = {'1': 'create a named volume, start it, connect', '2': 'boot a microVM on it, write files',
        '3': 'two checkpoints by command', '4': 'sleep and wake on the same host',
        '5': 'move to a second host with the memory image', '6': 'host lost: restore on a third host',
        '7': 'publish once, start two copies', '8': 'retire: refused while live, then deleted',
        'qs': 'stop politely, start again by name, read back'}
import datetime
def sec(a, b):
    f = lambda x: datetime.datetime.strptime(x, '%Y-%m-%dT%H:%M:%S.%fZ')
    try: return '%5.1f s' % (f(b) - f(a)).total_seconds()
    except Exception: return '    -  '
tl = [l.split() for l in open(out + '/timeline.txt') if '  act 9  START' in l or '  act 0  RUN ends' in l]
qs_t = sec(tl[0][0], tl[-1][0]) if len(tl) == 2 else '    -  '
bad = 0
print('')
print('%-5s %-4s %-7s  %-46s %s' % ('act', '', 'time', 'what', 'the number'))
for k in ['1', '2', '3', '4', '5', '6', '7', '8', 'qs']:
    r = R.get(k) or {'verdict': 'NOT RUN', 'number': '-'}
    v = 'PASS' if r['verdict'] == 'PASS' else 'FAIL'; bad += v != 'PASS'
    t = qs_t if k == 'qs' else sec(r.get('start', ''), r.get('end', ''))
    print('%-5s %-4s %s  %-46s %s' % ('act ' + k if k != 'qs' else 'tail', v, t, what[k], r.get('number', '')))
name = [l for l in open(out + '/timeline.txt') if 'RUN demo' in l][0].split('RUN ')[1].split()[0]
open(out + '/NAME', 'w').write(name + '-c1\n')
print('\n%s of 9 lines PASS. Results in the guest: %s (also /srv/vm/demo/latest): narration.txt (unless --quiet), timeline.txt, results.json, commands.txt, run.log' % (9 - bad, out))
sys.exit(1 if bad else 0)
EOF
  rc=$?
  if [ "$KEEP" = keep ] && [ $rc = 0 ]; then
    N=$(cat "$OUT/NAME"); R=$(sw-block ops chunk named-restore-show --name "$N" --chunk-filer 127.0.0.1:18888 | tail -1)
    AT=$(echo "$R" | python3 -c 'import json,sys; r=json.load(sys.stdin); print("%s,%s" % (r["id"], r["gen"]))')
    RUNID=$(echo "$N" | sed 's/^demo//; s/-c1$//')
    ( cd / && setsid blockvolume --named-volume "$N" --at "$AT" --server-id s1 --replica-id r1 --data-addr 127.0.0.1:6630 \
        --ctrl-addr 127.0.0.1:7630 --status-addr 127.0.0.1:5630 --durable-root "/srv/sw/demo-$RUNID/c1" --durable-impl walstore-chunk \
        --chunk-filer 127.0.0.1:18888 --chunk-path /swblock/chunks --chunk-collection swblock --chunk-control-endpoint \
        --nvme-listen 127.0.0.1:4630 --nvme-subsysnqn "nqn.2026-12.lab.local:$N-keep" --chunk-snapshot-schedule off \
        > "$OUT/keep-volume.log" 2>&1 < /dev/null & )
    i=0; while ! grep -q nvme-listening "$OUT/keep-volume.log" 2>/dev/null && [ $i -lt 30 ]; do sleep 1; i=$((i+1)); done
    if grep -q nvme-listening "$OUT/keep-volume.log"; then
      echo "kept: volume $N started again by name and serving (its microVM is shut down); status page http://127.0.0.1:5630/status/durable?volume=$N"
      c=$(nvme connect -t tcp -a 127.0.0.1 -s 4630 -n "nqn.2026-12.lab.local:$N-keep" 2>&1); d=$(echo "$c" | sed -n 's/.*device: \(nvme[0-9]*\).*/\1/p')
      i=0; while [ ! -b "/dev/${d}n1" ] && [ $i -lt 20 ]; do sleep 0.5; i=$((i+1)); done
      mkdir -p /srv/vm/demo/mnt
      if [ -n "$d" ] && mount -o ro,noload "/dev/${d}n1" /srv/vm/demo/mnt; then
        echo "kept: connected on the guest host as /dev/${d}n1 and mounted READ-ONLY at /srv/vm/demo/mnt ($(ls /srv/vm/demo/mnt | wc -l) entries):"
        ls -l /srv/vm/demo/mnt | head -8; echo "    ..."
        echo "kept: from the Mac:  ./demo-local.sh --shell ls -l /srv/vm/demo/mnt"
      else echo "kept: the read-only mount did not succeed ($c)"; fi
    else echo "kept: the guest is up, but volume $N did not start again (see $OUT/keep-volume.log)"; fi
  fi
  return $rc
}

stopstore() {
  for p in $(ours); do kill -TERM "$p"; done
  i=0; while [ -n "$(ours)" ] && [ $i -lt 90 ]; do sleep 1; i=$((i+1)); done
  [ -z "$(ours)" ] || { echo "the demo's store did not stop in 90 s"; return 1; }
}

untarget() {
  # the drivers' own kernel NVMe test targets (configfs, names nqn.2026-12.lab.local:*): removed once nothing is
  # connected to them; any other target is left alone
  N=/sys/kernel/config/nvmet; [ -d $N ] || return 0
  for q in $(nvme list-subsys 2>/dev/null | sed -n 's/.*NQN=\(nqn.2026-12.lab.local:[^ ]*\).*/\1/p'); do nvme disconnect -n "$q" > /dev/null 2>&1; done
  k=0
  for sub in $N/subsystems/nqn.2026-12.lab.local:*; do
    [ -d "$sub" ] || continue; q=$(basename "$sub")
    for l in $N/ports/*/subsystems/"$q"; do [ -L "$l" ] && rm -f "$l"; done
    for ns in "$sub"/namespaces/*; do [ -d "$ns" ] && { echo 0 > "$ns/enable" 2>/dev/null; rmdir "$ns"; }; done
    for h in "$sub"/allowed_hosts/*; do [ -L "$h" ] && rm -f "$h"; done
    rmdir "$sub" && k=$((k+1))
  done
  for pt in $N/ports/*; do
    [ -d "$pt" ] && [ -z "$(ls "$pt/subsystems")" ] && [ "$(cat "$pt/addr_traddr")" = 127.0.0.1 ] && rmdir "$pt"
  done
  [ $k -gt 0 ] && echo "removed $k test target(s) the drivers left in the kernel's NVMe target"
  return 0
}

unkeep() {
  # leftovers of an earlier run that are ours, tidied so the next run starts clean:
  # (1) a volume left serving by --keep: stopped politely;
  # (2) the driver's own minor holders (loopback test targets, nqn ...:s2hold*, which pin device numbers during a run):
  #     disconnected, only when no volume process and no microVM is left.
  if pgrep -f 'nqn.2026-12.lab.local:demo[0-9]*-c1-kee[p]' > /dev/null; then
    stopvol && echo "stopped the volume an earlier --keep run left serving (polite stop)"
  fi
  if ! pgrep -x 'blockvolume|fc151' > /dev/null; then
    n=0
    for q in $(nvme list-subsys 2>/dev/null | sed -n 's/.*NQN=\(nqn.2026-12.lab.local:s2hold[0-9-]*\).*/\1/p'); do
      nvme disconnect -n "$q" > /dev/null 2>&1 && n=$((n+1))
    done
    [ $n -gt 0 ] && echo "disconnected $n minor holder(s) an earlier run left (test fixtures, not volumes)"
    # (3) the local working directories of earlier runs (about 0.5 GB each; the volumes' data is in the store):
    #     all but the newest removed, so the guest's disk does not fill up run after run
    [ -n "$(ours)" ] && stopstore && echo "stopped the demo's object store an earlier run left running"
    old=$(ls -d /srv/sw/demo-[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9] 2>/dev/null | sort | head -n -1)
    if [ -n "$old" ]; then
      k=$(echo "$old" | wc -l); rm -rf $old
      echo "removed the local working directories of $k earlier run(s); $(df -Pm /srv | awk 'NR==2{print $4}') MB free"
    fi
  fi
  return 0
}

case "${1:-}" in
  check) check ;;
  unkeep) unkeep ;;
  run) shift; run "$@" ;;
  stopvol) stopvol ;;
  stopstore) stopstore ;;
  untarget) untarget ;;
  *) echo "usage: run-in-guest.sh check | run OUT MODE [keep] | stopvol | stopstore | untarget | unkeep"; exit 2 ;;
esac
