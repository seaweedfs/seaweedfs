#!/bin/sh
# demo-local.sh: the 1.2 demonstration (eight acts, one microVM's whole life on a named volume), prepared once by
# ./setup.sh. Nothing is downloaded here.
#   On a Mac it runs in the kit's Lima guest (no sudo on the Mac). On Linux it runs on this host, as root
#   (sudo ./demo-local.sh), and "the guest" below means this host: nothing is started or stopped but the demo's own.
#   ./demo-local.sh            start the guest, check a clean state, run the eight acts with a narration (per act: what
#                              and why, every product command and its answer, the block, the VM state, the time),
#                              a table of verdicts and times, copy the results to ./runs/, stop the guest
#   ./demo-local.sh --quiet    the same with the short timeline only
#   ./demo-local.sh --keep     the same, then leave the guest up: one volume serving, mounted read-only to look at
#   ./demo-local.sh --shell [CMD]  a root shell in the guest (or run CMD there); Mac only
#   ./demo-local.sh --stop     stop the volume left serving (politely), the demo's store, and the guest
# Exit status: 0 all PASS; 1 a FAIL; 2 the guest would not start; 3 not a clean state.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
now() { date -u +%H:%M:%SZ; }
say() { echo "$(now) demo-local: $*"; }

# ---------------- Linux host path ----------------
if [ "$(uname -s)" = Linux ]; then
  [ "$(id -u)" = 0 ] || { say "on Linux, run it as root: sudo ./demo-local.sh"; exit 2; }
  [ -s /srv/vm/local/pins.txt ] || { say "not prepared: sudo ./setup.sh first (KIT.md)"; exit 2; }
  L() { sh /srv/vm/local/run-in-guest.sh "$@"; }
  install -m 755 -t /srv/vm/local "$HERE/guest/run-in-guest.sh" "$HERE/guest/narrate.py"
  case "${1:-}" in
    --stop) L stopvol && L stopstore && L untarget && say "stopped the demo's volume and store; test targets removed"; exit 0 ;;
    --shell) say "on Linux the demo runs on this host: use your own shell (results in /srv/vm/demo)"; exit 2 ;;
  esac
  KEEP=''; MODE=verbose
  for a in "$@"; do case "$a" in --keep) KEEP=keep ;; --quiet) MODE=quiet ;; *) sed -n '2,14p' "$0"; exit 2 ;; esac; done
  mkdir -p "$HERE/runs"; T1=$(date +%s)
  L unkeep | while IFS= read -r l; do say "$l"; done
  C=$(L check); CRC=$?; say "$C"
  [ $CRC = 0 ] || { say "not a clean state: sudo ./demo-local.sh --stop, then this again"; exit 3; }
  OUT=/srv/vm/demo/run-$(date -u +%Y%m%dT%H%M%SZ)
  say "the eight acts begin (about 90 s)"
  trap 'echo; say "interrupted: sudo ./demo-local.sh --stop, then this again"; exit 130' INT
  L run "$OUT" $MODE $KEEP; RC=$?
  trap - INT
  T2=$(date +%s); say "demo took $((T2 - T1)) s"
  cp -R "$OUT" "$HERE/runs/" && [ -n "${SUDO_UID:-}" ] && chown -R "$SUDO_UID:${SUDO_GID:-$SUDO_UID}" "$HERE/runs"
  say "results copied to $HERE/runs/$(basename "$OUT")/ (narration.txt unless --quiet, timeline.txt, results.json, commands.txt, run.log)"
  if [ -n "$KEEP" ]; then say "left up (--keep): one volume serving, mounted read-only at /srv/vm/demo/mnt. Stop: sudo ./demo-local.sh --stop"
  else L stopvol > /dev/null 2>&1; L stopstore && L untarget > /dev/null && say "the demo's volume processes, store and test targets stopped and removed"; fi
  T3=$(date +%s)
  say "times: demo $((T2 - T1)) s, stop and copy $((T3 - T2)) s; verdict $([ $RC = 0 ] && echo 'ALL PASS' || echo 'NOT ALL PASS')"
  exit $([ $RC = 0 ] && echo 0 || echo 1)
fi

# ---------------- Mac path ----------------
export LIMA_HOME="${KIT_HOME:-$HOME/.vm-life}"   # the kit's own folder, never the caller's LIMA_HOME
LC="${LIMACTL:-$HERE/.work/lima-dist/bin/limactl}"
VM="${KIT_VM:-bvdemo}"
G() { "$LC" shell --workdir / "$VM" -- sudo "$@" < /dev/null; }
status() { "$LC" list --format '{{.Status}}' "$VM" 2>/dev/null; }

[ -x "$LC" ] || { say "the Lima tool is missing at $LC"; exit 2; }
[ -n "$(status)" ] || { say "no guest named $VM under $LIMA_HOME: run ./setup.sh first (KIT.md)"; exit 2; }

stop_guest() {
  if [ "$(status)" = Running ]; then
    G sh /srv/vm/local/run-in-guest.sh stopvol > /dev/null 2>&1; G sh /srv/vm/local/run-in-guest.sh stopstore > /dev/null 2>&1
    t=$(date +%s); "$LC" stop "$VM" > /dev/null 2>&1; rc=$?
    say "guest stopped (exit $rc) in $(( $(date +%s) - t )) s"
  else say "guest already stopped"; fi
}

case "${1:-}" in
  --shell) [ "$(status)" = Running ] || { say "the guest is stopped; run ./demo-local.sh --keep first"; exit 2; }
           shift; [ $# -gt 0 ] && exec "$LC" shell --workdir / "$VM" -- sudo "$@"
           exec "$LC" shell --workdir / "$VM" -- sudo -i ;;
  --stop)  stop_guest; exit 0 ;;
esac
KEEP=''; MODE=verbose
for a in "$@"; do case "$a" in --keep) KEEP=keep ;; --quiet) MODE=quiet ;; *) sed -n '2,14p' "$0"; exit 2 ;; esac; done

mkdir -p "$HERE/runs"
T0=$(date +%s)
if [ "$(status)" = Running ]; then say "guest $VM already running"
else
  say "starting guest $VM (about 10 to 30 s)"
  "$LC" start "$VM" > "$HERE/runs/.last-start.log" 2>&1 || { say "the guest did not start; last lines:"; tail -3 "$HERE/runs/.last-start.log"; exit 2; }
fi
T1=$(date +%s); say "guest up in $((T1 - T0)) s"

"$LC" copy "$HERE/guest/run-in-guest.sh" "$HERE/guest/narrate.py" "$VM:/tmp/" < /dev/null && G install -D -m 755 -t /srv/vm/local /tmp/run-in-guest.sh /tmp/narrate.py
G sh /srv/vm/local/run-in-guest.sh unkeep | while IFS= read -r l; do say "$l"; done
C=$(G sh /srv/vm/local/run-in-guest.sh check); CRC=$?; say "$C"
[ $CRC = 0 ] || { say "not a clean state: run ./demo-local.sh --stop, then this again"; exit 3; }

OUT=/srv/vm/demo/run-$(date -u +%Y%m%dT%H%M%SZ)
say "the eight acts begin (about 90 s)"
trap 'echo; say "interrupted: run ./demo-local.sh --stop, then this again"; exit 130' INT
G sh /srv/vm/local/run-in-guest.sh run "$OUT" $MODE $KEEP; RC=$?
trap - INT
T2=$(date +%s); say "demo took $((T2 - T1)) s"

G tar -C /srv/vm/demo -cf - "$(basename "$OUT")" | tar -C "$HERE/runs" -xf - && say "results copied to $HERE/runs/$(basename "$OUT")/ (narration.txt unless --quiet, timeline.txt, results.json, commands.txt, run.log)"

if [ -n "$KEEP" ]; then say "guest left up (--keep). Look around: ./demo-local.sh --shell. Stop: ./demo-local.sh --stop"
else stop_guest; fi
T3=$(date +%s)
say "times: guest start $((T1 - T0)) s, demo $((T2 - T1)) s, stop and copy $((T3 - T2)) s; verdict $([ $RC = 0 ] && echo 'ALL PASS' || echo 'NOT ALL PASS')"
exit $([ $RC = 0 ] && echo 0 || echo 1)
