#!/usr/bin/env bash
# Micro-benchmark a mounted filesystem against the SAME SeaweedFS backend, to
# compare the kernel module vs the FUSE front-end. Only the kernel<->userspace
# layer differs, so this isolates that overhead.
#
# Usage (as root, needs /proc/sys/vm/drop_caches): bench.sh <mountpoint> <label>
set -u
MNT="${1:?usage: bench.sh <mountpoint> <label>}"
LABEL="${2:-fs}"
NF="${BENCH_NFILES:-2000}"   # small-file count for metadata tests
BIGMB="${BENCH_BIGMB:-512}"  # big-file size (MiB); keep < MAX_FILE_BYTES (1 GiB)

D="$MNT/bench_$$"
mkdir -p "$D" || { echo "cannot mkdir $D" >&2; exit 1; }
cleanup() { rm -rf "$D" 2>/dev/null; }
trap cleanup EXIT

drop() { sync; echo 3 >/proc/sys/vm/drop_caches; }
now() { date +%s.%N; }
el()  { echo "$(now) - $1" | bc; }                 # elapsed seconds
rate(){ echo "scale=1; $1 / $2" | bc; }            # count / seconds
bw()  { echo "scale=1; $1 / $2" | bc; }            # MiB / seconds

echo "############ $LABEL @ $MNT  (NF=$NF BIGMB=$BIGMB) ############"

# ---- data path: sequential ----
drop
s=$(now); dd if=/dev/zero of="$D/big" bs=1M count="$BIGMB" conv=fsync status=none; t=$(el "$s")
printf 'seq_write       %6s MiB/s  (%ss)\n' "$(bw "$BIGMB" "$t")" "$t"

drop
s=$(now); dd if="$D/big" of=/dev/null bs=1M status=none; t=$(el "$s")
printf 'seq_read_cold   %6s MiB/s  (%ss)\n' "$(bw "$BIGMB" "$t")" "$t"

s=$(now); dd if="$D/big" of=/dev/null bs=1M status=none; t=$(el "$s")
printf 'seq_read_warm   %6s MiB/s  (%ss)   <- cross-open re-read (page cache)\n' "$(bw "$BIGMB" "$t")" "$t"

# ---- data path: random 4k read IOPS (buffered) ----
drop
fio --name=r --filename="$D/big" --rw=randread --bs=4k --size=128M --direct=0 \
    --invalidate=1 --runtime=12 --time_based --ioengine=psync --minimal 2>/dev/null >"$D/c.fio"
printf 'rand4k_read_cold %5s IOPS\n' "$(awk -F';' '{print $8}' "$D/c.fio")"
fio --name=r --filename="$D/big" --rw=randread --bs=4k --size=128M --direct=0 \
    --invalidate=0 --runtime=12 --time_based --ioengine=psync --minimal 2>/dev/null >"$D/w.fio"
printf 'rand4k_read_warm %5s IOPS\n' "$(awk -F';' '{print $8}' "$D/w.fio")"
rm -f "$D/big"

# ---- metadata: create (one shell process; cost ~ create RPC) ----
s=$(now); for i in $(seq 1 "$NF"); do echo x >"$D/f$i"; done; t=$(el "$s")
printf 'create          %6s ops/s  (%ss)\n' "$(rate "$NF" "$t")" "$t"

# ---- metadata: ls -l (readdir + per-entry attrs; readdirplus matters) ----
drop
s=$(now); ls -l "$D" >/dev/null; t=$(el "$s")
printf 'ls_-l_cold      %6ss\n' "$t"
s=$(now); ls -l "$D" >/dev/null; t=$(el "$s")
printf 'ls_-l_warm      %6ss\n' "$t"

# ---- metadata: stat storm (single process: stat does N statx) ----
drop
s=$(now); stat "$D"/f* >/dev/null; t=$(el "$s")
printf 'stat_cold       %6s ops/s  (%ss)\n' "$(rate "$NF" "$t")" "$t"
s=$(now); for r in 1 2 3; do stat "$D"/f* >/dev/null; done; t=$(el "$s")
printf 'stat_warm       %6s ops/s  (%ss)   <- cached getattr\n' "$(rate $((NF*3)) "$t")" "$t"

# ---- metadata: read many small files warm (cat = N open+read+close) ----
s=$(now); cat "$D"/f* >/dev/null; t=$(el "$s")
printf 'smallfile_read  %6s ops/s  (%ss)\n' "$(rate "$NF" "$t")" "$t"

# ---- metadata: find tree (cold) ----
drop
s=$(now); find "$D" >/dev/null; t=$(el "$s")
printf 'find_cold       %6s ops/s  (%ss)\n' "$(rate "$NF" "$t")" "$t"

# ---- metadata: delete ----
s=$(now); rm -f "$D"/f*; t=$(el "$s")
printf 'delete          %6s ops/s  (%ss)\n' "$(rate "$NF" "$t")" "$t"

echo "############ end $LABEL ############"
