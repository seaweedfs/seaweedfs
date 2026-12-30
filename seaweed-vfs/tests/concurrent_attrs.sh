#!/usr/bin/env bash
# One mount appends to files while the other changes their attributes: every
# line has to be there at the end. The mounts are of one filer.
set -uo pipefail

A="${1:?usage: concurrent_attrs.sh <mount a> <mount b>}"
B="${2:?usage: concurrent_attrs.sh <mount a> <mount b>}"
LINES_EACH="${LINES_EACH:-150}"
dir="concurrent_attrs.$$"
mkdir "$A/$dir" || exit 1
trap 'rm -rf "${A:?}/$dir"' EXIT

append() { # file
    for i in $(seq "$LINES_EACH"); do echo "$i" >>"$1" || exit 1; done
}
change() { # name command...
    local f="$B/$dir/$1"
    shift
    while [ ! -e "$A/$dir/done" ]; do "$@" "$f" || exit 1; done
}

rc=0
names=(chmod touch setfattr)
writers=() changers=()
for name in "${names[@]}"; do
    : >"$A/$dir/$name"
done
change chmod chmod 0640 & changers+=($!)
change touch touch -a & changers+=($!)
change setfattr setfattr -n user.k -v v & changers+=($!)
for name in "${names[@]}"; do
    append "$A/$dir/$name" & writers+=($!)
done
wait "${writers[@]}"
: >"$A/$dir/done"
for pid in "${changers[@]}"; do
    wait "$pid" || { echo "FAIL: an attribute change failed"; rc=1; }
done
sleep 1.5 # past the attribute caches
for name in "${names[@]}"; do
    got="$(wc -l <"$B/$dir/$name")"
    if [ "$got" -eq "$LINES_EACH" ]; then
        echo "PASS: $name during appends keeps all $got lines"
    else
        echo "FAIL: $name during appends kept $got of $LINES_EACH lines"
        rc=1
    fi
done
exit "$rc"
