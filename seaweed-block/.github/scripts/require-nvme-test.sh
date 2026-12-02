#!/usr/bin/env bash
# Tests require-nvme.sh with df and lsblk replaced by stubs on PATH.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
t=$(mktemp -d)
trap 'rm -rf "$t"' EXIT
mkdir -p "$t/bin" "$t/nvme" "$t/sata" "$t/mem" "$t/raid" "$t/share"
# df --output=source DIR: the stub answers by the directory's name.
cat >"$t/bin/df" <<STUB
#!/usr/bin/env bash
case "\$2" in
$t/nvme*) printf 'Filesystem\n/dev/nvme0n1p1\n' ;;
$t/mem*) printf 'Filesystem\ntmpfs\n' ;;
$t/raid*) printf 'Filesystem\n/dev/md0\n' ;;
$t/share*) printf 'Filesystem\n//nas/work\n' ;;
*) printf 'Filesystem\n/dev/sda2\n' ;;
esac
STUB
# lsblk -nrso TYPE,TRAN SOURCE: the source and the devices under it.
cat >"$t/bin/lsblk" <<'STUB'
#!/usr/bin/env bash
case "$3" in
/dev/nvme0n1p1) printf 'part \ndisk nvme\n' ;;
/dev/sda2) printf 'part \ndisk sata\n' ;;
/dev/md0) printf 'raid1 \npart \ndisk nvme\npart \ndisk sata\n' ;;
*) echo "lsblk: $3: not a block device" >&2; exit 32 ;;
esac
STUB
chmod +x "$t/bin/df" "$t/bin/lsblk"
run() { PATH="$t/bin:$PATH" RUNNER_NAME=r1 bash "$here/require-nvme.sh" "$@" >"$t/out" 2>&1; }
fail() { echo "FAIL: $*"; cat "$t/out"; exit 1; }

run "$t/nvme" "$t/mem" "" || fail "nvme + tmpfs + empty arg must pass"
run "$t/nvme/not/made/yet" || fail "a missing dir is judged by its nearest existing parent"
! run "$t/nvme" "$t/sata" || fail "a SATA dir must fail"
grep -q "runner r1" "$t/out" || fail "the failure must name the runner"
grep -q "FAIL $t/sata" "$t/out" || fail "the failure must name the directory"
! run "$t/raid" || fail "an array with a SATA member must fail"
! run "$t/share" || fail "a network share must fail"
grep -q "not a block device" "$t/out" || fail "a network share must say why"
echo "require-nvme tests: ok"
