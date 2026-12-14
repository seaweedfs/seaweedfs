#!/usr/bin/env bash
# Tests require-nvme.sh with df and lsblk replaced by stubs on PATH.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
t=$(mktemp -d)
trap 'rm -rf "$t"' EXIT
mkdir -p "$t/bin" "$t/nvme" "$t/sata" "$t/mem" "$t/raid" "$t/share" "$t/half"
# df --output=source,fstype DIR: the stub answers by the directory's name.
cat >"$t/bin/df" <<STUB
#!/usr/bin/env bash
printf 'Filesystem Type\n'
case "\$2" in
$t/nvme*) echo '/dev/nvme0n1p1 ext4' ;;
$t/mem*) echo 'shm tmpfs' ;;
$t/raid*) echo '/dev/md0 ext4' ;;
$t/share*) echo '//nas/work cifs' ;;
$t/half*) echo '/dev/nvme1n1p1 ext4' ;;
*) echo '/dev/sda2 ext4' ;;
esac
STUB
# lsblk -nrso TYPE,TRAN SOURCE: the source and the devices under it.
cat >"$t/bin/lsblk" <<'STUB'
#!/usr/bin/env bash
case "$3" in
/dev/nvme0n1p1) printf 'part \ndisk nvme\n' ;;
/dev/sda2) printf 'part \ndisk sata\n' ;;
/dev/md0) printf 'raid1 \npart \ndisk nvme\npart \ndisk sata\n' ;;
/dev/nvme1n1p1) printf 'part \ndisk nvme\n'; echo "lsblk: read error" >&2; exit 32 ;;
*) echo "lsblk: $3: not a block device" >&2; exit 32 ;;
esac
STUB
chmod +x "$t/bin/df" "$t/bin/lsblk"
run() { PATH="$t/bin:$PATH" RUNNER_NAME=r1 bash "$here/require-nvme.sh" "$@" >"$t/out" 2>&1; }
fail() { echo "FAIL: $*"; cat "$t/out"; exit 1; }

run "$t/nvme" "$t/mem" "" || fail "nvme + tmpfs (any source name) + empty arg must pass"
run "$t/nvme/not/made/yet" || fail "a missing dir is judged by its nearest existing parent"
! run "$t/nvme" "$t/sata" || fail "a SATA dir must fail"
grep -q "runner r1" "$t/out" || fail "the failure must name the runner"
grep -q "FAIL $t/sata" "$t/out" || fail "the failure must name the directory"
! run "$t/raid" || fail "an array with a SATA member must fail"
! run "$t/share" || fail "a network share must fail"
grep -q "not a block device" "$t/out" || fail "a network share must say why"
! run "$t/half" || fail "an lsblk error after partial NVMe output must fail"
echo "require-nvme tests: ok"
