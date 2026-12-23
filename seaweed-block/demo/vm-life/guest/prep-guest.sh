#!/bin/bash
# The preparation, run once: on the Mac path inside the kit's Lima guest (as the guest user, sudo inside the guest);
# on the Linux path directly on the host (as root, from setup.sh).
# Usage: prep-guest.sh IN   IN holds what setup.sh staged: sb12.tar (the source tree the kit sits in, packed),
#        s0init.sh, drivers/, decide/main.go, keptd/main.go, run-in-guest.sh, narrate.py.
# Everything it makes goes under /srv/vm (tools, downloads, build, staged files) and /srv/sw (the object store).
# Every download is checked against a pinned sha256 before use.
set -u
IN=${1:?usage: prep-guest.sh IN}
step() { echo "STEP $(date -u +%H:%M:%SZ) $*"; }
die() { echo "PREP FAILED: $*"; exit 9; }
SUDO=''; [ "$(id -u)" = 0 ] || SUDO=sudo
O=/srv/vm/opt
case "$(uname -m)" in
  aarch64) FA=aarch64; GA=arm64 ;;
  x86_64)  FA=x86_64;  GA=amd64 ;;
  *) die "this needs an aarch64 or x86_64 Linux (this is $(uname -m))" ;;
esac

step "1 packages from the Ubuntu archive (apt checks their signatures)"
PK="nvme-cli squashfs-tools build-essential strace curl python3 e2fsprogs"
modinfo nvmet > /dev/null 2>&1 && modinfo nvmet-tcp > /dev/null 2>&1 || PK="$PK linux-modules-extra-$(uname -r)"
$SUDO env DEBIAN_FRONTEND=noninteractive apt-get update -q > /dev/null || die "apt-get update"
$SUDO env DEBIAN_FRONTEND=noninteractive apt-get install -y -q $PK > /dev/null || die "apt-get install $PK"
dpkg-query -W $PK
$SUDO modprobe kvm 2>/dev/null; [ -e /dev/kvm ] || die "no /dev/kvm: hardware virtualization is not available here"
$SUDO modprobe nvme-tcp && $SUDO modprobe nvmet && $SUDO modprobe nvmet-tcp || die "nvme modules"
$SUDO mkdir -p $O /srv/vm/bin && $SUDO chown "$(id -u):$(id -g)" $O || die "mkdir $O"
$SUDO touch /srv/vm/.vm-life

step "2 Firecracker v1.15.1 release ($FA), its CI kernel and root file system, Go 1.27.5 (pinned)"
mkdir -p $O/s0 && cd $O/s0 || die "cd $O/s0"
R=https://github.com/firecracker-microvm/firecracker/releases/download/v1.15.1
S3=https://s3.amazonaws.com/spec.ccfc.min/firecracker-ci/v1.15/$FA
G=go1.27.5.linux-$GA.tar.gz
case $FA in
  aarch64) cat > pin.txt <<'EOF'
00654ac1e702a22744121ea9f10a4f792ebd7c3a744cba587dfac9fcb79b41a5  firecracker-v1.15.1-aarch64.tgz
e3544b10603acbf3db492cb52e000d22ba202cb4b63b9add027565683e11c591  vmlinux
0efb6a3ff2982baa6ca7e3d940966516ba7ddd2df5deb3e6c2161d369a15d608  rootfs.squashfs
6646f0fca41f88090aef3ebbfc2b93a80b33c329f16f8a140302809eea0ebbdb  go1.27.5.linux-arm64.tar.gz
EOF
  ;;
  x86_64) die "x86_64: this kit does not yet pin the x86_64 downloads (KIT.md, Good to know)"
  ;;
esac
curl -fsSLO $R/firecracker-v1.15.1-$FA.tgz || die "download firecracker"
curl -fsSLo vmlinux $S3/vmlinux-6.1.155 || die "download kernel"
curl -fsSLo rootfs.squashfs $S3/ubuntu-24.04.squashfs || die "download root fs"
curl -fsSLo $G https://dl.google.com/go/$G || die "download go"
sha256sum -c pin.txt || die "a download does not match its pinned sha256"
tar -xzf firecracker-v1.15.1-$FA.tgz && cp release-v1.15.1-$FA/firecracker-v1.15.1-$FA ./fc151 && ./fc151 --version | head -1
rm -rf $O/go-dist && mkdir $O/go-dist && tar -xzf $G -C $O/go-dist && $O/go-dist/go/bin/go version
export PATH=$O/go-dist/go/bin:$PATH GOTOOLCHAIN=local GOPATH=$O/gopath GOCACHE=$O/gocache GOFLAGS=-modcacherw

step "3 the microVM root file system: the release's Ubuntu squashfs plus the stage 0 init"
$SUDO rm -rf sq && $SUDO unsquashfs -q -d sq rootfs.squashfs > /dev/null && $SUDO mkdir -p sq/opt && $SUDO install -m 0755 $IN/s0init.sh sq/opt/s0init.sh || die "root fs tree"
$SUDO rm -f rootfs-s0.ext4 && truncate -s 1G rootfs-s0.ext4 && $SUDO mkfs.ext4 -q -d sq -F rootfs-s0.ext4 && $SUDO rm -rf sq || die "mkfs root fs"

step "4 build the 1.2 source: blockvolume, sw-block, weed (Go modules by go.sum)"
rm -rf $O/b && mkdir $O/b && tar -xf $IN/sb12.tar -C $O/b || die "unpack source"
( cd $O/b/sb12/seaweed-block && go build -o $O/bin/blockvolume ./cmd/blockvolume && go build -o $O/bin/sw-block ./cmd/sw-block ) || die "build blockvolume, sw-block"
( cd $O/b/sb12 && go build -o $O/bin/weed ./weed ) || die "build weed"
$SUDO install -m 0755 $O/bin/blockvolume $O/bin/sw-block $O/bin/weed /srv/vm/bin/ || die "install binaries"

step "5 the object store (one master, one volume server, one filer) and its rules for the chunk path, set before any volume"
# The rules: chunks in a collection of their own, and a sync on every write under the chunk path. A named volume
# requires the sync rule in effect at the exact chunk path from before the first volume is created.
S=/srv/sw; W=/srv/vm/bin/weed
$SUDO mkdir -p $S/m $S/v $S/f $S/log /run/sw-block/locks
$SUDO bash -c "cd $S && (nohup $W master -ip=127.0.0.1 -port=9333 -mdir=m -volumeSizeLimitMB=256 -defaultReplication=000 > log/master.log 2>&1 &) && sleep 3 && (nohup $W volume -ip=127.0.0.1 -port=8080 -dir=v -master=127.0.0.1:9333 -max=32 > log/volume.log 2>&1 &) && sleep 3 && (nohup $W filer -ip=127.0.0.1 -port=8888 -master=127.0.0.1:9333 -defaultStoreDir=f > log/filer.log 2>&1 &)"
for i in $(seq 1 30); do curl -sf http://127.0.0.1:8888/ > /dev/null && break; sleep 1; done
printf 'fs.configure -locationPrefix=/swblock/chunks -collection=swblock -fsync -apply\n' | $W shell -master=127.0.0.1:9333 > $O/fs-configure.txt 2>&1
printf 'fs.configure\n' | $W shell -master=127.0.0.1:9333 > $O/fs-rules.txt 2>&1
# only the store this step started: the processes whose working directory is /srv/sw
ours() { for p in $(pgrep -x weed); do [ "$($SUDO readlink /proc/$p/cwd)" = $S ] && echo $p; done; }
for p in $(ours); do $SUDO kill -TERM $p; done
i=0; while [ -n "$(ours)" ] && [ $i -lt 90 ]; do sleep 1; i=$((i+1)); done
[ -z "$(ours)" ] || die "the store started for its rules did not stop in 90 s"
echo "the store started for its rules stopped after $i s"
python3 - $O/fs-rules.txt <<'EOF' || die "the store's rules for /swblock/chunks are not in effect (see /srv/vm/opt/fs-rules.txt)"
import re, sys
t = open(sys.argv[1]).read()
for blk in re.findall(r'\{[^{}]*\}', t, re.S):
    if re.search(r'"?location_?[Pp]refix"?\s*:\s*"/swblock/chunks"', blk):
        ok = re.search(r'"?fsync"?\s*:\s*true', blk) and re.search(r'"?collection"?\s*:\s*"swblock"', blk)
        print('the store rule for /swblock/chunks: %s' % ' '.join(blk.split()))
        sys.exit(0 if ok else 1)
print('no store rule for /swblock/chunks'); sys.exit(1)
EOF

step "6 the two decision tools: the source tree's decision package (internal/testutil/vmpair, without its tests) and their main.go"
VP=$O/b/sb12/seaweed-block/internal/testutil/vmpair; [ -f $VP/pair.go ] || die "the source tree has no internal/testutil/vmpair"
for d in demo:decide keptd:keptd; do
  dir=${d%%:*}; src=${d##*:}
  rm -rf $O/$dir && mkdir -p $O/$dir/vmpair && cp $VP/*.go $O/$dir/vmpair/ && rm -f $O/$dir/vmpair/*_test.go && cp $IN/$src/main.go $O/$dir/main.go || die "stage $dir"
  ( cd $O/$dir && go mod init lab.local/decide > /dev/null 2>&1 && go build -o $dir.cli . ) || die "build $dir"
done
mv $O/demo/demo.cli $O/demo/decide.cli || die "decide.cli"

step "7 the demo drivers and the kit's own scripts"
$SUDO mkdir -p /srv/vm/s0 /srv/vm/s1 /srv/vm/demo /srv/vm/local || die "dirs"
$SUDO cp $IN/drivers/s0drv.py /srv/vm/s0/ && $SUDO cp $IN/drivers/s2drv.py $IN/drivers/s3drv.py $IN/drivers/demo.py /srv/vm/s1/ || die "drivers"
$SUDO install -m 0755 -t /srv/vm/local $IN/run-in-guest.sh $IN/narrate.py || die "kit scripts"

step "8 the 11 staged files' hashes, recorded as this install's pins"
$SUDO sha256sum /srv/vm/bin/blockvolume /srv/vm/bin/sw-block /srv/vm/bin/weed $O/s0/fc151 $O/s0/vmlinux $O/s0/rootfs-s0.ext4 \
  /srv/vm/s1/s2drv.py /srv/vm/s1/s3drv.py /srv/vm/s1/demo.py $O/demo/decide.cli $O/keptd/keptd.cli > /tmp/vm-life-pins.txt || die "hashing"
$SUDO install -m 0644 /tmp/vm-life-pins.txt /srv/vm/local/pins.txt && rm -f /tmp/vm-life-pins.txt || die "pins"
step "done"
