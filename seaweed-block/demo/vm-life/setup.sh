#!/bin/sh
# setup.sh: prepare the demonstration once, from nothing. 3 to 30 minutes with network. Every download is pinned by
# sha256 (see KIT.md).
#   On a Mac (Apple silicon): builds a Linux guest of its own with Lima and prepares it. No sudo; nothing installed
#   outside this folder's .work/ (git-ignored) and the guest's home (~/.vm-life).
#   On Linux with KVM: prepares this host directly, as root (sudo ./setup.sh): Ubuntu packages, kernel modules, and
#   everything else under /srv/vm and /srv/sw (KIT.md lists it all).
#   ./setup.sh            build the product from the source tree this folder sits in (seaweed-block/demo/vm-life)
#   ./setup.sh SOURCE     build from another source tree instead (its root: the folder holding seaweed-block/ and weed/)
#   ./setup.sh --remove   take it all away again (runs/ is kept)
# Variables, Mac only (optional): LIMACTL   a limactl already on this Mac (else Lima 2.3.1 is fetched into .work/lima-dist)
#                       KIT_IMAGE the Ubuntu 24.04 arm64 cloud image already on this Mac (else fetched into .work/images)
#                       KIT_VM    the guest's name (default bvdemo)
#                       KIT_HOME  where the guest lives, a folder of the kit's own (default ~/.vm-life: short, because macOS
#                                 limits the length of the guest's socket paths). A LIMA_HOME of yours is not used.
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W="$HERE/.work"
export LIMA_HOME="${KIT_HOME:-$HOME/.vm-life}"   # the kit's own folder, never the caller's LIMA_HOME
MARK="$LIMA_HOME/.vm-life-kit"                    # written by setup; --remove deletes the folder only with it
VM="${KIT_VM:-bvdemo}"
LIMA_URL=https://github.com/lima-vm/lima/releases/download/v2.3.1/lima-2.3.1-Darwin-arm64.tar.gz
LIMA_SHA=79d2b6c357cfd1c4a93ead440d7f545c5b5e159d1c2090c4a2b418cfa4198bc1
IMG_URL=https://cloud-images.ubuntu.com/releases/noble/release-20261017/ubuntu-24.04-server-cloudimg-arm64.img
IMG_SHA=50e24e1fb79e89116e939d90aa7738f7af48c442fa1bc2510131e0b39c50348e
T00=$(date +%s)
say() { echo "$(date -u +%H:%M:%SZ) setup: $*"; }
die() { say "STOPPED: $*"; exit 1; }
lap() { say "$1 done in $(( $(date +%s) - $2 )) s"; }
LC="${LIMACTL:-$W/lima-dist/bin/limactl}"
REF="$HERE/guest/reference-hashes.txt"

# compare this install's 11 hashes (file PINS) with the reference build's: the downloads and drivers must be equal
compare() {
  must=0
  while read -r ref path; do
    got=$(awk -v p="$path" '$2==p{print $1}' "$1")
    if [ "$got" = "$ref" ]; then r="same as the reference build"; else
      case "$path" in */fc151|*/vmlinux|*/s2drv.py|*/s3drv.py|*/demo.py) r="DIFFERENT (must be equal)"; must=1;;
                      *) r="different from the reference build (a build of other source, or the same source rebuilt; see KIT.md)";; esac; fi
    say "  $(echo "$got" | cut -c1-16)  $path  $r"
  done < "$REF"
  [ $must = 0 ] || die "a pinned file differs"
}

# ---------------- Linux host path ----------------
if [ "$(uname -s)" = Linux ]; then
  [ "$(id -u)" = 0 ] || die "on Linux, run it as root: sudo ./setup.sh (KIT.md says what it changes)"
  if [ "${1:-}" = --remove ]; then
    if [ -x /srv/vm/local/run-in-guest.sh ]; then
      sh /srv/vm/local/run-in-guest.sh stopvol > /dev/null 2>&1; sh /srv/vm/local/run-in-guest.sh unkeep > /dev/null 2>&1
      sh /srv/vm/local/run-in-guest.sh stopstore > /dev/null 2>&1; sh /srv/vm/local/run-in-guest.sh untarget; fi
    if [ -e /srv/vm/.vm-life ]; then rm -rf /srv/vm /srv/sw && say "removed /srv/vm (tools, build, staged files, results in place) and /srv/sw (the demo's object store)"
    else say "no /srv/vm/.vm-life marker: /srv/vm and /srv/sw left as they are"; fi
    [ -e "$W" ] && rm -rf "${W:?}" && say "removed .work/"
    say "removed. Kept: runs/ (results), the Ubuntu packages setup installed, the kernel modules it loaded (until reboot or modprobe -r)."
    exit 0
  fi
  SRC=$(cd "${1:-$HERE/../../..}" 2>/dev/null && pwd) || die "no source tree at ${1:-$HERE/../../..}"
  [ -d "$SRC/seaweed-block/cmd/blockvolume" ] && [ -d "$SRC/weed" ] || die "$SRC is not the 1.2 source tree (no seaweed-block/cmd/blockvolume or weed/)"
  T=$(date +%s)
  [ "$(uname -m)" = aarch64 ] || die "this kit pins its downloads for aarch64 Linux only so far (this is $(uname -m)): KIT.md"
  [ -e /dev/kvm ] || modprobe kvm 2>/dev/null; [ -e /dev/kvm ] || die "no /dev/kvm: this needs hardware virtualization (KVM)"
  command -v apt-get > /dev/null || die "this needs Ubuntu 24.04 (apt-get); other distributions are not supported by the kit"
  . /etc/os-release; [ "${VERSION_ID:-}" = 24.04 ] || say "note: proven on Ubuntu 24.04 only (this is ${PRETTY_NAME:-unknown})"
  mem=$(awk '/MemTotal/{print int($2/1048576)}' /proc/meminfo); [ "$mem" -ge 7 ] || die "8 GB of memory needed (this host has $mem GB)"
  mkdir -p /srv; free=$(df -Pk /srv | awk 'NR==2{print int($4/1048576)}'); [ "$free" -ge 20 ] || die "20 GB free needed under /srv ($free GB free)"
  if [ -e /srv/vm ] || [ -e /srv/sw ]; then
    [ -e /srv/vm/.vm-life ] || die "/srv/vm or /srv/sw exists and is not this kit's: move it away first"
    die "an earlier setup is here: sudo ./setup.sh --remove first"; fi
  pgrep -x weed > /dev/null && die "a SeaweedFS (weed) process runs on this host: the demo starts its own store and must not meet another"
  if head=$(git -C "$SRC" rev-parse HEAD 2>/dev/null); then
    dirty=$(git -C "$SRC" status --porcelain --untracked-files=no 2>/dev/null | grep -c .)
    HEADS="git head $head$([ "$dirty" != 0 ] && echo " plus $dirty locally changed file(s)")"
  else HEADS="not a git checkout (an exported tree): no head to print"; fi
  say "host: $(uname -m), ${PRETTY_NAME:-Linux} kernel $(uname -r), $mem GB memory, $free GB free under /srv"
  say "source: $SRC, $HEADS"
  lap "check" $T
  T=$(date +%s)
  IN=/srv/vm/in; mkdir -p "$IN" "$W/state" "$HERE/runs" && touch /srv/vm/.vm-life
  ( cd "$SRC/.." && tar -cf "$IN/sb12.tar" --exclude .git --exclude '*/demo/vm-life/.work' --exclude '*/demo/vm-life/runs' \
      --transform "s|^$(basename "$SRC")|sb12|" "$(basename "$SRC")" ) || die "packing the source tree"
  cp -R "$HERE/guest/s0init.sh" "$HERE/guest/drivers" "$HERE/guest/_go/decide" "$HERE/guest/_go/keptd" \
     "$HERE/guest/run-in-guest.sh" "$HERE/guest/narrate.py" "$HERE/guest/prep-guest.sh" "$IN/" || die "staging the inputs"
  say "source packed: $(du -h "$IN/sb12.tar" | cut -f1)"
  lap "inputs" $T
  T=$(date +%s)
  bash "$IN/prep-guest.sh" "$IN" 2>&1 | tee "$W/state/prep.log" | grep --line-buffered -E '^(STEP|PREP FAILED|the store rule|no store rule|the store started)'
  grep -q '^STEP .* done$' "$W/state/prep.log" || die "preparation (see .work/state/prep.log)"
  lap "preparation and build" $T
  T=$(date +%s)
  cp /srv/vm/local/pins.txt "$W/state/pins.txt"; compare "$W/state/pins.txt"
  lap "the 11 hashes" $T
  [ -n "${SUDO_UID:-}" ] && chown -R "$SUDO_UID:${SUDO_GID:-$SUDO_UID}" "$W" "$HERE/runs"
  say "READY in $(( $(date +%s) - T00 )) s. Nothing left running. Next: sudo ./demo-local.sh"
  exit 0
fi

# ---------------- Mac path ----------------

case "$LIMA_HOME" in /*) ;; *) die "KIT_HOME must be a full path (this is $LIMA_HOME)";; esac
if [ "${1:-}" = --remove ]; then
  if [ ! -e "$LIMA_HOME" ]; then say "no $LIMA_HOME: no guest to remove"
  elif [ ! -f "$MARK" ]; then say "$LIMA_HOME has no $(basename "$MARK") marker, so this kit did not make it: left as it is"
  else
    [ ! -e "$LIMA_HOME/$VM" ] || [ -x "$LC" ] || die "no limactl at $LC to stop the guest with: give the same LIMACTL as for setup; nothing removed"
    if [ -x "$LC" ] && [ -n "$("$LC" list --format '{{.Name}}' "$VM" 2>/dev/null)" ]; then
      "$LC" stop --force "$VM" > /dev/null 2>&1
      "$LC" delete --force "$VM" > /dev/null 2>&1 || die "the guest $VM could not be deleted; nothing else removed"
      say "guest $VM deleted"
    fi
    others=$(ls -A "$LIMA_HOME" | grep -v '^_' | grep -vxF -e "$VM" -e "$(basename "$MARK")" -e .DS_Store)
    if [ -n "$others" ]; then say "$LIMA_HOME holds something else too ($(echo $others)): left as it is"
    else rm -rf "${LIMA_HOME:?}" && say "removed $LIMA_HOME (the guest's home and disk)"; fi
  fi
  [ -e "$W" ] && rm -rf "${W:?}" && say "removed .work/ (Lima and downloads if fetched, the build inputs)"
  say "removed. runs/ (results of earlier runs) is kept."
  exit 0
fi
SRC=$(cd "${1:-$HERE/../../..}" 2>/dev/null && pwd) || die "no source tree at ${1:-$HERE/../../..}"
[ -d "$SRC/seaweed-block/cmd/blockvolume" ] && [ -d "$SRC/weed" ] || die "$SRC is not the 1.2 source tree (no seaweed-block/cmd/blockvolume or weed/)"
mkdir -p "$W/state" "$HERE/runs"

# 0. the Mac
T=$(date +%s)
[ "$(uname -m)" = arm64 ] || die "this needs a Mac with Apple silicon, or Linux with KVM"
osv=$(sw_vers -productVersion | cut -d. -f1); [ "$osv" -ge 15 ] || die "macOS 15 or later is needed for nested virtualization (this is $(sw_vers -productVersion))"
chip=$(sysctl -n machdep.cpu.brand_string)
case "$chip" in *M1*|*M2*) die "nested virtualization needs an M3 or later chip (this is $chip)";; esac
mem=$(( $(sysctl -n hw.memsize) / 1073741824 )); [ "$mem" -ge 16 ] || die "16 GB of memory needed (this Mac has $mem GB)"
free=$(df -g "$HERE" | awk 'NR==2{print $4}'); [ "$free" -ge 40 ] || die "40 GB free disk needed in this folder's volume ($free GB free)"
if head=$(git -C "$SRC" rev-parse HEAD 2>/dev/null); then
  dirty=$(git -C "$SRC" status --porcelain --untracked-files=no 2>/dev/null | grep -c .)
  HEADS="git head $head$([ "$dirty" != 0 ] && echo " plus $dirty locally changed file(s)")"
else HEADS="not a git checkout (an exported tree): no head to print"; fi
say "Mac: $chip, macOS $(sw_vers -productVersion), $mem GB memory, $free GB free"
say "source: $SRC, $HEADS"
# the guest's folder: new, empty, or made by an earlier run of this kit
if [ -e "$LIMA_HOME" ] && [ ! -f "$MARK" ] && [ -n "$(ls -A "$LIMA_HOME")" ]; then
  die "$LIMA_HOME is not empty and not this kit's: move it away, or set KIT_HOME to another folder"; fi
mkdir -p "$LIMA_HOME" && touch "$MARK" || die "cannot make $LIMA_HOME"
free=$(df -g "$LIMA_HOME" | awk 'NR==2{print $4}'); [ "$free" -ge 20 ] || die "20 GB free disk needed for the guest under $LIMA_HOME ($free GB free)"
lap "check" $T

# 1. Lima (a pinned release into ./lima-dist, unless LIMACTL names one)
T=$(date +%s)
if [ -z "${LIMACTL:-}" ] && [ ! -x "$LC" ]; then
  say "fetching Lima 2.3.1 into .work/lima-dist"
  curl -fsSLo "$W/state/lima.tgz" "$LIMA_URL" || die "Lima download"
  [ "$(shasum -a 256 "$W/state/lima.tgz" | cut -d' ' -f1)" = "$LIMA_SHA" ] || die "Lima archive does not match its sha256"
  mkdir -p "$W/lima-dist" && tar -xzf "$W/state/lima.tgz" -C "$W/lima-dist" || die "Lima unpack"
fi
[ -x "$LC" ] || die "no limactl at $LC"
say "Lima: $("$LC" --version)"
lap "Lima" $T

# 2. the Ubuntu cloud image (pinned)
T=$(date +%s)
IMG="${KIT_IMAGE:-$W/images/ubuntu-24.04-server-cloudimg-arm64-20261017.img}"
if [ ! -f "$IMG" ]; then
  say "fetching the Ubuntu 24.04 cloud image (about 600 MB) into .work/images"
  mkdir -p "$W/images" && curl -fsSLo "$IMG.part" "$IMG_URL" && mv "$IMG.part" "$IMG" || die "image download: run ./setup.sh again"
fi
[ "$(shasum -a 256 "$IMG" | cut -d' ' -f1)" = "$IMG_SHA" ] || die "the image does not match its sha256"
say "image: checked"
lap "image" $T

# 3. the guest
T=$(date +%s)
n=$(printf '%s/%s/ssh.sock.1234567890123456' "$LIMA_HOME" "$VM" | wc -c)
[ "$n" -le 100 ] || die "$LIMA_HOME is too deep for the guest's socket paths ($n characters, at most 100): set KIT_HOME to a shorter folder"
[ -z "$("$LC" list --format '{{.Name}}' "$VM" 2>/dev/null)" ] || die "a guest named $VM already exists: ./setup.sh --remove first"
sed "s|@IMAGE@|$IMG|" "$HERE/guest/guest.yaml.in" > "$W/state/guest.yaml"
"$LC" create --name "$VM" --tty=false "$W/state/guest.yaml" > "$W/state/create.log" 2>&1 || { tail -3 "$W/state/create.log"; die "guest create"; }
"$LC" start "$VM" > "$W/state/start.log" 2>&1 || { tail -3 "$W/state/start.log"; die "guest start"; }
lap "guest create and start" $T

# 4. the inputs into the guest
T=$(date +%s)
( cd "$SRC/.." && COPYFILE_DISABLE=1 tar -cf "$W/state/sb12.tar" --no-mac-metadata --exclude .git --exclude '*/demo/vm-life/.work' --exclude '*/demo/vm-life/runs' \
    -s "|^$(basename "$SRC")|sb12|" "$(basename "$SRC")" ) || die "packing the source tree"
say "source packed: $(du -h "$W/state/sb12.tar" | cut -f1)"
G() { "$LC" shell --workdir / "$VM" -- "$@" < /dev/null; }
G mkdir -p /tmp/in
"$LC" copy -r "$W/state/sb12.tar" "$HERE/guest/s0init.sh" "$HERE/guest/drivers" "$HERE/guest/_go/decide" \
  "$HERE/guest/_go/keptd" "$HERE/guest/run-in-guest.sh" "$HERE/guest/narrate.py" "$HERE/guest/prep-guest.sh" "$VM:/tmp/in/" < /dev/null || die "copy into the guest"
lap "inputs" $T

# 5. the preparation and the build, inside the guest (downloads go into the guest)
T=$(date +%s)
G bash /tmp/in/prep-guest.sh /tmp/in 2>&1 | tee "$W/state/prep.log" | grep --line-buffered -E '^(STEP|PREP FAILED|the store rule|no store rule|the store started)'
grep -q '^STEP .* done$' "$W/state/prep.log" || die "guest preparation (see state/prep.log)"
lap "guest preparation and build" $T

# 6. the 11 staged files: their hashes (recorded in the guest as this install's pins), compared with the reference build
T=$(date +%s)
G cat /srv/vm/local/pins.txt > "$W/state/pins.txt" || die "reading the pins"
compare "$W/state/pins.txt"
lap "the 11 hashes" $T

"$LC" stop "$VM" > /dev/null 2>&1
say "READY in $(( $(date +%s) - T00 )) s. Guest $VM stopped. Next: ./demo-local.sh"
