#!/usr/bin/env bash
# What happens to unsynced writes of the kernel mount when sw-kd goes away: a
# stop saves them, and after a kill fsync() and close() fail. Also what two mounts
# show of each other's changes. Over both transports.
#
# Run as root. Needs weed in PATH (or WEED_BIN), a built sw-kd (or SW_KD_BIN),
# python3, and the headers of the running kernel.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
WEED_BIN="${WEED_BIN:-weed}"
SW_KD_BIN="${SW_KD_BIN:-$ROOT/target/release/sw-kd}"
FILER_PORT="${FILER_PORT:-21888}"
MASTER_PORT="${MASTER_PORT:-21333}"
VOLUME_PORT="${VOLUME_PORT:-21340}"
STATUS=/proc/fs/seaweedvfs/status
W="$(mktemp -d)"
M="$W/mnt"
M2="$W/mnt2" # the same files, which share the buffers of sw-kd
mkdir -p "$W/data" "$M" "$M2"
failures=0 mini="" swkd=""

cleanup() {
    [ -n "$mini" ] && kill -CONT "$mini" # a case may have stopped it
    [ -n "${WRITER_PID:-}" ] && kill "$WRITER_PID"
    mountpoint -q "$M" && umount -l "$M"
    mountpoint -q "$M2" && umount -l "$M2"
    [ -n "$swkd" ] && kill -9 "$swkd"
    [ -n "$mini" ] && kill "$mini" && wait "$mini"
    [ "$failures" -eq 0 ] || tail -n 40 "$W"/*.log
    rmmod seaweedvfs
    rm -rf "$W"
} 2>/dev/null
trap cleanup EXIT

die() { echo "FAIL: $*"; failures=1; exit 1; }
check() { # what, got, want
    if [ "$2" = "$3" ]; then
        echo "ok: $1"
    else
        echo "FAIL: $1: got '$2', want '$3'"
        failures=$((failures + 1))
    fi
}
until_true() { # pid, what, command...
    local pid=$1 what=$2
    shift 2
    until "$@" 2>/dev/null; do
        kill -0 "$pid" 2>/dev/null || die "$what"
        sleep 0.1
    done
}

daemon() {
    # The last one is gone once its device is closed, which io_uring does late.
    until_true $$ "" grep -q '^daemon: disconnected' "$STATUS"
    # shellcheck disable=SC2086
    "$SW_KD_BIN" --filer "127.0.0.1:$((FILER_PORT + 10000))" --distributed-locks $1 >>"$W/sw-kd.log" 2>&1 &
    swkd=$!
    until_true "$swkd" "sw-kd ended" grep -q '^daemon: connected' "$STATUS"
}

request() { # method, name
    python3 -I -c 'import sys, urllib.request as u
u.urlopen(u.Request(sys.argv[2], data=b"new" if sys.argv[1] == "PUT" else None, method=sys.argv[1]))' \
        "$1" "http://127.0.0.1:$FILER_PORT/$2"
}
elsewhere() { # method, name: another client deletes the file or makes a new one
    request "$@" || die "$1 $2"
}
refuses() { # name
    ! request PUT "$1"
}

saved() { # name: what the filer has, with 0 for a zero byte
    python3 -I -c 'import sys, urllib.request as u
print(u.urlopen(sys.argv[1]).read().decode().replace("\0", "0"))' "http://127.0.0.1:$FILER_PORT/$1" || die "GET $1"
}

weed_shell() { # command
    echo "$1" | "$WEED_BIN" shell -master="127.0.0.1:$MASTER_PORT" -filer="127.0.0.1:$FILER_PORT" \
        >"$W/shell.log" 2>&1 || die "$1: $(tail -n 3 "$W/shell.log")"
}

# The files are open in a process that starts no others: a child would close its
# copies of the descriptors, which saves the files.
cat >"$W/writer.py" <<'P'
import ctypes, errno, fcntl, mmap, os, sys
libc = ctypes.CDLL(None)
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t] + [ctypes.c_int] * 3 + [ctypes.c_long]
libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
fds, maps = {}, {}
def run(op, name, arg=None):
    path = os.path.join(sys.argv[1], name)
    if op == "open":
        fds[name] = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    elif op == "open-to-read":
        fds[name] = os.open(path, os.O_RDONLY)
    elif op == "lock":
        fcntl.flock(fds[name], fcntl.LOCK_EX)
    elif op == "unlock":
        fcntl.flock(fds[name], fcntl.LOCK_UN)
    elif op == "write":
        data = memoryview(name[-1:].encode() * int(arg))
        while data:
            data = data[os.write(fds[name], data):]
    elif op == "has":
        if os.pread(fds[name], 4096, 0) != name[-1:].encode() * int(arg):
            raise OSError(errno.ENODATA, name)
    elif op == "seek":
        os.lseek(fds[name], int(arg), os.SEEK_SET)
    elif op == "truncate":
        os.ftruncate(fds[name], int(arg))
    elif op == "truncate-path":
        os.truncate(path, int(arg))
    elif op == "map":
        # Not mmap.mmap(), which keeps a copy of the descriptor to close.
        maps[name] = libc.mmap(None, 4096, mmap.PROT_READ, mmap.MAP_PRIVATE, fds[name], 0)
        assert maps[name] != ctypes.c_void_p(-1).value
    elif op == "unmap":
        assert libc.munmap(maps.pop(name), 4096) == 0
    elif op == "fsync":
        os.fsync(fds[name])
    elif op == "close":
        os.close(fds.pop(name))
for line in sys.stdin:
    try:
        run(*line.split())
        print("ok", flush=True)
    except OSError as e:
        print(errno.errorcode[e.errno], flush=True)
P
# Work on the same files in two directories, which are of two mounts. Prints what
# goes wrong.
cat >"$W/both.py" <<'P'
import fcntl, multiprocessing, os, sys, threading, time
a, b = sys.argv[2:]
def put(path, data=b"x"):
    with open(path, "wb") as f:
        f.write(data)
def beside(*jobs): # run them until the caller is done
    def run(job):
        while True:
            job()
    started = [multiprocessing.Process(target=run, args=(j,), daemon=True) for j in jobs]
    for p in started:
        p.start()
    return lambda: [p.terminate() or p.join() for p in started]
def appended(path, key, lines):
    fd = os.open(path, os.O_WRONLY | os.O_APPEND)
    for i in range(lines):
        os.write(fd, b"%s%04d\n" % (key, i))
    os.close(fd)
def read(): # an open file, without a stat of it
    put(f"{a}/r", b"one")
    fd = os.open(f"{b}/r", os.O_RDONLY)
    got = [os.read(fd, 99)]
    with open(f"{a}/r", "ab") as f:
        f.write(b"two")
    got.append(os.read(fd, 99))
    os.truncate(f"{a}/r", 2)
    got += [os.pread(fd, 99, 0), os.lseek(fd, 0, os.SEEK_END)]
    if got != [b"one", b"two", b"on", 2]:
        print("read", got)
def unlock(): # through a descriptor that is only for reading
    put(f"{a}/l")
    w, r = os.open(f"{a}/l", os.O_WRONLY), os.open(f"{b}/l", os.O_RDONLY)
    os.write(w, b"new")
    os.chmod(f"{b}/l", 0o640)
    fcntl.flock(r, fcntl.LOCK_SH)
    before = os.stat(f"{a}/l").st_mtime_ns, os.stat(f"{b}/l").st_mtime_ns
    fcntl.flock(r, fcntl.LOCK_UN)
    after = os.stat(f"{a}/l").st_mtime_ns, os.stat(f"{b}/l").st_mtime_ns
    if before[0] == after[0] or before[1] == after[1] or after[0] != after[1]:
        print("unlock", before, after)
def refused(lock, fd):
    try:
        lock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    return False
def upgrade(): # two holders of a shared lock both want it exclusive
    put(f"{a}/u")
    for m in (a, b):
        x, y = os.open(f"{a}/u", os.O_RDWR), os.open(f"{m}/u", os.O_RDWR)
        for fd in (x, y):
            fcntl.flock(fd, fcntl.LOCK_SH)
        got = [refused(fcntl.flock, fd) for fd in (x, y, x)]
        fcntl.flock(y, fcntl.LOCK_UN)
        got.append(refused(fcntl.flock, x))
        fcntl.flock(x, fcntl.LOCK_UN)
        if got != [True, False, True, False]:
            print("upgrade", m, got)
        def wait(fd):
            fcntl.flock(fd, fcntl.LOCK_EX)
            fcntl.flock(fd, fcntl.LOCK_UN)
        for fd in (x, y):
            fcntl.flock(fd, fcntl.LOCK_SH)
        both = [multiprocessing.Process(target=wait, args=(fd,), daemon=True) for fd in (x, y)]
        for p in both:
            p.start()
        for p in both:
            p.join(10)
            if p.exitcode != 0:
                print("upgrade", m, "waits for ever")
                p.terminate()
        # An fcntl lock stays when its upgrade is refused.
        turn = multiprocessing.Barrier(2, timeout=10)
        def other():
            fcntl.lockf(y, fcntl.LOCK_SH)
            turn.wait()
            turn.wait()
            sys.exit(not refused(fcntl.lockf, y))
        p = multiprocessing.Process(target=other, daemon=True)
        p.start()
        fcntl.lockf(x, fcntl.LOCK_SH)
        turn.wait()
        first = refused(fcntl.lockf, x)
        turn.wait()
        p.join(10)
        if not first or p.exitcode != 0:
            print("upgrade", m, "fcntl", first, p.exitcode)
        os.close(x)
        os.close(y)
def sibling(): # a thread locks the file while another gives its shared lock up
    put(f"{a}/s")
    for i in range(10):
        x, y = os.open(f"{a}/s", os.O_RDWR), os.open(f"{b}/s", os.O_RDWR)
        for fd in (x, y):
            fcntl.flock(fd, fcntl.LOCK_SH)
        os.pwrite(x, os.urandom(8 << 20), 0) # makes the flush before the unlock slow
        st, got = os.fstat(x), []
        name = f" {os.major(st.st_dev):02x}:{os.minor(st.st_dev):02x}:{st.st_ino} "
        t = threading.Thread(target=lambda: got.append(refused(fcntl.flock, x)))
        t.start()
        while t.is_alive() and name in open("/proc/locks").read():
            pass
        fcntl.flock(x, fcntl.LOCK_SH)
        t.join()
        got.append(refused(fcntl.flock, y))
        os.close(x)
        got.append(refused(fcntl.flock, y))
        os.close(y)
        if got != [True, True, False]:
            print("sibling", i, got)
def fstat(): # a file that has lost the name it was opened by
    for i in range(60):
        put(f"{a}/f{i}")
        fds = [os.open(f"{m}/f{i}", os.O_RDONLY) for m in (a, b)]
        os.link(f"{a}/f{i}", f"{a}/g{i}")
        os.unlink(f"{a}/f{i}")
        if [os.fstat(fd).st_nlink for fd in fds] != [1, 1]:
            print("fstat", i)
def links(): # the count, while others fetch it
    put(f"{a}/n")
    stop = beside(lambda: os.stat(f"{a}/n"), lambda: os.stat(f"{a}/n"), lambda: os.chmod(f"{b}/n", 0o640))
    for i in range(100):
        os.link(f"{a}/n", f"{a}/o")
        if i % 2:
            put(f"{a}/p")
            os.rename(f"{a}/p", f"{a}/o")
        os.unlink(f"{a}/o")
        if os.stat(f"{a}/n").st_nlink != 1:
            print("links", i)
    stop()
def last(): # a name that was the last one, until the other mount made a link
    for d in ("d", "e"):
        os.mkdir(f"{a}/{d}")
    put(f"{a}/d/f")
    def stat(name):
        try:
            os.stat(f"{a}/{name}")
        except FileNotFoundError:
            pass
    stop = beside(lambda: stat("d/f"), lambda: stat("d/f"), lambda: stat("e/g"))
    for i in range(100):
        put(f"{a}/d/f")
        os.stat(f"{a}/d/f")
        os.link(f"{b}/d/f", f"{b}/e/g")
        os.unlink(f"{a}/d/f")
        try:
            os.link(f"{a}/e/g", f"{a}/e/h")
            if os.stat(f"{a}/e/g").st_nlink != 2:
                print("last", i)
            os.unlink(f"{a}/e/h")
        except FileNotFoundError:
            print("last: no link", i)
        os.unlink(f"{a}/e/g")
    stop()
def allocate(): # inside what the other mount wrote
    put(f"{a}/s")
    fd = os.open(f"{a}/s", os.O_WRONLY)
    os.fstat(fd)
    put(f"{b}/s", b"z" * 9999)
    os.posix_fallocate(fd, 0, 4096)
    if os.stat(f"{b}/s").st_size != 9999:
        print("allocate", os.stat(f"{b}/s").st_size)
    for m in (a, b): # without a name, and with outdated attributes
        put(f"{a}/s", b"z" * 9999)
        fd = os.open(f"{a}/s", os.O_WRONLY)
        os.link(f"{a}/s", f"{a}/t")
        os.unlink(f"{m}/s")
        os.unlink(f"{m}/t")
        os.posix_fallocate(fd, 0, 4096)
def append(): # beside writes and appends of the other mount
    put(f"{a}/w")
    fd = os.open(f"{b}/w", os.O_WRONLY)
    stop = beside(lambda: os.pwrite(fd, b"y", 0), lambda: os.pwrite(fd, b"y", 0))
    appended(f"{a}/w", b"a", 200)
    stop()
    with open(f"{a}/w", "rb") as f:
        lines = f.read()[1:].splitlines()
    if lines != [b"a%04d" % i for i in range(200)]:
        print("append", len(set(lines)), "of 200 lines beside writes")
    put(f"{a}/log", b"")
    both = [multiprocessing.Process(target=appended, args=(f"{m}/log", k, 200)) for m, k in ((a, b"a"), (b, b"b"))]
    for p in both:
        p.start()
    for p in both:
        p.join()
    with open(f"{a}/log", "rb") as f:
        lines = f.read().splitlines()
    if sorted(lines) != [b"%s%04d" % (k, i) for k in (b"a", b"b") for i in range(200)]:
        print("append", len(set(lines)), "of 400 lines")
globals()[sys.argv[1]]()
P
file() { # op, name, [arg]
    echo "$*" >&"${WRITER[1]}"
    read -r answer <&"${WRITER[0]}" || die "the writer ended"
}
does() { # want, op, name, [arg]
    local want=$1
    shift
    file "$@"
    check "$*" "$answer" "$want"
}
empty() { # what, file
    local x
    x=$(cat "$2") || die "$1"
    check "$1" "$x" ""
}
content() { # name, size: that many of the name's last letter
    check "$1 has its $2 bytes" "$(cmp "$M/$1" <(head -c "$2" /dev/zero | tr '\0' "${1: -1}") 2>&1)" ""
}

command -v "$WEED_BIN" >/dev/null || die "weed not found"
[ -x "$SW_KD_BIN" ] || die "$SW_KD_BIN not found"
if [ -e "$STATUS" ]; then
    rmmod seaweedvfs || die "seaweedvfs is in use"
fi
make -C "$ROOT/kernel" >"$W/kbuild.log" 2>&1 || die "module build"
# With this an unlock saves the file, also through a descriptor that only reads.
insmod "$ROOT/kernel/seaweedvfs.ko" distributed_locks=1 || die "insmod"

"$WEED_BIN" mini -dir="$W/data" -ip=127.0.0.1 -master.port="$MASTER_PORT" \
    -volume.port="$VOLUME_PORT" -filer.port="$FILER_PORT" -s3=false -webdav=false \
    -admin.ui=false >"$W/mini.log" 2>&1 &
mini=$!
until_true "$mini" "weed mini ended" python3 -c \
    "import socket; socket.create_connection(('127.0.0.1', $((FILER_PORT + 10000))))"

daemon ""
mount -i -t seaweedvfs none "$M" || die "mount"
mount -i -t seaweedvfs none "$M2" || die "second mount"
coproc WRITER { exec python3 "$W/writer.py" "$M" 2>>"$W/writer.log"; }

for transport in "" "--io-uring"; do
    t="${transport:+ring-}"
    if [ -n "$transport" ] && ! grep -q 'swvfs_dev_uring_cmd.*\[seaweedvfs\]' /proc/kallsyms; then
        echo "SKIP: $transport: the module is built without it on this kernel"
        continue
    fi
    echo "== ${transport:-read and write}"
    kill "$swkd"; wait "$swkd"
    daemon "$transport"
    does ok open "${t}first"
    want=$([ -n "$transport" ] && echo ring || echo legacy)
    check "transport" "$(sed -n 's/^transport: //p' "$STATUS")" "$want"

    # Small, and large enough that some chunks are uploaded before the flush.
    does ok open "${t}stop-a"
    does ok write "${t}stop-a" 100000
    does ok open "${t}stop-b"
    does ok write "${t}stop-b" 20000000
    does ok open "${t}stop-c"
    does ok write "${t}stop-c" 5000
    does ok fsync "${t}stop-c"
    does ok truncate "${t}stop-c" 3000
    # Another name of the file, last written when the file was smaller.
    does ok open "${t}stop-d"
    ln "$M/${t}stop-d" "$M/${t}stop-e"
    does ok open "${t}stop-e"
    does ok write "${t}stop-e" 1000
    does ok write "${t}stop-d" 100000
    does ok fsync "${t}stop-d"
    # Cut and grown again: the old bytes do not come back.
    does ok open "${t}stop-f"
    does ok write "${t}stop-f" 100000
    does ok fsync "${t}stop-f"
    does ok truncate "${t}stop-f" 10
    does ok truncate "${t}stop-f" 100000
    # What another name saved after the cut stays.
    does ok open "${t}stop-g"
    ln "$M/${t}stop-g" "$M/${t}stop-h"
    does ok open "${t}stop-h"
    does ok write "${t}stop-g" 100
    does ok fsync "${t}stop-g"
    does ok truncate "${t}stop-g" 10
    does ok truncate "${t}stop-g" 100
    does ok seek "${t}stop-h" 50
    does ok write "${t}stop-h" 10
    does ok fsync "${t}stop-h"
    # What another name wrote before the cut goes, also if it is saved later, and
    # also if the name that is cut has nothing to save.
    for f in "stop-i stop-j" "stop-k stop-l"; do
        read -r a b <<<"$f"
        does ok open "${t}$a"
        does ok write "${t}$a" 100
        does ok fsync "${t}$a"
        if [ "$a" = stop-k ]; then
            does ok close "${t}$a"
            does ok open "${t}$a"
        fi
        ln "$M/${t}$a" "$M/${t}$b"
        does ok open "${t}$b"
        does ok seek "${t}$b" 50
        does ok write "${t}$b" 10
        does ok truncate "${t}$a" 10
        does ok truncate "${t}$a" 100
        does ok fsync "${t}$b"
    done
    # A cut is saved through the name it was made by, if the written one is gone.
    does ok open "${t}stop-m"
    does ok write "${t}stop-m" 100
    does ok fsync "${t}stop-m"
    ln "$M/${t}stop-m" "$M/${t}stop-n"
    does ok open "${t}stop-n"
    elsewhere DELETE "${t}stop-m"
    does ok truncate "${t}stop-n" 10
    kill "$swkd"
    wait "$swkd"
    check "sw-kd saved all" $? 0
    daemon "$transport"
    content "${t}stop-a" 100000
    content "${t}stop-b" 20000000
    content "${t}stop-c" 3000
    content "${t}stop-d" 100000
    check "${t}stop-f has zeros after the cut" "$(cmp "$M/${t}stop-f" \
        <(head -c 10 /dev/zero | tr '\0' f; head -c 99990 /dev/zero) 2>&1)" ""
    check "${t}stop-g has what was written after the cut" "$(cmp "$M/${t}stop-g" \
        <(printf 'gggggggggg%040dhhhhhhhhhh%040d' 0 0 | tr 0 '\0') 2>&1)" ""
    for f in i k; do
        check "${t}stop-$f has zeros after the cut" "$(cmp "$M/${t}stop-$f" \
            <(head -c 10 /dev/zero | tr '\0' $f; head -c 90 /dev/zero) 2>&1)" ""
    done
    check "${t}stop-n is cut" "$(cat "$M/${t}stop-n")" mmmmmmmmmm
    does ok close "${t}stop-n"
    file close "${t}stop-m"
    does ok write "${t}stop-a" 100000
    does ok fsync "${t}stop-a"
    content "${t}stop-a" 200000
    for f in a b c d e f g h i j k l; do
        does ok fsync "${t}stop-$f"
        does ok close "${t}stop-$f"
    done

    # The names of a file share what is not saved.
    does ok open "${t}name-a"
    ln "$M/${t}name-a" "$M/${t}name-b"
    does ok open "${t}name-b"
    does ok write "${t}name-a" 100
    content "${t}name-a" 100
    check "the other name shows the write" "$(cmp "$M/${t}name-a" "$M/${t}name-b" 2>&1)" ""
    check "and the size" "$(stat -c %s "$M/${t}name-b")" 100
    does ok write "${t}name-b" 50
    both=$(printf '%050d%050d' 0 0 | sed 's/^0\{50\}/'"$(printf '%050d' 0 | tr 0 b)"'/; s/0/a/g')
    check "the first name shows a write to the other" "$(cat "$M/${t}name-a")" "$both"
    # What was written through a name that goes stays with the others.
    rm "$M/${t}name-a"
    does ok fsync "${t}name-a"
    does ok close "${t}name-a"
    does ok close "${t}name-b"
    check "a removed name leaves its writes" "$(cat "$M/${t}name-b")" "$both"
    does ok open "${t}name-c"
    ln "$M/${t}name-c" "$M/${t}name-d"
    does ok write "${t}name-c" 100
    echo over >"$M/${t}name-e"
    mv "$M/${t}name-e" "$M/${t}name-c"
    does ok close "${t}name-c"
    check "so does a replaced one" "$(cat "$M/${t}name-d")" "$(printf '%0100d' 0 | tr 0 c)"
    check "which has the new file" "$(cat "$M/${t}name-c")" over

    # The files of a copied bucket have the numbers of the original.
    b="$M/buckets/${t}orig"
    mkdir -p "$b/sub"
    printf 'old' >"$b/e"
    printf 'old' >"$b/f"
    printf 'old' >"$b/g"
    : >"$b/h"
    : >"$b/j"
    printf 'old' >"$b/sub/g"
    weed_shell "fs.meta.save -o $W/${t}meta /buckets/${t}orig"
    python3 -c 'import sys
data = open(sys.argv[1], "rb").read()
open(sys.argv[1], "wb").write(data.replace(b"orig", b"copy"))' "$W/${t}meta"
    weed_shell "fs.meta.load $W/${t}meta"
    # One mount has both open.
    for f in e sub/g; do
        does ok open "buckets/${t}orig/$f"
        ls -lR "$M/buckets" >/dev/null
        does ok open "buckets/${t}copy/$f"
        before=$(cat "$M/buckets/${t}copy/$f")
        does ok write "buckets/${t}orig/$f" 7
        check "a write to $f does not show in the copy" "$(cat "$M/buckets/${t}copy/$f")" "$before"
        does ok write "buckets/${t}copy/$f" 6
        does ok close "buckets/${t}orig/$f"
        does ok close "buckets/${t}copy/$f"
        x=${f: -1}
        check "each $f has what was written to it" \
            "$(saved "buckets/${t}orig/$f") $(saved "buckets/${t}copy/$f")" "$x$x$x$x$x$x$x $x$x$x$x$x$x"
    done
    # A directory renamed elsewhere takes its open files along, also if there is a copy.
    does ok open "buckets/${t}orig/sub/g"
    does ok open "buckets/${t}copy/sub/g"
    mv "$M2/buckets/${t}orig/sub" "$M2/buckets/${t}orig/was"
    check "the renamed directory shows" "$(cat "$b/was/g")" ggggggg
    does ok write "buckets/${t}orig/sub/g" 9
    does ok close "buckets/${t}orig/sub/g"
    does ok close "buckets/${t}copy/sub/g"
    check "the write went to the renamed directory" \
        "$(saved "buckets/${t}orig/was/g") $(saved "buckets/${t}copy/sub/g")" "ggggggggg gggggg"
    # What was removed here does not come back as the copy.
    does ok open "buckets/${t}orig/h"
    echo 2 >/proc/sys/vm/drop_caches
    does ok write "buckets/${t}orig/h" 7
    check "the original has the write" "$(cat "$b/h")" hhhhhhh
    rm "$b/h" || die "rm h"
    empty "the copy of a removed file is still empty" "$M/buckets/${t}copy/h"
    does ok open "buckets/${t}copy/h"
    does ok write "buckets/${t}copy/h" 5
    does ok close "buckets/${t}copy/h"
    file close "buckets/${t}orig/h"
    check "and what was written to it" "$(saved "buckets/${t}copy/h")" hhhhh
    # Nor do hard links to a file and to its copy get mixed up.
    does ok open "buckets/${t}orig/j"
    does ok write "buckets/${t}orig/j" 7
    ln "$b/j" "$b/k"
    ln "$M2/buckets/${t}orig/j" "$M2/buckets/${t}orig/l"
    ln "$M2/buckets/${t}copy/j" "$M2/buckets/${t}copy/k"
    empty "a link to the copy has its content" "$M/buckets/${t}copy/k"
    check "the links to the original have the write" "$(cat "$b/k") $(cat "$b/l")" "jjjjjjj jjjjjjj"
    does ok open "buckets/${t}copy/k"
    does ok write "buckets/${t}copy/k" 5
    does ok close "buckets/${t}orig/j"
    does ok close "buckets/${t}copy/k"
    check "each is saved with its links" \
        "$(saved "buckets/${t}orig/l") $(saved "buckets/${t}copy/j")" "jjjjjjj kkkkk"
    # A file that is open here, and linked elsewhere, stays one file when its name goes.
    for f in m n; do
        does ok open "buckets/${t}orig/$f"
        does ok write "buckets/${t}orig/$f" 3
        does ok fsync "buckets/${t}orig/$f"
        does ok has "buckets/${t}orig/$f" 3
        ln "$M2/buckets/${t}orig/$f" "$M2/buckets/${t}orig/$f$f"
        if [ "$f" = m ]; then rm "$b/m"; else mv "$b/e" "$b/n"; fi || die "$f stays"
        does ok open "buckets/${t}orig/$f$f"
        does ok write "buckets/${t}orig/$f$f" 5
        does ok has "buckets/${t}orig/$f" 5
        does ok close "buckets/${t}orig/$f$f"
        does ok close "buckets/${t}orig/$f"
        check "$f$f is saved" "$(saved "buckets/${t}orig/$f$f")" "$f$f$f$f$f"
    done
    # And each of two mounts has one.
    does ok open "buckets/${t}orig/f"
    does ok open "$M2/buckets/${t}copy/f"
    check "both have one number" "$(stat -c %i "$b/f")" "$(stat -c %i "$M2/buckets/${t}copy/f")"
    does ok write "buckets/${t}orig/f" 5
    check "a write does not show in the copy" "$(cat "$M2/buckets/${t}copy/f")" old
    mv "$M/buckets" "$M/${t}archive" 2>"$W/mv.log"
    check "the buckets do not move from under a write" "$(grep -o "resource busy" "$W/mv.log")" "resource busy"
    does ok write "$M2/buckets/${t}copy/f" 4
    does ok fsync "buckets/${t}orig/f"
    does ok close "buckets/${t}orig/f"
    does ok close "$M2/buckets/${t}copy/f"
    check "each has what was written to it" \
        "$(cat "$b/f") $(cat "$M2/buckets/${t}copy/f")" "fffff ffff"
    # So does a directory copied within the bucket.
    mkdir "$b/dir-a"
    for f in f g h p q r s; do printf 'old' >"$b/dir-a/$f"; done
    weed_shell "fs.meta.save -o $W/${t}meta /buckets/${t}orig/dir-a"
    python3 -c 'import sys
data = open(sys.argv[1], "rb").read()
open(sys.argv[1], "wb").write(data.replace(b"dir-a", b"dir-b"))' "$W/${t}meta"
    weed_shell "fs.meta.load $W/${t}meta"
    a="buckets/${t}orig/dir-a" c="$M2/buckets/${t}orig/dir-b"
    # The two share their chunks, which go when either is written.
    for f in f g h p q r s; do printf 'old' >"$c/$f"; printf 'old' >"$M/$a/$f"; done
    for f in f g; do
        does ok open "$a/$f"
        does ok open "$c/$f"
        does ok write "$a/$f" 5
        check "a write to $f does not show in the copy in its bucket" "$(cat "$c/$f")" old
        [ $f = g ] && does ok truncate "$c/$f" 1
        does ok write "$c/$f" 2
        check "nor one to the copy in $f" "$(cat "$M/$a/$f")" $f$f$f$f$f
        does ok close "$c/$f"
        does ok fsync "$a/$f"
        does ok close "$a/$f"
    done
    check "each has what was written to it" "$(saved "$a/f") $(saved "$a/g")" "fffff ggggg"
    check "and so has the copy" \
        "$(saved "buckets/${t}orig/dir-b/f") $(saved "buckets/${t}orig/dir-b/g")" "ffd gg"
    # What is written to a file goes along when the other mount renames it.
    does ok open "$a/h"
    does ok write "$a/h" 5
    mv "$M2/$a/h" "$M2/$a/was"
    does ok write "$a/h" 2
    does ok fsync "$a/h"
    does ok open "$c/h"
    does ok write "$c/h" 1
    does ok close "$a/h"
    does ok close "$c/h"
    check "a renamed file and its copy have their writes" \
        "$(saved "$a/was") $(saved "buckets/${t}orig/dir-b/h")" "hhhhhhh hld"
    # A link made here and replaced elsewhere by the copy: other links are still found.
    does ok open "$a/p"
    does ok write "$a/p" 5
    does ok fsync "$a/p"
    does ok has "$a/p" 5
    ln "$M/$a/p" "$M/$a/pp" || die "ln pp"
    rm "$M2/$a/pp" || die "rm pp"
    ln "$c/p" "$M2/$a/pp" || die "ln the copy to pp"
    ln "$M2/$a/p" "$M2/$a/ppp" || die "ln ppp"
    does ok open "$a/ppp"
    does ok write "$a/ppp" 7
    does ok has "$a/p" 7
    does ok close "$a/ppp"
    does ok close "$a/p"
    # Nor does an open file become the copy that took its name elsewhere.
    does ok open "$a/q"
    does ok write "$a/q" 5
    does ok fsync "$a/q"
    does ok has "$a/q" 5
    ln "$M/$a/q" "$M/$a/qq" || die "ln qq"
    rm "$M/$a/qq" || die "rm qq"
    ln "$c/q" "$c/qq" || die "ln the copy"
    rm "$M2/$a/q" || die "rm q elsewhere"
    ln "$c/q" "$M2/$a/q" || die "ln the copy to q"
    rm "$M/$a/q" || die "rm q"
    check "a link to the copy has its content" "$(cat "$M/buckets/${t}orig/dir-b/qq")" old
    does ok has "$a/q" 5
    file close "$a/q"
    # And the name shows the copy at once.
    does ok open "$a/r"
    does ok write "$a/r" 5
    does ok fsync "$a/r"
    does ok has "$a/r" 5
    ln "$M/$a/r" "$M/$a/rr" || die "ln rr"
    ln "$c/r" "$M2/$a/link" || die "ln the copy to link"
    # Not with mv, for which the two are one file.
    python3 -I -c 'import os, sys; os.rename(*sys.argv[1:])' "$M2/$a/link" "$M2/$a/r" || die "mv link r"
    check "a replaced name shows the copy" "$(cat "$M/$a/r")" old
    does ok has "$a/r" 5
    check "a mode set by name is set for the copy" \
        "$(chmod 604 "$M/$a/r"; stat -c %a "$M/$a/r" "$c/r" "$M/$a/rr" | xargs)" "604 604 644"
    does ok close "$a/r"
    # What is mounted on a file goes when the copy takes the name.
    ln "$M/$a/s" "$M/$a/ss" || die "ln ss"
    mount --bind "$W/both.py" "$M/$a/s" || die "mount on s"
    touch "$M2/$a/beside"
    check "a mount on a file stays" "$(cmp "$M/$a/s" "$W/both.py" 2>&1)" ""
    ln "$c/s" "$M2/$a/link" || die "ln the copy of s to link"
    python3 -I -c 'import os, sys; os.rename(*sys.argv[1:])' "$M2/$a/link" "$M2/$a/s" || die "mv link s"
    check "until the copy replaces it" "$(cat "$M/$a/s") $(grep -c "$M/$a/s " /proc/mounts)" "old 0"
    # A release that finds its file replaced tells the others that have it open,
    # also if there are unsaved changes in the copy.
    does ok open "buckets/${t}orig/f"
    does ok map "buckets/${t}orig/f"
    does ok close "buckets/${t}orig/f"
    does ok open "$b/f"
    does ok open "$M2/buckets/${t}copy/f"
    does ok write "$b/f" 5
    does ok write "$M2/buckets/${t}copy/f" 4
    elsewhere DELETE "buckets/${t}orig/f"
    elsewhere PUT "buckets/${t}orig/f"
    does ok unmap "buckets/${t}orig/f"
    does EIO fsync "$b/f"
    file close "$b/f"
    file close "$M2/buckets/${t}copy/f"
    # What a release could not save is kept while the copy is open, and then goes:
    # who opens the file next is told.
    does ok open "buckets/${t}orig/g"
    does ok write "buckets/${t}orig/g" 5
    does ok map "buckets/${t}orig/g"
    ln "$b/g" "$b/h"
    does ok open-to-read "buckets/${t}orig/h"
    does ok open "$M2/buckets/${t}copy/g"
    check "g has one number in both" "$(stat -c %i "$b/h")" "$(stat -c %i "$M2/buckets/${t}copy/g")"
    does ok close "buckets/${t}orig/g"
    does ok truncate-path "buckets/${t}orig/g" 1
    elsewhere DELETE "buckets/${t}orig/g"
    does ok unmap "buckets/${t}orig/g"
    does ok close "$M2/buckets/${t}copy/g"
    does ok close "buckets/${t}orig/h"
    does ok open "buckets/${t}orig/h"
    does EIO fsync "buckets/${t}orig/h"
    does ok fsync "buckets/${t}orig/h"
    does ok close "buckets/${t}orig/h"

    # Each mount shows at once what was changed through the other.
    d="${t}both"
    mkdir "$M/$d"
    printf 'one' >"$M/$d/f"
    check "names" "$(ls "$M2/$d")" f
    check "content" "$(cat "$M2/$d/f")" one
    ln "$M/$d/f" "$M/$d/g"
    check "a link counts in the other mount" "$(stat -c %h "$M2/$d/f")" 2
    printf 'two' >"$M2/$d/g"
    check "a write shows under the other name" "$(cat "$M/$d/f")" two
    chmod 640 "$M/$d/f"
    truncate -s 2 "$M/$d/f"
    check "so do a mode and a size" "$(stat -c '%a %s' "$M2/$d/g") $(cat "$M2/$d/g")" "640 2 tw"
    mkdir "$M/$d/team"
    chmod 777 "$M/$d/team"
    stat "$M2/$d/team" >/dev/null
    chgrp 7 "$M/$d/team"
    chmod g+s "$M/$d/team"
    # Not with cd of the shell, which asks for the attributes.
    python3 -I -c '
import os, sys
os.chdir(sys.argv[1])
os.setgroups([])
os.setgid(12345)
os.setuid(12345)
os.umask(0)
os.close(os.open("program", os.O_CREAT | os.O_WRONLY, 0o2755))
os.mkdir("dir", 0o755)' "$M2/$d/team" || die "make a program and a folder"
    check "what is made has the group that the folder got" \
        "$(stat -c '%a %g' "$M/$d/team/program" "$M/$d/team/dir" | xargs)" "755 7 2755 7"
    # Another mount makes a folder in it while its group changes.
    stat "$M/$d/team" "$M2/$d/team" "$M2/$d/team/a" >/dev/null 2>&1
    kill -STOP "$swkd"
    mkdir "$M2/$d/team/a" &
    pid=$!
    until_true "$pid" "no mkdir" grep -q seaweedvfs_mkdir "/proc/$pid/stack"
    chgrp 8 "$M/$d/team" &
    until_true $! "no chgrp" grep -q seaweedvfs_setattr "/proc/$!/stack"
    kill -CONT "$swkd"
    wait "$pid" $!
    mkdir "$M/$d/team/b"
    check "also if a name was made during the change" "$(stat -c %g "$M/$d/team/b")" 8
    # Who changes the group is killed, and sw-kd does it all the same.
    stat "$M/$d/team" "$M2/$d/team" >/dev/null
    kill -STOP "$mini"
    chgrp 9 "$M/$d/team" &
    until_true $! "no chgrp" grep -q seaweedvfs_setattr "/proc/$!/stack"
    sleep 1
    kill -9 $!
    wait $! 2>/dev/null
    kill -CONT "$mini"
    rmdir "$M/$d/team/b" # waits for the change
    mkdir "$M/$d/team/c" "$M2/$d/team/d"
    check "also if who changed it was killed" \
        "$(stat -c %g "$M/$d/team/c" "$M2/$d/team/d" | xargs)" "9 9"
    rm -r "$M/$d/team"
    does ok open "$d/f"
    does ok write "$d/f" 3
    check "and what is not saved yet" "$(cat "$M2/$d/f")" fff
    before=$(stat -c %y "$M2/$d/f")
    does ok close "$d/f"
    check "the save shows its time" "$([ "$(stat -c %y "$M2/$d/f")" != "$before" ] && echo new)" new
    rm "$M/$d/g"
    check "a removed name is gone" "$(ls "$M2/$d") $(stat -c %h "$M2/$d/f")" "f 1"
    printf 'new' >"$M2/$d/tmp"
    exec {fd}<"$M/$d/f"
    old=$(stat -L -c %i "/proc/self/fd/$fd")
    mv "$M2/$d/tmp" "$M2/$d/f"
    check "a replaced name has the new file" "$(cat "$M/$d/f")" new
    check "a descriptor keeps the old one" "$(stat -L -c %i "/proc/self/fd/$fd")" "$old"
    exec {fd}<&-
    mkdir "$M/$d/sub"
    check "a directory that is not there" "$(ls "$M2/$d/moved" 2>&1 | grep -o 'No such file')" "No such file"
    mv "$M/$d/sub" "$M/$d/moved"
    printf 'in' >"$M/$d/moved/i"
    check "a moved one shows what is in it" "$(cat "$M2/$d/moved/i")" in
    # What is mounted in a mount stays when a name beside it changes.
    mkdir -p "$M/$d/over/deep"
    mount -t tmpfs tmpfs "$M2/$d/over" && mkdir "$M2/$d/over/in" || die "tmpfs"
    mount -t tmpfs tmpfs "$M2/$d/moved" || die "tmpfs"
    touch "$M/$d/beside"
    check "a name made in the other mount" "$(ls "$M2/$d")" "$(printf 'beside\nf\nmoved\nover')"
    check "leaves a mount" "$(ls "$M2/$d/over")" in
    elsewhere PUT "$d/remote"
    until_true $$ "" test -e "$M2/$d/remote"
    check "so does one made by another client" "$(ls "$M2/$d/over")" in
    umount "$M2/$d/over"
    check "which hid the directory" "$(ls "$M2/$d/over")" deep
    rm -r "$M/$d/moved"
    check "a removed directory is gone with its mount" \
        "$(ls "$M2/$d/moved" 2>&1 | grep -o 'No such file') $(grep -c "$M2/$d/moved" /proc/mounts)" "No such file 0"
    for test in read unlock upgrade sibling fstat links last allocate append; do
        check "$test in two mounts" "$(python3 -I "$W/both.py" "$test" "$M/$d" "$M2/$d" 2>&1; echo $?)" 0
    done
    rm -r "$M2/$d"
    check "all gone" "$(ls "$M/$d" 2>&1 | grep -o 'No such file')" "No such file"
    for test in "shared_inodes.sh $M $M2" "concurrent_attrs.sh $M $M2" "concurrent_attrs.sh $M2 $M"; do
        # shellcheck disable=SC2086
        out=$(bash "$HERE"/$test 2>&1)
        check "$test" "$? $(grep FAIL <<<"$out")" "0 "
    done

    # A file that is open and saved shows what another client then writes. The
    # changes are told in their order.
    does ok open "${t}saved-a"
    does ok write "${t}saved-a" 100
    does ok fsync "${t}saved-a"
    echo old >"$M/${t}marker"
    check "marker" "$(cat "$M/${t}marker")" old
    elsewhere PUT "${t}saved-a?op=append"
    elsewhere PUT "${t}marker"
    until_true $$ "" grep -q new "$M/${t}marker"
    check "a saved file shows an append elsewhere" "$(tail -c 5 "$M/${t}saved-a")" aanew
    does ok close "${t}saved-a"
    # One that was being written when the append came shows it once it is saved.
    does ok open "${t}saved-b"
    does ok write "${t}saved-b" 100
    does ok fsync "${t}saved-b"
    does ok seek "${t}saved-b" 0
    does ok write "${t}saved-b" 10
    echo old >"$M/${t}marker"
    check "marker" "$(cat "$M/${t}marker")" old
    elsewhere PUT "${t}saved-b?op=append"
    elsewhere PUT "${t}marker"
    until_true $$ "" grep -q new "$M/${t}marker"
    check "a file being written does not show it" "$(cat "$M/${t}saved-b")" "$(printf '%0100d' 0 | tr 0 b)"
    does ok fsync "${t}saved-b"
    until_true $$ "" grep -q new "$M/${t}saved-b"
    does ok close "${t}saved-b"
    check "a saved file shows both writes" "$(cat "$M/${t}saved-b")" "$(printf '%0100d' 0 | tr 0 b)new"

    # A close that cannot save leaves that to who still has the file open, by any
    # name and in any mount.
    does ok open "${t}keep-a"
    ln "$M/${t}keep-a" "$M/${t}keep-b"
    does ok open "${t}keep-b"
    does ok open "$M2/${t}keep-a"
    does ok write "${t}keep-a" 100
    weed_shell "fs.configure -locationPrefix=/${t}keep- -readOnly=true -apply"
    until_true $$ "" refuses "${t}keep-c"
    does EIO close "${t}keep-b"
    does EIO close "$M2/${t}keep-a"
    does EIO fsync "${t}keep-a"
    weed_shell "fs.configure -locationPrefix=/${t}keep- -readOnly=false -apply"
    until_true $$ "" request PUT "${t}keep-c"
    does ok fsync "${t}keep-a"
    does ok close "${t}keep-a"
    content "${t}keep-a" 100

    # A flush that finds the file replaced drops what all have written.
    does ok open "${t}gone-a"
    does ok open "$M2/${t}gone-a"
    does ok write "${t}gone-a" 100
    elsewhere DELETE "${t}gone-a"
    elsewhere PUT "${t}gone-a"
    does ESTALE fsync "${t}gone-a"
    does EIO fsync "$M2/${t}gone-a"
    does ok fsync "$M2/${t}gone-a"
    does ok close "$M2/${t}gone-a"
    file close "${t}gone-a"
    # What another name still has is saved there, and the new file can be written.
    does ok open "${t}gone-f"
    ln "$M/${t}gone-f" "$M/${t}gone-g"
    does ok open "${t}gone-g"
    does ok write "${t}gone-f" 100
    elsewhere DELETE "${t}gone-f"
    elsewhere PUT "${t}gone-f"
    does ok open "$M2/${t}gone-f"
    does ok fsync "$M2/${t}gone-f"
    does ok write "$M2/${t}gone-f" 100
    does ok close "$M2/${t}gone-f"
    content "../mnt2/${t}gone-f" 100
    does ok fsync "${t}gone-g"
    does ok close "${t}gone-f"
    does ok close "${t}gone-g"
    check "${t}gone-g has what was written to ${t}gone-f" "$(cat "$M/${t}gone-g")" \
        "$(printf '%0100d' 0 | tr 0 f)"
    # And if the new file is written before any flush.
    does ok open "${t}gone-h"
    does ok write "${t}gone-h" 200
    elsewhere DELETE "${t}gone-h"
    elsewhere PUT "${t}gone-h"
    does ok open "$M2/${t}gone-h"
    does ok write "$M2/${t}gone-h" 100
    does ok close "$M2/${t}gone-h"
    content "../mnt2/${t}gone-h" 100
    does ESTALE fsync "${t}gone-h"
    file close "${t}gone-h"
    # Nothing is lost if the old file was saved.
    does ok open "${t}gone-i"
    does ok write "${t}gone-i" 200
    does ok fsync "${t}gone-i"
    elsewhere DELETE "${t}gone-i"
    elsewhere PUT "${t}gone-i"
    does ok open "$M2/${t}gone-i"
    does ok write "$M2/${t}gone-i" 100
    does ok close "$M2/${t}gone-i"
    does ok fsync "${t}gone-i"
    does ok close "${t}gone-i"
    # Truncated after the close, and then the release fails: nobody was told, so
    # who opens the file next is.
    does ok open "${t}gone-b"
    does ok write "${t}gone-b" 100
    does ok map "${t}gone-b"
    ln "$M/${t}gone-b" "$M/${t}gone-c"
    does ok open-to-read "${t}gone-c"
    does ok close "${t}gone-b"
    does ok truncate-path "${t}gone-b" 10
    elsewhere DELETE "${t}gone-b"
    does ok unmap "${t}gone-b"
    does ok close "${t}gone-c"
    does ok open "${t}gone-c"
    does EIO fsync "${t}gone-c"
    does ok fsync "${t}gone-c"
    does ok close "${t}gone-c"
    # The same if the process is killed while it waits for the release.
    f="${t}gone-d"
    rm -f "$W/killed"
    exec {to}> >(exec python3 "$W/writer.py" "$M" >"$W/killed" 2>>"$W/writer.log")
    pid=$!
    printf '%s\n' "open $f" "write $f 100" "map $f" "close $f" "truncate-path $f 10" >&"$to"
    until_true "$pid" "the second writer ended" awk 'END { exit NR < 5 }' "$W/killed"
    check "$f is truncated after its close" "$(sort -u "$W/killed")" ok
    ln "$M/$f" "$M/${t}gone-e"
    does ok open-to-read "${t}gone-e"
    elsewhere DELETE "$f"
    kill -STOP "$swkd"
    echo "unmap $f" >&"$to"
    until_true "$pid" "no release" grep -q seaweedvfs_release_file "/proc/$pid/stack"
    kill -9 "$pid"
    sleep 1
    kill -CONT "$swkd"
    wait "$pid" 2>/dev/null
    exec {to}>&-
    does ok close "${t}gone-e"
    does ok open "${t}gone-e"
    does EIO fsync "${t}gone-e"
    does ok fsync "${t}gone-e"
    does ok close "${t}gone-e"

    for f in a b c d e; do does ok open "${t}kill-$f"; done
    does ok write "${t}kill-a" 100000
    does ok write "${t}kill-b" 20000000
    does ok write "${t}kill-c" 100000
    does ok fsync "${t}kill-c"
    does ok write "${t}kill-d" 100000
    does ok fsync "${t}kill-d"
    does ok truncate "${t}kill-d" 10
    # Saved, and then truncated, through the other mount.
    for f in f g; do
        does ok open "${t}kill-$f"
        does ok write "${t}kill-$f" 100000
        does ok open "$M2/${t}kill-$f"
        does ok fsync "$M2/${t}kill-$f"
    done
    does ok truncate "$M2/${t}kill-g" 10
    # Written before the other mount opened it.
    does ok open "${t}kill-j"
    does ok write "${t}kill-j" 100000
    does ok open "$M2/${t}kill-j"
    # Saved by an unlock through the other mount.
    does ok open "${t}kill-k"
    does ok write "${t}kill-k" 100000
    does ok open-to-read "$M2/${t}kill-k"
    does ok lock "$M2/${t}kill-k"
    does ok unlock "$M2/${t}kill-k"
    # A flush of one name saves what was written through the other.
    does ok open "${t}kill-h"
    ln "$M/${t}kill-h" "$M/${t}kill-i"
    does ok open "${t}kill-i"
    does ok write "${t}kill-h" 100000
    does ok fsync "${t}kill-i"
    kill -9 "$swkd"
    wait "$swkd" 2>/dev/null
    until_true $$ "" grep -q '^daemon: disconnected' "$STATUS"
    does ENOTCONN fsync "${t}kill-a"
    daemon "$transport"
    does EIO fsync "${t}kill-a"
    does ok fsync "${t}kill-a"
    does ok close "${t}kill-a"
    does EIO close "${t}kill-b"
    does ok fsync "${t}kill-c"
    does ok close "${t}kill-c"
    content "${t}kill-c" 100000
    does EIO fsync "${t}kill-d"
    does ok close "${t}kill-d"
    does ok close "${t}kill-e"
    does ok fsync "${t}kill-f"
    does ok close "${t}kill-f"
    does ok close "$M2/${t}kill-f"
    content "${t}kill-f" 100000
    does EIO fsync "$M2/${t}kill-g"
    does ok close "$M2/${t}kill-g"
    does EIO close "${t}kill-g"
    does EIO close "$M2/${t}kill-j"
    does EIO close "${t}kill-j"
    does ok fsync "${t}kill-k"
    does ok close "${t}kill-k"
    does ok close "$M2/${t}kill-k"
    content "${t}kill-k" 100000
    does ok fsync "${t}kill-h"
    does ok close "${t}kill-h"
    does ok close "${t}kill-i"
    content "${t}kill-h" 100000
    # Who opens the file later is not told of it.
    does ok open "${t}kill-b"
    does ok write "${t}kill-b" 1000
    does ok close "${t}kill-b"
    content "${t}kill-b" 1000
done

echo "$failures failed"
[ "$failures" -eq 0 ]
