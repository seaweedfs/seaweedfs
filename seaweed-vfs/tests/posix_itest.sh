#!/usr/bin/env bash
# POSIX behaviour smoke test for a mounted seaweedvfs (kernel module OR the FUSE
# daemon). Pass the mountpoint as $1.
#
# It is front-end-agnostic: each capability is probed at runtime and SKIPPED if
# the mount does not implement it. Only a genuine wrong result is a FAILURE, so
# the same script gates both front-ends in CI.
#
# Exit status: 0 if no FAILUREs (skips are fine), 1 otherwise.
set -uo pipefail

MNT="${1:?usage: posix_itest.sh <mountpoint>}"
if ! mountpoint -q "$MNT" 2>/dev/null && [ ! -d "$MNT" ]; then
    echo "error: $MNT is not a directory" >&2
    exit 2
fi

TD="$MNT/posix_itest.$$"
mkdir -p "$TD" || { echo "error: cannot create $TD" >&2; exit 2; }
cleanup() { rm -rf "$TD" 2>/dev/null || true; }
trap cleanup EXIT

PASS=0 FAILN=0 SKIPN=0
pass() { PASS=$((PASS + 1)); echo "PASS: $1"; }
fail() { FAILN=$((FAILN + 1)); echo "FAIL: $1"; }
skip() { SKIPN=$((SKIPN + 1)); echo "SKIP: $1 ($2)"; }

# True if the message names an errno meaning "this front-end does not implement
# the op" (=> SKIP, not FAIL): ENOSYS (rename/mknod), EOPNOTSUPP (xattr), and
# EPERM — which is how libfuse/fuser signal an unimplemented symlink/link.
# Safe here because the test runs as the owner (root on the kernel mount) in a
# freshly-created, writable dir, so EPERM can only mean "op refused", not ACLs.
unsupported() {
    case "$1" in
        *"not supported"* | *"not implemented"* | *"Not supported"* | \
        *"Function not implemented"* | *"Operation not supported"* | \
        *"Operation not permitted"*) return 0 ;;
        *) return 1 ;;
    esac
}

# ---- basics (every front-end must pass these) -----------------------------
f="$TD/hello.txt"
if echo "hello world" >"$f" 2>/dev/null; then
    [ "$(cat "$f")" = "hello world" ] && pass "write/read regular file" \
        || fail "read back regular file content"
else
    fail "create/write regular file"
fi

# append
if echo "more" >>"$f" 2>/dev/null; then
    [ "$(wc -l <"$f")" -eq 2 ] && pass "append (O_APPEND)" || fail "append size"
else
    fail "append open"
fi

# times set on a descriptor before the data is flushed
touch -d "2001-02-03 04:05:06" "$f"
cp -p "$f" "$TD/copy.txt" 2>/dev/null
sleep 1.5 # past the attribute caches
[ "$(stat -c %Y "$TD/copy.txt")" = "$(stat -c %Y "$f")" ] && pass "cp -p keeps the mtime" \
    || fail "cp -p keeps the mtime: $(stat -c %y "$TD/copy.txt" 2>&1)"
echo "more" >>"$TD/copy.txt"
[ "$(cat "$TD/copy.txt")" = "$(cat "$f"; echo more)" ] && pass "cp -p, then append" \
    || fail "cp -p, then append: $(cat "$TD/copy.txt" 2>&1)"

# the size once the file is closed, when its times or mode were set after the last
# write, as the File.Copy of .NET does
got=$(python3 - "$TD" 2>&1 <<'PY'
import os, sys
for name, change in (("utime", lambda fd: os.utime(fd, (1, 1))), ("fchmod", lambda fd: os.fchmod(fd, 0o600))):
    path = f"{sys.argv[1]}/sized_{name}"
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o644)
    for _ in range(100):
        os.write(fd, bytes(81920))
    change(fd)
    sizes = [os.fstat(fd).st_size]
    os.close(fd)
    sizes.append(os.stat(path).st_size)
    if sizes != [8192000] * 2:
        sys.exit(f"{name}: {sizes}, want 8192000")
PY
)
[ $? -eq 0 ] && pass "size after a write, then utime or fchmod" \
    || fail "size after a write, then utime or fchmod: ${got##*$'\n'}"

# stat / size
sz=$(stat -c %s "$f" 2>/dev/null) && [ "$sz" -gt 0 ] \
    && pass "stat size ($sz bytes)" || fail "stat size"

# chmod
if chmod 0640 "$f" 2>/dev/null; then
    [ "$(stat -c %a "$f")" = "640" ] && pass "chmod 0640" || fail "chmod mode readback"
else
    fail "chmod"
fi

# truncate
if truncate -s 4 "$f" 2>/dev/null; then
    [ "$(stat -c %s "$f")" -eq 4 ] && pass "truncate to 4" || fail "truncate size"
else
    fail "truncate"
fi

# ---- fallocate (probe) ----------------------------------------------------
fa="$TD/falloc"
: >"$fa" 2>/dev/null
err=$(fallocate -l 8192 "$fa" 2>&1)
if [ $? -eq 0 ]; then
    [ "$(stat -c %s "$fa")" -eq 8192 ] && pass "fallocate to 8192" || fail "fallocate size"
elif unsupported "$err"; then
    skip "fallocate" "$err"
else
    fail "fallocate: $err"
fi

# mkdir / rmdir
d="$TD/sub"
if mkdir "$d" 2>/dev/null; then
    pass "mkdir"
    rmdir "$d" 2>/dev/null && pass "rmdir" || fail "rmdir"
else
    fail "mkdir"
fi

# fsync of a directory, as databases do after they add or rename a file
got=$(python3 - "$TD" 2>&1 <<'PY'
import os, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY)
os.fsync(fd)
os.fdatasync(fd)
PY
)
[ $? -eq 0 ] && pass "fsync of a directory" || fail "fsync of a directory: ${got##*$'\n'}"

# unlink
u="$TD/gone.txt"
: >"$u" 2>/dev/null
if rm "$u" 2>/dev/null && [ ! -e "$u" ]; then
    pass "unlink"
else
    fail "unlink"
fi

# ---- rename (probe) -------------------------------------------------------
a="$TD/ren_a" b="$TD/ren_b"
: >"$a" 2>/dev/null
err=$(mv "$a" "$b" 2>&1)
if [ $? -eq 0 ] && [ -e "$b" ] && [ ! -e "$a" ]; then
    pass "rename"
elif unsupported "$err"; then
    skip "rename" "$err"
else
    fail "rename: $err"
fi

# ---- symlink + readlink (probe) -------------------------------------------
sl="$TD/link_to_hello"
err=$(ln -s "hello.txt" "$sl" 2>&1)
if [ $? -eq 0 ]; then
    tgt=$(readlink "$sl" 2>/dev/null)
    [ "$tgt" = "hello.txt" ] && pass "symlink/readlink" || fail "readlink target ($tgt)"
elif unsupported "$err"; then
    skip "symlink" "$err"
else
    fail "symlink: $err"
fi

# ---- xattr (probe; needs setfattr/getfattr from the 'attr' package) --------
if command -v setfattr >/dev/null 2>&1; then
    xf="$TD/hello.txt"
    err=$(setfattr -n user.color -v blue "$xf" 2>&1)
    if [ $? -eq 0 ]; then
        val=$(getfattr -n user.color --only-values "$xf" 2>/dev/null)
        [ "$val" = "blue" ] && pass "setxattr/getxattr" || fail "xattr value ($val)"
        getfattr -d "$xf" 2>/dev/null | grep -q "user.color" \
            && pass "listxattr" || fail "listxattr"
        got=$(python3 - "$xf" <<'PY' 2>&1
import errno, os, sys

def errname(call, *args):
    try:
        call(sys.argv[1], *args)
        return "ok"
    except OSError as e:
        return errno.errorcode[e.errno]

print(errname(os.setxattr, "user.color", b"red", os.XATTR_CREATE),
      errname(os.setxattr, "user.none", b"red", os.XATTR_REPLACE),
      errname(os.removexattr, "user.none"),
      errname(os.setxattr, "user.new", b"1", os.XATTR_CREATE),
      errname(os.setxattr, "user.new", b"2", os.XATTR_REPLACE),
      errname(os.removexattr, "user.color"),
      os.listxattr(sys.argv[1]), os.getxattr(sys.argv[1], "user.new"))
PY
        )
        want="EEXIST ENODATA ENODATA ok ok ok ['user.new'] b'2'"
        [ "$got" = "$want" ] && pass "xattr create, replace and remove" \
            || fail "xattr create, replace and remove: $got"
    elif unsupported "$err"; then
        skip "xattr" "$err"
    else
        fail "setxattr: $err"
    fi
else
    skip "xattr" "setfattr not installed"
fi

# ---- what a write has to check --------------------------------------------
got=$(python3 - "$TD/limited" <<'PY' 2>&1
import errno, os, resource, signal, sys
signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
fd = os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT)
resource.setrlimit(resource.RLIMIT_FSIZE, (1000, resource.getrlimit(resource.RLIMIT_FSIZE)[1]))
print(os.write(fd, b"x" * 1500), end=" ")
try:
    print(os.write(fd, b"x"))
except OSError as e:
    print(errno.errorcode[e.errno], os.fstat(fd).st_size)
PY
)
[ "$got" = "1000 EFBIG 1000" ] && pass "RLIMIT_FSIZE" || fail "RLIMIT_FSIZE: $got"

got=$(python3 - "$TD/appended" <<'PY' 2>&1
import os, sys
fd = os.open(sys.argv[1], os.O_RDWR | os.O_CREAT)
os.write(fd, b"one")
os.pwritev(fd, [b"two"], 0, os.RWF_APPEND)
print(os.pread(fd, 10, 0))
PY
)
[ "$got" = "b'onetwo'" ] && pass "RWF_APPEND" || fail "RWF_APPEND: $got"

# Needs root. A write drops the capabilities of an executable.
got=$(python3 - "$TD/capable" <<'PY' 2>&1
import errno, os, struct, sys
path, name = sys.argv[1], "security.capability"
with open(path, "w") as f:
    f.write("x")
try:
    # cap_net_raw, permitted and effective
    os.setxattr(path, name, struct.pack("<5I", 0x02000001, 1 << 13, 0, 0, 0))
except OSError as e:
    print("skip", errno.errorcode[e.errno])
    sys.exit()
os.chmod(path, 0o755)  # the attributes come anew
with open(path, "a") as f:
    f.write("y")
print(name in os.listxattr(path))
PY
)
case "$got" in
    False) pass "a write drops security.capability" ;;
    skip*) skip "security.capability" "$got" ;;
    *) fail "a write drops security.capability: $got" ;;
esac

# ---- hard link (probe) ----------------------------------------------------
ho="$TD/hl_orig" hl="$TD/hl_link"
echo "hardlinked" >"$ho" 2>/dev/null
touch -d @1000000000 "$ho" 2>/dev/null
err=$(ln "$ho" "$hl" 2>&1)
if [ $? -eq 0 ]; then
    io=$(stat -c %i "$ho"); il=$(stat -c %i "$hl")
    nl=$(stat -c %h "$hl")
    if [ "$io" = "$il" ] && [ "$nl" -eq 2 ]; then
        pass "hard link (shared ino, nlink=2)"
    else
        fail "hard link (ino $io/$il nlink $nl)"
    fi
    [ "$(cat "$hl")" = "hardlinked" ] && pass "hard link content" || fail "hard link content"
    mt="$(stat -c %Y "$ho") $(stat -c %Y "$hl")"
    [ "$mt" = "1000000000 1000000000" ] && pass "hard link keeps mtime" \
        || fail "hard link keeps mtime ($mt)"
    if rm "$hl" 2>/dev/null; then
        nl=$(stat -c %h "$ho")
        [ "$nl" -eq 1 ] && pass "unlink one hard link (nlink->1)" \
            || fail "hard link nlink after unlink ($nl)"
    fi
elif unsupported "$err"; then
    skip "hard link" "$err"
else
    fail "hard link: $err"
fi

# ---- mknod fifo (probe) ---------------------------------------------------
fifo="$TD/fifo"
err=$(mkfifo "$fifo" 2>&1)
if [ $? -eq 0 ]; then
    [ -p "$fifo" ] && pass "mkfifo" || fail "mkfifo not a fifo"
elif unsupported "$err"; then
    skip "mkfifo" "$err"
else
    fail "mkfifo: $err"
fi

# ---- a folder with the set-group-ID bit -----------------------------------
got=$(python3 - "$TD/team" "$(stat -f -c %T "$TD")" <<'PY' 2>&1
import os, stat, sys, time
top, root = sys.argv[1], os.geteuid() == 0
others = [1] if root else [g for g in os.getgroups() if g != os.getegid()]
if not others:
    sys.exit("skip: needs a second group")
os.umask(0o022)
os.mkdir(top)
os.chown(top, -1, others[0])
os.chmod(top, 0o2777)
os.chdir(top)

def create(name, mode=0o644):
    os.close(os.open(name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode))

def check(name):
    st = os.lstat(name)
    if st.st_gid != others[0] or stat.S_ISDIR(st.st_mode) != bool(st.st_mode & stat.S_ISGID):
        print(name, "has group", st.st_gid, "and mode", oct(st.st_mode))

create("file")
os.mkdir("dir")
os.mkdir("dir/dir")
os.symlink("file", "link")
os.mkfifo("fifo")
names = ["file", "dir", "dir/dir", "link", "fifo"]
for name in names:
    check(name)
time.sleep(1.5)  # past the attribute caches
for name in names:
    check(name)

def program(name, gid, groups):  # "denied" if the mount is not for other users
    pid = os.fork()
    if pid == 0:
        os.setgroups(groups)
        os.setgid(gid)
        os.setuid(12345)
        try:
            create(name + ".plain")
        except PermissionError:
            os._exit(3)
        try:
            create(name, 0o2755)
        except OSError as e:
            print(name, e, flush=True)
        os._exit(0)
    if os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 3:
        return "denied"
    return os.path.exists(name) and bool(os.stat(name).st_mode & stat.S_ISGID)

if root:
    got = program("outsider", 12345, []), program("member", others[0], [])
    if sys.argv[2] != "nfs":  # its server may look up the other groups itself (manage-gids)
        got += (program("other", 12345, others),)
    if set(got) == {"denied"}:
        print("denied")
    elif got[0] is not False or not all(each is True for each in got[1:]):
        print("set-group-ID programs of an outsider and of members:", *got)
PY
)
case "$got" in
    "") pass "a set-group-ID folder passes on its group" ;;
    denied)
        pass "a set-group-ID folder passes on its group"
        skip "set-group-ID programs in it" "the mount is not for other users"
        ;;
    skip*) skip "set-group-ID folder" "$got" ;;
    *) fail "a set-group-ID folder passes on its group: $got" ;;
esac

# ---- statfs (probe) -------------------------------------------------------
err=$(df -P "$MNT" 2>&1)
if [ $? -eq 0 ] && echo "$err" | tail -1 | grep -qE '[0-9]'; then
    pass "statfs (df)"
else
    skip "statfs" "$err"
fi

# ---------------------------------------------------------------------------
echo "----------------------------------------"
echo "posix_itest: $PASS passed, $FAILN failed, $SKIPN skipped"
[ "$FAILN" -eq 0 ]
