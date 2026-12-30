#!/usr/bin/env bash
# Inode numbers and hard links on two mounts of the same filer: every mount
# shows the same number for a file, whoever renames, links or replaces it.
#
# Usage: shared_inodes.sh <mountpoint> <other mountpoint>
# Both show the filer's root, and may be of different front ends.
set -uo pipefail

A="${1:?usage: shared_inodes.sh <mountpoint> <other mountpoint>}"
B="${2:?usage: shared_inodes.sh <mountpoint> <other mountpoint>}"
D="shared_inodes.$$"
mkdir -p "$A/$D" || exit 2
trap 'rm -rf "${A:?}/$D" "$A/buckets/$D-1" "$A/buckets/$D-2"' EXIT

failures=0
check() { # what got want
    if [ "$2" = "$3" ]; then
        echo "PASS: $1"
    else
        failures=$((failures + 1))
        echo "FAIL: $1: got '$2', want '$3'"
    fi
}
ino() { stat -c %i "$1" 2>&1; }
nlink() { stat -c %h "$1" 2>&1; }
# what the other mount's caches show for a moment is not the point here
settle() { sleep 1.5; }

echo one >"$A/$D/file"
mkdir "$A/$D/dir"
echo in >"$A/$D/dir/inner"
ln -s file "$A/$D/symlink"
settle
for name in file dir dir/inner symlink; do
    check "$name has one number" "$(ino "$B/$D/$name")" "$(ino "$A/$D/$name")"
done
check "a listing shows it" \
    "$(ls -i "$B/$D" | awk '$2 == "file" {print $1}')" "$(ino "$A/$D/file")"

file=$(ino "$A/$D/file")
dir=$(ino "$A/$D/dir")
inner=$(ino "$A/$D/dir/inner")
mv "$A/$D/file" "$A/$D/moved"
mv "$A/$D/dir" "$A/$D/dir2"
settle
for mnt in "$A" "$B"; do
    check "a renamed file keeps its number on $mnt" "$(ino "$mnt/$D/moved")" "$file"
    check "a renamed directory keeps its number on $mnt" "$(ino "$mnt/$D/dir2")" "$dir"
    check "and so does what is in it on $mnt" "$(ino "$mnt/$D/dir2/inner")" "$inner"
done
check "the file moved on the other mount is read" "$(cat "$B/$D/moved" 2>&1)" one

ln "$B/$D/moved" "$B/$D/link"
settle
for mnt in "$A" "$B"; do
    check "a link has the file's number on $mnt" "$(ino "$mnt/$D/link")" "$file"
    check "both names count on $mnt" "$(nlink "$mnt/$D/moved")" 2
done
for i in $(seq 10); do
    ln "$A/$D/moved" "$A/$D/a$i" &
    ln "$B/$D/link" "$B/$D/b$i" &
done
wait
settle
check "links made by both at once all count" "$(nlink "$A/$D/moved")" 22
rm "$A/$D"/a* "$A/$D/moved"
settle
check "the names left count" "$(nlink "$B/$D/link")" 11
check "a name left has the content" "$(cat "$A/$D/link")" one
echo two >"$B/$D/link"
settle
check "a write shows under every name" "$(cat "$A/$D/b1")" two

echo old >"$A/$D/replaced"
settle
old=$(ino "$B/$D/replaced")
exec 9<"$B/$D/replaced"
echo new >"$A/$D/tmp"
new=$(ino "$A/$D/tmp")
mv "$A/$D/tmp" "$A/$D/replaced"
settle
check "a replaced name shows the new file" "$(ino "$B/$D/replaced")" "$new"
check "with its content" "$(cat "$B/$D/replaced")" new
check "a descriptor keeps the old file" "$(stat -L -c %i /proc/self/fd/9)" "$old"
exec 9<&-

if mkdir "$A/buckets/$D-1" "$A/buckets/$D-2" 2>/dev/null; then
    echo x >"$A/buckets/$D-1/f"
    check "a link into another bucket" \
        "$(ln "$A/buckets/$D-1/f" "$A/buckets/$D-2/f" 2>&1 | grep -o 'Invalid cross-device link')" \
        "Invalid cross-device link"
    mv "$A/buckets/$D-1/f" "$A/buckets/$D-2/f"
    check "a move into another bucket" "$(cat "$A/buckets/$D-2/f")" x
fi

echo "$failures failed"
[ "$failures" -eq 0 ]
