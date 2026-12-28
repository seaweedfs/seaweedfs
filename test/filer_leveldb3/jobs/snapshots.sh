# Snapshots of a tree that share the files that did not change, as backup tools
# make them.
set -eu
mkdir -p tree/a/b
for i in $(seq 40); do echo "file $i" > "tree/a/f$i"; echo "deep $i" > "tree/a/b/f$i"; done
ln tree/a/f1 tree/a/b/other-name
ln -s ../f1 tree/a/b/symlink
cp -al tree snapshot1
for n in 2 3 4 5; do
	cp -al "snapshot$((n - 1))" "snapshot$n"
	echo "new $n" > new
	mv new "snapshot$n/a/f$n" # leaves the file of the others alone
	rm "snapshot$n/a/b/f$n"
done
test "$(stat -c %h tree/a/f40)" = 6
test "$(stat -c %h tree/a/f1)" = 12
for n in 1 2 3 4 5; do test "$(stat -c %i "snapshot$n/a/f40")" = "$(stat -c %i tree/a/f40)"; done
test "$(stat -c %h tree/a/f2)" = 2
test "$(cat snapshot1/a/f2)" = "file 2"
test "$(cat snapshot5/a/f2)" = "new 2"
echo more >> snapshot3/a/b/other-name # shows under every name
test "$(tail -1 tree/a/f1)" = more
chmod 600 tree/a/f1
test "$(stat -c %a snapshot5/a/b/other-name)" = 600

rm -r tree snapshot1 snapshot2
test "$(stat -c %h snapshot3/a/f40)" = 3
test "$(stat -c %h snapshot3/a/f1)" = 6
test "$(cat snapshot4/a/f40)" = "file 40"
tar cf snapshots.tar snapshot3 snapshot4 snapshot5
mkdir out
tar xf snapshots.tar -C out
for n in 3 4 5; do diff -r --no-dereference "snapshot$n" "out/snapshot$n"; done
test "$(stat -c %h out/snapshot3/a/f40)" = 3
rm -r snapshot3 snapshot4
test "$(stat -c %h snapshot5/a/f40)" = 1
test "$(cat snapshot5/a/f40)" = "file 40"
