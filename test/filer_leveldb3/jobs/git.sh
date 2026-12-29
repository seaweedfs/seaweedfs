# Branches, rebases, repacks and local clones, which hard-link the objects.
set -eu
export GIT_CONFIG_GLOBAL=/dev/null GIT_AUTHOR_NAME=a GIT_AUTHOR_EMAIL=a@a GIT_COMMITTER_NAME=a GIT_COMMITTER_EMAIL=a@a GIT_TERMINAL_PROMPT=0
git init -q -b main origin
cd origin
for i in $(seq 12); do
	mkdir -p "dir$((i % 4))/sub$i"
	for f in $(seq 15); do echo "file $f of commit $i" > "dir$((i % 4))/sub$i/f$f"; done
	head -c 60000 /dev/zero | tr '\0' "$((i % 10))" > "big$((i % 3))"
	git add -A
	git commit -q -m "commit $i"
done
git tag v1
git config receive.denyCurrentBranch updateInstead

git clone -q --local . ../clone
linked=$(find ../clone/.git/objects -type f -links 2 | wc -l)
test "$linked" -gt 100
cd ../clone
git checkout -q -b topic v1~4
for i in $(seq 6); do echo "topic $i" > "topic$i"; git add -A; git commit -q -m "topic $i"; done
git rebase -q main
git checkout -q main
git merge -q --no-ff -m merge topic
git mv dir1 moved
git rm -q -r dir2/sub2
git commit -q -m "move and remove"
git worktree add -q ../worktree v1
echo changed >> big1
git stash -q
git stash pop -q
git commit -q -a -m "from the stash"
# Linux 7 stamps files anew as an NFS 4.2 client returns their delegations, on any file system.
again() { case $PWD in *nfs4.2*) sleep 5; git push -q origin main topic ;; *) false ;; esac; }
git push -q origin main topic || again || {
	cd ../origin
	for f in $(git diff-files --name-only | head -4); do git ls-files --debug "$f"; stat "$f"; done
	exit 1
}
git gc -q --prune=now
git repack -q -a -d -f
git worktree remove ../worktree

cd ../origin
test "$(git rev-parse main)" = "$(git -C ../clone rev-parse main)"
test -z "$(git status --porcelain)"
git gc -q --aggressive --prune=now
git clone -q ../clone ../again
for repository in . ../clone ../again; do
	git -C $repository fsck --full --strict
	test -z "$(git -C $repository status --porcelain)"
	git -C $repository log --all --stat > /dev/null
done
test "$(git -C ../again rev-parse 'main^{tree}')" = "$(git rev-parse 'main^{tree}')"
