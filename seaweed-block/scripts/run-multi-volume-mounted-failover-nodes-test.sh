#!/usr/bin/env bash
# Tests node_ip_for_name and run_on_node from run-multi-volume-mounted-failover.sh with stub kubectl, ssh and
# hostname: local nodes run locally, remote nodes use the cluster's InternalIP and the configured ssh user/key,
# and a missing user or address fails instead of falling back to a fixed host.
# Usage: bash scripts/run-multi-volume-mounted-failover-nodes-test.sh [script]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
script=${1:-$here/run-multi-volume-mounted-failover.sh}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin"

cat >"$work/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
# get node <name> -o jsonpath=...: worker-1 has an InternalIP, others none.
[ "$1 $2" = "get node" ] || exit 2
[ "$3" = worker-1 ] && printf '192.0.2.10'
exit 0
EOF
cat >"$work/bin/ssh" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >"$SSH_LOG"
cat >/dev/null
EOF
cat >"$work/bin/hostname" <<'EOF'
#!/usr/bin/env bash
echo ctl
EOF
chmod +x "$work/bin/"*

# Only the two helpers, not the script body.
awk '/^node_ip_for_name\(\) \{/,/^}/' "$script" >"$work/helpers.sh"
awk '/^run_on_node\(\) \{/,/^}/' "$script" >>"$work/helpers.sh"

fail() { echo "FAIL: $*" >&2; exit 1; }
run() { PATH="$work/bin:$PATH" SSH_LOG="$work/ssh.log" bash -c 'source "$1"; shift; "$@"' _ "$work/helpers.sh" "$@"; }

[ "$(echo 'echo local-ok' | run run_on_node '')" = local-ok ] || fail "empty node did not run locally"
[ "$(echo 'echo local-ok' | run run_on_node ctl)" = local-ok ] || fail "this host did not run locally"

rm -f "$work/ssh.log"
echo 'true' | SW_BLOCK_NODE_SSH_USER=tester SW_BLOCK_NODE_SSH_KEY=/keys/id run run_on_node worker-1 || fail "remote node with user and key failed"
[ "$(cat "$work/ssh.log")" = "-i /keys/id -o StrictHostKeyChecking=no tester@192.0.2.10 bash -s" ] || fail "ssh args with key: $(cat "$work/ssh.log")"

rm -f "$work/ssh.log"
echo 'true' | SW_BLOCK_NODE_SSH_USER=tester run run_on_node worker-1 || fail "remote node without key failed"
[ "$(cat "$work/ssh.log")" = "-o StrictHostKeyChecking=no tester@192.0.2.10 bash -s" ] || fail "ssh args without key: $(cat "$work/ssh.log")"

if echo 'true' | run run_on_node worker-1 2>/dev/null; then fail "remote node without SW_BLOCK_NODE_SSH_USER ran"; fi
if echo 'true' | SW_BLOCK_NODE_SSH_USER=tester run run_on_node worker-2 2>/dev/null; then fail "node without InternalIP ran"; fi
echo "run-multi-volume-mounted-failover-nodes-test: ok"
