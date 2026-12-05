#!/usr/bin/env bash
# Checks the artifact_root guard in the kept runner scenarios, without deleting anything.
# Structure: every one-line command that deletes under {{ artifact_root }}, or runs in an always-phase with it,
# starts with the guard, and every scenario that sets artifact_root guards at least one command.
# Behaviour: the guard, rendered the way the runner substitutes values (raw text), refuses an empty, root,
# relative or space-containing root and an injection attempt, and lets a plain absolute path through.
# Usage: bash scripts/testops-artifact-root-guard-test.sh [scenario dir]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
dir=${1:-$here/../testops/scenarios}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
GUARD_START="cmd: \"case '{{ artifact_root }}' in /?*)"

guarded_any=0
for f in "$dir"/*.yaml; do
  grep -q 'artifact_root:' "$f" || continue
  grep -q -F "$GUARD_START" "$f" || fail "$(basename "$f"): no guarded command"
  guarded_any=1
  # Commands that delete under artifact_root must start with the guard.
  while IFS= read -r line; do
    case $line in *"$GUARD_START"*) ;; *) fail "$(basename "$f"): unguarded delete: $line" ;; esac
  done < <(grep -E '^\s+cmd: ".*\brm -[a-zA-Z]*[rR].*\{\{ artifact_root \}\}' "$f" || true)
  # Commands in always-phases that use artifact_root must start with the guard.
  awk '/^  - name:/{a=0} /^ +always: true/{a=1} a && /^ +cmd: "/ && /\{\{ artifact_root \}\}/ {print}' "$f" |
    while IFS= read -r line; do
      case $line in *"$GUARD_START"*) ;; *) echo "$(basename "$f"): unguarded always-phase command: $line" >"$work/always.fail" ;; esac
    done
  [ ! -s "$work/always.fail" ] || fail "$(cat "$work/always.fail")"
done
[ "$guarded_any" = 1 ] || fail "no scenario sets artifact_root"

# The guard text as the scenarios carry it (YAML double-quoted, no escapes inside).
sample=$(grep -h -o -m1 -E "case '\{\{ artifact_root \}\}' in /\?\*\).*esac; case '\{\{ artifact_root \}\}' in \*\[!A-Za-z0-9\._/-\]\*\).*esac; " "$dir"/*.yaml | head -1)
[ -n "$sample" ] || fail "guard text not found"

render() { local v=$1; printf '%s' "${sample//\{\{ artifact_root \}\}/$v}"; }
run_guard() { bash -c "$(render "$1")"'echo passed' 2>/dev/null; }

for bad in '' '/' 'relative/dir' '/srv/evidence set' "/srv/x'; touch $work/injected; '" '/srv/$(touch '"$work"'/subst)' '/srv/*'; do
  if out=$(run_guard "$bad"); then fail "guard let through: [$bad] -> $out"; fi
done
[ ! -e "$work/injected" ] || fail "an injected command ran"
[ ! -e "$work/subst" ] || fail "a command substitution ran"
[ "$(run_guard /srv/evidence)" = passed ] || fail "guard refused a plain absolute path"
[ "$(run_guard /srv/evidence-2/block_v1.1)" = passed ] || fail "guard refused a path with . _ - and digits"
echo "testops-artifact-root-guard-test: ok"
