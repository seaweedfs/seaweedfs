#!/usr/bin/env bash
# release-notes-check.sh VERSION [MODULE]: print the release notes file a
# version tag publishes, or refuse. VERSION is the tag without its
# "seaweed-block/" prefix: vX.Y.Z, or vX.Y.Z-pre for a release candidate. A
# candidate and its final version read the same file,
# MODULE/docs/releases/vX.Y.Z.md (MODULE defaults to the module this script is
# in). A file that is missing or holds no text is refused, for a candidate
# too; blank lines are not text (stricter, on purpose, than "not empty"). A
# candidate is cut while that file is still the placeholder
# "# vX.Y.Z (unreleased)"; the final version refuses it, so a stable release
# is never published without notes. The chart's appVersion must be the version
# too, since the chart names its images by it. Run by the publish workflow before any
# image is built or pushed.
set -euo pipefail
[ "$#" -ge 1 ] && [ "$#" -le 2 ] || { echo "usage: release-notes-check.sh VERSION [MODULE]" >&2; exit 2; }
version=$1
module=${2:-$(cd "$(dirname "$0")/../.." && pwd)}
if [[ ! "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]]; then
  echo "refusing to publish: tag $version is not vX.Y.Z or vX.Y.Z-pre" >&2
  exit 1
fi
notes="$module/docs/releases/${version%%-*}.md"
if [ ! -f "$notes" ]; then
  echo "refusing to publish: release notes $notes are missing" >&2
  exit 1
fi
# The first line that holds text, without a byte order mark or a carriage
# return. One awk reads the file itself: behind a pipe, its early exit would
# kill the writer (SIGPIPE, exit 141 under pipefail) on long notes.
first=$(LC_ALL=C awk -v bom="$(printf '\357\273\277')" '
  NR == 1 && index($0, bom) == 1 { $0 = substr($0, length(bom) + 1) }
  { sub(/\r$/, "") }
  NF { print; exit }' "$notes") || { echo "refusing to publish: release notes $notes cannot be read" >&2; exit 1; }
if [ -z "$first" ]; then
  echo "refusing to publish: release notes $notes hold no text" >&2
  exit 1
fi
# A final version (no "-") refuses notes whose first line still says
# unreleased, in any case and with or without brackets. The match is the
# shell's own: a tool that fails must not read as "no match".
if [[ "$version" != *-* ]]; then
  lower=$(LC_ALL=C; printf '%s' "${first,,}")
  case "$lower" in
    *unreleased*) echo "refusing to publish: release notes $notes still begin with the unreleased placeholder: $first" >&2; exit 1 ;;
  esac
fi
# By default the chart starts the images of its own release, tag v<appVersion>. A candidate publishes no other tag
# than its own, so its chart must name the candidate.
app=$(LC_ALL=C awk '/^appVersion:/ { gsub(/["\r]/, ""); print $2 }' "$module/charts/seaweed-block/Chart.yaml" 2>/dev/null) || app=
if [ "v$app" != "$version" ]; then
  echo "refusing to publish: the chart's appVersion is ${app:-missing}, the tag is $version" >&2
  exit 1
fi
echo "$notes"
