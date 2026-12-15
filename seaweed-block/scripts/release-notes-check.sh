#!/usr/bin/env bash
# release-notes-check.sh VERSION [MODULE]: print the release notes file a
# version tag publishes, or refuse. VERSION is the tag without its
# "seaweed-block/" prefix: vX.Y.Z, or vX.Y.Z-pre for a release candidate. A
# candidate and its final version read the same file,
# MODULE/docs/releases/vX.Y.Z.md (MODULE defaults to the module this script is
# in). A file that is missing or holds no text is refused. A candidate is cut
# while that file is still the placeholder "# vX.Y.Z (unreleased)"; the final
# version refuses it, so a stable release is never published without notes.
# Run by the publish workflow before any image is built or pushed.
set -euo pipefail
[ "$#" -ge 1 ] && [ "$#" -le 2 ] || { echo "usage: release-notes-check.sh VERSION [MODULE]" >&2; exit 2; }
version=$1
module=${2:-$(cd "$(dirname "$0")/.." && pwd)}
if [[ ! "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ ]]; then
  echo "refusing to publish: tag $version is not vX.Y.Z or vX.Y.Z-pre" >&2
  exit 1
fi
notes="$module/docs/releases/${version%%-*}.md"
if [ ! -f "$notes" ]; then
  echo "refusing to publish: release notes $notes are missing" >&2
  exit 1
fi
# The first line that holds text, without a byte order mark or a carriage return.
first=$(tr -d '\r' < "$notes" | sed -e '1s/^\xEF\xBB\xBF//' | awk 'NF { print; exit }')
if [ -z "$first" ]; then
  echo "refusing to publish: release notes $notes hold no text" >&2
  exit 1
fi
# A final version (no "-") refuses notes whose first line still says
# unreleased, in any case and with or without brackets.
if [[ "$version" != *-* ]] && printf '%s\n' "$first" | grep -qi 'unreleased'; then
  echo "refusing to publish: release notes $notes still begin with the unreleased placeholder: $first" >&2
  exit 1
fi
echo "$notes"
