#!/usr/bin/env bash
# The same version identifies the image, application and chart produced by CI.
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
if [[ $# != 2 ]]; then
  printf 'Usage: %s <git-ref> <commit-sha>\n' "$0" >&2
  exit 1
fi

ref=$1
sha=$2
chart=${LAMINA_CHART_FILE:-"$repo/chart/Chart.yaml"}
if [[ $ref == refs/tags/* ]]; then
  tag=${ref#refs/tags/}
  bash "$repo/tests/chart/check-version.sh" "$tag" > /dev/null
  printf '%s\n' "${tag#v}"
  exit 0
fi

bash "$repo/tests/chart/check-version.sh" > /dev/null
if [[ ! $sha =~ ^[0-9a-f]{40}$ ]]; then
  printf 'Expected a full lowercase Git SHA for a development build.\n' >&2
  exit 1
fi
version=$(awk '/^version:[[:space:]]/ { print $2 }' "$chart")
if [[ $version == *-* ]]; then
  artifact="$version.dev.sha$sha"
else
  artifact="$version-dev.sha$sha"
fi
if (( ${#artifact} > 128 )); then
  printf 'Development image tag exceeds 128 characters.\n' >&2
  exit 1
fi
printf '%s\n' "$artifact"
