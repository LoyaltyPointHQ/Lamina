#!/usr/bin/env bash
# Release metadata must agree before an image or chart is published.
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
chart=${LAMINA_CHART_FILE:-"$repo/chart/Chart.yaml"}
project=${LAMINA_PROJECT_FILE:-"$repo/Lamina/Lamina.csproj"}

if [[ $# -gt 1 || ! -f $chart || ! -f $project ]]; then
  printf 'Usage: %s [release-tag]\n' "$0" >&2
  exit 1
fi

mapfile -t chart_versions < <(awk '/^version:[[:space:]]/ { print $2 }' "$chart")
mapfile -t app_versions < <(awk '/^appVersion:[[:space:]]/ { gsub(/"/, "", $2); print $2 }' "$chart")
mapfile -t project_versions < <(sed -nE 's@^[[:space:]]*<Version>([^<]+)</Version>[[:space:]]*$@\1@p' "$project")

if [[ ${#chart_versions[@]} != 1 || ${#app_versions[@]} != 1 || ${#project_versions[@]} != 1 ]]; then
  printf 'Expected exactly one chart version, appVersion and Lamina project Version.\n' >&2
  exit 1
fi

chart_version=${chart_versions[0]}
app_version=${app_versions[0]}
project_version=${project_versions[0]}
prerelease_id='(0|[1-9][0-9]*|[0-9A-Za-z-]*[A-Za-z-][0-9A-Za-z-]*)'
semver="^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-${prerelease_id}(\\.${prerelease_id})*)?$"
if [[ ! $chart_version =~ $semver ]] || (( ${#chart_version} > 128 )); then
  printf 'The release version must be a SemVer image tag: %s\n' "$chart_version" >&2
  exit 1
fi
if [[ -z $chart_version || $chart_version != "$app_version" || $chart_version != "$project_version" ]]; then
  printf 'Version mismatch: chart=%s appVersion=%s Lamina=%s\n' "$chart_version" "$app_version" "$project_version" >&2
  exit 1
fi

if [[ $# == 1 ]]; then
  tag=${1#v}
  if [[ $tag != "$chart_version" ]]; then
    printf 'Release tag %s does not match version %s.\n' "$1" "$chart_version" >&2
    exit 1
  fi
fi

printf 'Lamina and chart versions match: %s\n' "$chart_version"
