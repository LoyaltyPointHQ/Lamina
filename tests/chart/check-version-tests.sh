#!/usr/bin/env bash
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
check="$repo/tests/chart/check-version.sh"
artifact="$repo/tests/chart/artifact-version.sh"
temp=$(mktemp -d)
trap 'rm -r -- "$temp"' EXIT
cp "$repo/chart/Chart.yaml" "$temp/Chart.yaml"
cp "$repo/Lamina/Lamina.csproj" "$temp/Lamina.csproj"
export LAMINA_CHART_FILE="$temp/Chart.yaml" LAMINA_PROJECT_FILE="$temp/Lamina.csproj"

version=$(awk '/^version:[[:space:]]/ { print $2 }' "$LAMINA_CHART_FILE")
bash "$check" "v$version"
if bash "$check" "v${version}-different" > "$temp/output" 2>&1; then
  printf 'A mismatched release tag unexpectedly passed.\n' >&2
  exit 1
fi
sed -i "s/^appVersion:.*/appVersion: \"${version}-different\"/" "$LAMINA_CHART_FILE"
if bash "$check" > "$temp/output" 2>&1; then
  printf 'A mismatched chart appVersion unexpectedly passed.\n' >&2
  exit 1
fi
cp "$repo/chart/Chart.yaml" "$LAMINA_CHART_FILE"
sed -i "s@<Version>[^<]*</Version>@<Version>${version}-different</Version>@" "$LAMINA_PROJECT_FILE"
if bash "$check" > "$temp/output" 2>&1; then
  printf 'A mismatched Lamina project version unexpectedly passed.\n' >&2
  exit 1
fi
cp "$repo/Lamina/Lamina.csproj" "$LAMINA_PROJECT_FILE"
sha=0123456789abcdef0123456789abcdef01234567
[[ $(bash "$artifact" "refs/tags/v$version" "$sha") == "$version" ]]
if [[ $version == *-* ]]; then
  expected_dev="$version.dev.sha$sha"
else
  expected_dev="$version-dev.sha$sha"
fi
[[ $(bash "$artifact" "refs/heads/main" "$sha") == "$expected_dev" ]]
if bash "$artifact" "refs/tags/v${version}-different" "$sha" > "$temp/output" 2>&1; then
  printf 'A mismatched artifact release tag unexpectedly passed.\n' >&2
  exit 1
fi
if bash "$artifact" refs/heads/main invalid-sha > "$temp/output" 2>&1; then
  printf 'An invalid development commit SHA unexpectedly passed.\n' >&2
  exit 1
fi

set_fixture_version() {
  local value=$1
  sed -i "s/^version:.*/version: $value/; s/^appVersion:.*/appVersion: \"$value\"/" "$LAMINA_CHART_FILE"
  sed -i "s@<Version>[^<]*</Version>@<Version>$value</Version>@" "$LAMINA_PROJECT_FILE"
}
set_fixture_version 2.3.4-rc.1
bash "$check" v2.3.4-rc.1 > /dev/null
[[ $(bash "$artifact" refs/heads/main "$sha") == "2.3.4-rc.1.dev.sha$sha" ]]
for invalid in 1.2.3-rc..1 1.2.3-01 01.2.3; do
  set_fixture_version "$invalid"
  if bash "$check" > "$temp/output" 2>&1; then
    printf 'An invalid SemVer unexpectedly passed: %s\n' "$invalid" >&2
    exit 1
  fi
done
long_id=$(printf 'a%.0s' {1..123})
set_fixture_version "1.2.3-$long_id"
if bash "$check" > "$temp/output" 2>&1; then
  printf 'A release image tag longer than 128 characters unexpectedly passed.\n' >&2
  exit 1
fi
long_id=$(printf 'a%.0s' {1..90})
set_fixture_version "1.2.3-$long_id"
bash "$check" > /dev/null
if bash "$artifact" refs/heads/main "$sha" > "$temp/output" 2>&1; then
  printf 'A development image tag longer than 128 characters unexpectedly passed.\n' >&2
  exit 1
fi
printf 'Version parity checks passed.\n'
