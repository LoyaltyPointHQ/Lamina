#!/usr/bin/env bash
# Requires the Helm dependencies to be available locally; never fetches them.
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
chart="$repo/chart"
app_version=$(yq -r '.appVersion' "$chart/Chart.yaml")
default_repo=ghcr.io/loyaltypointhq/lamina
registry=image-registry.openshift-image-registry.svc:5000/openshift-adp

render() {
  helm template lamina "$chart" --namespace openshift-adp "$@"
}

check_stream() {
  local stream=$1 source=$2 tag=$3
  shift 3
  printf 'OpenShift: expect ImageStream and Deployment to use %s:%s\n' "$stream" "$tag"
  render --api-versions route.openshift.io/v1 "$@" | yq -o=json -I=0 '.' | jq -se \
    --arg name "$stream" --arg tag "$tag" --arg source "$source:$tag" \
    --arg image "$registry/$stream:$tag" '
    (map(select(.kind == "ImageStream")) | length == 1 and (.[0] |
      .metadata.name == $name and (.spec.tags | length == 1 and (.[0] |
        .name == $tag and
        .from == {"kind": "DockerImage", "name": $source} and
        .importPolicy.scheduled == true and .referencePolicy.type == "Local")))) and
    (first(.[] | select(.kind == "Deployment")) | .spec.template.spec.containers[0].image == $image)'
}

check_direct() {
  local image=$1
  shift
  printf 'Direct pull: expect Deployment to use %s without an ImageStream\n' "$image"
  render "$@" | yq -o=json -I=0 '.' | jq -se --arg image "$image" '
    all(.[]; .kind != "ImageStream") and
    (first(.[] | select(.kind == "Deployment")) | .spec.template.spec.containers[0].image == $image)'
}

# With one chart version, changing only image.tag must change the Pod template's image.
check_stream lamina-lamina-chart "$default_repo" "$app_version"
for tag in 2.5.0 2.5.1; do
  check_stream mirrored-lamina quay.io/example/lamina "$tag" \
    --set-string imageStream.name=mirrored-lamina --set-string image.repository=quay.io/example/lamina \
    --set-string "image.tag=$tag"
done
check_stream lamina-lamina-chart "$default_repo" 20261211 --set image.tag=20261211

check_direct "$default_repo:$app_version"
check_direct "$default_repo:latest" --api-versions route.openshift.io/v1 \
  --set imageStream.enabled=false --set-string image.tag=latest

printf 'OpenShift: expect ImageStream mode to reject latest\n'
if output=$(render --api-versions route.openshift.io/v1 --set-string image.tag=latest 2>&1); then
  printf 'Unexpected successful Helm render with ImageStream and image.tag=latest\n' >&2
  exit 1
fi
grep -Fq 'image.tag must not be latest when ImageStream is enabled' <<< "$output" || {
  printf '%s\n' "$output" >&2
  exit 1
}
