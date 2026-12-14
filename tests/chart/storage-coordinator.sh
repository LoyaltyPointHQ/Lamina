#!/usr/bin/env bash
# Requires the Helm dependencies to be available locally; never fetches them.
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
key=StorageCoordinator__Drivers__Redis__ConnectionString
fixture='redis.example.invalid:6379,password=chart-test-only'
render() {
  helm template lamina "$repo/chart" \
    --set config.StorageCoordinator.Driver=Redis "$@"
}

check_secret_ref() {
  jq -se --arg key "$key" --arg existing "$1" --arg expected "$2" --argjson driver_env "${3:-false}" '
    (map(select(.kind == "ConfigMap" and .data["appsettings.Production.json"])) | .[0] |
      (.data["appsettings.Production.json"] | fromjson |
        (.StorageCoordinator.Driver == (if $driver_env then null else "Redis" end)) and
        (.StorageCoordinator.Drivers.Redis.ConnectionString == null))) and
    (first(.[] | select(.kind == "Deployment" and ((.metadata.labels["helm.sh/chart"] // "") | startswith("lamina-chart-")))) |
      (if $driver_env then
        any(.spec.template.spec.containers[0].env[];
          .name == "StorageCoordinator__Driver" and .value == "redis")
       else true end) and
      (
      (.spec.template.spec.containers[0].env | map(select(.name == $key))) as $env |
        ($env | length == 1) and ($env[0] | has("value") | not) and
        $env[0].valueFrom.secretKeyRef.key == "redis-connection" and
        (if $existing != "" then $env[0].valueFrom.secretKeyRef.name == $existing
         else $env[0].valueFrom.secretKeyRef.name == "lamina-lamina-chart-secrets" end))) and
    (map(select(.kind == "Secret" and .metadata.name == "lamina-lamina-chart-secrets")) |
      if $existing != "" then length == 0
      else length == 1 and (.[0].data["redis-connection"] | @base64d) == $expected end)'
}

render --set-literal "config.StorageCoordinator.Drivers.Redis.ConnectionString=$fixture" |
  yq -o=json -I=0 '.' | check_secret_ref "" "$fixture"

render --set redis.enabled=true |
  yq -o=json -I=0 '.' | check_secret_ref "" "lamina-redis-master:6379"

render --set redis.enabled=true --set redis.auth.enabled=true --set redis.auth.password=chart-test-only |
  yq -o=json -I=0 '.' | check_secret_ref "" "lamina-redis-master:6379,password=chart-test-only"

render --set secrets.existingSecret=lamina-runtime --set secrets.create=false |
  yq -o=json -I=0 '.' | check_secret_ref "lamina-runtime" ""

helm template lamina "$repo/chart" \
  --set 'env[0].name=StorageCoordinator__Driver' --set 'env[0].value=redis' \
  --set secrets.existingSecret=lamina-runtime --set secrets.create=false |
  yq -o=json -I=0 '.' | check_secret_ref "lamina-runtime" "" true

expect_failure() {
  local message=$1 output
  shift
  if output=$(render "$@" 2>&1); then
    echo "Expected Helm to reject unsafe Redis connection configuration" >&2
    return 1
  fi
  grep -Fq -- "$message" <<< "$output"
}

expect_failure "Redis connection strings require secrets.create=true or secrets.existingSecret" \
  --set secrets.create=false --set-literal "config.StorageCoordinator.Drivers.Redis.ConnectionString=$fixture"
expect_failure "not env" --set "env[0].name=$key" --set-literal "env[0].value=$fixture"
expect_failure "Use nested keys" --set-literal "config.StorageCoordinator.Drivers.Redis:ConnectionString=$fixture"
expect_failure "Use the nested config.StorageCoordinator.Driver key" --set config.storagecoordinator.driver=Redis \
  --set secrets.existingSecret=lamina-runtime
expect_failure "Use the nested config.StorageCoordinator.Driver key" --set config.StorageCoordinator:Driver=Redis \
  --set secrets.existingSecret=lamina-runtime

echo "PASS: Redis connection strings are delivered only through the intended Secret"
