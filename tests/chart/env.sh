#!/usr/bin/env bash
# Requires the Helm dependencies to be available locally; never fetches them.
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
values=$(mktemp)
trap 'rm -f "$values"' EXIT

render() {
  helm template lamina "$repo/chart" --namespace lamina "$@"
}
container_env() {
  yq -o=json -I=0 '.' | jq -se 'map(select(.kind=="Deployment")) | .[0].spec.template.spec.containers[0].env'
}

cat > "$values" <<'EOF'
config:
  StorageType: Sql
  SqlStorage:
    Provider: PostgreSQL
env:
  - name: ASPNETCORE_ENVIRONMENT
    value: Production
  - name: SqlStorage__ConnectionString
    valueFrom:
      secretKeyRef:
        name: lamina-sql
        key: connection-string
  - name: POD_NAME
    valueFrom:
      fieldRef:
        fieldPath: metadata.name
EOF

# env entries are rendered exactly as given.
render -f "$values" | container_env | jq -e '
  any(.[]; . == {"name":"ASPNETCORE_ENVIRONMENT","value":"Production"}) and
  any(.[]; . == {"name":"SqlStorage__ConnectionString",
                 "valueFrom":{"secretKeyRef":{"name":"lamina-sql","key":"connection-string"}}}) and
  any(.[]; . == {"name":"POD_NAME","valueFrom":{"fieldRef":{"fieldPath":"metadata.name"}}})' >/dev/null

# A secret supplied through env never reaches the ConfigMap.
render -f "$values" | yq -o=json -I=0 '.' | jq -se '
  map(select(.kind=="ConfigMap")) | .[0].data["appsettings.Production.json"] | fromjson |
  .SqlStorage | has("ConnectionString") | not' >/dev/null

if output=$(render --set 'env[0].name=StorageCoordinator__Drivers__Redis__ConnectionString' \
    --set 'env[0].valueFrom.secretKeyRef.name=s' --set 'env[0].valueFrom.secretKeyRef.key=k' 2>&1); then
  printf '%s\n' "Unexpected successful Helm render of a Redis connection string in env" >&2
  exit 1
fi
grep -Fq "Configure the Redis connection string" <<< "$output" || { printf '%s\n' "$output" >&2; exit 1; }
