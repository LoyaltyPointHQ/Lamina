#!/usr/bin/env bash
# Requires the Helm dependencies to be available locally; never fetches them.
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
render() {
  helm template lamina "$repo/chart" --namespace openshift-adp \
    --set platform.type=openshift --set route.enabled=true "$@"
}
as_json() {
  yq -o=json -I=0 '.'
}

render | as_json | jq -se '
  all(.[]; .kind != "ServiceMonitor" and .metadata.labels["app.kubernetes.io/component"] != "metrics") and
  (map(select(.kind=="Deployment")) | .[0].spec.template.spec.containers[0] |
    all(.ports[]; .name != "metrics") and all(.env[]; .name != "Metrics__Enabled"))'

render --set metrics.enabled=true | as_json | jq -se '
  any(.[]; .kind=="Service" and .metadata.labels["app.kubernetes.io/component"]=="metrics") and
  all(.[]; .kind != "ServiceMonitor")'

render --set metrics.enabled=true --set metrics.serviceMonitor.enabled=true | as_json | jq -se '
  (map(select(.kind=="Deployment"))|.[0].spec.template.spec.containers[0]|
    any(.ports[]; .name=="metrics" and .containerPort==9464) and
    any(.env[]; .name=="Metrics__Enabled" and .value=="true") and
    any(.env[]; .name=="Metrics__Port" and .value=="9464")) and
  (map(select(.kind=="Service" and .metadata.labels["app.kubernetes.io/component"]=="metrics"))|.[0]|
    .spec.type=="ClusterIP" and .spec.ports==[{"name":"metrics","port":9464,"targetPort":"metrics","protocol":"TCP"}]) and
  (map(select(.kind=="ServiceMonitor"))|.[0].spec|
    .selector.matchLabels["app.kubernetes.io/instance"]=="lamina" and
    .selector.matchLabels["app.kubernetes.io/component"]=="metrics" and
    .endpoints==[{"port":"metrics","scheme":"http","path":"/metrics","interval":"30s","scrapeTimeout":"5s"}]) and
  (map(select(.kind=="Route"))|.[0].spec.port.targetPort=="http") and
  (map(select(.kind=="Service" and .metadata.labels["app.kubernetes.io/component"]!="metrics"))|
    all(.[]; all(.spec.ports[]; .targetPort=="http")))'

expect_render_failure() {
  local error=$1 output
  shift
  if output=$(render "$@" 2>&1); then
    printf '%s\n' "Unexpected successful Helm render: $*" >&2
    return 1
  fi
  grep -Fq -- "$error" <<< "$output" || { printf '%s\n' "$output" >&2; return 1; }
}
expect_render_failure "metrics.port must differ from service.targetPort" \
  --set metrics.enabled=true --set metrics.port=8080
expect_render_failure "metrics.port must be in the range 1..65535" \
  --set metrics.enabled=true --set metrics.port=0
expect_render_failure "metrics.serviceMonitor.enabled requires metrics.enabled" \
  --set metrics.serviceMonitor.enabled=true
