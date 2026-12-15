#!/usr/bin/env bash
# Requires the Helm dependencies to be available locally; never fetches them.
# LAMINA_CHART may point to a copy of the chart whose dependencies have been built.
set -euo pipefail

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
chart=${LAMINA_CHART:-$repo/chart}
render() { helm template lamina "$chart" "$@" | yq -o=json -I=0 '.'; }

# Cluster driver: discovery of this release's pods, ports, readiness and RBAC for pods only.
render --set config.StorageCoordinator.Driver=Cluster --set replicaCount=3 | jq -se '
  (first(.[] | select(.kind == "Deployment")) | .spec.template.spec.containers[0]) as $c |
  ($c.env | map({(.name): (.value // .valueFrom.fieldRef.fieldPath)}) | add) as $env |
  $env["POD_IP"] == "status.podIP" and
  $env["StorageCoordinator__Drivers__Cluster__Discovery"] == "Kubernetes" and
  $env["StorageCoordinator__Drivers__Cluster__KubernetesPodLabelSelector"] ==
    "app.kubernetes.io/name=lamina-chart,app.kubernetes.io/instance=lamina" and
  $env["StorageCoordinator__Drivers__Cluster__Port"] == "4053" and
  $env["StorageCoordinator__Drivers__Cluster__ManagementPort"] == "8558" and
  $env["StorageCoordinator__Drivers__Cluster__RequiredContactPoints"] == "2" and
  ($c.ports | map(.name) | index("remoting") != null and index("management") != null) and
  $c.readinessProbe.httpGet.path == "/health/ready" and
  (map(select(.kind == "Role")) | length == 1 and (.[0].rules | length == 1 and .[0].resources == ["pods"])) and
  (map(select(.kind == "RoleBinding")) | length == 1)' >/dev/null

# A single replica forms a cluster on its own.
render --set config.StorageCoordinator.Driver=cluster | jq -se '
  first(.[] | select(.kind == "Deployment")) | .spec.template.spec.containers[0].env |
  any(.name == "StorageCoordinator__Drivers__Cluster__RequiredContactPoints" and .value == "1")' >/dev/null

# Kubernetes leadership: Leases only, named after the release.
render --set config.BackgroundLeadership.Driver=Kubernetes | jq -se '
  (map(select(.kind == "Role")) | length == 1 and (.[0].rules | length == 1 and .[0].resources == ["leases"])) and
  (first(.[] | select(.kind == "Deployment")) | .spec.template.spec.containers[0] |
    any(.env[]; .name == "BackgroundLeadership__Kubernetes__LeasePrefix" and .value == "lamina-lamina-chart") and
    .readinessProbe.httpGet.path == "/health")' >/dev/null

# Neither: no RBAC, no cluster settings. rbac.create=false suppresses the Role.
render | jq -se 'map(select(.kind == "Role" or .kind == "RoleBinding")) | length == 0' >/dev/null
render --set config.StorageCoordinator.Driver=Cluster --set rbac.create=false |
  jq -se 'map(select(.kind == "Role")) | length == 0' >/dev/null

echo "PASS: the Cluster driver and Kubernetes leadership render discovery settings and least-privilege RBAC"
