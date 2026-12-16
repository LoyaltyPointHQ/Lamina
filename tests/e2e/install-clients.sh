#!/usr/bin/env bash
# Pinned Linux x86_64 clients, installed without sudo or user credential access.
set -euo pipefail
if [[ "$(uname -s)/$(uname -m)" != Linux/x86_64 ]]; then
  echo 'This installer supports Linux x86_64; install equivalent clients on other platforms.' >&2
  exit 1
fi
for tool in curl unzip sha256sum; do
  command -v "$tool" >/dev/null || { echo "Required tool missing: $tool" >&2; exit 1; }
done
prefix="${1:-${HOME}/.local/share/lamina-e2e-clients}"
mkdir -p "$prefix"
prefix="$(cd "$prefix" && pwd)"
work="$(mktemp -d /tmp/lamina-e2e-install-XXXXXXXX)"
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$prefix/bin"
curl --fail --location --silent --show-error \
  https://awscli.amazonaws.com/awscli-exe-linux-x86_64-2.44.1.zip -o "$work/aws.zip"
echo "d0117b7eb21882a67ff52e43dcf0a3c8f15153a1142a8b9756219501ec9be702  $work/aws.zip" | sha256sum --check --status
unzip -q "$work/aws.zip" -d "$work"
"$work/aws/install" --install-dir "$prefix/aws-cli" --bin-dir "$prefix/bin" --update
curl --fail --location --silent --show-error \
  https://downloads.rclone.org/v1.76.1/rclone-v1.76.1-linux-amd64.zip -o "$work/rclone.zip"
echo "76e009a1d5d9325eeec3f9e0f6140c48f7b06a8cc66cec4d8ce8f1024ffa6c31  $work/rclone.zip" | sha256sum --check --status
unzip -q "$work/rclone.zip" -d "$work"
install -m 755 "$work/rclone-v1.76.1-linux-amd64/rclone" "$prefix/bin/rclone"
# dl.min.io returns HTTP 410; the same release binary is published on GitHub
# (commit 7394ce0dd2a80935aded936b09fa12cbb3cb8096).
curl --fail --location --silent --show-error \
  https://github.com/minio/mc/releases/download/RELEASE.2025-08-13T08-35-41Z/mc.linux-amd64.RELEASE.2025-08-13T08-35-41Z \
  -o "$work/mc"
echo "01f866e9c5f9b87c2b09116fa5d7c06695b106242d829a8bb32990c00312e891  $work/mc" | sha256sum --check --status
install -m 755 "$work/mc" "$prefix/bin/mc"
"$prefix/bin/aws" --version
"$prefix/bin/rclone" version
"$prefix/bin/mc" --version
printf '\nAdd this directory to PATH: %s/bin\n' "$prefix"
