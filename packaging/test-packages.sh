#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Installs the packages from signed apt and dnf repositories in clean
# containers of the supported distributions, upgrades and removes them. The
# repositories are the real ones but for the key, which is made for the test,
# and the host, which is this machine.
#
# Needs Docker, what packaging/repositories.sh needs, and rpmsign. The .deb
# and .rpm in OLD and NEW are of two versions; packaging/packages.sh makes them.
#
# Usage: packaging/test-packages.sh OLD NEW [IMAGE...]

set -euo pipefail

if [[ $# -lt 2 || ! -d $1 || ! -d $2 ]]; then
  echo "usage: $0 OLD NEW [IMAGE...]" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
port=8790
server=
on_exit() {
  [[ -z ${server} ]] || kill "${server}"
  gpgconf --homedir "${work}/gnupg" --kill all
  rm -rf "${work}"
}
trap on_exit EXIT

releases=${work}/releases
version_of() { basename "$1"/*.rpm | sed -E 's/^deras-(.*)-1\..*$/\1/'; }
old=$(version_of "$1")
new=$(version_of "$2")
mkdir -p "${releases}/v${old}" "${releases}/v${new}"
cp "$1"/*.deb "$1"/*.rpm "${releases}/v${old}/"
cp "$2"/*.deb "$2"/*.rpm "${releases}/v${new}/"
shift 2
images=("$@")
if [[ $# -eq 0 ]]; then
  # The oldest and the newest of each that packages are for.
  images=(
    debian:12 debian:13 ubuntu:22.04 ubuntu:26.04
    fedora:44 fedora:45 rockylinux/rockylinux:9 rockylinux/rockylinux:10
  )
fi

# Two keys made as the real one is: the second is not trusted.
export GNUPGHOME=${work}/gnupg
mkdir -m 700 "${GNUPGHOME}"
for who in deras other; do
  "${here}/signing-key.sh" "${who}" "${work}/${who}.asc" "${work}/${who}.private"
done
PACKAGE_SIGNING_KEY=$(<"${work}/deras.private")
export PACKAGE_SIGNING_KEY
"${here}/sign-rpm.sh" "${releases}"/*/*.rpm
# In two steps, as releases come.
mkdir "${work}/first"
cp -r "${releases}/v${old}" "${work}/first/"
"${here}/repositories.sh" "${work}/first" "${work}/repositories" >/dev/null
"${here}/repositories.sh" "${releases}" "${work}/repositories"
unset PACKAGE_SIGNING_KEY

python3 "${here}/repository-server.py" "${port}" "${releases}" "${work}/repositories" \
  "${work}/deras.asc" 2>"${work}/server.log" &
server=$!

setup=${work}/setup
mkdir "${setup}"
cp "${work}/deras.asc" "${work}/other.asc" "${here}/test-install.sh" "${setup}/"
for file in deras.sources deras.repo; do
  sed "s#https://deras.aprian1337.dev#http://127.0.0.1:${port}#" \
    "${here}/../site/public/${file}" >"${setup}/${file}"
done

failed=()
declare -A running=()
for image in "${images[@]}"; do
  log=${work}/$(tr '/:' '--' <<<"${image}").log
  docker run --rm --network host -v "${setup}:/setup:ro" \
    -e http_proxy -e https_proxy -e no_proxy=127.0.0.1 \
    "${image}" sh /setup/test-install.sh "${old}" "${new}" >"${log}" 2>&1 &
  running[${image}]=$!
done
for image in "${images[@]}"; do
  if wait "${running[${image}]}"; then
    echo "ok      ${image}"
  else
    failed+=("${image}")
    echo "FAILED  ${image}"
    echo "::group::${image}"
    cat "${work}/$(tr '/:' '--' <<<"${image}").log"
    echo "::endgroup::"
  fi
done
if [[ ${#failed[@]} -gt 0 ]]; then
  echo "::error::the packages do not work on ${failed[*]}" >&2
  exit 1
fi
