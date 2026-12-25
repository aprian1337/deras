#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 The Deras Authors
# SPDX-License-Identifier: Apache-2.0

# Packs a built `deras` as a .deb and an .rpm for the machine it was built on
# (PLAN 5.16). What they hold is in crates/deras-cli/Cargo.toml, and how they
# are installed, upgraded, and removed in packaging/deb and packaging/rpm.
#
# Needs cargo-deb, cargo-generate-rpm, and dpkg-shlibdeps (dpkg-dev), which
# finds the oldest glibc the binary runs on.
#
# Usage: packaging/packages.sh path/to/deras DIRECTORY [VERSION]
# VERSION is the version of the crate unless a test wants another.

set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 || ! -x $1 ]]; then
  echo "usage: $0 path/to/deras DIRECTORY [VERSION]" >&2
  exit 2
fi
binary=$(realpath "$1")
mkdir -p "$2"
out=$(realpath "$2")
version=${3:-}

cd "$(dirname "$0")/.."
# The tools look for the binary where cargo builds one.
target=$(mktemp -d)
trap 'rm -rf "${target}"' EXIT
mkdir "${target}/release"
cp "${binary}" "${target}/release/deras"

# Files get the date of the commit, so the same commit gives the same packages.
SOURCE_DATE_EPOCH=$(git log -1 --format=%ct)
export SOURCE_DATE_EPOCH

CARGO_TARGET_DIR=${target} cargo deb --quiet --no-build --no-strip -p deras-cli \
  ${version:+--deb-version "${version}-1"} --output "${out}/"
cargo generate-rpm -p crates/deras-cli --target-dir "${target}" \
  ${version:+--set-metadata "version = \"${version}\""} --output "${out}/"
ls -l "${out}"
